#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

if command -v podman-compose >/dev/null 2>&1; then
  COMPOSE_CMD=(podman-compose)
else
  COMPOSE_CMD=(nix --extra-experimental-features "nix-command flakes" shell nixpkgs#podman-compose -c podman-compose)
fi

if [ "${COMPARE_READ_BUFFER:-0}" = "1" ] && [ "${_WQ_COMPARE_INNER:-0}" != "1" ]; then
  echo "================================================================================"
  echo "  A/B Read-Buffer Comparison (legacy vs reusable)"
  echo "================================================================================"
  for mode in legacy reusable; do
    echo ""
    echo ">>> Running WQ_VALKEY_READ_MODE=${mode}"
    log="${SCRIPT_DIR}/e2e-${mode}.log"
    _WQ_COMPARE_INNER=1 WQ_VALKEY_READ_MODE="${mode}" PROFILE="${PROFILE:-0}" \
      bash "${BASH_SOURCE[0]}" >"${log}" 2>&1 || { echo "  !! ${mode} run failed; see ${log}"; tail -n 40 "${log}"; exit 1; }
    tail -n 5 "${log}"
    if [ "${PROFILE:-0}" = "1" ] && [ -f "${SCRIPT_DIR}/wq-valkey.prof" ]; then
      cp -f "${SCRIPT_DIR}/wq-valkey.prof" "${SCRIPT_DIR}/wq-valkey-${mode}.prof"
    fi
  done
  echo ""
  echo "================================================================================"
  echo "  Read-Buffer Comparison Summary"
  echo "================================================================================"
  for mode in legacy reusable; do
    log="${SCRIPT_DIR}/e2e-${mode}.log"
    prof="${SCRIPT_DIR}/wq-valkey-${mode}.prof"
    hs=$(grep -E "Total Processed by Haskell:" "${log}" | tail -1 | awk '{print $NF}')
    drain=$(grep -E "Haskell drained in:" "${log}" | tail -1 | sed -E 's/.*Haskell drained in: ([0-9.]+)s.*/\1/')
    rate=$(grep -E "Haskell: .* jobs/s" "${log}" | tail -1 | sed -E 's/.*Haskell: ([0-9]+) jobs\/s.*/\1/')
    mal=$(grep -c "Skipping malformed Sidekiq JSON" "${log}" || true)
    rej=$(grep -E "rejected_connections:" "${log}" | tail -1 | sed -E 's/.*rejected_connections:[[:space:]]*([0-9]+).*/\1/')
    blocked=$(grep -E "blocked_clients:" "${log}" | tail -1 | sed -E 's/.*blocked_clients:[[:space:]]*([0-9]+).*/\1/')
    alloc="n/a"; recv="n/a"
    if [ -f "${prof}" ]; then
      alloc=$(grep -E "total alloc" "${prof}" | head -1 | sed -E 's/.*total alloc = *([0-9,]+) bytes.*/\1/')
      recv=$(awk 'NR>=9 && NR<=60 && $1=="recv" {print $(NF-1)"/" $NF; exit}' "${prof}")
      [ -z "${recv}" ] && recv="absent"
    fi
    printf "  [%s]\n" "${mode}"
    printf "    processed=%s drain=%ss rate=%s jobs/s malformed=%s rejected=%s blocked=%s\n" \
      "${hs:-?}" "${drain:-?}" "${rate:-?}" "${mal:-0}" "${rej:-?}" "${blocked:-?}"
    printf "    total_alloc=%s recv(%%time/%%alloc)=%s\n" "${alloc}" "${recv}"
  done
  echo "================================================================================"
  exit 0
fi

echo "================================================================================"
echo "  1. Building Haskell workerQueues Valkey Worker Node (workerQueues-valkey-node)"
echo "================================================================================"
cd "${REPO_ROOT}"
if [ "${PROFILE:-0}" = "1" ]; then
  echo "  -> Profiling mode: building with --enable-profiling (+RTS -p)"
  cabal build --enable-profiling -O2 exe:workerQueues-valkey-node
  BIN_PATH="$(cabal list-bin --enable-profiling -O2 exe:workerQueues-valkey-node)"
  # `-po` takes a filename prefix; the RTS writes "<prefix>.prof".
  export WQ_PROFILE_OUT="${WQ_PROFILE_OUT:-/tmp/wq-valkey}"
  # Give the profiled worker time to drain and then exit cleanly so the RTS
  # flushes its .prof file before teardown.
  export RUN_DURATION_SECS="${RUN_DURATION_SECS:-30}"
else
  cabal build -O2 exe:workerQueues-valkey-node
  BIN_PATH="$(cabal list-bin -O2 exe:workerQueues-valkey-node)"
fi
mkdir -p "${SCRIPT_DIR}/bin"
cp -f "${BIN_PATH}" "${SCRIPT_DIR}/bin/workerQueues-valkey-node"
chmod +x "${SCRIPT_DIR}/bin/workerQueues-valkey-node"
echo "  -> Installed binary: ${SCRIPT_DIR}/bin/workerQueues-valkey-node"

cd "${SCRIPT_DIR}"

cleanup() {
  echo ""
  echo "================================================================================"
  echo "  Tearing down Podman Compose E2E stack..."
  echo "================================================================================"
  "${COMPOSE_CMD[@]}" -f compose.yaml down -v >/dev/null 2>&1 || true
}
trap cleanup EXIT

echo ""
echo "================================================================================"
echo "  2. Building Ruby/Sidekiq Image & Starting 6-Container E2E Podman Compose Stack"
echo "     - valkey               (Valkey 8 Alpine shared broker)"
echo "     - rails-producer-1..3  (3 Rails containers submitting random tasks)"
echo "     - haskell-worker       (Haskell workerQueues -O2, +RTS -N, 3 CPUs / 4 GB)"
echo "     - sidekiq-worker       (Ruby Sidekiq server)"
echo "================================================================================"

"${COMPOSE_CMD[@]}" -f compose.yaml down -v >/dev/null 2>&1 || true
podman build -t wq-e2e-ruby-sidekiq:latest -f ruby/Containerfile ruby
"${COMPOSE_CMD[@]}" -f compose.yaml up -d

echo ""
echo "================================================================================"
echo "  3. Live Benchmark Execution (Waiting for Haskell & Ruby Workers to Drain)"
echo "================================================================================"

BENCH_START=$(date +%s.%N)
DRAIN_TIMEOUT_SECS="${DRAIN_TIMEOUT_SECS:-180}"

podman logs -f wq-e2e-haskell-worker &
HS_LOG_PID=$!
podman logs -f wq-e2e-sidekiq-worker &
RB_LOG_PID=$!

running() { [ "$(podman inspect -f '{{.State.Running}}' "$1" 2>/dev/null)" = "true" ]; }
since()   { awk -v a="$(date +%s.%N)" -v b="$BENCH_START" 'BEGIN{printf "%.2f", a-b}'; }

HS_CLASSES="InvoiceSettlementWorker FraudRiskScoringWorker LedgerBatchRollupWorker"
RB_CLASSES="ActionMailerDeliveryWorker ActiveStorageAnalyzeWorker WebhookNotificationWorker"

# Prints "1" when every class in $2 has processed (prefix $1) >= enqueued.
all_done() {
  local prefix="$1" keys="" c
  for c in $2; do keys="$keys stat:${prefix}:$c stat:enqueued:$c"; done
  # shellcheck disable=SC2086
  podman exec wq-e2e-valkey valkey-cli MGET $keys | tr -d '\r' |
    awk 'NR%2==1{p=$1+0; next} {e=$1+0; if (p<e) bad=1} END{print bad?0:1}'
}

# Fully drained = producers exited AND, for each runtime, every enqueued job of
# every class has been PROCESSED (not just popped from Redis), with no pending
# Sidekiq retry/schedule entries. Haskell and Ruby drain times are recorded separately.
HS_SECS=""; RB_SECS=""
while :; do
  elapsed=$(since)
  if awk -v e="$elapsed" -v t="$DRAIN_TIMEOUT_SECS" 'BEGIN{exit !(e>=t)}'; then
    echo "  !! Drain timeout after ${elapsed}s"; break
  fi
  if running wq-e2e-rails-producer-1 || running wq-e2e-rails-producer-2 || running wq-e2e-rails-producer-3; then
    sleep 0.1; continue
  fi
  pending=$(podman exec wq-e2e-valkey sh -c 'echo $(( $(valkey-cli ZCARD retry) + $(valkey-cli ZCARD schedule) ))' | tr -d '\r')
  [ -z "$HS_SECS" ] && [ "$(all_done haskell "$HS_CLASSES")" = 1 ] && HS_SECS=$(since) && echo "  -> Haskell fully drained at ${HS_SECS}s"
  [ -z "$RB_SECS" ] && [ "$(all_done ruby "$RB_CLASSES")" = 1 ] && RB_SECS=$(since) && echo "  -> Ruby fully drained at ${RB_SECS}s"
  if [ -n "$HS_SECS" ] && [ -n "$RB_SECS" ] && [ "$pending" = "0" ]; then break; fi
  sleep 0.1
done
BENCH_SECS=$(since)
HS_SECS="${HS_SECS:-$BENCH_SECS}"; RB_SECS="${RB_SECS:-$BENCH_SECS}"
kill "${HS_LOG_PID}" "${RB_LOG_PID}" >/dev/null 2>&1 || true

vk_get() {
  podman exec wq-e2e-valkey valkey-cli GET "$1" | tr -d '\r'
}

vk_llen() {
  podman exec wq-e2e-valkey valkey-cli LLEN "$1" | tr -d '\r'
}

# Read a single numeric field from `valkey-cli INFO <section>`.
vk_info_field() {
  podman exec wq-e2e-valkey valkey-cli INFO "$1" 2>/dev/null \
    | awk -F: -v k="$2" '$1 == k { gsub("\r", "", $2); print $2; exit }'
}

echo ""
echo "================================================================================"
echo "  4. Final Valkey End-to-End Multi-Container Telemetry Report"
echo "================================================================================"
printf "  [Rails Producer Containers]\n"
printf "    - rails-producer-1 enqueued:          %s tasks\n" "$(vk_get stat:enqueued:producer:rails-producer-1)"
printf "    - rails-producer-2 enqueued:          %s tasks\n" "$(vk_get stat:enqueued:producer:rails-producer-2)"
printf "    - rails-producer-3 enqueued:          %s tasks\n" "$(vk_get stat:enqueued:producer:rails-producer-3)"
printf "\n"
printf "  [Haskell workerQueues Tasks (3 Sidekiq Classes + 2 Cron Classes)]\n"
printf "    - Total Enqueued for Haskell:         %s\n" "$(vk_get stat:enqueued:haskell)"
printf "    - Total Processed by Haskell:         %s\n" "$(vk_get stat:processed:haskell)"
printf "    - InvoiceSettlementWorker (critical): %s / %s\n" "$(vk_get stat:haskell:InvoiceSettlementWorker)" "$(vk_get stat:enqueued:InvoiceSettlementWorker)"
printf "    - FraudRiskScoringWorker  (critical): %s / %s\n" "$(vk_get stat:haskell:FraudRiskScoringWorker)" "$(vk_get stat:enqueued:FraudRiskScoringWorker)"
printf "    - LedgerBatchRollupWorker (default):  %s / %s\n" "$(vk_get stat:haskell:LedgerBatchRollupWorker)" "$(vk_get stat:enqueued:LedgerBatchRollupWorker)"
printf "    - HeartbeatCronWorker     (cron):     %s executions\n" "$(vk_get stat:haskell:HeartbeatCronWorker)"
printf "    - StaleSessionCleanup     (cron):     %s executions\n" "$(vk_get stat:haskell:StaleSessionCleanupWorker)"
printf "    - Latest Valkey Heartbeat Payload:    %s\n" "$(vk_get wq:heartbeat:haskell-wq-node-1)"
printf "\n"
printf "  [Real Ruby Sidekiq Worker Container (3 Ruby Classes)]\n"
printf "    - Total Enqueued for Ruby Sidekiq:    %s\n" "$(vk_get stat:enqueued:ruby)"
printf "    - Total Processed by Ruby Sidekiq:    %s\n" "$(vk_get stat:processed:ruby)"
printf "    - ActionMailerDeliveryWorker:         %s / %s\n" "$(vk_get stat:ruby:ActionMailerDeliveryWorker)" "$(vk_get stat:enqueued:ActionMailerDeliveryWorker)"
printf "    - ActiveStorageAnalyzeWorker:         %s / %s\n" "$(vk_get stat:ruby:ActiveStorageAnalyzeWorker)" "$(vk_get stat:enqueued:ActiveStorageAnalyzeWorker)"
printf "    - WebhookNotificationWorker:          %s / %s\n" "$(vk_get stat:ruby:WebhookNotificationWorker)" "$(vk_get stat:enqueued:WebhookNotificationWorker)"
printf "\n"
printf "  [Remaining Valkey Queue Depths]\n"
printf "    - queue:critical: %s | queue:default: %s | queue:low: %s\n" \
  "$(vk_llen queue:critical)" "$(vk_llen queue:default)" "$(vk_llen queue:low)"
printf "\n"
printf "    - wq:working:haskell-wq-node-1 (in-flight leases): %s | retry ZSET: %s | schedule ZSET: %s\n" \
  "$(podman exec wq-e2e-valkey valkey-cli HLEN wq:working:haskell-wq-node-1 | tr -d '\r')" \
  "$(podman exec wq-e2e-valkey valkey-cli ZCARD retry | tr -d '\r')" \
  "$(podman exec wq-e2e-valkey valkey-cli ZCARD schedule | tr -d '\r')"
printf "\n"

# Connection-health telemetry: the Haskell pool names every socket
# `wq:<node_id>` (CLIENT SETNAME), so leaked/unbounded connections are visible.
HS_CLIENT_NAME="wq:haskell-wq-node-1"
HS_CLIENTS=$(podman exec wq-e2e-valkey valkey-cli CLIENT LIST 2>/dev/null \
  | grep -c "name=${HS_CLIENT_NAME}" || true)
CONNECTED=$(vk_info_field clients connected_clients)
BLOCKED=$(vk_info_field clients blocked_clients)
REJECTED=$(vk_info_field stats rejected_connections)
TOTAL_CONNS=$(vk_info_field stats total_connections_received)
TOTAL_CMDS=$(vk_info_field stats total_commands_processed)
HS_CLIENTS=${HS_CLIENTS:-0}; CONNECTED=${CONNECTED:-0}; BLOCKED=${BLOCKED:-0}
REJECTED=${REJECTED:-0}; TOTAL_CONNS=${TOTAL_CONNS:-0}; TOTAL_CMDS=${TOTAL_CMDS:-0}
printf "  [Valkey Connection Health]\n"
printf "    - Haskell pooled clients:             %s (name=%s, configured pool=24)\n" \
  "$HS_CLIENTS" "$HS_CLIENT_NAME"
printf "    - connected_clients:                  %s | blocked_clients: %s\n" \
  "$CONNECTED" "$BLOCKED"
printf "    - rejected_connections:               %s | total_connections_received: %s\n" \
  "$REJECTED" "$TOTAL_CONNS"
printf "    - total_commands_processed:           %s\n" "$TOTAL_CMDS"
if [ "$REJECTED" -eq 0 ] && [ "$HS_CLIENTS" -le 64 ]; then
  printf "    - Verdict: OK (no rejected connections; Haskell pool bounded)\n"
else
  printf "    - Verdict: WARN (rejected_connections > 0 or Haskell clients > 64)\n"
fi
printf "\n"
H=$(vk_get stat:processed:haskell); R=$(vk_get stat:processed:ruby)
printf "  [Timed Full Drain (start -> every enqueued job processed)]\n"
printf "    - Haskell drained in: %ss | Ruby drained in: %ss | All drained in: %ss\n" \
  "${HS_SECS}" "${RB_SECS}" "${BENCH_SECS}"
awk -v h="${H:-0}" -v r="${R:-0}" -v hs="${HS_SECS}" -v rs="${RB_SECS}" -v s="${BENCH_SECS}" 'BEGIN{
  printf "    - Haskell: %.0f jobs/s | Ruby: %.0f jobs/s | Combined: %.0f jobs/s\n", h/hs, r/rs, (h+r)/s }'
echo "================================================================================"

if [ "${PROFILE:-0}" = "1" ]; then
  printf "\n  [GHC Profiling]\n"
  printf "    - Waiting for profiled worker to exit and flush %s.prof ...\n" "${WQ_PROFILE_OUT}"
  for _ in $(seq 1 240); do
    running wq-e2e-haskell-worker || break
    sleep 0.5
  done
  if podman cp "wq-e2e-haskell-worker:${WQ_PROFILE_OUT}.prof" "${SCRIPT_DIR}/wq-valkey.prof" 2>/dev/null; then
    printf "    - Saved profile: %s\n" "${SCRIPT_DIR}/wq-valkey.prof"
    printf "    - Size: %s bytes\n" "$(stat -c %s "${SCRIPT_DIR}/wq-valkey.prof" 2>/dev/null || echo '?')"
  else
    printf "    - WARN: could not copy profile from container (worker may have been killed)\n"
  fi
  printf "\n"
fi
