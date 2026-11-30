#!/bin/sh
# Runs the Haskell workerQueues node AND the Ruby Sidekiq server in ONE container.
# If either process exits, the other is stopped so the container fails visibly.
set -eu

NPROC="$(nproc 2>/dev/null || echo 1)"
# Default: full concurrency with plain `+RTS -N` (one capability per core).
# Never fewer than 3 capabilities; HS_THREADS=<n> overrides.
if [ -n "${HS_THREADS:-}" ]; then
  [ "$HS_THREADS" -lt 3 ] && HS_THREADS=3
  RTS_N="-N${HS_THREADS}"
elif [ "$NPROC" -lt 3 ]; then
  RTS_N="-N3"
else
  RTS_N="-N"
fi

echo "[workers] Starting Haskell workerQueues node with +RTS ${RTS_N} (cores=${NPROC})"
/workspace/e2e-compose/bin/workerQueues-valkey-node +RTS "${RTS_N}" -RTS &
HS_PID=$!

echo "[workers] Starting Ruby Sidekiq (concurrency ${SIDEKIQ_CONCURRENCY:-25})"
cd /app
bundle exec sidekiq -r ./sidekiq_workers.rb \
  -q critical -q default -q low -c "${SIDEKIQ_CONCURRENCY:-25}" &
RB_PID=$!

shutdown() {
  kill -TERM "$HS_PID" "$RB_PID" 2>/dev/null || true
  wait "$HS_PID" 2>/dev/null || true
  wait "$RB_PID" 2>/dev/null || true
}
trap 'shutdown; exit 0' TERM INT

# Exit as soon as either worker dies.
while kill -0 "$HS_PID" 2>/dev/null && kill -0 "$RB_PID" 2>/dev/null; do
  sleep 1
done
echo "[workers] A worker process exited; shutting down the other." >&2
shutdown
exit 1
