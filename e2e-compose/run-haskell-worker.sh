#!/bin/sh
# Runs the Haskell workerQueues node in its own container.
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

# Optional GHC time/allocation profile: set WQ_PROFILE_OUT to a writable
# filename prefix (the RTS writes "<prefix>.prof"; the binary must have been
# built with --enable-profiling).
PROF_RTS=""
if [ -n "${WQ_PROFILE_OUT:-}" ]; then
  PROF_RTS="-p -po${WQ_PROFILE_OUT}"
  echo "[haskell-worker] GHC profiling enabled -> ${WQ_PROFILE_OUT}"
fi

echo "[haskell-worker] Starting workerQueues node with +RTS ${RTS_N} (cores=${NPROC})"
# shellcheck disable=SC2086
exec /workspace/e2e-compose/bin/workerQueues-valkey-node +RTS "${RTS_N}" ${PROF_RTS} -RTS
