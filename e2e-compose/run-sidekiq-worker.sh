#!/bin/sh
# Runs the Ruby Sidekiq server in its own container.
set -eu

echo "[sidekiq-worker] Starting Ruby Sidekiq (concurrency ${SIDEKIQ_CONCURRENCY:-25})"
cd /app
exec bundle exec sidekiq -r ./sidekiq_workers.rb \
  -q critical -q default -q low -c "${SIDEKIQ_CONCURRENCY:-25}"
