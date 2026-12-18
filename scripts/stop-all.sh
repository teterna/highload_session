#!/bin/bash
# Stops the Spring Boot services started by run-all.sh
cd "$(dirname "$0")/.."
log_dir=${EV_LOG_DIR:-logs}
for pidfile in "$log_dir"/*.pid; do
  [ -f "$pidfile" ] || continue
  kill "$(cat "$pidfile")" 2>/dev/null && echo "stopped $(basename "$pidfile" .pid)"
  rm -f "$pidfile"
done
