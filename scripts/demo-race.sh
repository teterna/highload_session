#!/bin/bash
# Demo: N users try to book the SAME slot at the same moment. Exactly one must win.
# Usage: scripts/demo-race.sh [number of parallel requests]
N=${1:-50}
SLOT=$(date -v+2d +%Y-%m-%dT10:00:00 2>/dev/null || date -d "+2 days" +%Y-%m-%dT10:00:00)
CONNECTOR="S001-C$((RANDOM % 4 + 1))"

echo "Sending $N parallel requests for $CONNECTOR at $SLOT ..."
seq 1 "$N" | xargs -P "$N" -I{} curl -s -o /dev/null -w "%{http_code}\n" \
  -X POST localhost:8080/api/bookings -H 'Content-Type: application/json' \
  -d "{\"userId\":\"user-{}\",\"connectorId\":\"$CONNECTOR\",\"slotStart\":\"$SLOT\"}" \
  | sort | uniq -c

echo "(201 = booked, 409 = slot already taken)"
