#!/bin/bash
# Creates all topics. replication-factor 3 = every partition lives on all 3 brokers.
set -e
BOOTSTRAP=kafka-1:19092,kafka-2:19092,kafka-3:19092
KT=/opt/kafka/bin/kafka-topics.sh

until $KT --bootstrap-server $BOOTSTRAP --list > /dev/null 2>&1; do
  echo "waiting for kafka..."
  sleep 2
done

create() {  # name, partitions
  for attempt in {1..15}; do
    if $KT --bootstrap-server $BOOTSTRAP --create --if-not-exists \
        --topic "$1" --partitions "$2" --replication-factor 3 \
        --config min.insync.replicas=2; then
      return
    fi
    sleep 2
  done
  return 1
}

create booking-events 6        # BOOKING_REQUESTED, BOOKING_CONFIRMED, BOOKING_CANCELLED, REFUND_REQUESTED
create payment-events 6        # PAYMENT_SUCCEEDED, PAYMENT_FAILED
create station-alerts 3        # connector faults
create telemetry 6             # Avro readings from the chargers (key = stationId)
create booking-events.DLQ 1    # dead letter queues (messages that failed 3 times)
create payment-events.DLQ 1
create station-alerts.DLQ 1
create telemetry.DLQ 1

echo "Topics:"
$KT --bootstrap-server $BOOTSTRAP --list
