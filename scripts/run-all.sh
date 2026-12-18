#!/bin/bash
# Builds the project and starts all Spring Boot services in the background.
# Logs: logs/<service>.log   Stop everything with scripts/stop-all.sh
cd "$(dirname "$0")/.."
log_dir=${EV_LOG_DIR:-logs}
mkdir -p "$log_dir"

echo "Building..."
mvn -q -DskipTests package || exit 1

for svc in booking-service payment-service notification-service telemetry-service; do
  echo "Starting $svc"
  nohup java -jar "$svc/target/$svc-1.0.0.jar" > "$log_dir/$svc.log" 2>&1 &
  echo $! > "$log_dir/$svc.pid"
done

echo "Starting charger-simulator"
nohup java -jar charger-simulator/target/charger-simulator-1.0.0.jar > "$log_dir/charger-simulator.log" 2>&1 &
echo $! > "$log_dir/charger-simulator.pid"

echo
echo "Swagger UI:"
echo "  booking       http://localhost:8080/swagger-ui.html"
echo "  payment       http://localhost:8082/swagger-ui.html"
echo "  notification  http://localhost:8083/swagger-ui.html"
echo "  telemetry     http://localhost:8084/swagger-ui.html"
