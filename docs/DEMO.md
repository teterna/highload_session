# Сценарий защиты

Для запуска нужны Docker с Compose, JDK 21 или новее, Maven и Python 3. Команды выполняются из корня проекта. Для повторной репетиции используйте локальный стенд с тестовыми данными.

```bash
docker compose up -d
docker compose wait kafka-init
PAYMENT_FAIL_RATE=0 BOOKING_PENDING_TIMEOUT_SECONDS=25 scripts/run-all.sh
```

Дождитесь запуска приложений. Откройте Swagger на [порту 8080](http://localhost:8080/swagger-ui.html) и проверьте [статусы коннекторов](http://localhost:8084/api/analytics/current-status).

## Бронь, оплата и PostgreSQL

```bash
python3 scripts/test_system.py
```

Скрипт проверяет 20 одновременных запросов на один слот. Один получает `201`, остальные `409`. Затем он проверяет подтверждение и уведомление, освобождение слота при отказе оплаты, отмену с возвратом и отличие статуса на primary от отстающей реплики.

Чтобы показать всё вручную, создайте бронь в Swagger с `connectorId=S001-C1`, будущей датой и временем с минутами `00` или `30`. Скопируйте `id` и `userId` из ответа.

```bash
curl -fsS localhost:8080/api/bookings/ВАШ_ID
curl -fsS localhost:8082/api/payments/ВАШ_ID
curl -fsS 'localhost:8083/api/notifications?userId=ВАШ_ПОЛЬЗОВАТЕЛЬ'
curl -fsS localhost:8080/api/admin/replication
```

Для повторной брони выбирайте новый слот. Пользователь с префиксом `fail-` всегда получает отказ оплаты.

## Тайм-аут и компенсация

```bash
python3 scripts/test_system.py --payment-outage
```

Этот вариант повторяет проверки и временно приостанавливает локальный процесс оплаты по PID из `logs/payment-service.pid`. После истечения тайм-аута проверяет `CANCELLED`, возобновляет процесс и ждёт `REFUNDED`. С параметром запуска выше тайм-аут занимает около 25–30 секунд.

## Кворум и репликация Kafka

```bash
docker compose exec kafka-1 /opt/kafka/bin/kafka-metadata-quorum.sh \
  --bootstrap-server kafka-1:19092 describe --status
docker compose exec kafka-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka-1:19092 --describe --topic booking-events
```

Запомните `LeaderId`, остановите соответствующий брокер через `docker compose stop kafka-N` и повторите команды через оставшийся брокер. Например, если остановлен `kafka-1`, используйте `kafka-2` в обеих позициях. Покажите нового лидера кворума, состав ISR и подтвердите новую бронь. Верните остановленный узел через `docker compose start kafka-N`.

Для проверки outbox остановите два брокера, создайте бронь и посмотрите неотправленные события. Затем сразу запустите оба брокера и дождитесь, пока очередь уйдёт. Если тайм-аут оплаты уже истёк, смотрите отмену и возврат.

```bash
docker compose exec pg-primary psql -U ev -d booking_db \
  -c 'SELECT id, topic, msg_key FROM outbox WHERE sent_at IS NULL ORDER BY id;'
```

## Avro, аналитика и партиции

```bash
curl -fsS localhost:8081/subjects/telemetry-value/versions/latest
curl -fsS localhost:8084/api/analytics/partitions
curl -fsS 'localhost:8084/api/analytics/top-connectors?minutes=5'
curl -fsS "localhost:8084/api/analytics/explain?date=$(date -u +%F)&connectorId=S001-C1"
```

В `EXPLAIN` найдите таблицу дня. Индексный или последовательный scan выбирает PostgreSQL. Для просмотра месячных партиций используйте `docker compose exec pg-primary psql -U ev -d booking_db -c '\d+ bookings'`.

## Очереди ошибок

Пример для JSON-события. Уведомления делают до трёх повторов после первой попытки.

```bash
printf 'invalid json\n' | docker compose exec -T kafka-1 /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server kafka-1:19092 --topic station-alerts
docker compose exec kafka-1 /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka-1:19092 --topic station-alerts.DLQ --from-beginning --max-messages 1
```

Для Avro используйте те же команды с топиками `telemetry` и `telemetry.DLQ`. В DLQ появится JSON с партицией, offset и исходными байтами. Обычные измерения продолжат обрабатываться.

## Тесты и нагрузка

```bash
mvn verify
EV_TEST_DB_URL=jdbc:postgresql://localhost:55432/telemetry_db mvn verify
```

Первый запуск проверяет маршрутизацию чтения брони. Второй также запускает PostgreSQL-тесты повторной доставки, отката транзакции, DLQ и outbox. Каждый тест создаёт собственную временную схему. Для другого пользователя БД задайте `EV_TEST_DB_USER` и `EV_TEST_DB_PASSWORD`.

Для нагрузки перезапустите приложения с генерацией 2 000 измерений/с.

```bash
scripts/stop-all.sh
PAYMENT_FAIL_RATE=0 SIMULATOR_STATIONS=500 scripts/run-all.sh
# Дождитесь появления записей в /api/analytics/current-status.
python3 scripts/load_test.py --seconds 60 --rate 40 --workers 8
```

Скрипт создаёт реальные бронирования на разных слотах, считает HTTP-коды, RPS, p95/p99 запроса POST, записанные измерения, Kafka lag и количество неотправленных событий. Для защиты запишите параметры окружения и вывод прогона. Симулятор генерирует 500 виртуальных станций, а каталог содержит 5 станций для бронирования.

Для остановки используйте `scripts/stop-all.sh` и `docker compose down`. Именованные тома PostgreSQL и Kafka сохранятся. Флаг `-v` удалит данные стенда.
