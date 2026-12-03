# Payment system (ТЗ 1.1) — event-driven на Java + Spring Boot + PostgreSQL + Kafka

Мерчант просит карту под сумму → мы выдаём карту вебхуком → банк сообщает о поступлении →
находим платёж по паре «карта + сумма» → вебхук мерчанту «оплачено».

## Запуск

Нужен только Docker (Java и Maven не нужны: сборка идёт внутри образа).

```powershell
docker compose up -d --build
```

Образы тянутся из `mirror.gcr.io` (зеркало Docker Hub): с этой машины CDN Docker Hub не отдаёт слои.
Чтобы брать напрямую с Docker Hub: `$env:REGISTRY=''; docker compose up -d --build`.

Первая сборка — несколько минут (скачивается Maven-кеш). Готовность:

```powershell
docker compose ps
```

| Что | Адрес |
|---|---|
| Gateway API | http://localhost:8080 |
| Merchant mock | http://localhost:8090 |
| Grafana (дашборд «Payments — event pipeline») | http://localhost:3000 |
| Prometheus | http://localhost:9090 |
| Kafka UI | http://localhost:8085 |

## Проверка

```powershell
./scripts/demo.ps1                          # 3 платежа от запроса до «оплачено»
./scripts/demo.ps1 -Scenario load -Count 200
./scripts/demo.ps1 -Scenario outage         # мерчант лежит: retry, circuit breaker, восстановление
./scripts/demo.ps1 -Scenario unmatched      # деньги без пары → таблица для сверки
```

Масштабирование обработчиков:

```powershell
docker compose up -d --scale processing-service=6 --scale notification-service=6
```

Проследить один платёж по логам: в Grafana на дашборде впишите `correlationId` из ответа gateway
(или из вывода `demo.ps1`) — панель «Trace one payment» покажет все шаги во всех сервисах.

## Тесты

| Что | Команда | Что нужно |
|---|---|---|
| Юнит-тесты (66) | `.\mvnw.cmd test` | JDK 21+ |
| Юнит + интеграционные на Testcontainers (19) | `.\mvnw.cmd verify` | JDK 21+ и запущенный Docker |
| Сквозной на всём docker-compose | `.\scripts\e2e.ps1` (`-KeepRunning` — не гасить стек) | Docker |

Java и Maven в PATH не нужны: Maven Wrapper скачает Maven сам, достаточно указать JDK:

```powershell
$env:JAVA_HOME = "C:\Users\bulan\.jdks\openjdk-24"
```

Юнит-тесты гоняются и при сборке Docker-образа. Интеграционные — только локально: Testcontainers нужен Docker-демон.

## API

### Мерчант → запрос карты (стрелка 1)

```
POST /api/v1/payments
X-Merchant-Id: merchant-1
X-Api-Key: demo-key-1
X-Correlation-Id: <необязательно>

{ "orderId": "order-42", "amount": 1500.00, "currency": "RUB" }
```

Ответ `202 {"eventId", "correlationId", "status": "ACCEPTED"}`; повтор того же `orderId` — `200 ... "DUPLICATE"`.

### Банк → поступление (стрелка 3)

```
POST /api/v1/bank/notifications
X-Bank-Token: demo-bank-token

{ "bankTransactionId": "tx-1", "cardNumber": "2200000000000012", "amount": 1500.00,
  "currency": "RUB", "occurredAt": "2026-12-03T12:00:00Z" }
```

### Вебхуки мерчанту (стрелки 2 и 4)

`POST <callback_url>` с заголовками `X-Event-Id`, `X-Event-Type`, `X-Correlation-Id`:

```json
{ "eventId": "...", "type": "CARD_ISSUED", "paymentId": "...", "merchantId": "merchant-1",
  "orderId": "order-42", "status": "PENDING", "amount": 1500.00, "currency": "RUB",
  "cardNumber": "2200000000000012", "reason": null, "occurredAt": "..." }
```

Типы: `CARD_ISSUED`, `CARD_UNAVAILABLE`, `PAYMENT_SUCCEEDED`, `PAYMENT_EXPIRED`.
Мерчант должен ответить 2xx; иначе доставка повторяется (до 10 попыток, backoff до 5 минут).

## Демо-данные

- Мерчанты: `merchant-1` / `demo-key-1`, `merchant-2` / `demo-key-2` (`gateway-service/.../V1__gateway.sql`).
- Пул из 30 тестовых карт (`processing-service/.../V4__demo_cards.sql`).
- TTL платежа — 15 минут, меняется переменной `PAYMENT_TTL` (например `PT1M`).

## Модули

| Модуль | Что внутри |
|---|---|
| `common` | контракты событий, outbox (writer + relay с circuit breaker), обработка ошибок Kafka (retry → DLT), correlationId в логах |
| `gateway-service` | REST для мерчанта и банка, `inbound_events`, outbox |
| `processing-service` | пул карт, выдача, матчинг, истечение, inbox-идемпотентность |
| `notification-service` | очередь доставок, dispatcher, Retry + CircuitBreaker на мерчанта |
| `merchant-mock` | тестовый мерчант с управляемыми отказами |
| `infra/` | Prometheus, Grafana (datasources + дашборд), Promtail, init Postgres |
