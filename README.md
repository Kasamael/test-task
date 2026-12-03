# Payment system (ТЗ 1.1) — event-driven на Java + Spring Boot + PostgreSQL + Kafka

Мерчант просит карту под сумму → мы выдаём карту вебхуком → банк сообщает о поступлении →
находим платёж по паре «карта + сумма» → вебхук мерчанту «оплачено».

1. Мерчант присылает запрос: «выдай карту под сумму X».
2. Мы выделяем карту из пула и шлём мерчанту вебхук с номером карты.
3. Банк присылает вебхук: «на карту N пришла сумма X».
4. Ищем ожидающий платёж по паре (карта, сумма) и шлём мерчанту вебхук «оплачено».

## Стек

Java 21, Spring Boot 3.5, PostgreSQL 16, Kafka 3.9 (KRaft, без Zookeeper), Resilience4j,
Micrometer + Prometheus + Grafana, Loki + Promtail, Docker Compose.

## Архитектура

```
Merchant ──HTTP──▶ gateway-service ──▶ Postgres(gateway): inbound_events + outbox_events
Bank     ──HTTP──▶        │
                          └─ outbox relay ──▶ Kafka: payment.requests.v1 / bank.notifications.v1
                                                         │
                     processing-service ×N ◀─────────────┘
                       Postgres(processing): cards, payments, processed_events, outbox_events
                          └─ outbox relay ──▶ Kafka: merchant.notifications.v1
                                                         │
                     notification-service ×N ◀───────────┘
                       Postgres(notification): webhook_deliveries
                          └─ dispatcher (Retry + CircuitBreaker на мерчанта) ──HTTP──▶ Merchant
```

Правило «событие → база → Kafka → обработчик» соблюдается на каждом шаге:

| Шаг | Куда ложится в базу | Как уходит дальше |
|---|---|---|
| Вебхук мерчанта / банка | `gateway.inbound_events` + `outbox_events` в одной транзакции | outbox relay → Kafka |
| Обработка запроса / поступления | `processing.payments` + `outbox_events` в одной транзакции | outbox relay → Kafka |
| Уведомление мерчанту | `notification.webhook_deliveries` | dispatcher → HTTP мерчанту |

У каждого сервиса своя база в одном экземпляре Postgres: сервисы не читают чужие таблицы.

### Ключевые решения

- **Transactional outbox** вместо прямой отправки в Kafka: событие не теряется, если Kafka лежит.
  Relay забирает строки через `FOR UPDATE SKIP LOCKED`, поэтому его можно запускать в нескольких репликах.
- **Идемпотентность** на каждом входе: gateway — уникальность `(source, external_id)`;
  processing — таблица `processed_events` (inbox) в той же транзакции, что и бизнес-изменение;
  notification — `webhook_deliveries.id = eventId`. Доставка из Kafka — at-least-once, дубли гасятся.
- **Выдача карты**: одна карта может обслуживать несколько платежей, но только с разными суммами —
  иначе совпадение «карта + сумма» неоднозначно. Гарантия — частичный уникальный индекс
  `(card_id, amount) WHERE status = 'PENDING'`; выбор карты — `FOR UPDATE SKIP LOCKED`.
- **Суммы** всегда приводятся к двум знакам после запятой: 1000 и 1000.00 — одна сумма,
  а 10.001 отклоняется, а не округляется.
- **Статусы**: менять можно только `PENDING` (→ `PAID` или `EXPIRED`); оплаченный платёж
  нельзя оплатить второй раз, истёкший — оплатить вообще.
- **Истечение**: платёж в `PENDING` дольше TTL → `EXPIRED`, мерчанту уходит вебхук, слот карты освобождается.
  Поступление без пары сохраняется в `unmatched_bank_payments` для ручной сверки.
- **Порядок вебхуков**: у каждого уведомления по платежу есть `sequence`; dispatcher не шлёт
  следующее, пока предыдущее не доставлено. Мерчант не увидит «оплачено» раньше «вот карта».
- **Медленный мерчант не держит Kafka**: консьюмер notification-service только кладёт задачу в
  `webhook_deliveries`, HTTP-вызов делает отдельный dispatcher. Повторы переживают рестарт.

### Retry + CircuitBreaker

| Где | Retry | CircuitBreaker |
|---|---|---|
| Outbox relay → Kafka (gateway, processing) | следующий цикл relay | `kafka-publisher`: при падении Kafka перестаём долбить брокер |
| Kafka consumer (processing, notification) | `DefaultErrorHandler`, экспоненциальный backoff, 5 повторов → `<topic>.DLT`; нечитаемое сообщение — в DLT сразу | — |
| Вебхук мерчанту (notification) | Resilience4j Retry (3 быстрые попытки) + отложенные повторы в БД с backoff 2 с → 5 мин, до 10 попыток | отдельный breaker `webhook-<merchantId>` на каждого мерчанта: один упавший мерчант не тормозит остальных |

Ответы мерчанта: 2xx — доставлено; 5xx, 408, 429 и таймаут — повтор; остальные 4xx — сразу `FAILED`
(повтор не поможет, и breaker такие ответы не считает).

### Горизонтальное масштабирование

- `processing-service` и `notification-service` — stateless, по умолчанию `deploy.replicas: 3`.
- Топики по 6 партиций; одна consumer group на сервис → партиции делятся между репликами.
- Все фоновые задачи (relay, expiry, dispatcher) берут работу через `SKIP LOCKED` — реплики не дерутся;
  доставка, захваченная упавшей репликой, возвращается в работу по истечении lease.
- Prometheus находит реплики через DNS (`dns_sd_configs`), новые подхватываются сами.
- Соединения с БД: пул на реплику — gateway 10, processing 5, notification 5 (`DB_POOL_SIZE`);
  Postgres запущен с `max_connections=300`. Больше ~25 реплик на сервис — ставить PgBouncer.

### Мониторинг и логи

- Логи — JSON (structured logging Spring Boot), в каждой строке `correlationId` и `eventId`.
  `correlationId` идёт из HTTP-заголовка через БД и заголовки Kafka до вебхука мерчанту.
  Сбор — Promtail → Loki, просмотр — Grafana. Номера карт в логах маскируются.
- Метрики — Micrometer → Prometheus: входящие события, backlog outbox, лаг консьюмеров (kafka-exporter),
  неудачные попытки и DLT, исходы платежей, время до оплаты, доставки вебхуков,
  состояние circuit breaker'ов, HTTP-латентность.
- Дашборд Grafana «Payments — event pipeline» поднимается из provisioning.

## Запуск

Нужен только Docker (Java и Maven не нужны: сборка идёт внутри образа).

```powershell
docker compose up -d --build
```

Образы по умолчанию тянутся из `mirror.gcr.io` (зеркало Docker Hub). Чтобы брать напрямую с Docker Hub:
`$env:REGISTRY=''; docker compose up -d --build`.

Первая сборка — несколько минут (скачивается Maven-кеш). Готовность:

```powershell
docker compose ps
```

| Сервис | Назначение | Адрес на хосте |
|---|---|---|
| gateway-service | приём вебхуков мерчанта и банка | http://localhost:8080 |
| processing-service ×3 | выдача карты, матчинг, истечение | — |
| notification-service ×3 | доставка вебхуков мерчантам | — |
| merchant-mock | тестовый мерчант: принимает вебхуки, умеет «падать» | http://localhost:8090 |
| Grafana | дашборд «Payments — event pipeline», логи | http://localhost:3000 |
| Prometheus | метрики | http://localhost:9090 |
| Kafka UI | топики, consumer groups, DLT | http://localhost:8085 |
| postgres, kafka | инфраструктура | 5432, 29092 |

## Проверка вручную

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
$env:JAVA_HOME = "<путь к JDK 21 или новее>"
```

Юнит-тесты гоняются и при сборке Docker-образа. Интеграционные — только локально: Testcontainers нужен Docker-демон.
Образы для Testcontainers тоже берутся из `mirror.gcr.io`
(`common/src/test/resources/testcontainers.properties`, переопределяется `TESTCONTAINERS_HUB_IMAGE_NAME_PREFIX`).

**Инструменты:** JUnit 5, AssertJ, Mockito, Testcontainers (Postgres, Kafka, `@ServiceConnection`),
WireMock вместо мерчанта, Awaitility. `*Test` — юнит-тесты (Surefire), `*IT` — интеграционные (Failsafe).

| Уровень | gateway | processing | notification |
|---|---|---|---|
| Юнит | валидация запросов мерчанта и банка; дубль по внешнему id не создаёт событие; Kafka недоступна → строка outbox не помечена отправленной; CB открыт → relay не шлёт | выбор карты и отказ при нехватке; нормализация суммы (1000 == 1000.00); переходы статусов (PENDING→PAID; повторная оплата и оплата истёкшей невозможны) | экспоненциальная задержка; 5xx и таймауты повторяются, 4xx — нет; после исчерпания попыток FAILED; у каждого мерчанта свой CB |
| Интеграция (Testcontainers) | POST → `inbound_events` + outbox → сообщение в топике с ключом и `x-correlation-id`; дубль → одна строка; Kafka на паузе → событие ждёт в outbox и уходит после восстановления; метрики и correlationId в логе | заявка → PENDING + CARD_ISSUED; совпадение → PAID + PAYMENT_SUCCEEDED; без совпадения → unmatched; одно сообщение дважды → один эффект; параллельные заявки на одну сумму → разные карты; битое сообщение → DLT (сразу и после повторов); две «реплики» в одной группе делят партиции; метрики | 200 → DELIVERED; 503, 503, 200 → доставлено с 3-й попытки; постоянный 500 → CB открыт, запросы прекратились; мерчант A лежит → B получает; дубль из Kafka → один вызов |
| E2E | весь docker-compose: запрос карты → мерчант получает карту → банк → мерчант получает «оплачено»; 50 платежей разом | | |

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
| `common` | контракты событий, outbox (writer + relay с circuit breaker), обработка ошибок Kafka (retry → DLT), correlationId в логах; в test-jar — общие Testcontainers и тестовый клиент Kafka |
| `gateway-service` | REST для мерчанта и банка, `inbound_events`, outbox |
| `processing-service` | пул карт, выдача, матчинг, истечение, inbox-идемпотентность |
| `notification-service` | очередь доставок, dispatcher, Retry + CircuitBreaker на мерчанта |
| `merchant-mock` | тестовый мерчант с управляемыми отказами |
| `infra/` | Prometheus, Grafana (datasources + дашборд), Promtail, init Postgres |
| `scripts/` | `demo.ps1` — ручные сценарии, `e2e.ps1` — сквозной тест |

## Известные ограничения

- Тело вебхука хранится как `jsonb`, поэтому мерчант получает тот же JSON, но с другим порядком
  ключей и пробелами. Для подписи вебхуков (HMAC) тело нужно будет хранить побайтно.
- В интеграционных тестах Kafka 3.8.1: образ 3.9.0 под Testcontainers не стартует
  (брокер отвергает `advertised.listeners` = 0.0.0.0). В docker-compose — 3.9.0.
- Возврат доставки в работу после падения реплики (по lease) автотестом не покрыт.
- Дальше по плану: подпись вебхуков HMAC, распределённый трейсинг (OpenTelemetry → Tempo),
  API статуса платежа, управление пулом карт.
