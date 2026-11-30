# PulseFlow

**Asynchronous, Idempotent Payment Webhook Processing Infrastructure**

PulseFlow is a backend event-processing pipeline built with Node.js, Express, RabbitMQ, Redis, and PostgreSQL. It decouples webhook ingestion from downstream processing and guarantees that duplicate webhook deliveries, concurrent requests, and mid-flight worker crashes never cause duplicate business effects or silent event loss.

---

## Problem Statement

Payment providers and external webhook senders typically guarantee **at-least-once** delivery:
- The same webhook `eventId` may arrive multiple times sequentially or concurrently.
- A background worker may crash after reading a message from the broker but before committing business state.
- Transient downstream failures need delayed retries without blocking healthy events, while persistent failures must be isolated in a Dead-Letter Queue (DLQ) after bounded attempts.

PulseFlow handles these failure modes using PostgreSQL transactional idempotency (`UNIQUE(event_id)` + `SELECT ... FOR UPDATE`), RabbitMQ publisher confirms and manual acknowledgements, a 5-second TTL dead-letter retry loop, and Redis fast-path deduplication with graceful fallback.

---

## Architecture

```mermaid
flowchart LR
    Client["Webhook Sender"] -->|"POST /webhooks/payment"| API["Express API (src/app.js)"]
    API -->|"202 Accepted (on broker confirm)"| Client
    API -->|"Publish persistent JSON"| MainEx["Main Exchange (payment.events.exchange)"]
    MainEx --> MainQ["Main Queue (payment.events)"]
    MainQ -->|"noAck: false, prefetch"| Worker["Background Worker (src/worker.js)"]

    Worker -->|"1. Fast-path check"| Redis[("Redis Cache")]
    Worker -->|"2. Source of truth (TX + FOR UPDATE)"| PG[("PostgreSQL processed_events")]

    Worker -->|"Success / Duplicate: ACK after commit"| MainQ
    Worker -->|"Failure (attempt < 3): confirm then ACK"| RetryEx["Retry Exchange (payment.events.retry.exchange)"]
    RetryEx --> RetryQ["Retry Queue (5s TTL)"]
    RetryQ -->|"TTL expired -> DLX"| MainEx

    Worker -->|"Failure (attempt >= 3): confirm then ACK"| DLQEx["DLQ Exchange (payment.events.dlq.exchange)"]
    DLQEx --> DLQ["Dead-Letter Queue (payment.events.dlq)"]
```

### Key Components
- **[src/app.js](src/app.js) & [src/server.js](src/server.js):** Express application and HTTP entrypoint with graceful `SIGINT`/`SIGTERM` shutdown.
- **[src/routes/webhooks.js](src/routes/webhooks.js):** Payload validation, RabbitMQ ingestion (`202 Accepted` / `503`), and manual retry endpoint.
- **[src/services/eventService.js](src/services/eventService.js):** PostgreSQL transactional ingestion, row-level locking (`FOR UPDATE`), idempotency enforcement, and retry counting (`MAX_RETRIES = 3`).
- **[src/worker.js](src/worker.js):** Background consumer with `noAck: false`, Redis fast-path check, PostgreSQL durable processing, and retry/DLQ routing.
- **[src/lib/rabbitmq.js](src/lib/rabbitmq.js) & [src/lib/redis.js](src/lib/redis.js):** Durable broker topology with `ConfirmChannel` publisher confirms and fault-tolerant Redis helpers.

---

## Tech Stack

- **Runtime & HTTP:** Node.js (v24), Express 5
- **Database:** PostgreSQL (`pg`)
- **Message Broker:** RabbitMQ (`amqplib`)
- **Cache:** Redis (`ioredis`)
- **Testing:** Jest, Supertest
- **Infrastructure:** Docker Compose

---

## API Reference

### `GET /health`
Checks HTTP server availability.

```bash
curl -i http://localhost:3000/health
```
```json
{ "status": "ok" }
```

---

### `POST /webhooks/payment`
Validates a payment webhook payload, publishes a persistent message to RabbitMQ with broker confirmation, and returns immediately without running business processing in the HTTP request path.

**Request Body:**
- `eventId` (string, required)
- `type` (string, required)
- `amount` (finite number >= 0, required)
- `simulateFailure` (boolean, optional — simulates a downstream processing failure for testing retries and DLQ routing)

```bash
curl -i -X POST http://localhost:3000/webhooks/payment \
  -H "Content-Type: application/json" \
  -d '{"eventId":"evt_1001","type":"payment.succeeded","amount":149.99}'
```

**Responses:**
- `202 Accepted` — Queued for asynchronous processing:
  ```json
  { "message": "Event accepted for processing", "eventId": "evt_1001" }
  ```
- `400 Bad Request` — Invalid or missing fields:
  ```json
  { "error": "Valid eventId, type, and non-negative amount are required" }
  ```
- `503 Service Unavailable` — RabbitMQ unavailable / publish unconfirmed:
  ```json
  { "error": "Message broker unavailable" }
  ```

---

### `POST /webhooks/retry/:eventId`
Manually retries an event currently in `failed` status (up to `MAX_RETRIES = 3`).

```bash
curl -i -X POST http://localhost:3000/webhooks/retry/evt_1001 \
  -H "Content-Type: application/json" \
  -d '{"simulateFailure":false}'
```

**Responses:**
- `200 OK` — Retried and marked `processed`
- `404 Not Found` — Unknown `eventId`
- `409 Conflict` — Event is not in `failed` status
- `429 Too Many Requests` — Maximum retry attempts (`3`) reached
- `500 Internal Server Error` — Retry processing failed (increments `retry_count`)

---

## Quickstart

### 1. Configure Environment
```bash
cp .env.example .env
```
Update `.env` with your local PostgreSQL, RabbitMQ, and Redis settings (do not commit `.env`).

### 2. Start Infrastructure
Start PostgreSQL, RabbitMQ (AMQP `5672` + Management UI `http://localhost:15672`), and Redis (`6379`):
```bash
docker compose up -d
```
*(If you already run a local PostgreSQL instance on port `5400`, start only RabbitMQ and Redis with `docker compose up -d rabbitmq redis` and ensure `src/db/schema.sql` is applied to your database.)*

### 3. Install Dependencies
```bash
npm install
```

### 4. Run API & Background Worker
In terminal 1 (API server on port `3000`):
```bash
npm run dev
```
In terminal 2 (RabbitMQ worker):
```bash
npm run worker
```

### 5. Run Automated Tests
Tests run against an isolated `pulseflow_test` database (never `pulseflow_` dev data) and cleanly tear down PostgreSQL, Redis, and RabbitMQ connections:
```bash
npm test
```

---

## Design Tradeoffs & Failure Modes

### 1. Why PostgreSQL Is the Source of Truth (and Redis Is Strictly a Fast Path)
Redis (`processed_event:<eventId>`) is volatile: keys can expire, be evicted under memory pressure, or become unreachable during a network partition. Relying on Redis alone for idempotency would permit duplicate processing whenever the cache misses. PulseFlow treats PostgreSQL (`UNIQUE(event_id)` + `SELECT ... FOR UPDATE` inside a transaction) as the durable authority. If Redis fails or times out, the worker logs a warning and falls back to PostgreSQL with zero loss of correctness.

### 2. Why Manual `ACK` Happens Only After Durable Commit or Confirmed Routing
Auto-acknowledging (`noAck: true`) or ACKing immediately upon receipt causes silent event loss if the worker crashes mid-query. PulseFlow consumes with `noAck: false` and calls `channel.ack(msg)` **only after**:
- PostgreSQL `COMMIT` succeeds (for `processed` or `duplicate`), or
- `ConfirmChannel` confirms the message is persisted in `payment.events.retry` or `payment.events.dlq`.
If the database or broker fails before commit/routing, the worker `nack`s with `requeue: true` so the event is preserved for redelivery.

### 3. Delayed Retries via RabbitMQ TTL + Dead-Letter Exchange
Instead of blocking a worker with `setTimeout` or sleeping in memory (which drops retries on worker restart), failed events with `attempt < 3` are published to `payment.events.retry` with a 5-second `x-message-ttl`. When the TTL expires, RabbitMQ dead-letters the message back to `payment.events.exchange`, re-queuing it on `payment.events` without tying up consumer prefetch slots. After 3 failed attempts, the event is isolated in `payment.events.dlq`.

### 4. Simulated vs. Production-Ready Scope
- **Verified & real:** Express HTTP ingestion, PostgreSQL transactional idempotency (`UNIQUE(event_id)` + `FOR UPDATE`), RabbitMQ durable exchanges/queues/TTL-DLX routing with publisher confirms, Redis fast-path caching with outage fallback, and Jest + Supertest integration/concurrency/reliability tests.
- **Simulated:** Downstream payment settlement is simulated inside `processEvent()` (controlled via `simulateFailure` for failure/retry/DLQ verification). Moving to production would additionally require provider webhook signature verification (e.g., HMAC-SHA256), exponential backoff with jitter across retry tiers, structured logging/metrics, and an authenticated DLQ replay workflow.
