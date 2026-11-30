# PulseFlow Project Rules

## Goal & Philosophy
- PulseFlow is a portfolio-grade, asynchronous, idempotent payment webhook processing backend.
- Optimize for **clarity, correctness, and interview defensibility**—never over-engineer or add unrequested libraries.
- Preserve existing working functionality. Do not rewrite working files from scratch unless strictly necessary.

## Environment & Safety
- OS: Windows 11 | Node.js v24 | Express (port 3000) | PostgreSQL (port 5400, dev DB: `pulseflow_`).
- NEVER read, log, hardcode, or commit `.env` credentials.
- NEVER run automated tests against the `pulseflow_` development database. Always isolate tests using a dedicated test database (`pulseflow_test`) or clean transaction/table reset.

## Target Stack & Architecture Invariants
- Stack: Node.js, Express, PostgreSQL (`pg`), RabbitMQ (`amqplib`), Redis, Docker Compose, Jest, Supertest.
- **Correctness Rule:** PostgreSQL (`UNIQUE(event_id)` + transactions) is the durable source of truth for idempotency. Redis is strictly a fast-path optimization and must degrade gracefully if unavailable or expired.
- **Reliability Rule:** Never ACK a RabbitMQ message until processing is durably committed or safely routed to the retry queue / DLQ.
- **Honesty Rule:** Clearly label simulated payment processing as simulated; never claim production readiness without verified tests.

## Execution Workflow
- Work **one phase at a time**. Do not jump ahead (e.g., do not add RabbitMQ before Phase 1 tests pass).
- Before editing files, always inspect the current codebase and present a concise plan.
- After every change, run the actual test command (`npm test`) and show real output. Never assume code works without running it.
- In every Walkthrough, include a 3–4 bullet **"Interview Defense Summary"** explaining *why* the chosen design works and what edge case it prevents.
