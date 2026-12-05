# DropEngine

DropEngine is a distributed, concurrency-safe ticket reservation platform with a live operations dashboard. Built with **Java 21**, **Spring Boot**, **PostgreSQL**, **Flyway**, **Apache Kafka**, **React**, **TypeScript**, and **Tailwind CSS**, it demonstrates single-seat contention resolution across multiple API replicas, transactional outbox messaging, idempotent payment processing, and crash/pause recovery.

> **Scope (Release v1):** Release v1 implements **assigned-seat ticket reservations**. Quantity-based product drops are reserved as a future extension.

---

## Architecture

```text
                       ┌──────────────────────────────────────┐
                       │       Browser (React + Vite UI)      │
                       │  • Seat Map + Dual-Session Support   │
                       │  • Live Ops Dashboard & Demo Panel   │
                       └───────────────┬──────────────────────┘
                                       │ HTTP + SSE (/api/*)
                                       ▼
                       ┌──────────────────────────────────────┐
                       │     Nginx Load Balancer (:8080)      │
                       │      (Round-Robin, SSE Unbuffered)   │
                       └──────────┬───────────────┬───────────┘
                                  │               │
                    ┌─────────────▼───┐       ┌───▼─────────────┐
                    │  DropEngine API │       │  DropEngine API │
                    │    (api-1)      │       │    (api-2)      │
                    └────────┬────────┘       └────────┬────────┘
                             │   PG LISTEN / NOTIFY    │
                             └───────────┬─────────────┘
                                         ▼
                        ┌─────────────────────────────────┐
                        │     PostgreSQL 16 (Source of    │
                        │     Truth + Outbox + State)     │
                        └───┬─────────────────────────▲───┘
                            │ Outbox Relay            │ Worker Outbox Relay
                            │ (SKIP LOCKED)           │ (SKIP LOCKED)
                            ▼                         │
                        ┌─────────────────────────────────┐
                        │       Apache Kafka (KRaft)      │
                        │  • dropengine.payment.requests  │
                        │  • dropengine.payment.results   │
                        │  • *.dlq                        │
                        └───────────────┬─────────────────┘
                                        │ Manual Ack
                                        ▼
                        ┌─────────────────────────────────┐
                        │   DropEngine Payment Worker     │
                        │   (:8081, schema: worker)       │
                        │  • Dedup by checkout_attempt_id │
                        │  • Single-Tx Outcome + Outbox   │
                        │  • Pause/Resume & Event Replay  │
                        └─────────────────────────────────┘
```

---

## Prerequisites

- **Docker** & **Docker Compose** (v2+)
- For running tests/dev outside Docker:
  - **Java 21**
  - **Maven 3.9+**
  - **Node.js 20+** & **npm**

---

## Quick Start (Docker Compose)

Start the entire multi-replica stack (`postgres`, `kafka`, `api-1`, `api-2`, `worker`, `lb`, `frontend`):

```bash
docker compose up --build
```

> **Note:** Postgres is bound to host port `55432` by default (`DROPENGINE_POSTGRES_HOST_PORT=55432`) so it does not conflict with a local PostgreSQL installation on `5432`. Demo controls are enabled by default in Compose via `SPRING_PROFILES_ACTIVE=demo`.

### Local URLs

| Service | URL | Notes |
| --- | --- | --- |
| **Web UI (Buy Tickets & Live Ops)** | `http://localhost:3000` | React app + Nginx reverse proxy to LB |
| **API Load Balancer** | `http://localhost:8080` | Round-robin across `api-1` and `api-2` |
| **API Actuator Health / Metrics** | `http://localhost:8080/actuator/health` | Also `/actuator/metrics`, `/actuator/prometheus` |
| **Payment Worker Status / Health** | `http://localhost:8081/actuator/health` | Internal status at `/internal/status` |
| **PostgreSQL** | `localhost:55432` | DB `dropengine`, user/pass `dropengine` |
| **Kafka** | `localhost:9092` | KRaft single-node broker |

---

## Automated Tests

### Backend (JUnit 5 + Testcontainers PostgreSQL & Kafka)

```bash
mvn test
```

> **Docker 29+ Note:** Root `pom.xml` sets `api.version=1.44` / `DOCKER_API_VERSION=1.44` on Surefire so Testcontainers `1.20.x` connects cleanly to Docker Engine 29+.

Test suites included:
- [Phase1ReservationIntegrationTest.java](file:///Users/aman/Desktop/DropEngine/api/src/test/java/com/dropengine/api/Phase1ReservationIntegrationTest.java): Seeded events, 24-buyer concurrent seat contention, DB-time expiry reclaim with cleanup disabled, delayed cleanup safety on newer holds, session ownership, and sequential/concurrent/conflict idempotency.
- [Phase3CheckoutOutboxIntegrationTest.java](file:///Users/aman/Desktop/DropEngine/api/src/test/java/com/dropengine/api/Phase3CheckoutOutboxIntegrationTest.java): Transactional checkout + outbox, Kafka delivery, failed payment retry while hold active, duplicate `PaymentResult` replay deduplication, and late-payment reversal after expiry.
- [Phase4DemoAndOpsIntegrationTest.java](file:///Users/aman/Desktop/DropEngine/api/src/test/java/com/dropengine/api/Phase4DemoAndOpsIntegrationTest.java): Isolated demo seeding, real-HTTP 100-buyer load run, conflict verification on re-run, and live operations metrics with p95 latency.
- [WorkerPaymentProcessorIntegrationTest.java](file:///Users/aman/Desktop/DropEngine/worker/src/test/java/com/dropengine/worker/WorkerPaymentProcessorIntegrationTest.java): Single-transaction payment execution + worker outbox persistence, deduplication by `checkout_attempt_id`, stopping worker after DB commit before Kafka publish and recovering on restart, `eventId` replay, pause/resume, and bounded retries into `worker.failed_events`.

### Frontend (Vitest + Testing Library + TypeScript Build)

```bash
cd frontend
npm install
npm test
npm run build
```

---

## Core Design & Consistency Guarantees

### 1. Database Invariant & Single-Winner Hold Acquisition
- **Uniqueness constraints**: `bookings` enforces `UNIQUE (event_id, seat_id)` (`uq_bookings_event_seat`), `tickets` enforces `UNIQUE (event_id, seat_id)` (`uq_tickets_event_seat`), and `holds` enforces `CREATE UNIQUE INDEX uq_holds_one_active_per_seat ON holds (seat_id) WHERE status = 'ACTIVE'`.
- **Single conditional PostgreSQL update**: When buyers compete concurrently across `api-1` and `api-2`, `HoldService` executes a single atomic `UPDATE event_seats ... WHERE id = :seatId AND (status = 'AVAILABLE' OR (status = 'HELD' AND hold_expires_at <= clock_timestamp())) RETURNING ...`. PostgreSQL's row lock serializes contenders; exactly one succeeds (`201 Created`) and all others receive `409 Conflict`.
- **Database clock & safe cleanup**: Expiry checks use PostgreSQL `clock_timestamp()` everywhere—never JVM wall-clock time. An expired seat is immediately reclaimable even if the cleanup scheduler is disabled. When cleanup runs, it executes `WHERE id = :seatId AND status = 'HELD' AND active_hold_id = :observedHoldId AND hold_expires_at <= clock_timestamp()`, ensuring a delayed cleanup never releases another buyer's newer hold.

### 2. State Transitions & Race Resolution

- **Hold states:** `ACTIVE` → `CONFIRMED` | `EXPIRED` | `RELEASED` | `SUPERSEDED`
- **CheckoutAttempt states:** `PENDING` → `CONFIRMED` | `FAILED` | `EXPIRED`
- **Checkout timing & late payment reversal:**
  - Starting checkout keeps the original 2-minute `holds.expires_at` deadline.
  - Failed payment marks `checkout_attempts.status = 'FAILED'` while keeping the hold `ACTIVE` so the buyer can retry checkout before the deadline.
  - When `PaymentResult(SUCCEEDED)` arrives, `PaymentResultConsumer` acquires locks in strict global order (`event_seats` → `holds` → `checkout_attempts`) to prevent deadlocks, and checks whether the hold is still `ACTIVE`, un-expired (`expires_at > clock_timestamp()`), and still referenced by `event_seats.active_hold_id`.
  - If payment success arrives after hold expiry or seat reassignment, no booking or ticket is issued; instead, a row is persisted in `payment_reversals`, `checkout_attempts` is marked `EXPIRED` with `reversal_recorded = true`, and the seat is left untouched if reassigned (or released if still pointing to the expired hold).

### 3. Transactional Outbox & Cross-Instance SSE

- Checkout creation writes `checkout_attempts` and `outbox_events` (`PaymentRequested`) in the same PostgreSQL transaction.
- `OutboxRelay` claims batches using `FOR UPDATE SKIP LOCKED` across both `api-1` and `api-2`, reclaiming stale `PROCESSING` rows whose lock age exceeds `30s`, and marks `PUBLISHED` only after Kafka acknowledges delivery.
- Similarly, the Payment Worker persists `worker.payment_executions` and `worker.worker_outbox_events` (`PaymentResult`) in a single transaction before acknowledging the Kafka consumer offset.
- Live seat and checkout changes publish via PostgreSQL `LISTEN/NOTIFY` inside `afterCommit` hooks so SSE clients connected to either `api-1` or `api-2` receive live updates, and reconnects automatically trigger a snapshot refresh.

### 4. Idempotency & Deduplication

- **API Idempotency (`Idempotency-Key`)**: Required on hold and checkout creation, scoped to `(buyer_id, operation, idempotency_key)` in `idempotency_records`. Concurrent replays block on PostgreSQL's unique index insert until the winning transaction commits, returning the stored response; reusing a key with a different payload returns `409 Conflict`.
- **Worker Deduplication**: `worker.payment_executions` has a `UNIQUE` constraint on `checkout_attempt_id` (`ON CONFLICT DO NOTHING`) so redelivered `PaymentRequested` messages cannot trigger a second simulated charge.
- **API Consumer Deduplication**: `processed_events` enforces `PRIMARY KEY (event_id)`, ensuring replayed `PaymentResult` events with the same `eventId` produce zero duplicate bookings or tickets.

---

## Two-Minute Interview Demo Script

1. **Dual Sessions, Conflict & Live SSE (~30s)**
   - Open `http://localhost:3000`.
   - Click **Dual-Buyer Split View** (or **Open 2nd Tab Session**), select **DropEngine Arena Tour — Opening Night**.
   - In Session A, click seat `A1` → see a 2-minute server-synced countdown and Session B's map update live via SSE (`Held`).
   - In Session B, click the same `A1` → observe `Booking Conflict (HTTP 409)`.
   - Optionally select **Simulate Decline** in Session A → start checkout → see `FAILED` status → switch to **Approve Payment** and click **Retry Payment** to get `CONFIRMED` + `DRP-...` ticket reference.

2. **500-Buyer Single-Seat Race Across 2 Replicas (~30s)**
   - Switch to **Operations Dashboard**.
   - Click **Start Fresh Demo Run** (if needed) and then **Run 500-Buyer Race**.
   - Highlight the measured card: `500` attempted, `1` hold, `499` **Booking Conflicts**, `0` errors, `1` confirmed booking (`DRP-...`), DB invariant count `1`, and **Replica Distribution** showing requests split across both `api-1` and `api-2`.

3. **Worker Pause & Checkout Recovery (~40s)**
   - Click **Start Fresh Demo Run**, then click **Pause Worker** (status badge turns `PAUSED`).
   - Switch to **Buy Tickets**, select the fresh single-seat event, hold `A1`, and click **Start Checkout** → status stays `PENDING`, Operations Dashboard shows `1 pending payment`.
   - Return to **Operations Dashboard** and click **Resume Worker** → worker immediately processes the waiting Kafka message and checkout transitions to `CONFIRMED` with 1 ticket.

4. **Payment Replay Idempotency (~20s)**
   - On **Operations Dashboard**, click **Replay Last Payment Result**.
   - Point out **Bookings, Payments & Expirations** (`PAYMENT_DEDUPLICATED`) and **Confirmed Bookings** remaining `1` (exact same `eventId` replayed, 1 simulated charge, 1 booking, 1 ticket).
