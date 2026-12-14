# Flash Sale / Ticket Booking System

Version history is in [changelog.md](changelog.md).

## 1. Executive Summary

The **Flash Sale System** is a backend that sells a fixed number of units to far more buyers than it has units, in a burst that starts at a published time. Its purpose is to demonstrate distributed-systems patterns, not to serve production traffic.

It handles the classic hard problems: two users buying the last unit in the same millisecond, one user buying from many tabs, a payment failing mid-order, a crash between two writes, and 10,000 requests in the first second. No unit is ever sold twice, and every buyer gets a definite answer within milliseconds: reserved, sold out, already bought, not started yet, or retry. Each technology in the stack solves one of these problems; nothing is included because it is popular.

## 2. Goals & Non-Goals

### Goals

| Goal | Measurable Target |
|---|---|
| No overselling: inventory never goes below zero | 0 oversold units in the 100-task race on a 1-unit product and in the load test (1,000 users, 100 units, 500 req/s) |
| A fast, definite answer for every buyer | Sold out, already bought and not started are answered without the DB, p99 < 10 ms; a normal sale produces no 5xx |
| Losing buyers never load the DB | 0 DB queries per rejected buyer; about 1 DB transaction per unit sold |
| Payment failures roll back cleanly | The unit is on sale again < 5 s after the failure is decided, and the buyer may buy again |
| No duplicate orders per user action | One order per user and `Idempotency-Key`; every retry returns that order |
| Low DB read load on the catalog | Cache hit rate > 90% for product reads |
| Demonstrable architecture | Every decision in §9 can be shown through the API or a test |

### Non-Goals

- [out] Real payment gateway integration (Stripe, etc.): simulated only
- [out] A checkout page where the buyer pays by hand: payment runs automatically after the reservation (§13)
- [out] Frontend / UI: API + Docker only. §7 defines how a client must behave
- [out] Multi-region / geo-distributed deployment
- [out] Full authentication (JWT flow) beyond stub middleware
- [out] Production-grade observability stack (Prometheus, Grafana)

## 3. System Architecture

All components run as Docker containers from one `docker-compose.yml`. The runtime topology is:

```
                     ┌─────────────┐
  HTTP client ──────▶│   FastAPI   │◀── GET /health
                     │ (port 8000) │
                     └──────┬──────┘
           order + outbox   │   reserve (Lua) · cache
                 ┌──────────┴──────────┐
                 ▼                     ▼
        ┌──────────────────┐   ┌────────────────┐
        │ Postgres (5432)  │   │  Redis (6379)  │
        │ orders · outbox  │   │ no persistence │
        └──┬────────────▲──┘   └───────▲────────┘
           │            │              │
           │            │  ┌───────────┴──────────┐
           │            └──│      Scheduler       │
           │               │ sync · expiry · jobs │
           │               └──────────────────────┘
           │ poll unpublished rows
           ▼
        ┌──────────────────┐  publish  ┌──────────────┐
        │   Outbox Relay   │──────────▶│ Kafka (9092) │
        └──────────────────┘           └──────┬───────┘
                                              │ order.created
                                              ▼
                                     ┌─────────────────┐
                                     │ Payment Worker  │──▶ Postgres (status + outbox), Redis (give back)
                                     └─────────────────┘
```

### Component Responsibilities

| Component | Responsibility | Why not X instead? |
|---|---|---|
| **FastAPI** | Async HTTP layer: validation, sale-window check, Redis reservation, the order transaction | Async I/O holds thousands of waiting requests without a thread each |
| **PostgreSQL** | Source of truth: users, products, inventory, orders, payments (the money ledger), event log, transactional outbox | ACID; the conditional UPDATE, CHECK and unique indexes are the final guard, and the outbox shares the order's transaction. Redis alone can't be the source of truth |
| **Redis** | Stock counter, buyer hash and reservation times with atomic reservation (Lua), sale gate, catalog cache, order status copies, distributed locks. Runs without persistence and never evicts a key (`noeviction`) | Runs each Lua script to completion with no other command in between, so check-and-reserve is atomic without a lock, at ~100k ops/s. Memcached has no server-side scripts |
| **Kafka** (KRaft, single node) | Event pipeline: order → payment → fulfillment | Keeps events in a log for the retention period: a restarted consumer resumes from its offset, several consumer groups read the same events, and events can be replayed after a bug fix. RabbitMQ with durable queues also survives a restart, but a consumed message is gone. A direct HTTP call would block the buyer's request |
| **Outbox Relay** | Publishes unpublished outbox rows to Kafka | Closes the gap between the DB commit and the Kafka publish; the API never calls Kafka |
| **Payment Worker** | Consumes `order.created`, charges through the simulator, records paid or failed, gives failed units back | Keeps the slow, failure-prone payment call out of the buyer's request |
| **Scheduler** | Stock sync (warm-up, reconciliation), lost-reservation sweep, give-back sweep, refresh of `users:known` and `catalog:active_ids`, pending-order expiry, refund sweep, outbox cleanup, alerts, heartbeats | Background jobs need one home; locks and row guards make a second instance harmless |
| **Alembic** | Versioned DB migrations | Schema history with rollback; no manual ALTER TABLE drift |

A one-shot `kafka-init` container creates the topics before the services start (`orders`: 6 partitions, `orders.dlq`: 1). Broker auto-creation is off.

## 4. Functional Requirements

### Product Catalog & Sale Window

- [must] Each product has a `sale_starts_at`. Product reads return `status` (`upcoming` before it, then `on_sale` or `sold_out`) and `server_time`, so clients count down on the server's clock, not the device's
- [must] List active products and get one by id. Metadata (name, price, description, sale start) comes from the Redis cache; `available` comes from the live counters `stock:product:{id}`, read in one `MGET`, and is never cached
- [must] A missing counter gives `available: null`. Product reads never fall back to the DB for stock
- [must] Serve cache entries stale-while-revalidate: fresh for 60 s ± 10 s jitter, kept 10 min. A stale entry is returned at once while one request refreshes it in the background
- [must] On a missing entry, only one request rebuilds it (lock `lock:cache:product:{id}`, `SET NX PX 3000`); others wait 50 ms and read the cache again, up to 3 times, then read the DB themselves. Within one process, concurrent requests for the same missing entry share one such load, so a slow DB gets at most one query per product from each API process. A request waits at most 1 s for it, then answers `503 SERVICE_UNAVAILABLE` with `Retry-After`; the load goes on and fills the cache. One DB read for the cache is dropped after 10 s
- [must] A process reads the DB for cache entries (missing or stale) on at most 2 connections at a time, so cache reads cannot use up the pool the order transactions need
- [must] Keep the ids of the active products in a Redis SET `catalog:active_ids` (`SISMEMBER` on the order path, `SMEMBERS` for the list). It is not a stale-while-revalidate entry: the scheduler rebuilds it from the DB every 30 s (temporary key, then `RENAME`; it always holds the sentinel member `-`, because Redis deletes an empty set and an empty catalog must not look like a missing key), and an admin write updates it after its commit (`SADD` / `SREM`), so a new product appears and a stopped one disappears at once. Admin writes store the new cache entry over the old one; the scheduler keeps the entries warm

### Admin

- [should] Admin endpoints require `X-Admin-Key` equal to `ADMIN_API_KEY` (a stub, like `X-User-Id`). Compare in constant time (`hmac.compare_digest`), so response time does not leak how much of a guess was right
- [should] `POST /products` creates a product with its inventory and sale start. `PATCH /products/{id}` changes name, description, price, `sale_starts_at` or `is_active`; `false` stops the sale at once. Both write the new cache entry after the commit (and `POST` writes the first one), so an admin write causes no miss. A `PATCH` that changes `is_active`, `sale_starts_at` or `price` also runs under `lock:stock-sync` and, after its DB commit, writes the sale gate `sale:product:{id}` (the sale start in epoch ms, or `-1` when stopped) and the gate price `price:product:{id}` (the price as text with two decimals), so Lua refuses, delays or re-prices buyers from the next request on, however stale the cache is (§9). The `PATCH` waits for the lock up to 5 s (a sync batch holds it for at least 3 s); past that it changes nothing and answers `503 SERVICE_UNAVAILABLE` with `Retry-After`. If the gate write fails after the DB commit, it also answers `503`: the change is committed and the same `PATCH` is safe to repeat, and until then the DB re-check in the order transaction is the backstop
- [should] `POST /products/{id}/restock` adds units: under `lock:stock-sync`, `quantity + n` in the DB, then `INCRBY n` on the counter if it exists. Never an absolute `SET`, which would erase reservations in flight. A restock is not repeatable: if the DB commit succeeded and `INCRBY` failed, the answer is `503` but the admin must not resend it; the counter is low, which only undersells, and reconciliation repairs it

### Order Placement

- [must] One unit of one product per order, from a known user; there is no quantity field. A user holds at most one pending or paid order per product. Failed and refunded orders don't count, so a declined buyer may buy again
- [must] Require an `Idempotency-Key` header (1–128 characters, one per purchase intent) and `expected_price` in the body (the price the buyer saw; the API compares it as a decimal and normalises it to two places before Lua)
- [must] Refuse unknown users and products from Redis before the reservation: the normalised `X-User-Id` must be in the set `users:known` (else `401 UNKNOWN_USER`), and the product id in the set `catalog:active_ids` (else `404 PRODUCT_NOT_FOUND`). Neither check reads the DB or touches stock, so made-up ids cost nothing and hold no unit. If `users:known` or `catalog:active_ids` does not exist (Redis restarted), answer `503 STOCK_NOT_READY` and start the reload (below); never fall back to a DB lookup per request. `SISMEMBER` on a missing key answers 0, the same as "not a member", so the API reads `EXISTS` and `SISMEMBER` of both sets in one pipeline and treats a missing set as 503, never as 401 or 404
- [must] Check the sale window from the cached product before touching stock: unknown or inactive → `404`; before `sale_starts_at` → `422 SALE_NOT_STARTED`. The cache can be stale, so this is only the first, cheap check; the sale gate in `reserve.lua` and the order transaction repeat it from fresher sources (§8, §9)
- [must] Reserve in Redis first, with one Lua script and no lock: check the sale gate, the price against the gate price, the counter and the buyer hash, then decrement `stock:product:{id}`, record `user → idempotency key` in `buyers:product:{id}` and the time of the reservation in `reserving:product:{id}`, in one atomic step
- [must] Answer from Redis alone, with no DB query: price differs from the gate price → `409 PRICE_CHANGED` with that price, nothing reserved; no unit left → `422 SOLD_OUT`; the user already holds an order for the product → `409 ALREADY_PURCHASED`; counter or gate loading, or syncing → `503 STOCK_NOT_READY` with a `Retry-After` of about 2 s, randomised between 1 and 3 s so retries spread out
- [must] Read the DB only for a retry of the same request (Lua −3): return that order (`202` while it is pending, `200` once it is `paid`, `failed` or `refunded`), or `409 REQUEST_IN_PROGRESS` with `Retry-After: 1` while the first request is still running. A reservation with no order that is older than 5 s, or has no `reserving` record at all, belongs to a request that died: the retry takes it over (§8)
- [must] After a reservation, run one DB transaction in this order: read `price`, `is_active` and `sale_starts_at` from the product row (stopped → `404`, not started → `422`, price ≠ `expected_price` → `409 PRICE_CHANGED`), insert the order with that price as `unit_price`, insert the `order.created` rows into `order_events` and `outbox`, then `UPDATE inventory … WHERE quantity >= 1` last, so the hot row is locked only until the commit
- [must] Bound the whole DB step (getting a connection and the transaction) at 2 s, counted from the Lua call (for a take-over, from its successful `claim.lua`), and enforce it in the database: `SET LOCAL lock_timeout` and `statement_timeout` to the time left, `idle_in_transaction_session_timeout = 2 s`. With under 200 ms left, skip the step. Postgres then drops a transaction the client has given up on, instead of committing it later. The settings are `SET LOCAL` inside the order transaction, never role or database defaults: the outbox relay holds its transaction open while it waits for Kafka's acknowledgements and would be killed by them
- [must] On any DB failure, give the reservation back as §8 prescribes for that failure. A give-back never recreates a missing counter
- [must] Never call Kafka from the API. Return `202 Accepted` with `Location: /api/v1/orders/{id}` and `Retry-After: 1`
- [must] On SIGTERM the API stops taking new requests and finishes those in flight (up to 10 s: `--timeout-graceful-shutdown 10`, `stop_grace_period: 15s`) before it exits, so a deploy in the middle of a sale does not strand reservations

### Stock Sync (Redis ↔ PostgreSQL)

- [must] One sync routine writes the counter, the sale gate, the gate price, the buyer hash and the released set from the DB (and clears `reserving`), under `lock:stock-sync`. It first sets `pause:product:{id}` for every product of its batch (at most 20) and waits 3 s once, longer than the 2 s DB step that the database itself enforces, so no reservation is in flight when it reads the DB. The pause stops only reservations: the payment worker and the expiry job still commit `failed` orders (and their `inventory + 1`) meanwhile, so the sync reads the quantity, the price, the active orders and the ids of orders failed within `RELEASED_WINDOW` (default 24 h, the refund sweep's look-back) in **one `REPEATABLE READ` transaction** (one snapshot), never in separate statements. Each rebuild checks that its pause key still exists and aborts if not, so a sync that overran its pause never writes
- [must] Warm-up: every 10 s the scheduler syncs each product that is on sale or starts within 5 minutes and has no counter, sale gate or gate price. In the same run it rebuilds the cache entry of each of those products (on sale or starting within 5 minutes) whose entry is missing or has less than 30 s to live, whether or not its stock is loaded
- [must] Reload: on −1, the API starts a sync of the products whose counter, gate or gate price is missing, in a background task, at most once per 5 s per process. The lock keeps it to one instance, and a −1 caused by a running sync finds no missing counter, so it never starts a second pause
- [should] Reconciliation, every 30 s, compares the counter and buyer count with DB stock and active orders. It syncs only on a stable drift (the same mismatch 2 s later). It never forces a pausing sync because a product stays busy: lost reservations, the usual cause of a lasting drift, are freed by the sweep below, and a drift unresolved for 10 min raises an alert and is repaired at the first quiet moment. Every repair is logged with its drift
- [must] Lost-reservation sweep, every 10 s: a reservation older than 15 s in `reserving:product:{id}` that has no order in the DB belongs to a request that died (crash, deploy, failed give-back). Free it in place with a compare-and-swap script (`HDEL` the buyer entry, `INCR` the counter if it exists): no pause, no 503. A reservation that does have an order only loses its `reserving` record
- [must] Give-back sweep, every 10 s: for each `order.failed` event younger than 10 minutes in `order_events` (index on `(event_type, created_at)`), run `release.lua` again with the order id. The `released` set makes a repeat harmless, so only a give-back that was really lost does anything. This covers the paths that have no redelivery to repeat their Redis step: the expiry job and a Redis error right after the worker's commit
- [must] Known users: the scheduler rebuilds the set `users:known` from `users` every 60 s (built under a temporary key, then `RENAME`), and `scripts/seed.py` adds the users it creates at once. There is no user-creation endpoint, so the set is complete between refreshes
- [must] Reload of the two id sets: the 10 s warm-up also rebuilds `users:known` or `catalog:active_ids` when it is missing, and the API on a missing set starts the same rebuild in a background task, at most once per 5 s per process, under `lock:cache:ids`. After a Redis restart both sets are back within seconds, not at the next 30 s or 60 s refresh. (A scheduler rebuild that read the DB just before a `seed.py` run can leave out the seeded user until its next run; seeding happens before a sale)
- [must] Run Redis without persistence (`--save "" --appendonly no`). A restart comes back empty and reloads from the DB, never from a stale snapshot
- [must] Run Redis with `maxmemory-policy noeviction` and a `maxmemory` below the container's limit; `/health` reports `degraded` above 70% of it. Every cache key has a TTL, and the cache reads its own setting (`CACHE_REDIS_URL`, by default the same instance), so it can move to a separate Redis by configuration (§9)

### Outbox Relay

- [must] Run as its own process, one instance only (§9, Outbox Ordering); read unpublished rows in batches of 500 with `FOR UPDATE SKIP LOCKED`, oldest first
- [must] Send the whole batch to Kafka, then await all acknowledgements; mark the sent rows with one `UPDATE … WHERE id = ANY(:ids)`
- [must] The producer is idempotent (`enable_idempotence`, `acks=all`), so a retried send neither duplicates nor reorders the events of a partition
- [must] Loop again at once when a batch was full; sleep 100 ms only when it was not
- [must] On a retriable error (Kafka down, timeout, unknown topic): roll back the batch, mark nothing, back off 1 s doubling to 30 s
- [must] On a non-retriable error caused by one message (too large, cannot serialise): set `failed_at` and `last_error` on that row only. If every row of a batch fails with the same error, the cause is not the rows: mark nothing, back off and alert
- [must] Log outbox lag (age of the oldest unpublished row) every 10 s; `/health` reports `degraded` when lag exceeds 60 s or any row has `failed_at`
- [should] The scheduler deletes published rows older than 7 days (Kafka's retention) daily, in batches of 5,000

### Users & Seed Data

- [must] No user-creation endpoint. `scripts/seed.py`, safe to run repeatedly, creates 1 demo user with a fixed UUID, 1,000 load-test users with UUIDs from `uuid5(NAMESPACE, "loadtest-user-{i}")` (the load-test script computes the same ids), and sample products: one with 1 unit for the race demo and one with 100 units for the load test, both on sale from seed time, plus one that starts 10 minutes later to show the countdown

### Order Status

- [must] `GET /orders/{id}` returns the status and `failure_reason`, only to the order's owner; anyone else gets `404`. While the order is pending, the response carries `Retry-After: 1`
- [must] Answer from `order:{order_id}` in Redis, a JSON copy of the order view with its `user_id`; the owner check runs on the copy. On a miss, read the DB and store the copy with a TTL set by status: `pending` 5 s, `failed` 30 s (it can still become `refunded`), `paid` and `refunded` 1 h
- [must] Every status change (payment worker, expiry job, refund sweep) deletes `order:{id}` after its commit, retrying up to 3 times, then logging. Writers never write the copy: only reads fill it, from the DB, so updates arriving out of order cannot leave an older status behind, and the TTL bounds any copy a lost delete leaves
- [must] Use the copy for display only. The payment worker, the expiry job, refunds and the API's retry path (Lua −3) read the DB
- [must] With Redis down, read the DB directly, bounded by the connection pool: no connection within 1 s → `503 SERVICE_UNAVAILABLE`
- [should] `GET /orders` lists the caller's orders, newest first, from the DB (not cached: it is not polled)

### Payment Worker (Kafka Consumer)

- [must] Consume the `orders` topic with auto-commit off; act on `order.created` and skip other event types; commit the offset manually, and only up to the first event that is not done (at-least-once)
- [must] Be idempotent. Order `pending` → set `payment_started_at` if it is still null (a short transaction of its own; this starts the expiry clock), then charge. Order `failed` → run the Redis give-back again (it happens once per order, so one lost in a crash still happens) and refund a charge recorded for it in `payments`. `paid` or `refunded` → nothing
- [must] Charge the order's `unit_price`, through the simulator, with `order_id` as idempotency key
- [must] The simulator gives each attempt one outcome: forced by the event's `simulate_payment` (demo, §7), or random: decline (`PAYMENT_DECLINE_RATE`, 0.10), timeout (`PAYMENT_TIMEOUT_RATE`, 0.20), else success. It records only final results (success, decline) in the `payments` table with `INSERT … ON CONFLICT (order_id) DO NOTHING RETURNING`, and returns the recorded result on a repeat call. If two workers decide one order at the same time (a rebalance), the first result wins and both use it; a Redis restart loses nothing. A timeout is not recorded, so a retry gets a fresh attempt
- [must] Retry only timeouts, up to 3× with back-off (0.5 s, 1 s, 2 s). A decline is final and goes straight to the compensation
- [must] The simulator takes time like a provider: `PAYMENT_LATENCY_MS` (default 100) for a success or a decline, `PAYMENT_TIMEOUT_MS` (default 300) before a timeout is reported. An order then takes ~0.33 s on average including retries. The worker runs one task per assigned partition, and each of those handles up to 5 events at once, so a payment in back-off holds no other order. Two events of one order never run at the same time. Each partition's offset is committed by its own task
- [must] On success: in one DB transaction, set `paid` (`WHERE status = 'pending'`) and write the event and `order.paid` outbox rows. If no row changed and the order is now `failed` (it expired meanwhile), refund (`payments` → `refunded`, order → `refunded`, `order.refunded` outbox row, one transaction); if it is already `paid`, do nothing
- [must] On failure: in one DB transaction, set `failed` and `failure_reason` (`WHERE status = 'pending'`); only if a row changed, add the unit back to inventory and write the event and `order.failed` outbox rows. After the commit, give the unit and the buyer entry back in Redis, once per order
- [must] Record every event in `order_events` (audit trail)
- [must] Classify a failure before acting. A **transient** one (a connection or timeout error from PostgreSQL, Redis or Kafka, pool exhaustion, a deadlock or serialisation failure) is never a reason for the DLQ: commit nothing, retry the same event in place with back-off 1 s doubling to 30 s, log it, and let `/health` report `degraded` after 60 s of retrying. Any other unexpected error (bug, bad data) is retried 3 times (1 s, 2 s, 4 s); if it still fails, send the event to `orders.dlq`, wait for the broker's ack, and only then commit it, so one bad event cannot block its partition. If the DLQ write fails, do not commit: the event is redelivered, so a failed DLQ write never loses an event. When it sends an event to the DLQ it also sets `payment_started_at` on that order if still null, so the expiry clock starts there

### Pending-Order Expiry

- [should] Every 30 s the scheduler fails orders still `pending`, with reason `expired`, through the same compensation as a declined payment, when either: `ORDER_PENDING_TIMEOUT` (default 10 min) has passed since the worker set `payment_started_at`, or since their `order.created` row got `failed_at`; or `ORDER_QUEUE_TIMEOUT` (default 3 h, longer than the longest backlog) has passed since the row was published and no worker has started on the order (an event lost before the worker could read it). Time spent waiting in Kafka does not count, so neither a Kafka outage nor a payment backlog expires anything
- [should] Alert and make `/health` report `degraded` when an order is still pending 2 minutes after its payment started, or 5 minutes after publishing without a start (payment backlog)

### Refund Sweep

- [should] Every 60 s the scheduler refunds each charge whose order is `failed`, looking back 24 h: `payments.status = 'succeeded'` joined to `orders.status = 'failed'` (an event sent to the DLQ after the charge, an expiry that raced the charge). One transaction: payment → `refunded`, order → `refunded`, `order.refunded` outbox row, each guarded by its status, so repeating it is harmless

### Health & Heartbeats

- [should] Each scheduler job writes `heartbeat:scheduler:{job}` (epoch ms, TTL 10 min) after every run. `/health` reports `degraded` when a job's heartbeat is older than 3× its interval, so a stopped scheduler is seen even though its own alerts stopped with it. A missing heartbeat counts only after the API has been up for 2 min (Redis restarts empty)
- [should] Every service has `restart: unless-stopped`; the API container has a Docker healthcheck on `/health`. The chain of watchers ends at Docker; what watches Docker is outside this project (§13)

## 5. Non-Functional Requirements

| Category | Requirement | Target |
|---|---|---|
| Correctness | Inventory never below 0; at most one active order per user and product | 0 violations in any test run |
| Correctness | One order per user and idempotency key | Retries return the same order; events take effect once (at-least-once delivery + idempotent processing) |
| Latency | Order placement, p99 | < 300 ms at 500 req/s |
| Latency | Answers from Redis alone: sold out, already bought, not started | < 10 ms p99, 0 DB queries |
| Latency | Order outcome (paid or failed) after the 202, Kafka healthy, 100-unit sale, simulator at its default latency | 95% within 10 s, all within 30 s (100 orders spread unevenly over 6 partitions: one may hold ~24) |
| Read load | Order status polls (every 1 s per waiting buyer) | At most 1 DB read per pending order per 5 s, ~0 once final: 10,000 waiting buyers cost ≤ 2,000 DB reads/s instead of 10,000 |
| Staleness | Order status shown to the buyer vs. the DB | Normally none; at most 5 s behind for a pending order if a cache delete is lost |
| Throughput | Order requests per second, laptop, Docker | ≥ 500 req/s |
| Bounded work | DB step of an order (connection + transaction), counted from the Lua call | ≤ 2 s, enforced by the database too; past it, give back and answer 503 |
| Availability | Kafka consumer restart | Resumes from the last committed offset; no event lost; redelivered events have no extra effect |
| Availability | Order placement while Kafka is down | Keeps working; events wait in the outbox and are delivered after recovery |
| Availability | A request dies between Redis and the DB (crash, deploy) | The buyer's retry takes the reservation over after 5 s; otherwise the sweep frees it within ~25 s |
| Availability | A long sale (minutes to hours) | No forced pausing sync, so no periodic 503 window |
| Correctness | A Redis give-back lost after its DB commit (expiry job, Redis blip) | Repeated by the give-back sweep within ~10 s; no buyer stays blocked until a reconciliation |
| Abuse | Requests with made-up user or product ids | 401 / 404 from Redis, 0 DB queries, no unit held |
| Abuse | Requests with a wrong or stale `expected_price` | 409 from Lua, 0 DB queries, no unit held, so they cannot cause a false `SOLD_OUT` |
| Correctness | An admin stops a sale | Refused in Redis from the next request on; the DB re-check catches a stale gate or cache |
| Durability | Payment results and refunds | Stored in PostgreSQL; a Redis restart loses none |
| Observability | Structured JSON logs at key steps | Reservation and give-back, sync repairs with their drift, outbox publish and lag, payment result, expiries |
| Developer Experience | Start the full stack from scratch | `docker compose up`, single command |

## 6. Data Models

All tables are in PostgreSQL. SQLAlchemy models live in `app/db/models.py`; Alembic manages migrations.

### users

```
CREATE TABLE users (
  id          UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
  email       VARCHAR(255) UNIQUE NOT NULL,
  created_at  TIMESTAMPTZ  NOT NULL DEFAULT now()
);
```

### products

```
CREATE TABLE products (
  id              UUID          PRIMARY KEY DEFAULT gen_random_uuid(),
  name            VARCHAR(255)  NOT NULL,
  description     TEXT,
  price           NUMERIC(12,2) NOT NULL CHECK (price >= 0),
  sale_starts_at  TIMESTAMPTZ   NOT NULL,              -- before it: 422 SALE_NOT_STARTED
  is_active       BOOLEAN       NOT NULL DEFAULT true, -- false hides the product and stops its sale
  created_at      TIMESTAMPTZ   NOT NULL DEFAULT now()
);
```

### inventory

```
CREATE TABLE inventory (
  product_id  UUID    PRIMARY KEY REFERENCES products(id),
  quantity    INTEGER NOT NULL CHECK (quantity >= 0)
);
-- the CHECK guards the DB even if application logic has a bug
-- Redis keeps a working copy in stock:product:{id}; this table stays the source of truth
```

### orders

```
CREATE TYPE order_status AS ENUM (
  'pending', 'paid', 'failed', 'refunded'
);

CREATE TABLE orders (
  id               UUID          PRIMARY KEY DEFAULT gen_random_uuid(),
  user_id          UUID          NOT NULL REFERENCES users(id),
  product_id       UUID          NOT NULL REFERENCES products(id),
  quantity         INTEGER       NOT NULL CHECK (quantity = 1),  -- one unit per order
  unit_price       NUMERIC(12,2) NOT NULL,       -- price at order time, read from the DB
  status           order_status  NOT NULL DEFAULT 'pending',
  failure_reason   VARCHAR(32),                 -- declined | payment_timeout | expired
  payment_started_at TIMESTAMPTZ,               -- set once by the payment worker; starts the expiry clock
  idempotency_key  VARCHAR(128)  NOT NULL,
  created_at       TIMESTAMPTZ   NOT NULL DEFAULT now(),
  CONSTRAINT orders_user_key_uq UNIQUE (user_id, idempotency_key)   -- keys are scoped per user
);

-- one active purchase per user per product; failed and refunded orders don't count
CREATE UNIQUE INDEX orders_one_active_per_user_product
  ON orders (user_id, product_id) WHERE status IN ('pending', 'paid');

-- holds only pending orders; used by the expiry job
CREATE INDEX orders_pending ON orders (created_at) WHERE status = 'pending';
```

### order_events

```
CREATE TABLE order_events (
  id          BIGSERIAL   PRIMARY KEY,
  order_id    UUID        NOT NULL REFERENCES orders(id),
  event_type  VARCHAR(64) NOT NULL,  -- order.created | order.paid | order.failed | order.refunded
  payload     JSONB,
  created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX order_events_order_id ON order_events (order_id);

-- used by the give-back sweep (recent order.failed events)
CREATE INDEX order_events_type_created ON order_events (event_type, created_at);
```

### outbox

```
CREATE TABLE outbox (
  id            BIGSERIAL   PRIMARY KEY,
  topic         VARCHAR(64) NOT NULL,
  key           VARCHAR(64) NOT NULL,   -- order_id
  payload       JSONB       NOT NULL,   -- carries "type": order.created | order.paid | ...
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  published_at  TIMESTAMPTZ,             -- NULL = not sent yet
  failed_at     TIMESTAMPTZ,             -- set on a non-retriable error
  last_error    TEXT
);

-- holds only the rows waiting to be sent, so the relay stays fast however large the table grows
CREATE INDEX outbox_unpublished ON outbox (id)
  WHERE published_at IS NULL AND failed_at IS NULL;

-- finds an order's events; used by the expiry job (joins on orders.id::text, so this index is used)
CREATE INDEX outbox_key ON outbox (key);
```

Idempotency keys are chosen by clients, so they are unique per user, not per table: user B sending the same key as user A gets an order of their own, never A's. The API reaches this constraint only for a retry of the same request or when an insert collides; every other request is settled by Redis.

### payments

```
CREATE TABLE payments (
  order_id     UUID          PRIMARY KEY REFERENCES orders(id),   -- one payment per order: the idempotency key
  status       VARCHAR(16)   NOT NULL CHECK (status IN ('succeeded', 'declined', 'refunded')),
  amount       NUMERIC(12,2) NOT NULL,                            -- orders.unit_price at charge time
  created_at   TIMESTAMPTZ   NOT NULL DEFAULT now(),
  refunded_at  TIMESTAMPTZ
);
-- written with INSERT ... ON CONFLICT (order_id) DO NOTHING RETURNING status: the first final result wins;
-- a timeout is never recorded. A refund is UPDATE ... SET status = 'refunded' WHERE status = 'succeeded'.
-- This is the ledger of what was charged and refunded, and the simulator's idempotency store (§9).

-- used by the refund sweep, which looks back 24 h
CREATE INDEX payments_created ON payments (created_at);
```

## 7. API Specification

All endpoints are prefixed `/api/v1` and use `application/json`. Auth is a stub header, `X-User-Id: <uuid>`; users come from the seed script. Admin endpoints also need `X-Admin-Key`.

The API parses `X-User-Id` as a UUID before anything else and uses its canonical lowercase form (`str(UUID(value))`) from then on: in Redis (buyer hash field, keys), in the idempotency scope and in the DB. Without this, `ABC…` and `abc…` are two buyers to the buyer hash but one user to the DB's `uuid` column, so one person could reserve twice. A header that is not a UUID is `400 VALIDATION_ERROR`; a missing one or an unknown user stays `401 UNKNOWN_USER`. The user is looked up in the Redis set `users:known` before the reservation script (§8), so an unknown id costs no DB query and holds no unit; the foreign key stays as the backstop.

**Errors** share one shape, `{ "code": "SOLD_OUT", "message": "…" }`, plus fields where they help. Validation errors are `400 VALIDATION_ERROR` (FastAPI's default 422 is overridden), so a 422 always means a business rule.

### Endpoints

| Method | Path | Description | Response |
|---|---|---|---|
| `GET` | `/products` | Active products (cached), with `server_time` | 200 |
| `GET` | `/products/{id}` | One product (cached) | 200 / 404 |
| `POST` | `/products` | Create product, inventory and sale start (admin) | 201 |
| `PATCH` | `/products/{id}` | Change details, price, sale start or active flag (admin) | 200 / 404 |
| `POST` | `/products/{id}/restock` | Add units (admin) | 200 / 404 |
| `POST` | `/orders` | Place an order (async) | 200 / 202 / 400 / 401 / 404 / 409 / 422 / 503 |
| `GET` | `/orders/{id}` | Order status (owner only), from the Redis copy | 200 / 404 / 503 |
| `GET` | `/orders` | My orders, newest first | 200 |
| `GET` | `/health` | `ok` or `degraded`, with outbox lag, failed rows, stuck orders, scheduler heartbeats and Redis memory | 200 |

### Sample: Product Read

```
-- GET /api/v1/products/{id} → 200 --
{
  "id":             "9b1deb4d-3b7d-4bad-9bdd-2b0d7b3dcb6d",
  "name":           "Concert ticket — Zone A",
  "price":          "1500000.00",                 // from the catalog cache
  "sale_starts_at": "2026-12-20T12:00:00Z",
  "status":         "on_sale",                    // upcoming | on_sale | sold_out
  "available":      37,                           // from the stock counter; null = not loaded
  "server_time":    "2026-12-20T12:00:03.412Z"     // count down on this clock
}
```

`available` is the number still purchasable: it already excludes units held by pending orders. It is a display hint; ordering re-checks in Redis and the DB. `GET /products` returns `{ "server_time": …, "items": [ … ] }` with the same fields per product.

### Demo Header: Force a Payment Outcome

`POST /orders` accepts `X-Simulate-Payment: decline`, `timeout` or `timeout_after_charge`. The API copies it into the `order.created` event as `simulate_payment`, and the payment worker uses it instead of the random rates: `decline` fails at once; `timeout` times out on every attempt; `timeout_after_charge` charges, then loses the response, so the retry finds the charge recorded in `payments`. The header is honoured only when `DEMO_MODE=true` (default `false`; only the demo compose file sets it) and ignored otherwise.

### Sample: Place Order

```
-- Request --
POST /api/v1/orders
X-User-Id: 3fa85f64-5717-4562-b3fc-2c963f66afa6
Idempotency-Key: 5b1f6a9e-0c2d-4f7e-9a3b-8d4c2e1f0a77      // new per purchase intent, the same on every retry

{ "product_id": "9b1deb4d-3b7d-4bad-9bdd-2b0d7b3dcb6d", "expected_price": "1500000.00" }

-- 202 Accepted (a retry with the same key gets the same order: 202 while it is pending, 200 once it is final) --
Location: /api/v1/orders/f47ac10b-58cc-4372-a567-0e02b2c3d479
Retry-After: 1

{
  "order_id":   "f47ac10b-58cc-4372-a567-0e02b2c3d479",
  "product_id": "9b1deb4d-3b7d-4bad-9bdd-2b0d7b3dcb6d",
  "status":     "pending",
  "unit_price": "1500000.00",
  "created_at": "2026-12-20T12:00:00.184Z"
}

-- 422 --
{ "code": "SOLD_OUT", "message": "This product is sold out." }

-- 422 --
{ "code": "SALE_NOT_STARTED", "message": "The sale has not started.",
  "sale_starts_at": "2026-12-20T12:00:00Z", "server_time": "2026-12-20T11:59:58.903Z" }

-- 409 --
{ "code": "PRICE_CHANGED", "message": "The price has changed.", "price": "1650000.00" }

-- 503, Retry-After: 2 (random 1–3) --
{ "code": "STOCK_NOT_READY", "message": "Stock is loading. Retry the same request." }
```

### Sample: Order Status

```
-- GET /api/v1/orders/{id} → 200 --
{
  "order_id":       "f47ac10b-58cc-4372-a567-0e02b2c3d479",
  "product_id":     "9b1deb4d-3b7d-4bad-9bdd-2b0d7b3dcb6d",
  "status":         "failed",       // pending | paid | failed | refunded
  "failure_reason": "declined",     // declined | payment_timeout | expired; null while pending or paid
  "unit_price":     "1500000.00",
  "created_at":     "2026-12-20T12:00:00.184Z"
}
```

The status comes from a Redis copy of the order (§9). It can trail the DB by up to 5 s while the order is pending, and the charge itself always lands a moment before the status says `paid`, so a client shows `pending` as "Confirming payment", never as "Not paid".

### Responses and What the Client Does

| HTTP | Code | Meaning | Client action |
|---|---|---|---|
| 202 | — | Unit reserved, payment running. Also the answer to a retry with the same key while the order is `pending` | Show "reserved"; poll `Location` |
| 200 | — | The answer to a retry whose order is already final (`paid`, `failed`, `refunded`) | Show that status |
| 400 | `VALIDATION_ERROR` | Bad body or headers (an `X-User-Id` that is not a UUID included), or no `Idempotency-Key` | Fix the request |
| 401 | `UNKNOWN_USER` | Missing or unknown `X-User-Id` | Sign in again |
| 404 | `PRODUCT_NOT_FOUND` | No such product, or its sale was stopped | Leave the product page |
| 409 | `ALREADY_PURCHASED` | The user holds a pending or paid order for this product | Link to My orders |
| 409 | `REQUEST_IN_PROGRESS` | The same request is still running | Retry the same request after `Retry-After` |
| 409 | `PRICE_CHANGED` | The price differs from `expected_price`; nothing is reserved | Show the new price; on confirm, send it with a new key |
| 422 | `SALE_NOT_STARTED` | Before `sale_starts_at` | Re-sync the countdown; Buy at the start |
| 422 | `SOLD_OUT` | No unit left right now | Show sold out; keep watching, since units return when a payment fails |
| 422 | `IDEMPOTENCY_KEY_REUSED` | The key was already used for another product | Client bug: one key per purchase intent |
| 503 | `STOCK_NOT_READY` | Stock is loading or syncing | Retry the same request after `Retry-After` (about 2 s, random 1–3 s) |
| 503 | `SERVICE_UNAVAILABLE` | Redis or the DB is unreachable, or Redis is out of memory | Retry the same request after `Retry-After` (about 2 s, random 1–3 s) |

### Client Rules

- **One key per purchase intent.** Create an `Idempotency-Key` (a UUID) for each press of Buy and resend it on every retry of that press. A new intent, such as buying again after a decline, gets a new key.
- **Retry only what is temporary.** Retry the same request on a network error or timeout, on `409 REQUEST_IN_PROGRESS` and on `503`, after `Retry-After`, for up to 30 s; then send the buyer to My orders. Never retry other 4xx answers automatically. A `409 REQUEST_IN_PROGRESS` lasts about 6 s at most: a retry older than 5 s takes over a request that died, so keep retrying the same request.
- **A retry gets the answer for now, not a copy of the first one.** After a failed payment, a retry with the old key returns `200` with the order as it is (`failed`), or `422 SOLD_OUT` if no unit is left (the failed order released its buyer entry, so Lua treats the retry as a new purchase). Show the latest answer. Each such retry holds a unit in Redis for a few ms before it is given back (§8)
- **One request at a time.** Disable Buy while a request is in flight.
- **Count down on the server's clock.** Offset = `server_time` − device time; enable Buy at `sale_starts_at`.
- **Poll the order.** After a 202, read `Location` every 1 s, every 5 s after 30 s, until `paid`, `failed` or `refunded`. Show `pending` as "Confirming payment". In a large sale payment can queue for minutes; the order stays reserved meanwhile.

## 8. Key Flows

### A Sale from the Buyer's Side

| Moment | The buyer sees | The system does |
|---|---|---|
| Before the sale | A countdown on the server's clock and, once loaded, how many units there are. Buy → `422 SALE_NOT_STARTED`, countdown re-synced | The scheduler loads the counter, the buyer hash and the cache 5 minutes ahead; early orders stop before Redis |
| The first second | 100 buyers get `202` (reserved); everyone else gets `422 SOLD_OUT` within milliseconds | One Lua script per request decides; only the 100 winners reach the DB |
| Double click, retry, lost response | The same order again (`202`, or `200` once it is final), or `409 REQUEST_IN_PROGRESS` and an automatic retry | The buyer hash holds the request's key, so Redis tells a retry from a new purchase; the DB is read only for the retry |
| The request dies half-way (crash, deploy) | `409 REQUEST_IN_PROGRESS` for at most ~6 s, then the same request succeeds on retry | A retry older than 5 s takes the reservation over; a sweep frees what nobody claims |
| Second tab or bot | `409 ALREADY_PURCHASED` | Answered by Redis alone |
| Waiting for payment | "Reserved, confirming payment", by polling the order | Outbox → relay → Kafka → payment worker, usually within a second. Polls are answered from the Redis copy of the order |
| Large sale, payments queue up | "Confirming payment" for longer; the unit stays reserved | Orders wait in Kafka; the expiry clock has not started, so none expires while waiting |
| Declined or timed out | `failed` with `failure_reason`; Buy works again while units are left | Saga: status and DB stock in one transaction, then Redis stock and buyer entry |
| Sold out, then a payment fails | The product goes from `sold_out` back to `on_sale` | The given-back unit returns to the counter at once |
| Price changed before ordering | `409 PRICE_CHANGED` with the new price; nothing charged | `reserve.lua` compares `expected_price` with the gate price and reserves nothing; the transaction re-checks as a backstop |
| Brief trouble (Redis reload, Redis or DB down) | `503` with `Retry-After`; the client retries the same request | Sync or recovery; nothing can be oversold meanwhile |
| The admin stops the sale or moves its start | `404` or `422` from the next request on, whatever the cache still says | The gate is written after the DB commit and checked in Lua; the order transaction re-checks the product row |
| Order stuck (DLQ, failed outbox row) | 10 minutes after its payment started (a DLQ'd event starts the clock) or its row failed: `failed`, reason `expired`; the unit goes back on sale | Expiry job; a charge that lands later is refunded |

### Order Placement

1. **Client → FastAPI: POST /orders**
   Validate headers and body (400); normalize `X-User-Id` to lowercase UUID form (§7) before it reaches Lua. Check the user in `users:known` (not a member → 401 `UNKNOWN_USER`; set missing → 503 `STOCK_NOT_READY` and a reload) and the product id in the set `catalog:active_ids` (not in it → 404; set missing → 503 `STOCK_NOT_READY` and a reload). Read the product from the cache: unknown or inactive → 404 `PRODUCT_NOT_FOUND`; before `sale_starts_at` → 422 `SALE_NOT_STARTED` with `sale_starts_at` and `server_time`. The cache can be stale: this is only the cheap first check (§9, The Sale Gate).

2. **Reserve in Redis: one Lua script, one atomic step**
   Keys `stock:product:{id}`, `buyers:product:{id}`, `pause:product:{id}`, `sale:product:{id}`, `reserving:product:{id}`, `price:product:{id}`; arguments user, idempotency key and the normalised `expected_price`. Returns `{code, n}`: 1 (reserved; the user and Redis's own clock go into `reserving`), 0 (sold out → 422), −1 (counter or gate loading, or syncing → 503 `STOCK_NOT_READY`, sync requested), −2 (the user holds an order → 409 `ALREADY_PURCHASED`), −3 (this user and key are already in: a retry; `n` is the reservation's age in ms, −1 if it has no record), −4 (the gate says the sale is stopped → 404 `PRODUCT_NOT_FOUND`), −5 (the gate says it has not started → 422 `SALE_NOT_STARTED`; `n` is the start, for the body) or −6 (the price differs from the gate price → 409 `PRICE_CHANGED`; `n` is the gate price as text; nothing is reserved, so a wrong price holds no unit and costs no DB query). A missing gate price answers −1 like a missing gate. Time always comes from Redis `TIME`, never from an API server. No lock, so every request runs in parallel. Only 1 and −3 go further.

3. **Retry (−3): read the order by (user_id, idempotency_key)**
   Found → the order as it is now: 202 while it is pending, 200 once it is final. Not found, and the reservation is younger than 5 s → the first request may still be running → 409 `REQUEST_IN_PROGRESS`, `Retry-After: 1`. Not found, and older than 5 s, or with no record at all → the first request is gone: its DB step is cut off at 2 s, and a healthy request removes its record only after its commit, so no record and no order means the reservation lost its owner. The retry takes the reservation over with `claim.lua`, a compare-and-swap on its timestamp (or on its absence): of several simultaneous retries exactly one wins, the others get the 409. While a sync pause is set `claim.lua` answers −1 (503 `STOCK_NOT_READY`), so a take-over never runs its DB step beside a sync. The winner goes on to step 4 holding the unit the dead request had taken, and gives back by the table below as if it had reserved it itself, with one exception: an order already existing for this key means the first request did commit after all, so nothing goes back and that order is returned.

4. **DB transaction (≤ 2 s from the Lua call)**
   Read `price`, `is_active` and `sale_starts_at` of the product (the same row, no extra query, the DB's clock): stopped → 404, not started → 422, price differs from `expected_price` → `PRICE_CHANGED` (normally Lua has refused it already; this is the backstop for a missing or wrong gate price); each gives the reservation back. INSERT the order (pending, `unit_price`), then the `order.created` rows in `order_events` and `outbox`. Last: `UPDATE inventory SET quantity = quantity - 1 WHERE product_id = :id AND quantity >= 1`, so the hot row stays locked only until the COMMIT. All of it commits together or not at all. The time left of the 2 s (counted from the Lua call, or from `claim.lua` for a take-over) goes into `SET LOCAL lock_timeout` and `statement_timeout`; with under 200 ms left the step is skipped (give back, 503).

5. **On a DB failure: give the reservation back**
   What goes back depends on what the DB reported (table below). On success the only Redis write is `ZREM` of the user from `reserving` (the reservation is now an order); if that is lost, the sweep finds the order and does it.

6. **Return 202 Accepted**
   Body: the order. Headers: `Location: /api/v1/orders/{id}`, `Retry-After: 1`. The API never waits on Kafka.

7. **Outbox relay publishes `order.created`**
   Within ~100 ms. Topic `orders`, key `order_id`, so one hot product does not pile every event onto one partition. If Kafka is down, the row waits and is sent after recovery.

### Giving a Reservation Back

| The DB reported | Redis give-back | Response |
|---|---|---|
| Price ≠ `expected_price` | stock + buyer | 409 `PRICE_CHANGED` with the current price |
| `is_active` false, or `sale_starts_at` in the future (a stale cache or gate) | stock + buyer | 404 `PRODUCT_NOT_FOUND` / 422 `SALE_NOT_STARTED` |
| Unique violation, and an order exists for this user and key | Same product, order pending or paid: stock only (the buyer entry is right). Same product and failed, or another product: stock + buyer | The existing order (`202` pending, `200` final); another product → 422 `IDEMPOTENCY_KEY_REUSED` |
| Unique violation, no order for this key: the user holds another active order | stock only, and point the buyer entry at that order's key | 409 `ALREADY_PURCHASED` |
| `UPDATE inventory` changed 0 rows | buyer only: Redis was above the DB, so its decrement stays as the correction | 422 `SOLD_OUT` |
| Foreign key violation on `user_id` (rare: `users:known` already refused unknown ids; only a user created after its last refresh gets here) | stock + buyer | 401 `UNKNOWN_USER` |
| DB unreachable or timeout before the COMMIT was sent | stock + buyer | 503 `SERVICE_UNAVAILABLE`, `Retry-After` about 2 s (1–3 s random) |
| COMMIT outcome unknown (timeout or lost connection during the COMMIT) | nothing: the reservation stays | 503 as above. The retry gets `−3` even when sold out and finds the order by its key. With no order, a retry 5 s after the reservation takes it over, or the sweep frees it after 15 s |

**stock** = `INCR stock:product:{id}`, only if the counter exists. **buyer** = `HDEL` the user, only if the entry still holds this request's key. Both run in `release.lua`. From the API, `release.lua` first removes the user from `reserving` and does nothing if the record is gone: a sync (which clears `reserving`) or the sweep has already settled that reservation, so a late give-back can never push the counter above the DB and a give-back never runs twice. On a unique violation the API first looks the key up, so it never matters which of the two unique indexes fired.

### Lua Scripts

```
-- reserve.lua
-- KEYS[1] stock:product:{id}   KEYS[2] buyers:product:{id}   KEYS[3] pause:product:{id}
-- KEYS[4] sale:product:{id}    KEYS[5] reserving:product:{id}
-- ARGV[1] user_id              ARGV[2] idempotency key
-- KEYS[6] price:product:{id}   ARGV[3] expected price, two decimals
-- returns {code, n}: n = age of the reservation in ms (code -3), the sale start in epoch ms (code -5), the gate price as text (code -6), else 0
if redis.call('EXISTS', KEYS[3]) == 1 then return {-1, 0} end   -- sync running
local stock = tonumber(redis.call('GET', KEYS[1]))
local sale  = tonumber(redis.call('GET', KEYS[4]))
local price = redis.call('GET', KEYS[6])
if stock == nil or sale == nil or not price then return {-1, 0} end          -- counter or gate not loaded
local t   = redis.call('TIME')
local now = t[1] * 1000 + math.floor(t[2] / 1000)               -- Redis's clock: one for every API server
local held = redis.call('HGET', KEYS[2], ARGV[1])
if held then
  if held == ARGV[2] then                                       -- same request again
    local ts = redis.call('ZSCORE', KEYS[5], ARGV[1])
    if ts then return {-3, now - tonumber(ts)} end
    return {-3, -1}                                             -- no record: its order is in the DB, or the reservation lost its owner (the retry takes it over)
  end
  return {-2, 0}                                                -- already holds an order
end
if sale < 0 then return {-4, 0} end                             -- the admin stopped the sale
if now < sale then return {-5, sale} end                        -- not started
if price ~= ARGV[3] then return {-6, price} end                -- the buyer saw another price: nothing reserved
if stock < 1 then return {0, 0} end                             -- sold out; < 1 also stops a counter gone negative
redis.call('DECR', KEYS[1])
redis.call('HSET', KEYS[2], ARGV[1], ARGV[2])
redis.call('ZADD', KEYS[5], now, ARGV[1])                       -- when the unit was taken
return {1, 0}

-- claim.lua: a retry takes over a reservation whose request is gone (returns 1 won, 0 lost, -1 a sync is running)
-- KEYS[1] buyers:product:{id}   KEYS[2] reserving:product:{id}   KEYS[3] pause:product:{id}
-- ARGV[1] user_id   ARGV[2] idempotency key   ARGV[3] minimum age in ms (5000)
local t   = redis.call('TIME')
local now = t[1] * 1000 + math.floor(t[2] / 1000)
if redis.call('EXISTS', KEYS[3]) == 1 then return -1 end       -- a sync is running: no DB step beside it
local ts  = redis.call('ZSCORE', KEYS[2], ARGV[1])
if redis.call('HGET', KEYS[1], ARGV[1]) ~= ARGV[2] then return 0 end   -- not this request's reservation
if ts and now - tonumber(ts) < tonumber(ARGV[3]) then return 0 end     -- too young, or another retry won
redis.call('ZADD', KEYS[2], now, ARGV[1])                       -- the winner restarts the clock; the others fail the test above
return 1

-- free_orphan.lua: the sweep frees a reservation that has no order
-- KEYS[1] stock:product:{id}   KEYS[2] buyers:product:{id}   KEYS[3] reserving:product:{id}
-- ARGV[1] user_id   ARGV[2] idempotency key   ARGV[3] timestamp the sweep saw
local ts = redis.call('ZSCORE', KEYS[3], ARGV[1])
if not ts or tonumber(ts) ~= tonumber(ARGV[3]) then return 0 end   -- claimed or settled meanwhile
redis.call('ZREM', KEYS[3], ARGV[1])
if redis.call('HGET', KEYS[2], ARGV[1]) == ARGV[2] then redis.call('HDEL', KEYS[2], ARGV[1]) end
if redis.call('EXISTS', KEYS[1]) == 1 then redis.call('INCR', KEYS[1]) end   -- never recreate a lost counter
return 1

-- release.lua
-- KEYS[1] stock:product:{id}   KEYS[2] buyers:product:{id}   KEYS[3] released:product:{id}   KEYS[4] reserving:product:{id}
-- ARGV[1] user_id   ARGV[2] idempotency key   ARGV[3] both | stock | buyer   ARGV[4] order_id, or '' from the API
if ARGV[4] ~= '' then
  local fresh = redis.call('SADD', KEYS[3], ARGV[4])
  redis.call('EXPIRE', KEYS[3], 90000)                         -- 25 h: RELEASED_WINDOW plus an hour, refreshed on every give-back
  if fresh == 0 then
    return 0                                                   -- this order was already given back
  end
elseif redis.call('ZREM', KEYS[4], ARGV[1]) == 0 then
  return 0                                                     -- the reservation was already settled (sync, sweep, earlier give-back)
end
if ARGV[3] ~= 'buyer' and redis.call('EXISTS', KEYS[1]) == 1 then
  redis.call('INCR', KEYS[1])                                  -- never recreate a lost counter
end
if ARGV[3] ~= 'stock' and redis.call('HGET', KEYS[2], ARGV[1]) == ARGV[2] then
  redis.call('HDEL', KEYS[2], ARGV[1])                         -- only this request's entry
end
return 1
```

The braces in the key names are literal. `free_orphan.lua` and `claim.lua` compare the reservation's timestamp before they act, so the sweep, a take-over and a give-back can never settle the same reservation twice. In Redis Cluster the text inside braces is a hash tag, so all keys of one product live on the same node, which a multi-key script requires.

### Payment Worker: Outcomes & Saga Rollback

1. **Worker consumes `order.created`**
   Look up the order. `pending` → set `payment_started_at = now()` if it is null (its own short transaction; the expiry clock starts here) → step 2. `failed` → run `release.lua` again with the order id (it acts once per order) and, if `payments` holds a `succeeded` charge for it, refund it (`payments` → `refunded`, order → `refunded`, `order.refunded` outbox row, one transaction), then commit. `paid` or `refunded` → commit and stop.

2. **Charge through the simulator**
   Idempotency key `order_id`. Outcome forced by `simulate_payment`, or random: decline 10%, timeout 20%. Only success and decline are recorded, in `payments`, by `INSERT … ON CONFLICT (order_id) DO NOTHING RETURNING`: a worker that finds the row already there (a rebalance gave the order to two workers, or Redis restarted) uses the recorded result, not its own. A timeout is retried up to 3× (0.5 s, 1 s, 2 s), each a fresh attempt. A repeat call after a success returns the recorded success, so an order is never charged twice.

3. **Success**
   One transaction: `UPDATE orders SET status = 'paid' WHERE id = :id AND status = 'pending'`, event row, `order.paid` outbox row. If no row changed and the order is now `failed` (it expired meanwhile): refund in the same transaction (`payments` → `refunded`, status `refunded`, `order.refunded` outbox row). Already `paid`: nothing to do. After a commit that changed the status: `DEL order:{id}`.

4. **Declined, or timeouts exhaust the retries**
   Compensating transaction: `UPDATE orders SET status = 'failed', failure_reason = :reason WHERE id = :id AND status = 'pending'`; only if that changed a row: `UPDATE inventory SET quantity = quantity + 1`, event row, `order.failed` outbox row. After the commit: `release.lua` (both, with the order id) and `DEL order:{id}`; if the Redis call fails, the give-back sweep repeats it within ~10 s. The unit is on sale again and the buyer may buy again. The status guard stops a redelivered event from restoring stock twice.

5. **Commit the offset**
   Always the last step. An event that keeps failing with an unexpected error (3 retries; a transient infrastructure error is retried in place and never goes here) goes to `orders.dlq`, and its offset is committed only after the DLQ write is acknowledged (if the write fails, nothing is committed and the event is redelivered), so the partition keeps moving. The worker also stamps `payment_started_at` on that order if it is still null, so the order expires 10 minutes later; only an event that never reached the worker waits for `ORDER_QUEUE_TIMEOUT` (3 hours) after publishing. Downstream consumers (email, fulfillment) read the outcome events and deduplicate by `order_id`.

### Stock Sync

```
STOCK SYNC — one instance at a time: lock:stock-sync (SET NX PX 30000 + token, released by Lua)
  1. SET pause:product:{id} 1 PX 10000   for every product of the batch (≤ 20): reservations get −1 → 503 STOCK_NOT_READY
  2. wait 3 s, once                      every earlier reservation has committed, or the DB has cut it off at its 2 s
  3. read the DB                         inventory.quantity · is_active · sale_starts_at · price · (user_id, key) of pending/paid orders · ids of orders failed within RELEASED_WINDOW (24 h)
                                         all in ONE REPEATABLE READ transaction (one snapshot)
  4. one Lua per product                 abort if its pause key is gone; else SET stock · SET sale gate · SET gate price · rebuild buyers · rebuild released (TTL 25 h) · DEL reserving · DEL pause
  5. release the lock

  warm-up   scheduler, every 10 s: products on sale or starting within 5 min: sync those with no counter, sale gate or gate price; refill cache entries that are missing or about to expire; a missing users:known / catalog:active_ids is rebuilt too
  reload    API, on −1: products whose counter, gate or gate price is missing; background task, at most once per 5 s per process
  repair    reconciliation, every 30 s: a stable drift (the same mismatch 2 s later); never forced while a product is busy
  sweep     scheduler, every 10 s: reservations older than 15 s with no order are freed in place; no pause
  give-back scheduler, every 10 s: release.lua again for every order.failed event of the last 10 min; a repeat does nothing
  users     scheduler, every 60 s (every 10 s while missing): users:known rebuilt from the DB (seed.py adds its users at once); catalog:active_ids every 30 s
  restock   admin, under the same lock: quantity + n in the DB, INCRBY n in Redis, no pause needed
  gate      admin PATCH of is_active / sale_starts_at / price, under the same lock: DB commit, then the sale gate and the gate price
```

The pause key expires by itself after 10 s, so a sync that crashes midway cannot stop the sale; and because every rebuild checks its pause key first, a sync that is slower than that writes nothing. The released set is rebuilt from the failed orders, so a give-back that arrives after the sync, for an order the sync already counted, does nothing.

## 9. Technology Decisions

### Redis Stock Pre-deduction: Why Not a Per-Product Lock?

A lock on `product_id` lets one buyer through at a time. With 1,000 buyers, 100 units and ~5 ms per transaction, buyers queue for the lock and many time out while stock is still left. What needs protecting is one number, not the product, so the purchase path uses a counter: a Lua script checks and decrements `stock:product:{id}` atomically, because Redis runs a script to completion before any other command. Every request runs in parallel. The 900 buyers who miss out get a 422 in about 1 ms, and the DB receives about as many writes as there are units.

**Why Lua and not `GET` then `DECR`?** Two separate commands let two requests both read 1 and both decrement, which is an oversell.

### Redis First, the DB Only When Needed

The purchase path puts the cheapest check that can say no first: the sale window from the cache, then the Lua reservation, and the DB only after Redis has said yes. A DB lookup before Redis, even an indexed one, would take a pooled connection for every buyer: 1,000 buyers for 100 units would make 1,000 queries and queue the losers behind the pool. With Redis first, the 900 who miss out cost the DB nothing. The one remaining read is for a retry of the same request (Lua −3), which is rare and needs the stored order anyway.

### One Purchase per User

An idempotency key stops only the same request being repeated; two tabs, or a bot with ten keys, are ten requests. "Has this user bought it?" followed by an insert is a race, so the Lua script that takes the unit also checks and writes `buyers:product:{id}`, a hash from user to the idempotency key of their reservation. Storing the key lets Redis alone tell a retry of the same request (−3) from a second purchase (−2): a second purchase costs no DB query, and only a genuine retry reads its order. The partial unique index on `(user_id, product_id) WHERE status IN ('pending', 'paid')` is the final guard; failed and refunded orders don't count, so a declined buyer may buy again.

### Idempotency Keys

The client creates a key for each purchase intent before sending, and resends it on every retry; `order_id` cannot do this job, because the server creates it only while processing the first request. Keys are chosen by clients, so they are unique per user, `UNIQUE (user_id, idempotency_key)`: a key reused by another user, by accident or on purpose, creates that user's own order and never returns someone else's. A retry after success gets the order (`202` while it is pending, `200` once it is final). A retry while the first request still runs gets `409 REQUEST_IN_PROGRESS` and tries again. A retry after the order failed gets the failed order, or `SOLD_OUT` if no unit is left by then (it holds a unit in Redis for a few ms while the DB is asked). A retry whose first request died gets the order after a take-over (§9, Lost Reservations). The same key for another product gets `422 IDEMPOTENCY_KEY_REUSED`.

### Giving a Reservation Back

What goes back follows what the DB reported (§8). If the DB had no unit left, Redis was too high, so only the buyer entry is removed and the decrement stays as a correction; if the user already holds an order, only the unit goes back. Two rules make a give-back safe to run late or twice. `INCR` runs only if the counter exists: otherwise a give-back after a Redis restart would create a counter of 1, Lua would stop answering −1, and a product with 50 units in the DB would sell one and show sold out. And the buyer entry is removed only if it still holds this request's key. Give-backs for failed orders are also recorded by order id in `released:product:{id}`, so a redelivered event gives the unit back exactly once; an API give-back is tied to the reservation's `reserving` record in the same way. The set must outlive every redelivery: a sync rebuilds it from the orders that failed within `RELEASED_WINDOW` (24 h, the refund sweep's look-back) and `release.lua` refreshes a 25 h TTL on each give-back, so a redelivered event cannot give a unit back twice because a sync or a Redis restart rebuilt the set with a shorter memory. A redelivery older than the window is a backlog longer than `ORDER_QUEUE_TIMEOUT`, which is already outside the design.

### Keeping Redis and the DB Consistent

Redis is decremented before the DB and given back on failure, so normally it can only fall below the true stock: the worst case is a brief undersell, never an oversell. A few rare cases can leave it above: a commit whose outcome is unknown, a Redis failover. Then the DB's conditional UPDATE refuses the extra sale and the give-back corrects Redis by one. A request that overruns its 2 s bound can no longer do it during a sync: the database cuts the transaction off at the deadline, and the sync's rebuild aborts if its pause has run out. The DB is always the final guard.

Rewriting Redis from the DB is the delicate part. A sync that reads the DB while a reservation sits between Redis and its commit would write a number one too high, because a lock that keeps out other jobs does not keep out buyers. So every sync pauses reservations for the product (`pause:product:{id}`; Lua answers −1), waits 3 s, longer than the bounded DB step, and only then reads the DB and writes counter, buyers and released set in one script. The pause does not stop the payment worker or the expiry job, which commit `failed` orders and restore DB stock at any time, so the read is one `REPEATABLE READ` snapshot: quantity, active orders and failed ids always describe the same moment. With separate reads, a failed order committed between them could be in the `released` set but missing from the quantity, and its late give-back would be ignored for good (a unit lost until reconciliation). With the snapshot, a failure committed after it is repeated by the give-back sweep (its `released` entry was rebuilt without it), so the counter converges. The pause costs buyers 3 s of `503`, so reconciliation syncs only on a stable drift: numbers that still differ 2 s later, with nothing moving, are a real drift and not orders in flight. A sync is never forced just because a sale stays busy: the usual cause of a lasting drift, a reservation orphaned by a crash, is freed by the sweep below without any pause, so a sale of any length has no periodic window of 503. The pause stays for a Redis restart, when every counter must be rebuilt.

### Lost Reservations: Take-over and Sweep

A reservation is two steps, Redis and then the DB, and a request can die between them: a crash, an OOM kill, a rolling deploy, or a Redis blip that makes the give-back fail. The unit and the buyer entry then stay in Redis with no order behind them. The buyer's retry would get `409 REQUEST_IN_PROGRESS` for ever; a new key would get `409 ALREADY_PURCHASED` with an empty My orders; and the unit is lost to the sale until a repair.

So Redis remembers when it took each reservation. `reserve.lua` adds the user to the sorted set `reserving:product:{id}`, scored with Redis's own `TIME` (the clocks of API servers are never compared), and the API removes the user after the order commits or the reservation is given back. Healthy reservations are gone within milliseconds, so the set holds only requests in flight and the dead ones. Two mechanisms read it.

**Take-over.** A retry (−3) that finds no order and a reservation older than 5 s, or none at all, knows the first request is dead, because the DB step is cut off at 2 s. It takes the reservation over with `claim.lua`, a compare-and-swap on the timestamp: of several simultaneous retries exactly one continues into the DB transaction, the others get a 409. The buyer waits about 5 s instead of for ever.

**Sweep.** Every 10 s the scheduler reads the reservations older than 15 s (three times the take-over age, so the two do not fight), asks the DB which of those (user, key) pairs have an order, and for the others runs `free_orphan.lua`, which compares the timestamp again before it removes the buyer entry and returns the unit. It touches one reservation, not the counter, so no pause and no 503 are needed. This covers the buyer who never retries, and the new-key case.

Graceful shutdown (§4) keeps deploys from creating orphans in the first place. The same `reserving` record makes an API give-back happen once, and never after a sync cleared it.

### Lost Give-backs: the Give-back Sweep

The take-over and the sweep above free a reservation that has no order. A different loss has an order: the DB commit of a failed order restored the stock, and the Redis step after it never happened. The payment worker's path is safe, because an exception leaves the offset uncommitted and the redelivery runs `release.lua` again. The expiry job has no redelivery: it commits `failed`, calls Redis once, and the order is never selected again. The unit then stays missing from the counter and the buyer entry stays, so the user gets `409 ALREADY_PURCHASED` with a new key. Reconciliation would eventually repair it, but it syncs only on a drift that stays identical 2 s apart, and a sale with orders always in flight may not offer one before the 10-minute alert.

So the scheduler repeats the step itself: every 10 s it takes the `order.failed` events of the last 10 minutes and runs `release.lua` with each order id. That script already acts once per order (the `released` set), only recreates nothing, and removes a buyer entry only if it still holds that order's key, so a repeat is free of side effects and a user who has meanwhile bought again is untouched. Cost: one cheap script per recent failure per run. A give-back lost for more than 10 minutes falls back to reconciliation.

### Known Users and Products: Refused from Redis

A reservation takes a unit before the DB can say the user exists. With the foreign key as the only check, a stream of made-up `X-User-Id` values would each hold a unit for the length of a DB round-trip, and with 1 unit left a real buyer would be told `SOLD_OUT` while the unit sat with a fake one. The same stream of made-up product ids would each miss the cache and cost a lock and a DB read. So both are decided before the script, from Redis: `users:known` is a set rebuilt every 60 s from `users` (there is no user-creation endpoint, and the seed script adds its users at once), and the product id must be in `catalog:active_ids`, a set that the scheduler rebuilds every 30 s and an admin write updates at once (`SADD` / `SREM`), so a new product appears and a stopped one disappears immediately. Neither lookup touches the DB. A missing `users:known` or `catalog:active_ids` after a Redis restart answers `503 STOCK_NOT_READY` and triggers a reload (the 10 s warm-up rebuilds a missing set too, so the gap is seconds, not a refresh period), because falling back to the DB would put every fake id back on it. In production the same job is done by authentication at the gateway (§13); this check is the stand-in that keeps the invariant "a rejected buyer costs no DB query" true for ids that do not exist. A rebuild that read the DB just before an admin write can show the old set for up to 30 s; that only lets a request pass the cheap first check, and the cached product, the gate and the order transaction still decide whether the sale is open.

### The Sale Gate: a Stale Cache Must Not Decide

The product cache is stale-while-revalidate. A background refresh that read the DB just before an admin write can store the old entry after the admin's delete, and a lost delete does the same. If the cache alone decided whether a sale is open, `is_active = false` would not stop the sale at once, and a postponed start would let early buyers in. So three layers decide, each fresher and dearer than the one before. (1) The cached product answers a fast 404 or 422 before Redis is touched. (2) The sale gate `sale:product:{id}`, read inside `reserve.lua` with Redis's clock, holds the start in epoch ms, or −1 when stopped. The admin `PATCH` writes it after its DB commit and under `lock:stock-sync`, so a sync cannot overwrite it with an older value; a sync writes it for the products it loads, and a missing gate answers −1 like a missing counter. It is kept apart from both the catalog cache and the counter. (3) The order transaction already reads the product row for its price; it now reads `is_active` and `sale_starts_at` in the same statement, at no extra query, and gives the reservation back if they say no. The gate keeps a stopped sale at zero DB queries: without it, every buyer who passed a stale cache would reach the DB, one at a time, because each refused reservation hands its unit to the next buyer. The DB check stays as the backstop for a lost gate write. The gate and the countdown use one clock: `server_time` in product reads and in `422 SALE_NOT_STARTED` bodies is read from Redis `TIME` too, so a client that enables Buy at `sale_starts_at` is not refused by a clock that disagrees. The order transaction can only compare with the DB's `now()`, a third clock, so its `sale_starts_at` re-check refuses only when `now()` is more than `SALE_CLOCK_SKEW_MS` (default 500) before the start. It is a backstop for a wrong gate or cache, so the tolerance lets nobody in early on the normal path, and it keeps a buyer who waited for `server_time` from a `422` caused by a few milliseconds of skew.

**The price is part of the gate.** A price check that happens only in the order transaction costs a unit and a DB query for every request with a wrong `expected_price`: after an admin price change every stale client would do it, and a bot with valid accounts could do it on purpose, so honest buyers would see a false `SOLD_OUT` while units are held for a moment. So `price:product:{id}` holds the price as text, written like the sale gate (by the admin `PATCH` after its commit, under the sync lock, and by every sync), and `reserve.lua` compares it with the normalised `expected_price` before it takes a unit (−6). The cached product is not used for this: it can be stale in either direction. The transaction's price check stays as the backstop for a lost gate write.

### Redis Without Persistence

Redis runs without persistence. An RDB snapshot reloaded after a crash can be a minute old, and Lua cannot tell; an empty Redis answers −1 and triggers a reload from the DB. Nothing that involves money lives only in Redis: payment results are in PostgreSQL (below).

### Redis Memory: `noeviction`

Counters, buyer hashes, the sale gate, pause keys and locks share one Redis with the caches. An `allkeys-*` policy could evict a buyer hash (one person buys twice, until the DB index refuses the second order) or a counter; a `volatile-*` policy could evict a pause key or a lock, because they carry TTLs. So Redis runs with `noeviction`: nothing is ever dropped, and if memory runs out a write fails with an OOM error, which the API answers with `503 SERVICE_UNAVAILABLE` before anything is reserved. To keep that from happening: every cache key has a TTL; `maxmemory` is set below the container's limit with room for the buyer hashes (on the order of 100 bytes per buyer); `/health` reports `degraded` above 70%. The cache reads its own connection setting (`CACHE_REDIS_URL`, by default the same instance), so the day it needs `allkeys-lru`, its own CPU or its own size, it moves to a second Redis by configuration. That second instance is not built now: it is one more service to run and watch, and one more way to fail, for a cache that is small here.


### Where the Distributed Lock Is Still Used

Syncs and restocks take `lock:stock-sync` (`SET NX PX` with a random token, released by a Lua script that checks the token): two writers would corrupt the counters, and a restock interleaved with a sync would count its units twice. Catalog rebuilds take `lock:cache:product:{id}`, so one request queries the DB for an entry; the rebuild of an id set takes `lock:cache:ids`. The purchase path takes no lock.

### Sale Start vs. Missing Stock

"Not started" is a business state known in advance; a missing counter during a sale is a server fault. They get different answers. `422 SALE_NOT_STARTED` carries `sale_starts_at` and `server_time`, so the client counts down. `503 STOCK_NOT_READY` with `Retry-After: 2` means retry shortly, and also triggers a reload. A 5xx for "not started" would page the on-call at every sale start and invite clients to retry in a loop. Keeping the window on the product also lets the counter load minutes ahead without letting anyone buy.

### Redis Cache: Why Not In-Process?

An in-process LRU cache (Python `functools.lru_cache`) is per worker. With several FastAPI workers or replicas, every worker keeps a stale copy after a product update. Redis is shared by all processes, and one delete reaches them all.

### Catalog Cache: Metadata Only, Stock from the Counter

Stock changes every few milliseconds during a sale, so a cached stock figure is almost always wrong, while reading it from the DB on every view defeats the cache. The two are split by how often they change: metadata (name, price, description, sale start) changes only on an admin write and is cached; stock is read from `stock:product:{id}`, the same counter that takes reservations. A product page costs one cache read plus one `MGET`, and no DB query while the cache is warm. `status` is derived on each read from the sale start and the counter.

### Cache Stampede

Three pile-ups can hit the DB. **Many keys at once:** keys warmed together go stale together; ±10 s on each soft TTL spreads them over 20 s. **Many requests on a stale key:** the stale entry is still served while one request, holding the single-flight lock, refreshes it in the background, so no reader waits on the DB however slow it is; an entry disappears only after 10 minutes without a refresh. **Many requests on a missing key** (first read, or after an admin write): one request rebuilds it while the others wait 50 ms and read again, up to 3 times, then read the DB themselves, so no one is stuck. That 150 ms is between processes only. Inside a process, the requests for a missing entry share one load: the number of DB queries then depends on the number of processes, not on how slow the DB is. Time limits (1 s for a waiting request, 10 s for the read) only decide how long a buyer waits before an error, and the 2-connection cap keeps many missing products from starving order placement. The load path never stores over an entry that exists, so a read that began before an admin write cannot undo it. `GET /products` takes its ids from the set `catalog:active_ids` (§4).

### Order Status Cache

The purchase path keeps losing buyers away from the DB, but every winner then polls their order once a second until it is final. 10,000 buyers waiting on payment would send 10,000 reads a second into the same connection pool that the order transactions and the payment worker need, and order transactions waiting for a connection would overrun their 2 s bound. So `GET /orders/{id}` reads a JSON copy of the order from `order:{order_id}`: one Redis `GET` of a few microseconds. 10,000 polls a second use about a tenth of what one Redis node serves, and the DB sees at most one read per pending order every 5 s.

The DB remains the only source of truth; the copy is for display. Redis and the DB cannot be written in one transaction, so the design accepts a short lag and bounds it. **Writers delete, readers fill:** a status change commits, then deletes the key; the next poll misses, reads the DB and stores what it found. Two writers can change one order close together (the expiry job sets `failed`, then a late charge sets `refunded`); if both wrote the copy, their writes could reach Redis in the wrong order and leave the older status for good, whereas deletes can arrive in any order. **Every copy expires:** 5 s while pending, 30 s for `failed`, 1 h for `paid` and `refunded`, which no longer change. If a delete is lost (Redis blips just after the commit), or a poll stores a pending copy just after the delete, the buyer sees `pending` for at most 5 s more. Nothing decides anything from the copy: the worker, the expiry job and refunds read the DB, so a stale copy can delay what the buyer sees, never what happens to their money or the stock.

With Redis down, polls read the DB, bounded by the pool; past 1 s waiting for a connection they get `503` and retry later. Orders are not being taken then anyway (no Redis, no reservation), so the pool is free for these reads. Redis restarts empty, and each order costs one DB read to fill again.

### The Price the Buyer Saw Is the Price Charged

The client sends `expected_price`, the price it showed. The order transaction reads the price from the DB; if it differs, the order is refused with `409 PRICE_CHANGED` and the new price, so no buyer is charged a price they did not see. The first check is in `reserve.lua`, against the gate price, so a wrong price holds no unit and costs no DB query; the transaction's check is the backstop. Otherwise it is stored as `orders.unit_price`, and the payment worker charges that even if the admin changes the price later.

### Kafka: Why Not a Task Queue?

A task queue such as Celery delivers work: once a worker acknowledges a task, it is gone. The order pipeline publishes events: `order.paid` is read by several independent consumers (fulfillment, email, analytics), and after a bug fix a consumer can rewind its offset and process again. Kafka keeps its log for the retention period (7 days here), so both come built in, and consumers scale by joining a group. RabbitMQ with durable queues and persistent messages also survives a broker restart; what it lacks here is replay and independent readers of one stream without a queue each.

### Kafka Delivery: At-least-once + Idempotent Consumer

With auto-commit, offsets are committed on a timer whatever the worker has done: a crash can skip an event (the order stays `pending`, its unit held) or repeat one, and timing decides which. With manual commit after processing, an event is never lost but may be processed twice. Kafka's exactly-once covers only Kafka-to-Kafka pipelines; this worker writes to PostgreSQL and Redis and calls a payment service, so the design is **at-least-once delivery + idempotent consumer = effectively-once**.

Each side effect is safe to repeat. The payment call uses `order_id` as idempotency key. Status changes use `WHERE status = 'pending'`, and the stock restore, the event row and the outcome's outbox row are written in that same transaction, only if it changed a row. The Redis give-back acts once per order. A redelivered event therefore re-publishes nothing; one for an order that already failed only repeats the give-back, which is how a give-back lost in a crash still happens. Events of one partition run side by side (up to 5), because orders do not depend on each other and one at a time let a single payment in back-off (up to ~5 s) delay every order behind it: with the default timeout rate, about one run in eight of 100 orders missed the 10 s target however fast the machine. Kafka keeps one offset per partition, so the worker commits only up to the first event still running: a committed offset still means every earlier event is done. Events finished beyond it are delivered again after a crash or a rebalance, which the guards above make harmless. Two events of one order (the relay can publish a row twice) run one after the other.

The worker tells two kinds of failure apart before it sends anything to `orders.dlq`. A **transient** error (PostgreSQL, Redis or Kafka unreachable or timing out, pool exhausted, deadlock, serialisation failure) says nothing about the event: the worker commits nothing and retries the same event with back-off (1 s doubling to 30 s), so the partition waits for the outage and no healthy event is lost. Sending these to the DLQ would turn a ten-second DB blip into hundreds of orders that expire ten minutes later and are refunded. Only an error that is not transient is retried 3 times (1 s, 2 s, 4 s) and then sent to the DLQ, because repeating a bug does not help and one poisoned event must not block its partition. A long outage still ends in expiry by the 10-minute clock for orders already started, which is the intended net.

### Simulated Payment

Declines are final and timeouts are retried, so with the default rates about 12.6% of orders fail: 0.1 × (1 + 0.2 + 0.2² + 0.2³) decline, plus 0.2⁴ that time out four times. The simulator stores only final results; if it stored a timeout, every retry would replay it and 30% of orders would fail. `timeout_after_charge` records a success in `payments`, then times out: the retry returns the stored success and the order is paid once, which is what the payment idempotency key is for. A refund marks a recorded success refunded and is idempotent too.

### Payments Are Recorded in PostgreSQL

A payment result is money, so it cannot live only in Redis, which runs without persistence. Every final result of a charge goes into `payments`, keyed by `order_id`, with `INSERT … ON CONFLICT DO NOTHING RETURNING`. The first final result wins; a second worker that decided differently (after a rebalance two workers can hold one order) reads the winner and uses it; a Redis restart loses nothing. Before, a `timeout_after_charge` followed by a Redis restart gave the retry a fresh attempt that could be a decline: the order failed, the buyer had been charged, and no record showed it. In the demo the simulator stands in for the provider and writes this table as the provider's idempotency store; with a real provider the table is still our ledger of what it said and what we refunded. A refund is an update of the same row (`succeeded` → `refunded`) guarded by its status, so it repeats safely. The refund sweep covers what no redelivery will fix: a charge whose order is `failed` (an event sent to the DLQ after the charge, an expiry that raced the charge) is refunded within a minute. This is the answer to "where is the record of what we charged?"

### Transactional Outbox

Placing an order writes to two systems, PostgreSQL and Kafka, which share no transaction. Commit-then-publish loses the event if the process dies in between (the order stays `pending`, its unit held); publish-then-commit can announce an order that was rolled back. The outbox makes it one write: the event is a row inserted in the same transaction as the order, and a separate relay publishes it. If an order exists, its event exists. The relay can publish a row twice (crash after sending, before marking), which the idempotent consumer absorbs. The payment worker writes its outcome events the same way. Side effects: the API never calls Kafka, so it is faster and keeps taking orders while Kafka is down.

The relay sends a whole batch before awaiting acknowledgements and marks it with one UPDATE, so throughput is bound by Kafka, not by one round-trip per event; it loops without sleeping while batches are full. The backlog stays bounded: a failed order's unit is sold again, so a unit is ordered about 1.14 times on average, and 10,000 units make ~11,400 orders and ~23,000 outbox rows, seconds of relay work.

### Outbox Ordering

Kafka orders events only within a partition, and the topic key is `order_id`, so the events of one order share a partition. The outbox is the weak point: with two relays on `FOR UPDATE SKIP LOCKED`, relay B can publish `order.refunded` before relay A publishes the `order.failed` of the same order. So there is one relay instance and an idempotent producer (`acks=all`, `enable_idempotence`: retries never duplicate or reorder inside a partition), and consumers do not depend on arrival order. An order's status only moves forward, by rank: `pending` 0 < `paid` or `failed` 1 < `refunded` 2. A consumer applies an event only if its rank is above the status it has already recorded for that `order_id`, so a `refunded` that arrives before the `failed` leaves `refunded`, and the late `failed` is ignored. To run several relays, give each the rows with `hash(key) % N` equal to its number, so one order's rows stay on one relay (§13).

### Outbox Failure Handling

Errors are split as in payment. **Retriable** ones (Kafka down, timeouts, an unknown topic; aiokafka marks them `retriable`) roll the batch back untouched and back off 1 s → 30 s, and the relay then catches up on its own. Counting attempts would be wrong: a short outage would mark the whole queue failed. **Non-retriable** errors that belong to one message (too large, cannot serialise) give that row `failed_at` at once, so it cannot block the rows behind it. When every row of a batch fails the same way, the cause is the system, not the rows: nothing is marked, the relay backs off and alerts. Topics are created explicitly with auto-creation off, so a typo cannot create a new topic.

A failed row needs an operator: fix the cause and clear `failed_at` to requeue it, or let the expiry job fail the order. A crashed relay loses nothing: its transaction rolls back, Docker restarts it, and the rows are picked up again. An outbox hides outages, because the API still answers 202 while Kafka is down, so lag is watched: normally ~0.1 s; above 60 s, or with any failed row, `/health` reports `degraded`.

### Pending Orders Expire

A pending order holds a unit. If its event can never be processed (sent to the DLQ, or its outbox row failed), the unit would be held forever and the buyer could never buy again. So the scheduler fails such orders with reason `expired`, through the same compensation as a decline.

The clock must measure processing, not waiting. Payments run 5 at a time per partition: at about 1 s per payment (a real provider; the simulator averages ~0.33 s, §4), 6 partitions settle ~18,000 orders in 10 minutes, so in a sale of 50,000 units a clock started at publishing would expire thousands of orders that were simply queued. Instead the worker stamps `payment_started_at` when it starts on an order, and the order expires 10 minutes after that, which no healthy payment comes near (retries end within ~4 s). An outbox row that failed starts the clock with its `failed_at`. When the worker sends an event to the DLQ it stamps `payment_started_at` itself, so that order expires 10 minutes later like any other. What remains is an event that never reached the worker (lost, or unreadable even for the DLQ step): a wide net, `ORDER_QUEUE_TIMEOUT`, 3 hours after publishing with no start. It is a setting because it must exceed the longest backlog: at ~18,000 orders per 10 minutes, a sale of 100,000 units queues for about an hour, and 3 hours covers about 320,000 orders; a bigger sale needs more partitions and workers first (§13). Time in Kafka never counts, so neither a Kafka outage nor a backlog expires anyone; the backlog itself raises an alert at 5 minutes, and a started payment still pending at 2 minutes raises one too. If a charge lands after the expiry, the worker's `paid` update finds no pending row and refunds it.

### Why No Version Column or `SELECT FOR UPDATE`

The conditional `UPDATE … WHERE quantity >= 1` reads and writes in one atomic statement, so it already does the job of optimistic locking. A version column or an explicit row lock would add round-trips without adding safety; `CHECK (quantity >= 0)` backs it up. It runs last in the order transaction, so the one hot row is locked only between it and the COMMIT.

## 10. Error Handling & Edge Cases

### Buying

| Scenario | Detection | Recovery |
|---|---|---|
| Two buyers, last unit, same moment | Lua check-and-decrement | One gets 202; the other gets 422 `SOLD_OUT` at once |
| 1,000 buyers for 100 units | Lua returns 0 for 900 of them | 422 from Redis; no DB query for them |
| Order before the sale starts | `sale_starts_at` from the cache | 422 `SALE_NOT_STARTED` with the start and `server_time`; Redis untouched |
| `X-User-Id` in capital letters | Parsed and normalised before Lua | The same user as the lowercase form; no second reservation |
| Admin stops the sale or moves its start while the cache is stale | Gate in Lua (−4 / −5); else `is_active` / `sale_starts_at` in the transaction | 404 / 422 with nothing reserved, or the reservation given back |
| The first request dies; the buyer retries with the same key | −3, no order, reservation older than 5 s | `claim.lua`: one retry continues into the DB step; the others get 409 |
| One user, many tabs or a bot, different keys | Buyer hash in Lua (−2) | The first reserves; the rest get 409 `ALREADY_PURCHASED` with no DB query; the partial unique index is the backstop |
| Same request sent twice (double click, retry, lost response) | Buyer hash holds the same key (−3) | Read by (user_id, key): the order (202, or 200 once final), or 409 `REQUEST_IN_PROGRESS` while the first still runs |
| Retry after the first order failed | Buyer entry gone; insert hits the key | Give back; the failed order (200), or 422 if no unit is left |
| Same key for another product | Insert hits the key; product differs | Give back; 422 `IDEMPOTENCY_KEY_REUSED` |
| Same key from another user | Keys are unique per user | Two separate orders; nobody sees another user's order |
| Someone else's order id | Owner check | 404 |
| Price changed after the buyer saw it, or a wrong `expected_price` sent on purpose | `expected_price` ≠ gate price in Lua (−6); else ≠ DB price in the transaction | 409 `PRICE_CHANGED` with the new price; from Lua nothing is reserved and no DB query runs; from the transaction (lost gate write) the reservation is given back |
| Unknown `X-User-Id` | Not in `users:known` | 401 before Redis stock is touched; 0 DB queries. A flood of made-up ids holds no unit (a user created after the last refresh falls through to the foreign key: give back, 401) |
| Unknown or stopped product | Not in `catalog:active_ids`, or the cached product says inactive | 404 before Redis stock is touched; made-up product ids cost no DB query |

### Redis and the Database

| Scenario | Detection | Recovery |
|---|---|---|
| Redis reserved, DB transaction fails | Exception in the DB step | Give back as §8 prescribes; 503 or the matching 4xx |
| COMMIT outcome unknown (timeout or connection lost) | Error after the COMMIT was sent | Keep the reservation, 503. The retry finds the order by its key; without one, the take-over or the sweep recovers the unit. Giving it back instead could tell a buyer `SOLD_OUT` while their order exists and will be charged |
| DB slower than 2 s | Timeout on the DB step | Before the COMMIT: rollback, give back, 503. During it: keep the reservation, 503 |
| Redis says a unit is left, the DB has none | Conditional UPDATE changes 0 rows | 422; only the buyer entry goes back, which corrects Redis by one |
| User holds an order the buyer hash lost | Unique (user_id, product_id) on insert | Unit goes back; buyer entry points at that order; 409 |
| App crashes between the reservation and the DB | A `reserving` record without an order | Undersell only, never oversell; a retry takes over after 5 s, or the sweep frees it after 15 s (no pause) |
| Rolling deploy mid-sale | SIGTERM | In-flight requests finish (up to 10 s), so no reservation is stranded |
| Counter missing during the sale (Redis restart) | Lua returns −1 | 503 `STOCK_NOT_READY` + `Retry-After`; the API triggers a sync; Redis restarts empty, never stale |
| `users:known` or `catalog:active_ids` missing (Redis restart) | `EXISTS` is 0 | 503 `STOCK_NOT_READY` and a reload; the 10 s warm-up rebuilds it; never a DB lookup per request |
| Give-back after Redis lost the counter | `EXISTS` check in `release.lua` | No `INCR`; the reload from the DB counts the unit |
| Sync while orders are in flight | Pause flag + 3 s wait; the DB cuts every transaction off at 2 s; rebuild aborts if its pause is gone | The sync never writes a number above the DB |
| Late give-back after a sync counted it | `released` set (worker) or the cleared `reserving` record (API) | Ignored, so the unit is not counted twice |
| Redis give-back lost after the DB commit of a failed order (expiry job, Redis blip) | `order.failed` event younger than 10 min whose `release.lua` has not run | The give-back sweep runs it again within ~10 s; the `released` set makes a repeat harmless |
| Restock during the sale | Admin endpoint | `INCRBY` under the sync lock; reservations in flight are kept |
| Redis memory full | `noeviction`: OOM error on a write | 503 `SERVICE_UNAVAILABLE` before anything is reserved; nothing evicted; `/health` was `degraded` from 70% |
| Redis down | Connection error | Orders get 503 `SERVICE_UNAVAILABLE`, with no DB fallback: every losing buyer would become a DB query. Product reads and order status polls use the DB, capped by the connection pool |
| DB down | Connection error or timeout | Give back; 503 within 2 s. Product reads keep working from the cache |

### Payment and Events

| Scenario | Detection | Recovery |
|---|---|---|
| Payment worker crashes mid-event | Offset not committed | Redelivered after restart; idempotent steps make it safe |
| Crash after the charge, before the DB update | Redelivery, order still `pending` | The `payments` row holds the success: charged once, also after a Redis restart |
| Crash after the failed commit, before the Redis give-back | Redelivery, order `failed` | Give-back runs again, once (released set); the buyer can buy again |
| Crash after the paid commit | Redelivery, order `paid` | Outcome already in the outbox: commit, nothing else |
| Payment declined, or timeouts exhaust the retries | Simulator result | Saga: `failed` with reason, DB stock, then Redis; the buyer may buy again |
| Event fails on every attempt (bug, bad data) | Unexpected exception, 3 retries | `orders.dlq`, acknowledged, then committed; the worker stamps `payment_started_at`, so the order expires 10 min later (`ORDER_QUEUE_TIMEOUT`, 3 h, only for an event that never reached the worker) |
| DB, Redis or Kafka down or timing out while the worker handles an event (transient error) | Connection or timeout error | No commit, no DLQ; the same event is retried with back-off 1 s → 30 s; `/health` degraded after 60 s; the order is processed after recovery |
| DLQ write fails (broker down, timeout) | Producer error or no ack | No commit; the event is redelivered and tried again, so it is never lost |
| Order pending too long | Expiry job | Alert 2 min after its payment started; `failed` (`expired`) at 10 min; unit back on sale |
| Payment backlog in a large sale | Orders published but not started for 5 min | Alert; orders keep waiting and none expires; add partitions and workers (§13) |
| Charge lands after the expiry | `paid` update changes no row; the order is `failed` | Refund; status `refunded` |
| Charge recorded, order `failed`, no event left to redeliver (DLQ after the charge) | Refund sweep: `payments` `succeeded` ⋈ `orders` `failed` | Refunded within a minute; both rows `refunded` |
| Two workers decide one order's payment (rebalance) | `ON CONFLICT DO NOTHING` | The first result wins; the other uses it |
| Outcome events arrive out of order | Rank rule in the consumer | The highest status stays; a late older event is ignored |
| The scheduler dies | Heartbeat older than 3× its interval | `/health` `degraded`; Docker restarts a crashed container |
| Kafka down | Retriable errors; outbox lag grows | Orders still accepted; relay backs off and catches up; `/health` degraded; nothing expires |
| Topic missing or misconfigured | Whole batch fails alike | Nothing marked failed; back off and alert |
| One outbox row can never be sent | Non-retriable error for that message | `failed_at`; queue keeps moving; operator requeues it, or the order expires |
| Outbox relay crashes | Process exits | Rollback, Docker restart, rows re-sent (duplicates absorbed by the consumer) |

### Caches

| Scenario | Detection | Recovery |
|---|---|---|
| Status changed, deleting the order copy fails | Error after retries, logged | The old status is shown until the copy expires: ≤ 5 s for pending, ≤ 30 s for failed |
| A poll stores a pending copy just after the delete | Race between read and write | Same bound: the copy expires within 5 s |
| Expiry and a late charge change one order close together | Two writers | Both only delete the copy; the next read takes the final status from the DB |
| Hot entry goes stale during the sale | Soft TTL passed | Served stale; one background refresh |
| Entry missing (first read, Redis restart) | Cache miss | Single-flight rebuild: at most one DB query per API process; other requests wait for it |
| Entry missing and the DB slow | A request waits 1 s | `503` with `Retry-After`, nothing reserved; the load goes on (dropped after 10 s) |
| Entry about to expire with no traffic | TTL below 30 s at a warm-up | The scheduler rebuilds it (products on sale or starting within 5 min) |
| Many entries go stale together | Same warm-up time | ±10 s jitter on the soft TTL |
| Counter missing when the catalog is read | `MGET` returns null | `available: null`; no DB fallback |
| Admin changes a product | `PATCH` | New entry written over the old one; orders still use the DB price |

## 11. Testing Strategy

### Unit Tests

- [unit] `reserve.lua`: 1, 0, −1 (missing counter, missing gate, paused), −2, −3 with its age, −4 (gate −1), −5 with the start, −6 (price ≠ gate price: nothing reserved, counter unchanged), −1 for a missing gate price; the reservation time comes from `TIME`. `release.lua`: each mode; no `INCR` on a missing counter; buyer removed only for its own key; a second release of the same order does nothing; an API release without its `reserving` record does nothing. `claim.lua`: too young → 0; two concurrent calls → exactly one 1; sync pause set → −1; no record but the buyer entry holds the key → exactly one 1. `free_orphan.lua`: acts only if the timestamp is unchanged
- [unit] Give-back decision for each DB outcome in §8: Redis action and response
- [unit] Idempotency: retry after success, in progress, after failure, key reused for another product, same key from another user
- [unit] Errors: validation errors are 400; every error body has a `code`
- [unit] Saga: stock restored in the DB and Redis exactly once, even when the event is redelivered
- [unit] Worker failures: a transient error (connection, timeout, pool, deadlock) → no commit, no DLQ, retried with back-off; any other error → 3 retries (1 s, 2 s, 4 s), then the DLQ with the ack before the commit. `release.lua` sets the 25 h TTL on `released`
- [unit] Payment simulator: decline not retried; timeout retried and not recorded; `timeout_after_charge` ends paid with one charge; forced outcome; header ignored without `DEMO_MODE`; refund idempotent. `payments`: two concurrent decisions for one order → one row, both callers use it; results survive a `FLUSHALL`
- [unit] `X-User-Id`: upper-case and lower-case are one user; a non-UUID → 400; missing → 401. Admin key compared with `hmac.compare_digest`
- [unit] Rank rule: `refunded` then `failed` leaves `refunded`; `failed` then `refunded` leaves `refunded`; a repeat changes nothing
- [unit] `/health`: `degraded` for a heartbeat older than 3× its interval, ok within the 2 min start-up grace; `degraded` above 70% Redis memory
- [unit] Catalog: fresh, stale and missing entries; status `upcoming` / `on_sale` / `sold_out`; `available: null`; soft TTL within 50–70 s
- [unit] Order status cache: hit, miss and fill; TTL by status; owner check on the copy (another user → 404); every status change deletes the copy and never writes it
- [unit] Expiry rules: 10 min after `payment_started_at` or `failed_at`; `ORDER_QUEUE_TIMEOUT` (3 h) after publishing without a start; an order waiting in Kafka is never expired; an event sent to the DLQ stamps `payment_started_at`
- [unit] Outbox relay: retriable error marks nothing; one bad message fails only its row; a batch failing alike marks nothing; a full batch loops without sleeping
- [unit] Redis lock helper: acquire, release, expiry, token mismatch
- [unit] Kafka message serialisation and deserialisation
- [unit] Known users and products: a user outside `users:known` → 401 and a product outside `catalog:active_ids` → 404, both with no DB query and no Redis stock change; `users:known` or `catalog:active_ids` missing → 503 `STOCK_NOT_READY`, and the 10 s warm-up rebuilds it; a set is rebuilt without a moment when it is empty; a missing set is told from a non-member (`EXISTS`); an empty catalog still answers 404, not 503 (sentinel member); an admin `POST` adds the id and a `PATCH` with `is_active=false` removes it at once
- [unit] Give-back sweep: a failed order whose give-back never ran is given back once; a second run changes nothing; a user who bought again with another key keeps the new buyer entry; an order older than 10 min is ignored

### Integration Tests

- [int] 100 asyncio tasks buy a 1-unit product → exactly 1 order; Redis counter and DB quantity both end at 0
- [int] 1,000 buyers, 100 units → 100 orders, and the 900 rejections run 0 DB queries (statement counter)
- [int] One user, 10 concurrent orders with 10 keys → 1 order and 9 × 409 `ALREADY_PURCHASED`
- [int] Same key twice in a row → the same order; twice at once → 202 and 409 `REQUEST_IN_PROGRESS`, whose retry gets the same order
- [int] Same key from two users → two orders; reading another user's order → 404
- [int] Order before `sale_starts_at` → 422; counter unchanged
- [int] Price changed after reading → 409 `PRICE_CHANGED` from Lua, nothing reserved, 0 DB queries; delete the gate price key as well → the transaction re-check gives the unit and buyer entry back
- [int] Delete the counter mid-sale → 503, sync, orders resume. `FLUSHALL` mid-sale → buyers restored, nobody buys twice, and `users:known` and `catalog:active_ids` are back within ~10 s
- [int] Stop a product while its cache entry is stale (restore the old entry after the `PATCH`) → 404 from the gate with 0 DB queries; delete the gate key as well → the transaction re-check gives the reservation back. Postpone `sale_starts_at` → early buyers get 422
- [int] Kill the API between the Lua call and the DB step → a retry with the same key gets `409 REQUEST_IN_PROGRESS`, then after 5 s the order (two simultaneous retries → one order). A buyer who never retries and a new key → `409` until the sweep frees the reservation (≤ ~25 s), then a new purchase works; the counter ends equal to the DB
- [int] A slow transaction (`pg_sleep`, a held row lock) → cut off at the deadline by `statement_timeout`; nothing commits after it; the sync that follows never writes above the DB
- [int] Sync batch whose pause key expires before the rebuild → it writes nothing and runs again
- [int] `timeout_after_charge`, `FLUSHALL`, redelivery → one charge, the order `paid`. An event sent to the DLQ after the charge → the order expires, the refund sweep refunds, both rows `refunded`
- [int] Fill Redis memory → orders get 503 and no key is evicted. Stop the scheduler → `/health` reports `degraded`. SIGTERM during a burst → every in-flight request ends with an order or a clean 503, no orphan. Make the DLQ write fail → no commit, the event comes back
- [int] Sync while 200 orders are in flight → Redis never ends above the DB
- [int] Sync while the worker commits a failed order between the sync's reads (hook between the statements) → the counter ends equal to the DB after the give-back sweep; the sync's reads run in one `REPEATABLE READ` transaction
- [int] Kill the app between the Redis reservation and the DB write → reconciliation repairs the counter
- [int] `X-Simulate-Payment: decline` → `failed` with reason, stock back in the DB and Redis, the same user buys again
- [int] Expire an order with Redis down for the give-back, then bring Redis back → within ~10 s the counter is up by one and the buyer entry is gone, with no sync and no pause; the same user buys again with a new key
- [int] 5,000 requests a second with random user ids and random product ids against the 1-unit product while a real buyer orders → the real buyer gets `202`, the flood gets 401 / 404, and the statement counter shows 0 DB queries for the flood
- [int] 100 orders on the default simulator latency → 95% final within 10 s, all within 30 s
- [int] A payment that hangs holds no other order; the worker is killed with it unfinished → it is delivered again, and every order is charged once
- [unit] Worker commits: nothing past an event still running, a bounded number in flight, two events of one order never together
- [int] Kill the worker between the failed commit and the Redis give-back → after redelivery, given back exactly once
- [int] Deliver the same `order.created` twice → one charge, one status change, outcome event present
- [int] Event sent to the DLQ after the payment started → the order expires (short timeout in tests), unit back; a charge that lands later is refunded
- [int] Pause the payment worker past the expiry timeout with orders waiting, then resume → none expired, all paid or failed; the backlog alert fired
- [int] 1,000 pending orders polled every second → about 200 DB reads/s; 0 once all are final. Make the delete fail after a status change → the old status is served for at most 5 s
- [int] Redis down → `GET /orders/{id}` still answers from the DB
- [int] Stop Kafka, place orders (all 202), start Kafka → every order paid or failed, none expired; lag back to ~0
- [int] Oversized outbox payload → `failed_at`, rows behind it still published; missing topic → nothing marked failed
- [int] 1,000 concurrent reads of a missing entry in one process → 1 DB query, also when the query is slow; missing entries of many products hold at most 2 connections; with the DB slowed to 2 s, reads of a stale entry still answer in milliseconds
- [int] Change a product's price after ordering → payment charges the order's `unit_price`
- [int] 1,000 requests from 1,000 known users with a wrong `expected_price` against a 100-unit product, while a real buyer with the right price orders → the flood gets 409 with 0 DB queries and the counter never moves; the real buyer gets `202`; after an admin `PATCH` of the price the old price is refused from the next request on
- [int] A take-over (retry older than 5 s) while a sync pause is set → 503 `STOCK_NOT_READY` and no DB step; after the pause the take-over succeeds, with its 2 s counted from the claim
- [int] DB down for 20 s (then Redis down for 20 s) while 100 orders are in flight → no event goes to `orders.dlq`, no offset is committed meanwhile, and every order ends paid or failed after recovery
- [int] `FLUSHALL`, sync, then redeliver the `order.created` of an order that failed 2 h earlier → its unit is not given back a second time
- [int] A buyer entry with no `reserving` record and no order (delete the record by hand) → a retry with the same key takes it over and gets an order, not `409 REQUEST_IN_PROGRESS` for ever

### Load Test

- [load] k6: 1,000 seeded users, 1 product with 100 units, 500 req/s for 30 s → no oversell; at most 1 active order per user; every order final within 30 s; Redis = DB after one reconciliation pass; rejection p99 < 10 ms; no 5xx
- [load] k6 soak: 10 minutes, a product with 5,000 units, 100 req/s, the API container restarted twice → no oversell; no 5xx other than during the restarts, and none from a sync; every request that got `409 REQUEST_IN_PROGRESS` ends with an order or a definite answer within 10 s; no `reserving` entry older than 15 s at the end. (The 30 s run cannot see a 2.5 minute effect)

## 12. Build Roadmap

`[must]` in §4 means the design needs the item; it does not say when it is built. Build in three tiers, so a demonstrable system exists after each and the project can stop at any of them. The weeks below are the order of work; inside each week, do its Tier 1 items first.

- **Tier 1, the core:** the Docker stack, schema, product endpoints, `reserve.lua` / `release.lua`, the order transaction with the give-back table, the outbox and relay, the payment worker with the Saga, and the 100-task race and 1,000-buyer tests.
- **Tier 2, hardening:** the sale gate with its price, take-over and the lost-reservation sweep, the sync with pause and reconciliation, `users:known` / `catalog:active_ids`, the order status copy, the give-back sweep, pending-order expiry, the refund sweep, DLQ with error classification.
- **Tier 3, operations:** heartbeats and `/health` detail, outbox cleanup, alerts, the k6 load test and soak, the README.

If time runs short, cut from Tier 3 upward; never cut a Tier 1 invariant.

#### Week 1 — Infrastructure & Skeleton

- `docker-compose.yml`: api, payment-worker, outbox-relay (one instance), scheduler, Postgres, Redis (no persistence, `noeviction`, `maxmemory`), Kafka (KRaft, single node, no ZooKeeper), kafka-init; `restart: unless-stopped`, `stop_grace_period`, an API healthcheck, named volumes for Postgres and Kafka (Redis has none, by design)
- Alembic migrations for all 7 tables (including `payments`) and their indexes, including `sale_starts_at`, `failure_reason`, `payment_started_at` and the per-user key constraint
- `scripts/seed.py`: demo user, 1,000 load-test users, sample products including an upcoming one
- FastAPI skeleton: main.py, routers, Pydantic schemas, error format with codes, 400 for validation errors
- SQLAlchemy async session setup
- Product endpoints without cache, admin key (constant-time compare), `X-User-Id` parsing and normalisation

#### Week 2 — Redis: Cache, Reservation, Sync

- `core/redis.py`: `reserve.lua`, `release.lua`, `claim.lua`, `free_orphan.lua`, lock helper, cache with stale-while-revalidate and single-flight, `CACHE_REDIS_URL`
- Stock sync routine (pause, wait, rebuild) and the scheduler's warm-up loop; reload on −1
- Catalog reads: status, `server_time`, counters via `MGET`, `catalog:active_ids`
- Order placement: sale window, sale gate with its price, Lua, retry path with take-over, the DB transaction (product row check, DB-enforced 2 s bound), the give-back table, `expected_price`, graceful shutdown
- `GET /orders/{id}` (owner only) with the Redis status copy, `GET /orders`, restock
- `users:known` and `catalog:active_ids` checks before the reservation; the scheduler's `users:known` refresh; `seed.py` adds its users to the set
- Race and idempotency integration tests

#### Week 3 — Kafka: Events, Payment Worker, Saga

- Transactional outbox; relay with batching and the error split; topics from kafka-init
- `core/kafka.py`: producer and consumer helpers (aiokafka)
- Payment worker: manual offset commit, idempotent consumer, transient errors retried in place, `orders.dlq` (acknowledged before the commit, stamps `payment_started_at`), status copy deleted after each status change, rank rule for outcome events; idempotent producer
- Payment simulator: rates, latency (`PAYMENT_LATENCY_MS`, `PAYMENT_TIMEOUT_MS`), forced outcomes including `timeout_after_charge`, final results recorded in `payments`, refund; worker with one task per partition, events of a partition handled in parallel
- Saga with the idempotent Redis give-back; `failure_reason`; `order_events` at every step

#### Week 4 — Polish

- Reconciliation on stable drift; lost-reservation sweep; give-back sweep (migration: index `order_events (event_type, created_at)`); pending-order expiry (clock from the payment start) and refund sweep; outbox cleanup; alerts, including the payment backlog; scheduler heartbeats
- `/health` with outbox lag, failed rows and stuck orders; structured JSON logging
- Load test script (k6), the 10-minute soak, and results
- README with a system design diagram
- (Optional) `STOCK_STRATEGY=redis_counter|redis_lock` and a load-test comparison for the README

## 13. Scaling Paths & Known Limits

What this project deliberately does not build, and what a production system would do instead. None of it is in scope; it is here so each limit is stated up front rather than discovered by a reviewer.

| Area | In this project | At larger scale / in production |
|---|---|---|
| One person, many accounts | 1 unit per *account*; auth is a stub header, so accounts are free | Captcha at checkout, phone or ID verification, rate limits per IP and device fingerprint, risk scoring on account age and behaviour |
| Authentication | `X-User-Id` header, so accounts are free. An unknown id is refused from `users:known` before Lua: no DB query, no unit held. The set holds every user id, which is fine for 1,000 demo users | JWT/OAuth at an API gateway, verified before Redis is touched; no id list in Redis |
| Bots and click spam | Repeats are answered by Redis without the DB, but each still costs an API request | Rate limits per user and IP at the gateway (429), captcha |
| Traffic beyond what the API can take | FastAPI async + Redis rejects losers in ~1 ms | Virtual waiting room that admits users in batches; rate limiting at the CDN edge |
| Checkout | **Not built (decided, not forgotten).** Payment runs automatically after the reservation; the expiry job plays the role of a payment deadline. There is no checkout page, no user-initiated payment and no retry with another payment method: a failed order is final and the buyer starts over with a new order (new `Idempotency-Key`), which is not guaranteed to succeed because the unit went back on sale | The unit is held while the buyer pays on a checkout page (e.g. 10 minutes), then released |
| Purchase limit above 1 | Fixed at 1 (buyer hash + DB unique index) | Per-user counter in Redis (`HINCRBY`) and a DB counter table with a `CHECK` |
| Hot stock key | One Redis key per product (~100k ops/s) | Split stock into N sub-keys (`stock:product:{id}:0..9`) and spread requests across them |
| Redis availability | Single node without persistence; counters reloaded from the DB | Sentinel or Cluster with replicas. A failover can lose recent writes, so a counter may read high: the DB still prevents overselling, and a sync runs after failover |
| Multi-product reads on Redis Cluster | Single node: one `MGET` for all products | Cluster refuses an `MGET` across slots (`CROSSSLOT`): group keys by slot and pipeline |
| Payment records | `payments` in PostgreSQL is both our ledger and the simulator's idempotency store | The provider keeps its own idempotency records; our ledger stays and is reconciled with its settlement report |
| DB write load | One transaction per sold unit, all on one inventory row | After the Redis reservation, create the order asynchronously from Kafka so the DB writes at its own pace |
| Outbox throughput | One relay, batched, idempotent producer | More relays only with rows sharded by `hash(key)`, so one order's events stay in order (plain `SKIP LOCKED` can reorder them; consumers already tolerate it by the rank rule); then CDC: Debezium reads the Postgres WAL and streams outbox rows to Kafka |
| A stalled request, not a dead one | A request frozen for over 5 s (event-loop stall, a long pause) after its Lua call may be taken over by a retry; when it wakes, its own give-back can release the new owner's reservation, leaving Redis one unit above the DB until a sync. The DB's conditional UPDATE still prevents overselling | Fencing: the reservation carries a token that every later step must present |
| Redis eviction and cache | One Redis, `noeviction`; the cache behind its own `CACHE_REDIS_URL` | A separate cache Redis with `allkeys-lru`, sized and scaled on its own, so a cache spike cannot slow the reservation script |
| Backlog longer than `ORDER_QUEUE_TIMEOUT` | A 3 h wide net by time; a bigger sale needs more partitions and workers first | Expire an unstarted order only when the consumer group's committed offset has passed its event (store partition and offset from the publish ack in the outbox row, read offsets with Kafka's admin API), so queue length never matters |
| Watching the watchers | Heartbeats in `/health`, Docker restart policy; the chain ends at Docker | An external uptime check and a dead-man's-switch alert outside the cluster (Prometheus / Alertmanager) |
| Pause and lock safety | One lock, a pause key without a token; the rebuild aborts if its pause key is gone | Fencing tokens on the lock and the pause; a sync that rebuilds from a replica snapshot |
| Outbox table size | Daily batched `DELETE` | Partition by day and `DROP` old partitions |
| Payment retries | Back-off blocks a partition for up to ~4 s | Separate retry topics with delays, so other events keep flowing |
| Consumer throughput | 5 events at once per partition, 6 partitions: at ~1 s per payment (a real provider), a sale of 10,000 units queues payments for about 6 minutes. Orders wait reserved and none expires, but buyers wait too | A higher in-flight limit (with a larger DB pool), more partitions and more workers in the consumer group |
| Order status updates | Clients poll; polls are served from a Redis copy | Push the outcome over Server-Sent Events or WebSocket, so nobody polls |
| Stock strategy | Lock-free counter; per-product lock only as an optional benchmark | Same counter, sharded as above |
| Data durability | One Postgres (it holds the `payments` ledger) and one Kafka broker, each on a named volume; no backup, replica or failover; Kafka replication factor 1, so `acks=all` adds nothing. A lost Kafka volume leaves its unpublished-looking orders `pending` until `ORDER_QUEUE_TIMEOUT` fails them (no charge was made, so nothing is lost but the sale) | Postgres with a replica and WAL archiving (point-in-time recovery); a Kafka cluster with replication factor 3 and `min.insync.replicas=2` |
| Admin changes during a sync | `PATCH` and restock wait up to 5 s for `lock:stock-sync`, then answer 503; one global lock for all products | A lock per product, or per batch |
| Product metadata reads hitting the DB (known and accepted) | Two cases send readers to the DB. (1) A missing cache entry whose rebuilder is slower than 3 × 50 ms: every waiting reader then reads the DB itself, up to as many as arrive in that window; it needs a missing entry (first read, an admin write, 10 min without a refresh) plus a slow rebuild, and the scheduler's warm-up makes it rare during a sale. (2) Redis down: product reads and order polls go to the DB, capped by the connection pool (503 after 1 s), and `available` is `null`. Both are primary-key reads, so the DB is not at risk; some readers may get a 503 | (1) Let a waiter take over the lock when the rebuilder is slow or dead, overwrite the entry on an admin write instead of deleting it, with a version check so a late rebuild cannot undo it, or cap concurrent fallback reads. (2) A separate pool for reads, or a replica for them |
| Repeated retries of one key | Every `−3` retry reads the DB by `(user_id, key)`, so one valid account repeating one key at high rate costs one indexed read per request. Bounded only by the connection pool and its 1 s wait | Rate limit per user at the gateway (429); a short-lived Redis map `idem:{user}:{key} → order_id` written after the commit, so a retry of a known order never reaches the DB |
| Unknown payment outcome with a real provider | The simulator's timeout means "not charged", so a failed order after 4 timeouts is safe | With a real provider a timeout may hide a charge. Before `failed`, query the provider's status for the idempotency key (or reconcile with its settlement report) and refund any charge found; the refund sweep covers only charges already in `payments` |
