# Changelog

History of the design in [spec.md](spec.md). Not needed to write code; the current design is in the spec sections.

**v0.12 (14 December 2026)**, after the 100-order latency test kept failing:

- The payment worker handles up to 5 events of a partition at once and commits only up to the first unfinished one; one order's events never run together (§4, §9, §11, §13).

**v0.11 (14 December 2026)**, after a test with 1,000 buyers for 100 units left one buyer told `SOLD_OUT` while their order was in the DB:

- An unknown COMMIT outcome no longer gives the reservation back; the retry, the take-over or the sweep settles it. A unit whose order was not written can be held for up to about 25 s (§8, §10).

**v0.10 (14 December 2026)**, after CI showed 281 queries for 1,000 reads of one missing entry:

- Requests of one process share one load of a missing entry; they wait at most 1 s (`503`), and the DB read is dropped after 10 s (§4, §9, §10, §11).
- Cache reads hold at most 2 DB connections per process (§4, §9).
- Admin writes store the new cache entry instead of deleting it, and the warm-up refills entries that are missing or about to expire (§4, §8, §10).

**v0.9 (12 December 2026)**, after a second review (points 6–10 and the small items):

- `users:known` and `catalog:active_ids` are back within seconds after a Redis restart (the 10 s warm-up and the API both rebuild a missing set); `catalog:active_ids` is a Redis SET, not a stale-while-revalidate blob, so the order path does one `SISMEMBER` (§4, §8, §9).
- A reservation with no `reserving` record and no order is taken over by the retry instead of answering `409 REQUEST_IN_PROGRESS` for ever (§4, §8, §9).
- The outcome target for 100 orders is 95% within 10 s, all within 30 s: partitions get uneven shares of 100 orders (§5, §11).
- A retry whose order is already final gets `200`; `202` only while it is pending (§4, §7, §8, §10).
- Smaller fixes: give-back sweep timing, the `order_events` index in the schema, `price >= 0`, `DEMO_MODE` defaults to false, the outbox join, warm-up covers the gate price (§4–§6, §8).
- Build tiers in the roadmap, so the project can stop at a working core (§12).

**v0.8 (12 December 2026)**, after a review of v0.7:

- The price the buyer saw is checked in `reserve.lua` against a gate price in Redis, so a wrong or stale `expected_price` holds no unit and costs no DB query; the DB check stays as the backstop (§4, §8, §9, §10).
- A take-over's 2 s DB bound counts from its own `claim.lua`, and `claim.lua` refuses while a sync pause is set, so a take-over never runs its DB step beside a sync (§4, §8).
- The payment worker tells transient errors (retried in place, never sent to the DLQ) from permanent ones (3 retries, then the DLQ), so a DB or Redis blip cannot expire healthy orders (§4, §8, §9, §10).
- The `released` set is rebuilt from the orders failed within `RELEASED_WINDOW` (24 h) and has a TTL, so a late redelivery cannot give a unit back twice (§4, §8, §9).

**v0.7 (12 December 2026)**, after an architecture review of v0.6:

- A give-back lost after its DB commit (the expiry job, a Redis blip) is repeated by a give-back sweep over recently failed orders, so no buyer stays stuck on `ALREADY_PURCHASED` waiting for a reconciliation that a busy sale may never trigger (§4, §8, §9).
- The payment simulator has a defined latency and the worker runs one task per partition, so the 10 s outcome target and the load test can be met; the 1 s per payment figures are now labelled as a real provider's (§4, §5, §9, §13).
- Unknown users and unknown products are refused from Redis (`users:known`, `catalog:active_ids`) before the reservation script: a flood of made-up ids costs no DB query and holds no unit (§4, §8, §9, §13).
- The stock sync reads the DB in one `REPEATABLE READ` snapshot, so a failed order committed by the worker or the expiry job during the pause cannot leave the counter and the `released` set out of step; two limits (repeated `−3` retries, a real provider's timeout) are now stated in §13 (§4, §8, §9, §13).

**v0.6 (12 December 2026)**, after a design review of v0.5:

- A stale cache can no longer decide whether a sale is open: a sale gate in Redis is checked inside `reserve.lua`, and the order transaction re-checks `is_active` and `sale_starts_at` in the row it already reads (§8, §9).
- Payments are recorded in PostgreSQL (`payments`, one row per order, the first final result wins), not only in Redis; a refund sweep returns any charge whose order is `failed` (§6, §8, §9).
- A reservation whose request died (crash, deploy, failed give-back) is recovered in seconds: Redis records when each reservation was taken, a retry with the same key takes it over after 5 s, and a sweep frees what no order claims. Reconciliation no longer forces a pausing sync during a sale, so a long sale has no periodic 503 (§8, §9).
- The 2 s bound is enforced by the database and counted from the Lua call; a sync pauses its products together and aborts if its pause ran out (§8, §9).
- Redis runs with `noeviction`; the cache has its own connection setting so it can move to a separate Redis later (§9, §13).
- The 60-minute safety net is now `ORDER_QUEUE_TIMEOUT`, 3 hours by default, and an event sent to the DLQ starts the expiry clock (§4, §9).
- One outbox relay with an idempotent producer, and a rank rule that makes consumers independent of arrival order; scheduler heartbeats in `/health`; graceful shutdown; `X-User-Id` normalised; admin key compared in constant time; DLQ acknowledged before the commit (§4, §7, §9).

**v0.5 (11 December 2026)**, after a scaling review:

- Order status polls are answered from a Redis copy of the order, so thousands of buyers waiting on their payment no longer load the DB. The DB stays the source of truth; a lost update shows an old status for at most 5 s (§9).
- The expiry clock starts when the payment worker starts on an order, not when its event is published, so a payment backlog in a large sale expires nothing (§9).

**v0.4 (11 December 2026)**, after a review of v0.3 and a pass over every case of a crowded sale:

- Redis answers first. Losing buyers, second tabs and bots cause no DB query; the DB is read only for a retry of the same request (§9).
- A sale has a start time: before it, `422 SALE_NOT_STARTED` with a countdown; `503` now only means "retry shortly" (§7).
- What goes back to Redis after a failure follows what the DB reported, and a give-back can never recreate a lost counter (§8).
- Redis is rewritten from the DB by one sync routine that pauses reservations for 3 s, so a sync can no longer leave Redis above the DB; repairs run only on a stable drift (§9).
- Idempotency keys are scoped per user, orders are visible to their owner only, and the price charged is the price the buyer saw (§7, §9).
- Every error carries a code and a client action; failed orders say why; stuck orders expire and late charges are refunded (§7, §9).
