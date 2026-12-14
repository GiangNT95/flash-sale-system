# Flash Sale

A backend that sells a fixed number of units to far more buyers than it has units, in a burst
that starts at a published time. It is built to show distributed-systems patterns, not to serve
production traffic. Full design: [docs/spec.md](docs/spec.md). Why each decision was made: section 9 of the spec.

## Design

```mermaid
flowchart LR
    client([Client]) --> api[FastAPI]
    api -->|"1. reserve (Lua), cache"| redis[(Redis)]
    api -->|"2. order + outbox, one transaction"| pg[(PostgreSQL)]
    relay[Outbox relay] -->|poll| pg
    relay -->|order.created| kafka[[Kafka: orders]]
    kafka --> worker[Payment worker]
    worker -->|status + outbox, payments| pg
    worker -->|give back| redis
    worker -->|unprocessable events| dlq[[orders.dlq]]
    scheduler[Scheduler] -->|sync, sweeps, expiry| redis
    scheduler --> pg
```

- **Redis says no first.** One Lua script checks the sale gate, price, stock and buyer and takes
  the unit atomically. Losing buyers never reach the database.
- **PostgreSQL is the source of truth**, with a conditional `UPDATE` as the last guard against
  overselling.
- **Events leave through a transactional outbox**, so the API never calls Kafka.
- **The worker is at-least-once and idempotent**; a failed payment is compensated (Saga).
- **Sweeps repair what crashes leave behind**: lost reservations, lost give-backs, stuck orders,
  stray charges.

## Run it

Needs Docker.

```powershell
docker compose up -d --build
docker compose exec api python scripts/seed.py
```

API docs: <http://localhost:8000/docs>. Health: <http://localhost:8000/api/v1/health>.

### Place an order

```powershell
$h = @{ "X-User-Id" = "3fa85f64-5717-4562-b3fc-2c963f66afa6"; "Idempotency-Key" = "$([guid]::NewGuid())" }
$b = '{"product_id":"9ac6405a-e8cf-5ff3-ac0f-5e800facbb2e","expected_price":"1500000.00"}'
$o = Invoke-RestMethod http://localhost:8000/api/v1/orders -Method Post -ContentType application/json -Headers $h -Body $b
Start-Sleep 2
Invoke-RestMethod "http://localhost:8000/api/v1/orders/$($o.order_id)" -Headers $h
```

Add `X-Simulate-Payment: decline`, `timeout` or `timeout_after_charge` to force an outcome
(only with `DEMO_MODE=true`, which the compose file sets).

## Test

```powershell
pip install -r requirements-dev.txt
docker compose exec postgres psql -U flashsale -c "CREATE DATABASE flashsale_test"
$env:DATABASE_URL = "postgresql+asyncpg://flashsale:flashsale@127.0.0.1:5433/flashsale_test"
alembic upgrade head
$env:TEST_DATABASE_URL = $env:DATABASE_URL
$env:TEST_REDIS_URL = "redis://127.0.0.1:6379/15"   # this database is flushed
pytest
```

The scenarios against a real broker are skipped unless `$env:TEST_KAFKA_BOOTSTRAP = "127.0.0.1:29092"`
is set. Stop the app services first, because the tests share Redis and Kafka with them (one test
lowers Redis `maxmemory` for a moment): `docker compose stop api payment-worker outbox-relay scheduler`.
The whole suite takes about 3.5 minutes.

## Load test

```powershell
.\loadtest\run.ps1                                                  # 100 units, 500 req/s, 30 s
.\loadtest\run.ps1 -Units 5000 -Rate 100 -Duration 10m -Restarts 2  # soak
```

k6 runs inside the compose network. From the Windows host, Docker Desktop's port forwarding adds
about 50 ms to each request, which would measure Docker and not the API.

LOAD_TEST_RESULTS

## Limits

Deliberate simplifications (stub auth, simulated payment, single Redis and Kafka, one outbox
relay) and what production would do instead: [docs/spec.md](docs/spec.md) §13.

The optional `STOCK_STRATEGY=redis_lock` comparison of the roadmap is not built.
