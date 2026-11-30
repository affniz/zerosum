# zerosum

[![CI](https://github.com/affniz/zerosum/actions/workflows/ci.yml/badge.svg)](https://github.com/affniz/zerosum/actions/workflows/ci.yml)

A double-entry ledger API that **never loses, duplicates, or invents money**, whatever the
concurrency, retries, or bugs in the calling code.

Named for its core invariant: in every transaction, debits minus credits sum to zero.

Python 3.14 · FastAPI · PostgreSQL 18 · psycopg 3 (raw SQL, no ORM) · Prometheus · Docker

```
POST /transfers   Idempotency-Key: 6f1c...
{"debit_account_id": "alice", "credit_account_id": "bob", "amount": 2500, "currency": "USD"}
```

## What this project demonstrates

- **Correctness under concurrency.** 50 simultaneous $10 withdrawals against a $100
  balance: exactly 10 succeed. 200 opposing `A→B` / `B→A` transfers: no deadlocks. 400
  random concurrent transfers: every final balance matches what the responses say should
  have happened.
- **Idempotent writes.** Retrying a request, even 25 copies at the same instant, moves
  money exactly once. Reusing a key with a different body is rejected.
- **A schema that defends itself.** Balance, overdraft, currency and immutability rules are
  enforced by Postgres constraints and triggers, not just application code. The tests
  attack the schema with raw SQL to show it.
- **Least-privilege database access.** The API connects as a role that can't update or
  delete history, change what an account is, or switch triggers off. A test pins every
  table's grants column by column, and the whole suite runs as that role.
- **Tenant isolation the database enforces.** Every request authenticates with a hashed
  API key and only sees its own tenant's data. Composite foreign keys make cross-tenant
  entries impossible even from raw SQL.
- **Pending transfers (holds).** Reserve funds now, then capture all or part, void, or
  let them expire. Holds and transfers compete for one *available* balance, so held
  money can't be spent twice. Expired holds are released by a sweeper in every API worker,
  coordinated only by `FOR UPDATE SKIP LOCKED`.
- **Webhooks through a transactional outbox.** Each event is written in the same
  database transaction as the money it describes, so it can't be lost or announced
  early. Deliveries are signed with HMAC, at least once, retried with backoff, and
  guarded against SSRF. Concurrent dispatchers coordinate through `SKIP LOCKED` leases.
- **Bounded waiting.** Lock, statement, idle-transaction and connection-pool timeouts fail
  fast with a retry-safe `503` instead of letting a stuck account hang the service.
- **A live console to try it.** `make up` and open http://localhost:8000/ for a one-click
  sandbox. Move money, place holds, retry with the same Idempotency-Key, race 50
  withdrawals against one balance, and watch signed webhooks fail, retry and land. A
  panel shows every HTTP request the page makes.
- **Measured performance.** A load test that checks the ledger is still consistent
  afterwards, plus a profiled investigation of hot-row contention (see
  [Benchmarks](#benchmarks)).
- **Tests that are known to catch bugs.** I broke the implementation on purpose to confirm
  the tests fail (see [below](#do-the-tests-actually-catch-bugs)).

The reasoning behind every decision is in **[docs/DESIGN.md](docs/DESIGN.md)**.

## Quickstart

```bash
make up          # builds the API, starts Postgres 18 + 4 API workers on :8000
```

Open **http://localhost:8000/** for the demo console. It creates a private sandbox tenant
and seeds it, then lets you try transfers, holds, retries and the concurrency race. It's a
plain HTML/JS page that only uses the public API.

The interactive API docs are at http://localhost:8000/docs (use **Authorize** to paste a
key). Or use curl:

```bash
# Create a tenant as the operator. The response contains its API key, shown only once.
# (dev-admin-token is the local docker-compose default; set ADMIN_TOKEN anywhere else.)
KEY=$(curl -s localhost:8000/admin/tenants -H 'authorization: Bearer dev-admin-token' \
  -H 'content-type: application/json' -d '{"name":"acme"}' | jq -r .api_key.key)

# Accounts: the platform's bank account (an asset) and two customer wallets (liabilities)
cash=$(curl -s localhost:8000/accounts -H "authorization: Bearer $KEY" -H 'content-type: application/json' \
  -d '{"name":"cash","currency":"USD","normal_balance":"debit"}' | jq -r .id)
alice=$(curl -s localhost:8000/accounts -H "authorization: Bearer $KEY" -H 'content-type: application/json' \
  -d '{"name":"alice","currency":"USD","normal_balance":"credit"}' | jq -r .id)
bob=$(curl -s localhost:8000/accounts -H "authorization: Bearer $KEY" -H 'content-type: application/json' \
  -d '{"name":"bob","currency":"USD","normal_balance":"credit"}' | jq -r .id)

# Alice deposits $100.00 (amounts are integer cents)
curl -s localhost:8000/transfers -H "authorization: Bearer $KEY" -H 'content-type: application/json' -H 'Idempotency-Key: dep-1' \
  -d "{\"debit_account_id\":\"$cash\",\"credit_account_id\":\"$alice\",\"amount\":10000,\"currency\":\"USD\"}"

# Alice pays Bob $25.00. Run it twice: the second response carries Idempotent-Replayed: true
curl -si localhost:8000/transfers -H "authorization: Bearer $KEY" -H 'content-type: application/json' -H 'Idempotency-Key: pay-1' \
  -d "{\"debit_account_id\":\"$alice\",\"credit_account_id\":\"$bob\",\"amount\":2500,\"currency\":\"USD\"}"

curl -s localhost:8000/accounts/$alice -H "authorization: Bearer $KEY" | jq .balance     # 7500
curl -s localhost:8000/admin/reconciliation -H 'authorization: Bearer dev-admin-token' | jq .ok   # true
```

Reserve funds with a hold, then capture part of it (a $500 hotel pre-authorization that
settles at $120):

```bash
hold=$(curl -s localhost:8000/holds -H "authorization: Bearer $KEY" -H 'content-type: application/json' \
  -H 'Idempotency-Key: checkin-1' \
  -d "{\"debit_account_id\":\"$alice\",\"credit_account_id\":\"$bob\",\"amount\":5000,\"currency\":\"USD\"}" | jq -r .id)
curl -s localhost:8000/accounts/$alice -H "authorization: Bearer $KEY" | jq '{balance, available}'  # 7500, 2500

curl -s localhost:8000/holds/$hold/post -H "authorization: Bearer $KEY" -H 'content-type: application/json' \
  -H 'Idempotency-Key: checkout-1' -d '{"amount":1200}' | jq '{status, posted_amount}'
curl -s localhost:8000/accounts/$alice -H "authorization: Bearer $KEY" | jq '{balance, available}'  # 6300, 6300
```

`make down` stops everything (data is kept in a Docker volume).

## API

Ledger routes need `Authorization: Bearer <api key>` and only ever see the caller's
tenant. Another tenant's resources return `404`, exactly like missing ones. Admin routes
need the operator token (`ADMIN_TOKEN`).

| Method & path | Purpose |
|---|---|
| `POST /accounts` | Create an account (`currency`, `normal_balance`, `allow_overdraft`) |
| `GET /accounts?limit=&cursor=` | Your accounts, oldest first, keyset-paginated |
| `GET /accounts/{id}` | Account with current balance and posted totals |
| `GET /accounts/{id}/balance?as_of=` | Balance at any past moment, rebuilt from entries |
| `GET /accounts/{id}/entries?limit=&cursor=` | History, newest first, keyset-paginated |
| `POST /transfers` | Debit one account, credit another. **Requires `Idempotency-Key`** |
| `POST /transactions` | Any balanced set of entries, e.g. a payment split with a fee. **Requires `Idempotency-Key`** |
| `GET /transactions/{id}` | A transaction and its entries |
| `POST /transactions/{id}/reversal` | Undo by posting the mirror image (at most once). **Requires `Idempotency-Key`** |
| `POST /holds` | Reserve funds (`expires_in_seconds`, default 7 days). **Requires `Idempotency-Key`** |
| `GET /holds/{id}` | A hold and its status: `pending`, `posted`, `voided` or `expired` |
| `POST /holds/{id}/post` | Capture all or part (`amount`); the rest is released. **Requires `Idempotency-Key`** |
| `POST /holds/{id}/void` | Release a pending hold (idempotent) |
| `POST /webhook-endpoints` | Subscribe a URL to events (all, or a list of `event_types`). Returns the signing secret once |
| `GET /webhook-endpoints` · `DELETE /webhook-endpoints/{id}` | List · disable (pending deliveries are failed) |
| `GET /webhook-deliveries?endpoint_id=` | Delivery attempts, status and last error, newest first |
| `POST /webhook-deliveries/{id}/retry` | Retry a failed delivery |
| `GET /events?cursor=` · `GET /events/{id}` | The event feed webhooks deliver, for polling or catch-up |
| `POST /admin/tenants` | Create a tenant and its first API key *(admin)* |
| `POST /admin/tenants/{id}/api-keys` | Issue another key, e.g. to rotate *(admin)* |
| `DELETE /admin/api-keys/{id}` | Revoke a key *(admin)* |
| `GET /admin/reconciliation` | Proves cached balances match the entry log, across all tenants *(admin)* |
| `POST /sandbox` | Self-serve tenant + API key, rate limited per address *(demo only)* |
| `POST /demo/race` | Fire up to 100 identical transfers at once and report each outcome *(demo only)* |
| `GET /metrics` · `GET /healthz` | Prometheus metrics · liveness *(no auth; keep `/metrics` internal)* |

Errors are [RFC 9457](https://www.rfc-editor.org/rfc/rfc9457) `application/problem+json`
with a stable `code`, e.g. `insufficient_funds`, `idempotency_key_reused`,
`already_reversed`, `currency_mismatch`, `hold_not_pending`, `hold_expired`,
`exceeds_hold`, `invalid_webhook_url`, `unauthorized`, `lock_timeout`, `rate_limited`. Every `503`
carries `Retry-After` and means nothing was written.

*Demo only* routes, and the console at `/`, exist only when `DEMO_ENABLED=true` (the
docker-compose default). Leave it off in production.

## How it stays correct

| Risk | Defence |
|---|---|
| Two withdrawals race past a balance check | No check in application code. The `UPDATE` takes the row lock, re-reads the latest balance, and a `CHECK (balance >= 0)` constraint rejects the overdraft atomically |
| Opposing transfers deadlock | Account rows are always locked in sorted-id order |
| A retry or double-click moves money twice | `INSERT … ON CONFLICT (tenant_id, idempotency_key) DO NOTHING`. Concurrent duplicates wait on the unique index, then replay |
| A bug or SQL injection in the API rewrites history | The API's database role has no `UPDATE`/`DELETE`/`TRUNCATE` on `entries` or `transactions`, can't disable triggers, and can update only the running totals on `accounts` |
| A client misses an event, or hears about money that never moved | Transactional outbox: the event and its deliveries are inserted in the same database transaction as the money, so they commit or roll back together |
| One tenant touches another's money | Every query is scoped by tenant, and composite FKs `(account_id, tenant_id, currency)` / `(transaction_id, tenant_id)` reject cross-tenant entries even from raw SQL |
| A stuck lock or slow query hangs requests | `lock_timeout` 2 s, `statement_timeout` 5 s, idle-in-transaction 10 s and pool-wait 5 s, each mapped to `503` + `Retry-After`. The transaction rolled back, so retrying with the same key is safe |
| Held funds get spent anyway | The overdraft `CHECK` applies to `available` (posted balance minus pending outflows), so holds and transfers compete for one number |
| A hold is captured twice, or posted after being voided | Row lock on the hold, plus a trigger that allows `pending → posted / voided / expired` exactly once with the terms frozen |
| Two expiry sweepers release the same hold | `FOR UPDATE SKIP LOCKED` hands each expired hold to exactly one sweeper; pending totals can't go negative |
| A leaked API key works forever | Keys are stored only as SHA-256 hashes and can be revoked; rotation means issuing a second key first |
| A bug writes unbalanced entries | Deferred constraint triggers check debits = credits per currency at `COMMIT` |
| Someone "fixes" history in psql | `UPDATE` / `DELETE` / `TRUNCATE` on entries and transactions raise. Corrections are reversals |
| Money crosses currencies | The same composite FK includes `currency` |
| Cached balances drift from the log | `/admin/reconciliation` recomputes everything in one consistent snapshot |

## Do the tests actually catch bugs?

152 tests, all running against real Postgres (a throwaway database per test run). To make
sure they test what they claim, I broke the implementation on purpose and confirmed the
right tests fail:

| Sabotage | Result |
|---|---|
| Remove the sorted lock order | `test_opposing_transfers_do_not_deadlock` fails with `DeadlockDetected` |
| Replace `ON CONFLICT` with a plain insert | 4 of 5 idempotency tests fail |
| Swap the DB constraint for a read-then-check in Python | **25 of 50** $10 withdrawals succeed against a $100 balance. The random-traffic test ends with a wallet at **−1,178** |
| Drop the tenant filter when reading accounts | `test_tenants_cannot_see_or_spend_each_others_money` fails: another tenant's balance is readable |
| Drop the tenant filter when validating a transfer | The cross-tenant transfer is still blocked, by the database: `entries_account_tenant_currency_fkey` rejects it, and no money moves |
| Leave the overdraft rule on `balance` instead of `available` | 4 hold tests fail: held funds become spendable |
| Posting a hold forgets to release its pending amount | 5 hold tests fail, including reconciliation |
| Drop the row lock when posting a hold | The double capture is *still* stopped by the database (pending-total CHECK and status trigger), but the losers get 500s instead of 409s, so 2 race tests fail |
| Write the webhook event *after* the money commits (a dual write) | `test_if_the_event_cannot_be_written_the_money_does_not_move` fails: the transfer commits even though its event was lost |
| Claim deliveries without `SKIP LOCKED` | `test_concurrent_dispatchers_deliver_each_event_once` fails in 3 of 3 runs: concurrent dispatchers send the same event twice |
| Record a delivery's result without checking which attempt it belongs to | `test_a_stale_claim_cannot_overwrite_a_newer_attempt` fails: a lapsed dispatcher's late failure overwrites the attempt in flight |

```bash
make test        # starts Postgres if needed, then runs pytest (~15 s)
```

## Benchmarks

`scripts/loadtest.py` funds a set of wallets, sends random `POST /transfers` from 4 client
processes for 15 s, and then **verifies the ledger**: no 5xx, total money unchanged, no
negative wallet, and `/reconciliation` clean. Every run below passed all four checks.

| wallets | concurrent clients | requests | throughput | p50 | p95 | p99 |
|---:|---:|---:|---:|---:|---:|---:|
| 1,000 | 8 | 13,754 | 917 req/s | **7.6 ms** | 14.1 ms | 23.7 ms |
| 1,000 | 16 | 13,830 | 921 req/s | 14.4 ms | 34.2 ms | 56.7 ms |
| 1,000 | 32 | 13,937 | 928 req/s | 28.2 ms | 73.9 ms | 121.4 ms |
| 1,000 | 64 | 9,116 | 605 req/s | 60.6 ms | 325.1 ms | 543.1 ms |
| **2** (hot) | 32 | 8,199 | 545 req/s | 38.3 ms | 176.4 ms | 296.9 ms |

These numbers predate the webhook outbox. Writing an event in every transfer costs about
18% of throughput at 32 clients (A/B on the same database: 837/913 → 720/720 req/s). See
[DESIGN.md §14](docs/DESIGN.md#14-webhooks-a-transactional-outbox).

*Measured on an M1 MacBook (8 cores). Postgres, 4 API workers and the load generator all
share that machine through Docker Desktop. Treat this as a co-located lower bound, not a
server number. Repeat runs vary by about ±10%.*

What the numbers show:
- **Throughput plateaus at about 920 req/s from 8 clients up.** Past the plateau, more
  concurrency only adds queueing: latency grows in line with Little's law
  (32 clients ÷ 928 req/s ≈ 34 ms mean). At 64 clients the client and server compete for
  the same 8 cores and throughput drops.
- **The hot-account row runs at about 60% of uniform throughput.** Every transfer locks
  the same two rows, so throughput is capped at 1 ÷ lock-hold time (≈ 1.8 ms). Even in
  this worst case, every one of the ~8,000 concurrent requests left the books balanced.
- **An "obvious" optimization made the hot case ~40% slower.** Taking the row locks after
  inserting entries (to shorten the critical section) made the entries' foreign-key checks
  create **12,756 MultiXacts** in 12 seconds. Taking them first creates **0**. Found with
  `scripts/hot_row_probe.sh`; the full write-up is in
  [DESIGN.md §5](docs/DESIGN.md#5-lock-ordering-and-multixacts-a-failed-optimization).
- **Adding tenancy brought the same trap back.** A plain foreign key from `transactions` to
  `tenants` made every concurrent transfer share-lock its tenant's single row: **7,824
  MultiXacts in 10 s** and about 20% lower throughput. That key is implied by the composite
  keys anyway, so I dropped it, and throughput returned to 936 req/s at 32 clients
  ([DESIGN.md §9](docs/DESIGN.md#9-tenancy-and-authentication)).
- **Profiling first changed the conclusion twice.** The first run (~300 req/s) was
  bottlenecked by the single-process Python load *generator*, not the server. Server-side
  Prometheus latency was 5–10 ms while clients saw 130 ms. Making the load generator
  multi-process, running multiple API workers, and cutting each transfer from ~11 database
  round-trips to 7 (`RETURNING` instead of re-reading, one `unnest` insert for all entries)
  together took measured throughput from 305 to 928 req/s.

## Project layout

```
src/zerosum/
  migrations/0001_init.sql   schema, constraints, triggers: where the guarantees live
  migrations/0002_tenants.sql  tenants, API keys, tenant-scoped composite foreign keys
  migrations/0003_holds.sql    pending totals, available balance, holds + state-machine trigger
  migrations/0004_sandbox.sql  sandbox signup log (rate limiting), account listing index
  migrations/0005_app_role.sql least-privilege zerosum_app role and its exact grants
  migrations/0006_webhooks.sql events outbox, endpoints, deliveries (+ demo receiver)
  service.py                 posting, idempotency, locking, reconciliation
  tenants.py                 tenant + API-key management, cached key authentication
  holds.py                   pending transfers: create, post, void, SKIP LOCKED expiry
  webhooks.py                outbox writes, SKIP LOCKED dispatcher, signing, SSRF guard
  demo.py                    sandbox signup (rate limited), the race, a webhook receiver
  console/                   the demo console: one HTML page, CSS and vanilla JS, no build step
  api.py                     FastAPI routes, problem+json errors, metrics endpoint
  schemas.py                 strict request/response models
  metrics.py                 pure-ASGI latency middleware + business counters
  migrate.py                 forward-only migrations behind an advisory lock;
                             provisions the API's least-privilege login
tests/                       152 tests: API, auth/isolation, holds, idempotency,
                             concurrency, timeouts, raw-SQL attacks, privileges,
                             webhooks, demo
scripts/loadtest.py          multi-process load generator + post-run consistency check
scripts/hot_row_probe.sh     MultiXact / wait-event probe for the hot-account case
docs/DESIGN.md               decisions, trade-offs, and what I'd build next
```

## Development

```bash
make db          # just Postgres, on localhost:55432
make test        # pytest
make lint        # ruff check + format check
make load        # load test, 1,000 wallets
make load-hot    # load test, 2 wallets (worst-case contention)
```

Tests create a throwaway database per session, migrate it as `TEST_DATABASE_URL`'s role
(which needs `CREATEDB` and `CREATEROLE`), and connect the app as a least-privilege login.

CI (GitHub Actions) runs lint and the full test suite against a Postgres 18 service
container, and builds the Docker image.
