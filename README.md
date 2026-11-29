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

Open http://localhost:8000/docs for interactive API docs, or:

```bash
# Accounts: the platform's bank account (an asset) and two customer wallets (liabilities)
cash=$(curl -s localhost:8000/accounts -H 'content-type: application/json' \
  -d '{"name":"cash","currency":"USD","normal_balance":"debit"}' | jq -r .id)
alice=$(curl -s localhost:8000/accounts -H 'content-type: application/json' \
  -d '{"name":"alice","currency":"USD","normal_balance":"credit"}' | jq -r .id)
bob=$(curl -s localhost:8000/accounts -H 'content-type: application/json' \
  -d '{"name":"bob","currency":"USD","normal_balance":"credit"}' | jq -r .id)

# Alice deposits $100.00 (amounts are integer cents)
curl -s localhost:8000/transfers -H 'content-type: application/json' -H 'Idempotency-Key: dep-1' \
  -d "{\"debit_account_id\":\"$cash\",\"credit_account_id\":\"$alice\",\"amount\":10000,\"currency\":\"USD\"}"

# Alice pays Bob $25.00. Run it twice: the second response carries Idempotent-Replayed: true
curl -si localhost:8000/transfers -H 'content-type: application/json' -H 'Idempotency-Key: pay-1' \
  -d "{\"debit_account_id\":\"$alice\",\"credit_account_id\":\"$bob\",\"amount\":2500,\"currency\":\"USD\"}"

curl -s localhost:8000/accounts/$alice | jq .balance     # 7500
curl -s localhost:8000/reconciliation | jq .ok            # true
```

`make down` stops everything (data is kept in a Docker volume).

## API

| Method & path | Purpose |
|---|---|
| `POST /accounts` | Create an account (`currency`, `normal_balance`, `allow_overdraft`) |
| `GET /accounts/{id}` | Account with current balance and posted totals |
| `GET /accounts/{id}/balance?as_of=` | Balance at any past moment, rebuilt from entries |
| `GET /accounts/{id}/entries?limit=&cursor=` | History, newest first, keyset-paginated |
| `POST /transfers` | Debit one account, credit another. **Requires `Idempotency-Key`** |
| `POST /transactions` | Any balanced set of entries, e.g. a payment split with a fee. **Requires `Idempotency-Key`** |
| `GET /transactions/{id}` | A transaction and its entries |
| `POST /transactions/{id}/reversal` | Undo by posting the mirror image (at most once). **Requires `Idempotency-Key`** |
| `GET /reconciliation` | Proves cached balances match the entry log |
| `GET /metrics` · `GET /healthz` | Prometheus metrics · liveness |

Errors are [RFC 9457](https://www.rfc-editor.org/rfc/rfc9457) `application/problem+json`
with a stable `code`, e.g. `insufficient_funds`, `idempotency_key_reused`,
`already_reversed`, `currency_mismatch`.

## How it stays correct

| Risk | Defence |
|---|---|
| Two withdrawals race past a balance check | No check in application code. The `UPDATE` takes the row lock, re-reads the latest balance, and a `CHECK (balance >= 0)` constraint rejects the overdraft atomically |
| Opposing transfers deadlock | Account rows are always locked in sorted-id order |
| A retry or double-click moves money twice | `INSERT … ON CONFLICT (idempotency_key) DO NOTHING`. Concurrent duplicates wait on the unique index, then replay |
| A bug writes unbalanced entries | Deferred constraint triggers check debits = credits per currency at `COMMIT` |
| Someone "fixes" history in psql | `UPDATE` / `DELETE` / `TRUNCATE` on entries and transactions raise. Corrections are reversals |
| Money crosses currencies | Composite FK `(account_id, currency) → accounts(id, currency)` |
| Cached balances drift from the log | `/reconciliation` recomputes everything in one consistent snapshot |

## Do the tests actually catch bugs?

45 tests, all running against real Postgres (a throwaway database per test run). To make
sure they test what they claim, I broke the implementation on purpose and confirmed the
right tests fail:

| Sabotage | Result |
|---|---|
| Remove the sorted lock order | `test_opposing_transfers_do_not_deadlock` fails with `DeadlockDetected` |
| Replace `ON CONFLICT` with a plain insert | 4 of 5 idempotency tests fail |
| Swap the DB constraint for a read-then-check in Python | **25 of 50** $10 withdrawals succeed against a $100 balance. The random-traffic test ends with a wallet at **−1,178** |

```bash
make test        # starts Postgres if needed, then runs pytest (~7 s)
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
  service.py                 posting, idempotency, locking, reconciliation
  api.py                     FastAPI routes, problem+json errors, metrics endpoint
  schemas.py                 strict request/response models
  metrics.py                 pure-ASGI latency middleware + business counters
  migrate.py                 forward-only migrations behind an advisory lock
tests/                       45 tests: API, idempotency, concurrency, raw-SQL attacks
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

CI (GitHub Actions) runs lint and the full test suite against a Postgres 18 service
container, and builds the Docker image.
