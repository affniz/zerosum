# Design notes

This document explains the decisions behind the ledger and the alternatives I rejected.
The short version: **the database enforces the invariants, row locks serialize
contention, and every claim is backed by a test or a measurement.**

---

## 1. Goals and non-goals

**Goals**
- Money is never created, destroyed, or moved twice, under any concurrency or retry pattern.
- Protected accounts can never go negative.
- History is immutable and auditable; any past balance can be reconstructed.
- Reads of current balances are O(1).

**Non-goals (for now)**: FX, and streaming events to other internal systems (CDC). §15
covers how they'd fit in. (Added later: authentication and multi-tenancy in §9, pending
transfers in §11, and webhooks for clients in §14.)

---

## 2. Data model

```
tenants        id, name
api_keys       id, tenant_id -> tenants, prefix, key_hash (unique), revoked_at
accounts       id, tenant_id -> tenants, currency, normal_balance, allow_overdraft,
               debits_posted, credits_posted, balance (generated),
               debits_pending, credits_pending, available (generated)
transactions   id, tenant_id, idempotency_key (unique per tenant), request_fingerprint,
               description, metadata, reverses_transaction_id (unique, same tenant),
               created_at
entries        id, tenant_id, (transaction_id, tenant_id) -> transactions,
               (account_id, tenant_id, currency) -> accounts,
               direction, amount > 0, created_at
holds          id, tenant_id, idempotency_key (unique per tenant), debit/credit account
               (same tenant + currency, deferred FKs), amount, status, expires_at,
               posted_amount, posted_transaction_id -> transactions (unique)
```

- **Double entry.** A transaction is a set of entries whose debits equal credits *per
  currency*. Moving money is never "subtract here, add there" as two separate operations.
- **Normal balance.** Each account says which side increases it. A customer wallet is a
  liability of the platform (credit-normal). The platform's bank account is an asset
  (debit-normal). So a deposit is `debit cash / credit wallet` and both balances go up,
  which is what an accountant expects. The transfer API names its sides
  `debit_account_id` / `credit_account_id` for this reason: "from/to" stops making sense
  once assets and liabilities appear on the same transfer.
- **Integer minor units.** `bigint` cents, never floats. The API is strict: `10.0` and
  `"10"` are rejected, not coerced. Amounts are capped at 10¹² minor units, so every
  value is also a JavaScript-safe integer.
- **UUIDv7 primary keys** (built into Postgres 18). They're time-ordered, so inserts land at
  the right edge of the B-tree instead of scattering like random UUIDv4.

---

## 3. Where each invariant is enforced

The application validates everything first so it can return precise errors. The database
enforces the same rules anyway, so a buggy deploy or a manual `psql` session can't break
them. `tests/test_database_invariants.py` bypasses the app and attacks the schema directly.

| Invariant | Application | Database | Test |
|---|---|---|---|
| Transaction balances per currency, ≥ 2 entries | `_assert_balanced` | deferred constraint triggers on `transactions` and `entries`, checked at `COMMIT` | `test_unbalanced_entries_fail_at_commit`, `test_cannot_append_entries_to_a_committed_transaction` |
| No overdraft on protected accounts | – (left to the DB on purpose, see §4) | `CHECK (allow_overdraft OR balance >= 0)` | `test_concurrent_withdrawals_cannot_overdraw` |
| Entry currency = account currency | `_check_accounts` | composite FK `(account_id, tenant_id, currency) → accounts` | `test_entry_currency_must_match_account_currency` |
| Entries, accounts and transactions share one tenant | tenant-scoped queries | composite FKs on `(…, tenant_id)` | `test_entries_cannot_touch_another_tenants_account`, `test_cannot_reverse_another_tenants_transaction` |
| History is append-only | no update/delete code paths | the API's role has no `UPDATE`/`DELETE`/`TRUNCATE` on history (§13); `BEFORE UPDATE/DELETE/TRUNCATE` triggers raise for everyone else | `test_the_api_role_cannot_tamper`, `test_history_is_append_only` |
| Account identity fixed, totals monotonic | – | `accounts_guard_update` trigger | `test_account_identity_and_totals_cannot_be_rewound` |
| A transaction is reversed at most once | – | `UNIQUE (reverses_transaction_id)` | `test_reversal_restores_balances_and_can_only_happen_once` |
| One request per idempotency key does the work | `ON CONFLICT DO NOTHING` + fingerprint | `UNIQUE (tenant_id, idempotency_key)` | `test_concurrent_duplicates_execute_exactly_once` |
| Held funds can't be spent twice | – | `CHECK (allow_overdraft OR available >= 0)`, where `available` subtracts pending outflows | `test_holds_and_transfers_compete_for_one_available_balance` |
| A hold resolves exactly once, and its terms never change | row lock on the hold | `holds_guard_update` trigger, state-shape CHECKs, `UNIQUE (posted_transaction_id)` | `test_concurrent_posts_capture_a_hold_exactly_once`, `test_hold_terms_are_immutable` |
| Pending totals equal the open holds | – | `CHECK (… _pending >= 0)`, plus reconciliation | `test_concurrent_sweepers_release_each_hold_exactly_once` |

The balance check is *deferred* because the header row and its entries are separate
INSERTs. An immediate check would fail after the first entry. The `entries` trigger
catches someone appending an entry to an already-committed transaction.

---

## 4. Concurrency: why an UPDATE with a CHECK beats a read-check-write

The obvious implementation has a race:

```python
balance = SELECT balance FROM accounts WHERE id = $1     # two requests both read 100
if balance < amount: raise InsufficientFunds              # both pass
UPDATE accounts SET balance = balance - amount ...        # both write -> -10 overall
```

You can fix that with `SELECT ... FOR UPDATE` or `SERIALIZABLE` (which brings retry
loops). This code does something simpler:

```sql
UPDATE accounts SET debits_posted = debits_posted + $1 WHERE id = $2;
-- CHECK (allow_overdraft OR balance >= 0) is evaluated on the *new* row version
```

Under `READ COMMITTED`, an UPDATE that has to wait for another transaction's row lock
re-reads the **latest committed** row version once it gets the lock (Postgres calls this
EvalPlanQual), recomputes the new value from it, and then checks the constraint against
the result. Locking, re-reading and validating happen in one statement, so the
application has no race window to get wrong.

**Evidence.** I mutated the code to use a read-then-write check in Python and removed the
CHECK. The race test then let **25 of 50** concurrent $10 withdrawals through against a
$100 balance, and the random-traffic test drove a wallet to **−1,178**. With the real
implementation the result is exactly 10 successes and 40 rejections, every time.

### Deadlocks and lock ordering

A transfer locks two account rows. Run `A→B` and `B→A` at the same time and each can hold
one row while waiting for the other. Postgres detects the cycle after `deadlock_timeout`
(1 s) and kills one of them. The fix is a global lock order: `_update_account_totals`
always updates accounts sorted by id, so every transaction queues on the same "first" row
and no cycle can form.

- `test_unordered_row_locking_really_does_deadlock` reproduces the deadlock
  deterministically with raw SQL.
- `test_opposing_transfers_do_not_deadlock` runs 200 interleaved opposing transfers. With
  the `sorted()` removed it fails with `DeadlockDetected`; with it, all 200 succeed.

I chose not to retry on deadlock. A retry loop would hide the bug rather than prevent it.

---

## 5. Lock ordering and MultiXacts: a failed optimization

On a hot account, every transfer queues behind the row lock. So throughput is bounded by
1 ÷ the time a transaction holds that lock. The first version took locks *before*
inserting entries. "Take hot locks as late as possible" is standard advice, so I moved the
`UPDATE accounts` after the `INSERT INTO entries`, to shrink the critical section.

**It made hot-account throughput ~40% worse** (≈ 560 → ≈ 335 req/s across runs). Uniform
traffic didn't change.

The cause is the foreign key. Inserting an entry makes Postgres take a `FOR KEY SHARE` lock
on the referenced account row. If the transaction already holds that row's
`FOR NO KEY UPDATE` lock (from its own UPDATE), the share lock costs nothing. If it
doesn't, the share lock must coexist with the other transactions locking that row, so
Postgres records all of them in a **MultiXact**, a shared structure with its own SLRU
cache and lock contention. I confirmed this with `scripts/hot_row_probe.sh`, which counts
MultiXacts created and samples `pg_stat_activity` wait events:

| Order | Throughput (2 hot accounts, 32 clients, probe running) | MultiXacts created | Top wait |
|---|---:|---:|---|
| entries, then lock rows | 170 req/s | **12,756** (~6 per transfer) | `Lock:transactionid` 350, `LWLock:BufferContent` 68 |
| lock rows, then entries ✅ | 544 req/s | **0** | `Lock:transactionid` 217, `Lock:tuple` 93 |

With locks first, what remains is plain row-lock queueing, which is inherent to a single
hot row. Lessons: taking locks late is not automatically better when foreign keys point at
the hot row, and it's worth measuring before trusting the textbook. The reasoning is now a
comment in `post_transaction`.

**If hot accounts mattered in production**, the next steps would be:
1. **Sharded sub-accounts.** Split a hot account into N rows, pick one per transfer, and sum
   them for reads. This removes the single-row bound.
2. **Batching.** Post many transfers for the hot account in one database transaction, as
   [TigerBeetle](https://tigerbeetle.com) does.
3. Drop the FK to `accounts` on the hot path and rely on the reconciliation job. I'd do
   this last, because it gives up a guarantee for speed.

---

## 6. Idempotency

Every write takes an `Idempotency-Key` header. The key is stored on the transaction row
itself (`UNIQUE`), so "did this request already happen?" and "record that it happened"
are the same atomic INSERT:

```sql
INSERT INTO transactions (idempotency_key, request_fingerprint, ...)
VALUES (...) ON CONFLICT (idempotency_key) DO NOTHING RETURNING ...
```

- **Nothing returned → replay.** Load the stored transaction and return it with
  `Idempotent-Replayed: true`. The body is identical to the first response, which a test
  asserts.
- **Concurrent duplicates.** If the first request is still in flight, the INSERT waits on
  the unique index until that transaction ends. If it committed, the duplicate replays.
  If it rolled back, the duplicate goes ahead and does the work itself. No `409 in
  progress` state and no locking table are needed: Postgres's unique index *is* the lock.
  This is tested with 25 simultaneous identical requests: exactly one executes and all 25
  return the same transaction.
- **Key reuse with a different body** is a client bug, so it gets a `422` instead of a
  silent replay of the wrong thing. The fingerprint is a SHA-256 of the *operation* plus
  the canonical JSON body, so reusing a key across endpoints is caught too.
- **Failures are not cached.** A rejected request (e.g. insufficient funds) rolls back
  entirely, so a retry with the same key re-executes. Stripe caches error responses
  instead. I chose this because for a balance-dependent rejection, retrying after a
  top-up *should* work. `test_failed_attempts_are_not_cached...` pins this behaviour.

**Trade-offs and limitations:**
- Keys are scoped per tenant, `UNIQUE (tenant_id, idempotency_key)`, so two customers can
  both send `order-1001`.
- Keys are kept forever, since they *are* the transaction rows. That's cheap (one indexed
  text column) and means a replay works years later, but a high-volume system might move
  them to a separate table with a TTL.

---

## 7. Cached balances and reconciliation

Balances come from `debits_posted` / `credits_posted` on the account row, updated in the
same database transaction as the entries, so a current-balance read is O(1).
The entries remain the source of truth:

- `GET /accounts/{id}/balance?as_of=` recomputes a historical balance from entries, using
  a covering index `(account_id, created_at) INCLUDE (direction, amount)`.
- `GET /admin/reconciliation` checks that every account's cached totals equal the sums of its
  entries and that every transaction balances. It runs in a single
  `REPEATABLE READ READ ONLY` snapshot. Without that, a transfer committing between two
  of its queries could show up as a false mismatch. Every load-test run finishes by
  calling it. It's the one query allowed to run long: it lifts the per-connection
  `statement_timeout` with `SET LOCAL` for its own transaction only.

A test deliberately corrupts an account's totals in a scratch database and checks that the
mismatch is reported.

*Rejected alternative: updating totals from a trigger on `entries`.* That makes drift
impossible by construction, but it hides the lock order inside the database, where it
depends on the order entries are inserted. I preferred keeping the lock order explicit in
one Python function and detecting drift.

---

## 8. Reversals instead of edits

Entries can't be updated or deleted. A mistake is corrected by `POST
/transactions/{id}/reversal`, which posts the mirror image of the original entries.
`UNIQUE (reverses_transaction_id)` makes a double reversal impossible even when two arrive
concurrently with different keys. A reversal is an ordinary transaction, so it follows
the overdraft rule too. If Bob already spent the money, reversing Alice's payment to him
fails with `insufficient_funds` instead of putting Bob's wallet in the red.

---

## 9. Tenancy and authentication

**Model.** A tenant owns accounts and transactions. Clients authenticate with
`Authorization: Bearer zs_…`. Operators create tenants and keys through `/admin/*`, using
a separate `ADMIN_TOKEN`. If that variable isn't set, the admin API is disabled.

**API keys.** A key is `zs_` plus 256 random bits. Only its SHA-256 hash is stored, and the
plaintext appears once, in the creation response. I didn't use bcrypt or argon2: those
exist to slow down guessing *low-entropy* passwords, and a 256-bit random key can't be
guessed either way. A fast hash keeps authentication a single indexed lookup. Keys can be
revoked, and rotation is "issue a second key, deploy it, revoke the first", which a test
covers.

Lookups are cached per API worker for 30 s, so a request doesn't pay an extra query. The
cost is that a revoked key keeps working for up to 30 s on each worker. A test documents
that trade-off, and `API_KEY_CACHE_TTL_S=0` turns caching off. The admin token is compared
with `hmac.compare_digest`. API keys don't need a constant-time comparison, because they're
found by hash, never compared character by character.

**Isolation, in two layers.**
1. Every service query filters by the caller's tenant. Another tenant's resource gets a
   `404` that's identical to a missing one, never a `403` that would confirm it exists.
2. The schema makes cross-tenant data impossible even if a query forgets its filter.
   Entries carry `tenant_id` and reference `(transaction_id, tenant_id)` and
   `(account_id, tenant_id, currency)`. A reversal references
   `(reverses_transaction_id, tenant_id)`.

Mutation testing showed both layers working. Removing the tenant filter from account reads
made the isolation test fail: another tenant's balance became readable. Removing it from
transfer validation did *not* move any money. The composite FK rejected the entry, and the
request failed with a 500 instead of a clean 404.

**A regression found by measuring.** The first version also gave `transactions.tenant_id` a
plain FK to `tenants`. Correctness tests all passed, but the load test fell from ~930 to
~735 req/s. The cause was §5's problem in a new place. Each INSERT into `transactions` took
a `KEY SHARE` lock on its tenant's row, and with every transfer in the load test belonging
to one tenant, those locks merged into **7,824 MultiXacts in 10 seconds**. That FK is
implied anyway: a transaction needs ≥ 2 entries, each entry must match the transaction's
tenant and an account's tenant, and accounts reference `tenants`. So it was dropped, and
the migration says why. Throughput went back to 936 req/s. A busy tenant is the normal
case for a ledger, so this matters more in production than in the benchmark. The
redundant single-column `entries → transactions` FK went too.

**Migrating existing data.** `0002_tenants.sql` assigns pre-tenancy rows to a "legacy"
tenant. `transactions` and `entries` are append-only, so the migration turns their guard
triggers off for the backfill and back on before committing, all inside the migration's
own transaction. I tested it against a database populated through the old API.

**Not done:** Postgres row-level security as a third layer (it needs `SET LOCAL` of the
tenant per transaction, and an admin role that bypasses it), per-tenant rate limits, and
scoped keys (read-only keys, keys limited to certain accounts).

---

## 10. Timeouts

Without limits, a transfer queued behind a locked account waits forever while holding a
pooled connection, and enough of those take down the service. Every pooled connection is
opened with:

| Setting | Default | Bounds |
|---|---:|---|
| `lock_timeout` | 2 s | waiting for a row lock, e.g. a hot account or a stuck batch job |
| `statement_timeout` | 5 s | any single query (also covers lock waits if `lock_timeout` is off) |
| `idle_in_transaction_session_timeout` | 10 s | a session that opened a transaction and stopped, holding its locks |
| pool wait (`DB_POOL_TIMEOUT_S`) | 5 s | waiting for a free connection when the pool is saturated |

These are set as connection `options`, so they cost no extra round-trip per request. Each
maps to `503` with `Retry-After: 1` and a specific `code` (`lock_timeout`,
`statement_timeout`, `pool_timeout`). A 503 is honest here: the database transaction
rolled back, so *nothing was written*, and retrying with the same `Idempotency-Key` is
safe. `test_waiting_on_a_locked_account_fails_fast_and_is_safe_to_retry` holds an
account's row lock from another session and checks four things: the transfer fails in
~300 ms, the balance is untouched, and the same key then succeeds as a real execution,
not a replay.

`lock_timeout` (2 s) is deliberately longer than Postgres's `deadlock_timeout` (1 s), so a
genuine deadlock is still reported as one. The sorted lock order means there shouldn't be
any.

---

## 11. Pending transfers (holds)

A hold reserves money without moving it, like a card authorization or a hotel deposit.
It's created **pending**, then resolved exactly once: **posted** (captured, in full or in
part, with any remainder released), **voided** (released by the client), or **expired**
(released by the sweeper).

**Pending totals, not pending entries.** A hold doesn't write entries. It adds its amount
to the debit account's `debits_pending` and the credit account's `credits_pending`.
Entries stay "money that has moved", so history, `as_of` balances and the original
reconciliation all work unchanged. Posting a hold releases the pending amount and posts
an ordinary transaction for the captured amount *in the same database transaction*, with
one combined UPDATE per account.

**Available balance.** `available` is a generated column: posted balance minus pending
*outflows*. Pending inflows don't count until they're posted, which is the conservative
choice. The overdraft constraint moved from `balance` to `available`. That one change is
what makes holds safe under concurrency: holds and transfers both go through the same
`UPDATE … CHECK`, so they compete for a single number and can't jointly spend the same
money. `test_holds_and_transfers_compete_for_one_available_balance` fires 15 holds and 15
transfers of $10 at a $100 balance, and exactly 10 succeed in any mix. Mutation check:
leaving the constraint on `balance` makes 4 hold tests fail, because held funds become
spendable.

**Exactly-once resolution.** Posting and voiding lock the hold row (`FOR UPDATE`) and
require `status = 'pending'`. Twenty concurrent captures with different keys produce one
`200` and nineteen `409 hold_not_pending`. Ten post-vs-void races each have exactly one
winner. The schema backs this up: a trigger allows only `pending → posted | voided |
expired`, once, with the hold's terms frozen. CHECKs tie each status to its fields (only
posted holds have a `posted_transaction_id`, etc.), and `credits_pending` / `debits_pending`
can't go negative. Mutation check: with the row lock removed, the double capture still
doesn't happen. The pending-total CHECK and the status trigger abort the losers, which get
500s instead of clean 409s.

**Idempotency.** Creating a hold claims `UNIQUE (tenant_id, idempotency_key)` on the
`holds` table. Posting one claims a key on `transactions`, since posting creates a
transaction, and replays by finding the hold whose `posted_transaction_id` is that
transaction. Voiding needs no key because it's naturally idempotent: voiding a voided hold
returns it unchanged. A hold replay returns the hold's *current* state, which may have
been posted since. One limitation: hold keys and transaction keys live in different
tables, so a client reusing one key for a hold and for a transfer gets both executed.

**Deferred foreign keys, for a lock-order reason.** The hold row is inserted first,
because that INSERT is what claims the idempotency key. Then the account rows are locked.
An immediate FK check on that insert would take `KEY SHARE` locks on the accounts
*before* this transaction holds their update locks, which is exactly the MultiXact
pattern from §5. So the hold's account FKs are `DEFERRABLE INITIALLY DEFERRED`. They're
checked at `COMMIT`, when this transaction already holds the stronger locks and the check
costs nothing.

**Expiry with `SKIP LOCKED`.** Every API worker runs a sweeper every 5 s
(`HOLD_SWEEP_INTERVAL_S`). It claims up to 500 expired holds with
`FOR UPDATE SKIP LOCKED`, releases them with one aggregated, id-ordered UPDATE per
account, and marks them expired. With `SKIP LOCKED`, concurrent sweepers take *disjoint*
batches instead of queueing behind each other, so there's no leader election or job
scheduler to run. A test runs four sweepers over 60 expired holds: the batches add up to
exactly 60, and pending totals end at zero. Without `SKIP LOCKED` the result is still
correct, because locked rows are re-checked after waiting, but sweepers serialize. So
`SKIP LOCKED` buys throughput, not correctness. A hold whose expiry has passed can't be
posted (`409 hold_expired`) even before the sweeper reaches it.

**Lock order.** Everything follows one order: idempotency key (unique index) → hold row →
account rows by id. Transfers take only account rows, in the same order, so the new paths
can't form a cycle with the old ones.

---

## 12. The demo console

The console at `/` is for people who want to see the guarantees rather than read about
them. It's built to add no new trust or new ways to move money:

- **A thin client over the public API.** Every action is an ordinary API call with the
  sandbox's own key. The Wire panel shows each request and response and can copy it as
  `curl`, so the page also works as API documentation. It's one HTML file, one stylesheet
  and one script, served by the API itself. There's no build step and no CDN. The DOM is
  built with `createElement`/`textContent`, never `innerHTML`, so an account name can't
  inject markup.
- **Opt-in.** The console, `POST /sandbox` and `POST /demo/race` are only registered when
  `DEMO_ENABLED` is set. Otherwise they return 404 like any unknown route.
- **Sandbox signup is rate limited in the database.** An in-memory limiter would apply
  per worker, so 4 workers would allow 4× the limit, and more with more instances. Each
  signup is logged in `sandbox_signups`, and the check-then-insert runs under a
  transaction-scoped advisory lock. Without it, ten concurrent signups could all count
  "2 so far" and all pass. A test fires ten at once with a limit of three and gets exactly
  three. Client addresses are stored only as hashes. Behind a proxy, uvicorn needs
  `FORWARDED_ALLOW_IPS` so the address comes from `X-Forwarded-For`.
- **The race runs on the server.** Browsers open about six HTTP/1.1 connections per
  origin, so firing 50 `fetch`es would mostly test the browser's queue. `POST /demo/race`
  runs the attempts through the same `service.post_transaction` as `/transfers`, each on
  its own pooled connection with its own Idempotency-Key. The first wave checks out its
  connections and waits at a gate, so those attempts reach Postgres together. Concurrency
  is capped at half the worker's pool, so one race can't starve other requests. The
  response includes each attempt's timing, and an audit that re-adds the two accounts'
  entries in a `REPEATABLE READ` snapshot and compares them with the cached totals.
- **Sandboxes are never deleted.** The ledger is append-only by design, so a public demo
  should run on a database you're happy to throw away.

---

## 13. Least-privilege database role

Until this change the API connected as the schema owner, and under docker-compose that
was a superuser. That quietly weakened every trigger in §3, because **triggers only bind
roles that can't remove them**:

- The table owner can run `ALTER TABLE entries DISABLE TRIGGER entries_append_only`.
- A superuser can run `SET session_replication_role = replica`, which skips triggers
  entirely.

So a bug or an SQL injection in the API could have rewritten history.
`test_the_owner_could_rewrite_history_which_is_why_the_api_is_not_the_owner` does exactly
that as the owner, inside a transaction it rolls back.

**Two roles, two jobs.** Migrations run as the owner (`MIGRATION_DATABASE_URL`). The API
connects as a login that's a member of `zerosum_app` (`migrations/0005_app_role.sql`),
which can do what the API does and nothing else:

| Table | Granted | `UPDATE` allowed on |
|---|---|---|
| `transactions`, `entries` | `SELECT`, `INSERT` | nothing: history is write-once |
| `accounts` | `SELECT`, `INSERT` | the four running totals only, so name, currency, normal balance, overdraft flag and tenant are fixed at creation |
| `holds` | `SELECT`, `INSERT` | `status`, `posted_amount`, `posted_transaction_id`, `resolved_at` |
| `api_keys` | `SELECT`, `INSERT` | `revoked_at` |
| `tenants`, `sandbox_signups` | `SELECT`, `INSERT` | nothing |
| `schema_migrations` | nothing | nothing |

Column-level `UPDATE` is also what `SELECT … FOR UPDATE` needs, so the hold and sweeper
paths work unchanged.

**The triggers stay.** They still bind everyone who can't switch them off, including an
operator with full table privileges in `psql`. The invariant tests that need statements
the API isn't allowed to attempt now run as the owner, to keep proving that layer.

**Provisioning without a password in git.** `zerosum_app` is a `NOLOGIN` group role
created by the migration. `python -m zerosum.migrate` then creates or updates the API's
login from `APP_DB_USER`/`APP_DB_PASSWORD` and grants it membership. Re-running it rotates
the password. It refuses a login that could get around the grants: a superuser, one with
`CREATEROLE`, `CREATEDB`, `BYPASSRLS` or replication rights, a member of any other role
(e.g. `pg_write_all_data`), the owner itself, or a role that owns tables. On startup the
API logs a warning if it finds itself connected as a superuser or as the owner.

**Kept honest by a test.** There are deliberately no `ALTER DEFAULT PRIVILEGES`, so a new
table starts with no access for the API. `test_privilege_matrix_is_exactly_what_the_api_needs`
compares every table's grants, column by column, with an expected matrix. Adding a table or
widening a grant fails CI until the matrix is updated on purpose. The whole test suite also
connects as a least-privilege login, so it proves the grants are sufficient as well as
minimal.

**Cost:** a privilege check is a catalog lookup per statement, so the runtime cost is
small. The load test passes against the least-privilege stack with clean reconciliation.
I haven't done a controlled before/after throughput comparison.

---

## 14. Webhooks: a transactional outbox

Clients need to hear about changes: a hold the sweeper expired, a transfer another
system posted. The classic way to get this wrong is a **dual write**: commit the
transfer, then publish the event. A crash between the two loses the event. Publishing
first announces a transfer that might still roll back.

**The outbox.** `webhooks.emit()` runs *inside* the money transaction. One statement
inserts the event and one `webhook_deliveries` row for each subscribed endpoint:

```sql
WITH e AS (INSERT INTO events (tenant_id, type, data) ... RETURNING id, tenant_id, type)
INSERT INTO webhook_deliveries (tenant_id, endpoint_id, event_id)
SELECT e.tenant_id, w.id, e.id FROM e JOIN webhook_endpoints w ON ... -- subscribed, active
```

So the event commits if and only if the money does. Tests check both directions: no event
for a rejected or replayed request, and exactly one `transaction.posted` per committed
transaction after 30 concurrent withdrawals race for a balance that covers 10.

Events: `transaction.posted` (transfers, transactions, reversals, captures, race
attempts), and `hold.created`, `hold.posted`, `hold.voided`, `hold.expired`. The sweeper
emits `hold.expired` for its whole batch in the same statement shape. Events are immutable
(trigger), and the API's role can only insert and read them.

**Keeping the hot path cheap.** The outbox adds one statement to every transfer, so it
was designed around the lesson from §5:

- `events.tenant_id` has no FK to `tenants` (the same reasoning as
  `transactions.tenant_id`).
- `webhook_deliveries.endpoint_id` has no FK to `webhook_endpoints`. An FK check would
  KEY SHARE-lock the endpoint row on every transfer: one hot row per tenant, which is the
  MultiXact pile-up again. The only writer is the `INSERT … SELECT` above, which joins on
  the tenant's own endpoints, and endpoints are never deleted (only disabled), so the
  reference can't dangle.
- The FK from deliveries to `events` stays. It points at a row this same transaction just
  inserted, so there's nothing to contend for.

**Measured cost.** This was an A/B test against the same database: the `main` image and
this one, alternating, two 15-second runs each, 1,000 wallets, 32 clients, and tenants
with no endpoints. `main` reached 837 and 913 req/s, the outbox build 720 and 720: about
**18% lower throughput** on the hottest path, with every run's reconciliation clean. That
is the price of one more statement per transfer, carrying a ~0.5 KB jsonb payload. I
haven't profiled which part dominates. §15 lists two ways to win it back. I kept the
simple version because it's correct, and the cost is known rather than guessed.

**Delivery.** A dispatcher runs in every API worker, like the hold sweeper:

1. **Claim.** One statement: `UPDATE … WHERE id IN (SELECT … FOR UPDATE SKIP LOCKED)`
   increments `attempts` and pushes `next_attempt_at` 60 s ahead as a *lease*. Concurrent
   dispatchers get disjoint batches. A dispatcher that dies mid-send just lets its lease
   lapse, and another one retries. That makes delivery at least once, so receivers dedupe
   on `Zerosum-Event-Id`.
2. **Send** with no transaction open and the pooled connection returned, so a slow
   receiver can't hold locks or starve the pool. The timeout is 5 s and redirects are not
   followed.
3. **Record** the outcome with `WHERE id = … AND attempts = <the claimed attempt>`. If
   the lease lapsed and a newer attempt has started, the stale result is discarded instead
   of overwriting it (there's a test for exactly this).

A 2xx counts as delivered. Anything else is retried after 5 s, 30 s, 2 min, 10 min,
30 min, 2 h and 6 h, each with ±20% jitter: 8 attempts over about 9 hours. After that the
delivery is marked `failed`, and `POST /webhook-deliveries/{id}/retry` starts a fresh
round. Disabling an endpoint fails its pending deliveries. A test runs six dispatchers
against 40 deliveries and checks each event arrives exactly once.

**Ordering is not guaranteed**, and the docs say so. Retries reorder deliveries, and
uuidv7 ids follow insert time, not commit time. Receivers should treat events as "this
resource changed", and either use the payload's state or re-fetch the resource. `GET
/events` offers the same feed for polling and catch-up.

**Signatures.** `Zerosum-Signature: t=<unix>,v1=<hex HMAC-SHA256(secret, "<t>.<body>")>`.
The timestamp is inside the MAC, so a captured request can't be replayed after the
receiver's tolerance window (5 minutes in `verify_signature`). Several `v1` values are
accepted, to allow secret rotation. Unlike API keys, the secret must be stored in
plaintext because signing needs it. Encrypting it at rest is in §15.

**SSRF.** Webhook URLs are chosen by tenants, so without a guard the server could be made
to request `http://169.254.169.254/` (cloud credentials), `localhost:5432`, or the admin
API. The guards:

- Registration rejects non-https URLs, embedded credentials, and literal private,
  loopback, link-local or reserved IPs (IPv4-mapped IPv6 included).
- Hostnames are resolved again before **every** send, and all their addresses must be
  public. A name can be re-pointed after registration.
- Redirects are never followed, the HTTP client ignores proxy environment variables,
  and response bodies are never stored.

The remaining gap is DNS rebinding between our check and the HTTP client's own lookup.
Closing it means connecting to the checked IP while sending the original hostname for
TLS, or routing egress through a filtering proxy. `WEBHOOK_ALLOW_PRIVATE_URLS` turns the
guard off for local development (docker-compose sets it so the console's receiver on
localhost works). It must stay off in production.

**Demo.** The console's Webhooks tab subscribes a throwaway receiver hosted by the API
itself (`/demo/sinks/…`, demo mode only). It can make the next two deliveries fail, so you
watch them retry and land. It checks every signature in the browser with WebCrypto.

---

## 15. What I'd build next

- **Event streaming to internal systems:** relay the `events` outbox to Kafka, or read it
  with logical replication (CDC), for consumers that need more than webhooks.
- **Encrypt webhook secrets at rest** with a KMS-held key, and add an endpoint to rotate
  them, with an overlap window (receivers already accept several `v1` signatures).
- **Win back the outbox's ~18% (§14):** fold the event insert into the same statement as
  the entries insert (one round trip fewer per transfer), and for immutable resources
  store a reference rather than a copy of the payload. Profile first to see which
  matters.
- **Retention for `events` and `webhook_deliveries`:** partition by month and drop old
  partitions once their deliveries are settled.
- **Partitioning `entries`** by month once it reaches hundreds of millions of rows.
- **PgBouncer** in transaction-pooling mode once (instances × pool size) approaches
  `max_connections`.
- **Pagination consistency:** keyset pagination by entry id is stable, but a transaction
  that commits late can get a lower id than one already returned. History pages don't
  care. A change-feed consumer would need a commit-ordered sequence instead, which applies to
  `GET /events` too.
