-- Least privilege: the API connects as a role that can do what the API does and no more.
--
-- Until now the API connected as the schema owner (a superuser under docker-compose). The
-- append-only and guard triggers only bind roles that can't switch them off, and an owner
-- can (ALTER TABLE ... DISABLE TRIGGER), as can any superuser (SET session_replication_role
-- = replica skips triggers entirely). A bug or SQL injection in the API could therefore
-- rewrite history. Connected as zerosum_app it can't, and that's a privilege check
-- before any trigger runs.
--
-- zerosum_app is a NOLOGIN group role. A deployment creates the login role the API uses
-- and grants it membership (python -m zerosum.migrate does this from APP_DB_USER and
-- APP_DB_PASSWORD), so no password ever lives in a migration.
--
-- There are deliberately no ALTER DEFAULT PRIVILEGES: every future table has to grant
-- exactly what the API needs, and tests/test_privileges.py pins the full matrix.

DO $$
BEGIN
    CREATE ROLE zerosum_app NOLOGIN;
EXCEPTION WHEN duplicate_object THEN
    NULL;  -- roles are cluster-wide: another database on this server already created it
END
$$;

GRANT USAGE ON SCHEMA public TO zerosum_app;

-- Ledger history: written once, read forever. No UPDATE, DELETE or TRUNCATE at all.
GRANT SELECT, INSERT ON transactions, entries TO zerosum_app;

-- Accounts: created with their identity fixed; afterwards only the four running totals
-- move. Name, currency, normal balance, overdraft flag and tenant can't change.
GRANT SELECT, INSERT ON accounts TO zerosum_app;
GRANT UPDATE (debits_posted, credits_posted, debits_pending, credits_pending)
    ON accounts TO zerosum_app;

-- Holds: terms fixed at creation; only the resolution fields change, once (the trigger
-- enforces the state machine, the grant limits which columns can be touched at all).
-- Column-level UPDATE is also what SELECT ... FOR UPDATE needs.
GRANT SELECT, INSERT ON holds TO zerosum_app;
GRANT UPDATE (status, posted_amount, posted_transaction_id, resolved_at)
    ON holds TO zerosum_app;

-- Tenants and keys: created through the admin API; a key can only be revoked.
GRANT SELECT, INSERT ON tenants TO zerosum_app;
GRANT SELECT, INSERT ON api_keys TO zerosum_app;
GRANT UPDATE (revoked_at) ON api_keys TO zerosum_app;

GRANT SELECT, INSERT ON sandbox_signups TO zerosum_app;

-- schema_migrations: no access. The API has no business knowing or changing it.
