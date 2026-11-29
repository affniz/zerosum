-- Multi-tenancy: tenants own accounts and transactions; API keys authenticate them.
--
-- Isolation is enforced by the schema, not just by WHERE clauses: composite foreign keys
-- make it impossible for an entry to reference another tenant's account or transaction,
-- or for a transaction to reverse another tenant's transaction.

CREATE TABLE tenants (
    id         uuid        PRIMARY KEY DEFAULT uuidv7(),
    name       text        NOT NULL CHECK (length(name) BETWEEN 1 AND 200),
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE api_keys (
    id         uuid        PRIMARY KEY DEFAULT uuidv7(),
    tenant_id  uuid        NOT NULL REFERENCES tenants (id),
    name       text        CHECK (length(name) <= 200),
    -- First characters of the key, safe to show in UIs and logs ("zs_3hQk9a...").
    prefix     text        NOT NULL,
    -- SHA-256 of the full key. The plaintext is shown once at creation and never stored.
    -- A fast hash is fine (no bcrypt): keys are 256-bit random, so there's nothing to
    -- brute-force, and auth stays a single indexed lookup.
    key_hash   text        NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    revoked_at timestamptz,
    CONSTRAINT api_keys_key_hash_key UNIQUE (key_hash)
);
CREATE INDEX api_keys_tenant_id_idx ON api_keys (tenant_id);

ALTER TABLE accounts     ADD COLUMN tenant_id uuid REFERENCES tenants (id);
-- Deliberately no direct FK from transactions.tenant_id to tenants. Every INSERT into
-- transactions would take a KEY SHARE lock on the tenant's single row, and with many
-- concurrent transfers for one tenant those locks pile up into MultiXacts (measured:
-- 7,824 in 10 s, -20% throughput). The FK is implied anyway: a transaction must have >= 2
-- entries (deferred trigger), each entry must match the transaction's (id, tenant_id)
-- and an account's (id, tenant_id, currency), and accounts.tenant_id references tenants.
ALTER TABLE transactions ADD COLUMN tenant_id uuid;
ALTER TABLE entries      ADD COLUMN tenant_id uuid;

-- Existing data (from before tenancy) is assigned to a "legacy" tenant. Transactions and
-- entries are append-only, so their guard triggers are switched off for this one
-- backfill, inside the migration's transaction, and switched back on before it commits.
DO $$
DECLARE
    legacy uuid;
BEGIN
    IF EXISTS (SELECT 1 FROM accounts) OR EXISTS (SELECT 1 FROM transactions) THEN
        INSERT INTO tenants (name) VALUES ('legacy (pre-tenancy data)') RETURNING id INTO legacy;
        UPDATE accounts SET tenant_id = legacy;

        ALTER TABLE transactions DISABLE TRIGGER transactions_append_only;
        ALTER TABLE entries      DISABLE TRIGGER entries_append_only;
        UPDATE transactions SET tenant_id = legacy;
        UPDATE entries      SET tenant_id = legacy;
        ALTER TABLE transactions ENABLE TRIGGER transactions_append_only;
        ALTER TABLE entries      ENABLE TRIGGER entries_append_only;
    END IF;
END
$$;

ALTER TABLE accounts     ALTER COLUMN tenant_id SET NOT NULL;
ALTER TABLE transactions ALTER COLUMN tenant_id SET NOT NULL;
ALTER TABLE entries      ALTER COLUMN tenant_id SET NOT NULL;

CREATE INDEX accounts_tenant_id_idx ON accounts (tenant_id);

-- Idempotency keys are scoped per tenant: two customers may both send "order-1001".
ALTER TABLE transactions DROP CONSTRAINT transactions_idempotency_key_key;
ALTER TABLE transactions
    ADD CONSTRAINT transactions_tenant_idempotency_key_key UNIQUE (tenant_id, idempotency_key);

-- Targets for the composite foreign keys below.
ALTER TABLE accounts
    ADD CONSTRAINT accounts_id_tenant_currency_key UNIQUE (id, tenant_id, currency);
ALTER TABLE transactions
    ADD CONSTRAINT transactions_id_tenant_key UNIQUE (id, tenant_id);

-- An entry's account and its transaction must both belong to the entry's tenant (and the
-- account's currency must still match, as before).
ALTER TABLE entries DROP CONSTRAINT entries_account_currency_fkey;
ALTER TABLE accounts DROP CONSTRAINT accounts_id_currency_key;
ALTER TABLE entries
    ADD CONSTRAINT entries_account_tenant_currency_fkey
        FOREIGN KEY (account_id, tenant_id, currency) REFERENCES accounts (id, tenant_id, currency);
ALTER TABLE entries
    ADD CONSTRAINT entries_transaction_tenant_fkey
        FOREIGN KEY (transaction_id, tenant_id) REFERENCES transactions (id, tenant_id);
-- Superseded by the composite key above; dropping it saves an FK check per entry.
ALTER TABLE entries DROP CONSTRAINT entries_transaction_id_fkey;

-- A reversal must stay inside its tenant.
ALTER TABLE transactions
    ADD CONSTRAINT transactions_reverses_same_tenant_fkey
        FOREIGN KEY (reverses_transaction_id, tenant_id) REFERENCES transactions (id, tenant_id);

-- An account can't be moved between tenants.
CREATE OR REPLACE FUNCTION ledger_guard_account_update() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.id <> OLD.id
       OR NEW.tenant_id <> OLD.tenant_id
       OR NEW.currency <> OLD.currency
       OR NEW.normal_balance <> OLD.normal_balance THEN
        RAISE EXCEPTION 'account %: id, tenant, currency and normal_balance are immutable', OLD.id;
    END IF;
    IF NEW.debits_posted < OLD.debits_posted OR NEW.credits_posted < OLD.credits_posted THEN
        RAISE EXCEPTION 'account %: posted totals can only increase', OLD.id;
    END IF;
    RETURN NEW;
END
$$;
