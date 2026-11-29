-- Pending transfers (holds): reserve funds now, then post (capture) or void them later.
--
-- A hold never creates entries. It moves amounts into the accounts' *pending* totals,
-- which reduce what is available to spend. Posting a hold releases the pending amount
-- and posts an ordinary transaction (with entries) in the same database transaction, so
-- the entry log stays the single source of truth for posted money.

-- ---------------------------------------------------------------------------------------
-- Pending totals and available balance
-- ---------------------------------------------------------------------------------------
ALTER TABLE accounts
    ADD COLUMN debits_pending  bigint NOT NULL DEFAULT 0
        CONSTRAINT accounts_debits_pending_non_negative CHECK (debits_pending >= 0),
    ADD COLUMN credits_pending bigint NOT NULL DEFAULT 0
        CONSTRAINT accounts_credits_pending_non_negative CHECK (credits_pending >= 0);

-- Conservative: pending amounts *leaving* an account reduce what it can spend, while
-- pending amounts arriving don't count until they're posted.
ALTER TABLE accounts
    ADD COLUMN available bigint GENERATED ALWAYS AS (
        CASE normal_balance
            WHEN 'credit' THEN credits_posted - debits_posted - debits_pending
            ELSE debits_posted - credits_posted - credits_pending
        END
    ) STORED;

-- The overdraft rule moves from balance to available (available <= balance always, so
-- this is strictly stronger). Same constraint name, so existing error mapping still works.
ALTER TABLE accounts DROP CONSTRAINT accounts_no_overdraft;
ALTER TABLE accounts
    ADD CONSTRAINT accounts_no_overdraft CHECK (allow_overdraft OR available >= 0);

-- ---------------------------------------------------------------------------------------
-- Holds
-- ---------------------------------------------------------------------------------------
CREATE TABLE holds (
    id                    uuid        PRIMARY KEY DEFAULT uuidv7(),
    tenant_id             uuid        NOT NULL,
    idempotency_key       text        NOT NULL CHECK (length(idempotency_key) BETWEEN 1 AND 255),
    request_fingerprint   text        NOT NULL,
    debit_account_id      uuid        NOT NULL,
    credit_account_id     uuid        NOT NULL,
    currency              text        NOT NULL,
    amount                bigint      NOT NULL CHECK (amount > 0),
    status                text        NOT NULL DEFAULT 'pending'
                                      CHECK (status IN ('pending', 'posted', 'voided', 'expired')),
    expires_at            timestamptz NOT NULL,
    posted_amount         bigint,
    posted_transaction_id uuid,
    description           text        CHECK (length(description) <= 500),
    metadata              jsonb       NOT NULL DEFAULT '{}'::jsonb,
    created_at            timestamptz NOT NULL DEFAULT now(),
    resolved_at           timestamptz,

    CONSTRAINT holds_tenant_idempotency_key_key UNIQUE (tenant_id, idempotency_key),
    CONSTRAINT holds_distinct_accounts CHECK (debit_account_id <> credit_account_id),
    CONSTRAINT holds_expires_after_creation CHECK (expires_at > created_at),
    -- Shape of each state: only posted holds have a posting; only pending ones are open.
    CONSTRAINT holds_posting_matches_status CHECK (
        (status = 'posted') = (posted_transaction_id IS NOT NULL)
        AND (status = 'posted') = (posted_amount IS NOT NULL)
    ),
    CONSTRAINT holds_posted_amount_within_hold CHECK (posted_amount BETWEEN 1 AND amount),
    CONSTRAINT holds_resolved_at_matches_status CHECK (
        (status = 'pending') = (resolved_at IS NULL)
    ),
    CONSTRAINT holds_posted_transaction_once UNIQUE (posted_transaction_id),

    -- Same-tenant, same-currency accounts, as for entries. DEFERRED on purpose: the
    -- hold row is inserted *before* the account rows are locked (the insert is what
    -- claims the idempotency key). An immediate FK check would take KEY SHARE locks on
    -- the accounts first, recreating the MultiXact contention from DESIGN.md §5 on hot
    -- accounts. Checked at COMMIT instead, by which time this transaction already holds
    -- the stronger row locks and the check costs nothing extra.
    CONSTRAINT holds_debit_account_fkey
        FOREIGN KEY (debit_account_id, tenant_id, currency)
        REFERENCES accounts (id, tenant_id, currency) DEFERRABLE INITIALLY DEFERRED,
    CONSTRAINT holds_credit_account_fkey
        FOREIGN KEY (credit_account_id, tenant_id, currency)
        REFERENCES accounts (id, tenant_id, currency) DEFERRABLE INITIALLY DEFERRED,
    CONSTRAINT holds_posted_transaction_fkey
        FOREIGN KEY (posted_transaction_id, tenant_id) REFERENCES transactions (id, tenant_id)
);

-- What the expiry sweeper scans: only open holds, in expiry order.
CREATE INDEX holds_pending_expires_at_idx ON holds (expires_at) WHERE status = 'pending';
CREATE INDEX holds_debit_account_pending_idx ON holds (debit_account_id) WHERE status = 'pending';
CREATE INDEX holds_credit_account_pending_idx ON holds (credit_account_id) WHERE status = 'pending';

-- A hold's terms are fixed, and its status moves forward exactly once:
-- pending -> posted | voided | expired. Holds are never deleted.
CREATE FUNCTION ledger_guard_hold_update() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.status <> 'pending' THEN
        RAISE EXCEPTION 'hold % is already %; it cannot change', OLD.id, OLD.status;
    END IF;
    IF NEW.status = 'pending' THEN
        RAISE EXCEPTION 'hold %: an update must resolve it (posted, voided or expired)', OLD.id;
    END IF;
    IF (NEW.id, NEW.tenant_id, NEW.idempotency_key, NEW.request_fingerprint,
        NEW.debit_account_id, NEW.credit_account_id, NEW.currency, NEW.amount,
        NEW.expires_at, NEW.description, NEW.metadata, NEW.created_at)
       IS DISTINCT FROM
       (OLD.id, OLD.tenant_id, OLD.idempotency_key, OLD.request_fingerprint,
        OLD.debit_account_id, OLD.credit_account_id, OLD.currency, OLD.amount,
        OLD.expires_at, OLD.description, OLD.metadata, OLD.created_at) THEN
        RAISE EXCEPTION 'hold %: only status and resolution fields can change', OLD.id;
    END IF;
    RETURN NEW;
END
$$;

CREATE TRIGGER holds_guard_update
    BEFORE UPDATE ON holds
    FOR EACH ROW EXECUTE FUNCTION ledger_guard_hold_update();
CREATE FUNCTION ledger_forbid_hold_removal() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'holds are never deleted; void a pending hold instead';
END
$$;

CREATE TRIGGER holds_no_delete
    BEFORE DELETE ON holds
    FOR EACH ROW EXECUTE FUNCTION ledger_forbid_hold_removal();
CREATE TRIGGER holds_no_truncate
    BEFORE TRUNCATE ON holds
    FOR EACH STATEMENT EXECUTE FUNCTION ledger_forbid_hold_removal();
