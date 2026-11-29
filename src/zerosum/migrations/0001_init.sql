-- Double-entry ledger schema.
--
-- The application enforces every rule below too, but the database is the last line of
-- defence: even a buggy deploy or a hand-written SQL session cannot create money, move it
-- between currencies, overdraw a protected account, or rewrite history.

-- ---------------------------------------------------------------------------------------
-- Accounts
-- ---------------------------------------------------------------------------------------
CREATE TABLE accounts (
    id              uuid        PRIMARY KEY DEFAULT uuidv7(),
    name            text        NOT NULL CHECK (length(name) BETWEEN 1 AND 200),
    currency        text        NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    -- Which side increases the balance: 'debit' for assets/expenses, 'credit' for
    -- liabilities/equity/revenue (e.g. a customer wallet is a liability of the platform).
    normal_balance  text        NOT NULL CHECK (normal_balance IN ('debit', 'credit')),
    allow_overdraft boolean     NOT NULL DEFAULT false,
    -- Running totals, maintained in the same database transaction that inserts entries.
    -- They make balance reads O(1); the reconciliation job proves they match the entries.
    debits_posted   bigint      NOT NULL DEFAULT 0 CHECK (debits_posted >= 0),
    credits_posted  bigint      NOT NULL DEFAULT 0 CHECK (credits_posted >= 0),
    balance         bigint      GENERATED ALWAYS AS (
                        CASE normal_balance
                            WHEN 'credit' THEN credits_posted - debits_posted
                            ELSE debits_posted - credits_posted
                        END
                    ) STORED,
    created_at      timestamptz NOT NULL DEFAULT now(),

    -- Target for the composite foreign key on entries, so an entry's currency must match
    -- its account's currency.
    CONSTRAINT accounts_id_currency_key UNIQUE (id, currency),
    -- Evaluated on every UPDATE against the latest committed row version, so concurrent
    -- withdrawals serialize on the row lock and can never jointly overdraw the account.
    CONSTRAINT accounts_no_overdraft CHECK (allow_overdraft OR balance >= 0)
);

-- Identity, currency and normal side are fixed once an account exists, and posted totals
-- only ever grow. Accounts are never deleted (their entries reference them anyway).
CREATE FUNCTION ledger_guard_account_update() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.id <> OLD.id
       OR NEW.currency <> OLD.currency
       OR NEW.normal_balance <> OLD.normal_balance THEN
        RAISE EXCEPTION 'account %: id, currency and normal_balance are immutable', OLD.id;
    END IF;
    IF NEW.debits_posted < OLD.debits_posted OR NEW.credits_posted < OLD.credits_posted THEN
        RAISE EXCEPTION 'account %: posted totals can only increase', OLD.id;
    END IF;
    RETURN NEW;
END
$$;

CREATE TRIGGER accounts_guard_update
    BEFORE UPDATE ON accounts
    FOR EACH ROW EXECUTE FUNCTION ledger_guard_account_update();

-- ---------------------------------------------------------------------------------------
-- Transactions (journal headers) and entries (postings)
-- ---------------------------------------------------------------------------------------
CREATE TABLE transactions (
    id                      uuid        PRIMARY KEY DEFAULT uuidv7(),
    idempotency_key         text        NOT NULL CHECK (length(idempotency_key) BETWEEN 1 AND 255),
    -- SHA-256 of the operation + canonical request body. A retry with the same key but a
    -- different body is a client bug and is rejected instead of silently replayed.
    request_fingerprint     text        NOT NULL,
    description             text        CHECK (length(description) <= 500),
    metadata                jsonb       NOT NULL DEFAULT '{}'::jsonb,
    reverses_transaction_id uuid        REFERENCES transactions (id),
    created_at              timestamptz NOT NULL DEFAULT now(),

    CONSTRAINT transactions_idempotency_key_key UNIQUE (idempotency_key),
    CONSTRAINT transactions_reversed_once UNIQUE (reverses_transaction_id)
);

CREATE TABLE entries (
    id             bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    transaction_id uuid        NOT NULL REFERENCES transactions (id),
    account_id     uuid        NOT NULL,
    currency       text        NOT NULL,
    direction      text        NOT NULL CHECK (direction IN ('debit', 'credit')),
    -- Integer minor units (cents). Never floats.
    amount         bigint      NOT NULL CHECK (amount > 0),
    created_at     timestamptz NOT NULL DEFAULT now(),

    CONSTRAINT entries_account_currency_fkey
        FOREIGN KEY (account_id, currency) REFERENCES accounts (id, currency)
);

-- Keyset pagination of an account's history (newest first).
CREATE INDEX entries_account_id_id_idx ON entries (account_id, id);
-- Point-in-time balances; INCLUDE makes them index-only scans.
CREATE INDEX entries_account_id_created_at_idx
    ON entries (account_id, created_at) INCLUDE (direction, amount);
CREATE INDEX entries_transaction_id_idx ON entries (transaction_id);

-- ---------------------------------------------------------------------------------------
-- Every transaction must balance: per currency, debits = credits, with >= 2 entries.
-- Checked at COMMIT (deferred) because the header and its entries are separate INSERTs.
-- ---------------------------------------------------------------------------------------
CREATE FUNCTION ledger_assert_balanced(txn_id uuid) RETURNS void
LANGUAGE plpgsql AS $$
DECLARE
    entry_count integer;
    offending   record;
BEGIN
    SELECT count(*) INTO entry_count FROM entries WHERE transaction_id = txn_id;
    IF entry_count < 2 THEN
        RAISE EXCEPTION 'transaction % has % entries; at least 2 are required', txn_id, entry_count
            USING ERRCODE = 'check_violation', CONSTRAINT = 'transactions_must_balance';
    END IF;

    SELECT currency,
           coalesce(sum(amount) FILTER (WHERE direction = 'debit'), 0)  AS debits,
           coalesce(sum(amount) FILTER (WHERE direction = 'credit'), 0) AS credits
      INTO offending
      FROM entries
     WHERE transaction_id = txn_id
     GROUP BY currency
    HAVING coalesce(sum(amount) FILTER (WHERE direction = 'debit'), 0)
        <> coalesce(sum(amount) FILTER (WHERE direction = 'credit'), 0)
     LIMIT 1;
    IF FOUND THEN
        RAISE EXCEPTION 'transaction % is unbalanced in %: debits % <> credits %',
                txn_id, offending.currency, offending.debits, offending.credits
            USING ERRCODE = 'check_violation', CONSTRAINT = 'transactions_must_balance';
    END IF;
END
$$;

CREATE FUNCTION ledger_check_new_transaction() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    PERFORM ledger_assert_balanced(NEW.id);
    RETURN NULL;
END
$$;

CREATE FUNCTION ledger_check_new_entry() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    -- Also catches entries appended later to an already-committed transaction.
    PERFORM ledger_assert_balanced(NEW.transaction_id);
    RETURN NULL;
END
$$;

CREATE CONSTRAINT TRIGGER transactions_must_balance
    AFTER INSERT ON transactions
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION ledger_check_new_transaction();

CREATE CONSTRAINT TRIGGER entries_must_balance
    AFTER INSERT ON entries
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION ledger_check_new_entry();

-- ---------------------------------------------------------------------------------------
-- History is append-only. Mistakes are corrected with a reversing transaction.
-- ---------------------------------------------------------------------------------------
CREATE FUNCTION ledger_forbid_mutation() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION '% is append-only; post a reversing transaction instead', TG_TABLE_NAME;
END
$$;

CREATE TRIGGER transactions_append_only
    BEFORE UPDATE OR DELETE ON transactions
    FOR EACH ROW EXECUTE FUNCTION ledger_forbid_mutation();
CREATE TRIGGER transactions_no_truncate
    BEFORE TRUNCATE ON transactions
    FOR EACH STATEMENT EXECUTE FUNCTION ledger_forbid_mutation();

CREATE TRIGGER entries_append_only
    BEFORE UPDATE OR DELETE ON entries
    FOR EACH ROW EXECUTE FUNCTION ledger_forbid_mutation();
CREATE TRIGGER entries_no_truncate
    BEFORE TRUNCATE ON entries
    FOR EACH STATEMENT EXECUTE FUNCTION ledger_forbid_mutation();
