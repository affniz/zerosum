-- Webhooks through a transactional outbox.
--
-- Every change worth telling a client about writes an event row *in the same database
-- transaction* as the change itself, together with one delivery row per subscribed
-- endpoint. A committed transfer therefore always has its event and deliveries, and a
-- rolled-back one never does. There's no "commit, then try to publish" gap to lose
-- events in. A dispatcher in each API worker sends due deliveries afterwards, at least
-- once, with retries.

-- ---------------------------------------------------------------------------------------
-- Events: the outbox, and a per-tenant event log clients can also page through.
-- ---------------------------------------------------------------------------------------
CREATE TABLE events (
    id         uuid        PRIMARY KEY DEFAULT uuidv7(),
    -- No FK to tenants, for the same reason as transactions.tenant_id (0002): every write
    -- would KEY SHARE-lock the tenant's single row and pile up MultiXacts under load.
    tenant_id  uuid        NOT NULL,
    type       text        NOT NULL CHECK (type IN (
                   'transaction.posted',
                   'hold.created', 'hold.posted', 'hold.voided', 'hold.expired')),
    data       jsonb       NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX events_tenant_id_id_idx ON events (tenant_id, id);

CREATE FUNCTION ledger_forbid_event_mutation() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'events are immutable: they record what already happened';
END
$$;
CREATE TRIGGER events_append_only
    BEFORE UPDATE OR DELETE ON events
    FOR EACH ROW EXECUTE FUNCTION ledger_forbid_event_mutation();
CREATE TRIGGER events_no_truncate
    BEFORE TRUNCATE ON events
    FOR EACH STATEMENT EXECUTE FUNCTION ledger_forbid_event_mutation();

-- ---------------------------------------------------------------------------------------
-- Endpoints a tenant subscribes. Never deleted, only disabled, so deliveries can always
-- point at them.
-- ---------------------------------------------------------------------------------------
CREATE TABLE webhook_endpoints (
    id          uuid        PRIMARY KEY DEFAULT uuidv7(),
    tenant_id   uuid        NOT NULL REFERENCES tenants (id),
    url         text        NOT NULL CHECK (length(url) <= 2048 AND url ~ '^https?://'),
    -- Kept in plaintext because signing needs it (unlike API keys, which are only ever
    -- compared, and so are stored hashed). Encrypting it at rest is in DESIGN.md "next".
    secret      text        NOT NULL,
    -- Empty means every event type.
    event_types text[]      NOT NULL DEFAULT '{}',
    description text        CHECK (length(description) <= 500),
    created_at  timestamptz NOT NULL DEFAULT now(),
    disabled_at timestamptz,
    CONSTRAINT webhook_endpoints_id_tenant_key UNIQUE (id, tenant_id)
);
CREATE INDEX webhook_endpoints_active_idx ON webhook_endpoints (tenant_id)
    WHERE disabled_at IS NULL;

-- ---------------------------------------------------------------------------------------
-- Deliveries: one per (endpoint, event), retried until delivered or out of attempts.
-- ---------------------------------------------------------------------------------------
CREATE TABLE webhook_deliveries (
    id               uuid        PRIMARY KEY DEFAULT uuidv7(),
    tenant_id        uuid        NOT NULL,
    -- No FK to webhook_endpoints, deliberately. Deliveries are inserted inside every money
    -- transaction, and an FK check would KEY SHARE-lock the endpoint row each time: one hot
    -- row per tenant, exactly the MultiXact pile-up measured in DESIGN.md §5. The only
    -- writer is the INSERT ... SELECT in webhooks.emit(), which joins on the tenant's own
    -- endpoints, and endpoints are never deleted, so the reference stays valid.
    endpoint_id      uuid        NOT NULL,
    -- This FK is free: the event row was inserted by the same transaction a moment ago.
    event_id         uuid        NOT NULL REFERENCES events (id),
    status           text        NOT NULL DEFAULT 'pending'
                                 CHECK (status IN ('pending', 'delivered', 'failed')),
    attempts         integer     NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    -- When it's next due. A dispatcher that claims a delivery pushes this forward as a
    -- lease, so a crashed dispatcher's claim simply expires and another one retries.
    next_attempt_at  timestamptz NOT NULL DEFAULT now(),
    last_attempt_at  timestamptz,
    last_status_code integer,
    last_error       text        CHECK (length(last_error) <= 500),
    delivered_at     timestamptz,
    created_at       timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT webhook_deliveries_once UNIQUE (endpoint_id, event_id),
    CONSTRAINT webhook_deliveries_delivered_at_matches_status
        CHECK ((status = 'delivered') = (delivered_at IS NOT NULL))
);
CREATE INDEX webhook_deliveries_due_idx ON webhook_deliveries (next_attempt_at)
    WHERE status = 'pending';
CREATE INDEX webhook_deliveries_tenant_id_id_idx ON webhook_deliveries (tenant_id, id);
CREATE INDEX webhook_deliveries_endpoint_idx ON webhook_deliveries (endpoint_id, id);

-- ---------------------------------------------------------------------------------------
-- Demo only: a built-in receiver for the console, so a visitor can watch deliveries
-- (and failures, and retries) arrive without running a server. Unreachable unless
-- DEMO_ENABLED is set.
-- ---------------------------------------------------------------------------------------
CREATE TABLE demo_sinks (
    token      text        PRIMARY KEY,
    tenant_id  uuid        NOT NULL REFERENCES tenants (id),
    -- Respond 500 to this many upcoming requests, to show retries.
    fail_next  integer     NOT NULL DEFAULT 0 CHECK (fail_next BETWEEN 0 AND 10),
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE demo_sink_requests (
    id             bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    token          text        NOT NULL REFERENCES demo_sinks (token),
    headers        jsonb       NOT NULL,
    body           text        NOT NULL CHECK (length(body) <= 65536),
    responded_with integer     NOT NULL,
    received_at    timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX demo_sink_requests_token_id_idx ON demo_sink_requests (token, id);

-- ---------------------------------------------------------------------------------------
-- Least privilege (see 0005): what the API needs and no more.
-- ---------------------------------------------------------------------------------------
GRANT SELECT, INSERT ON events TO zerosum_app;
GRANT SELECT, INSERT ON webhook_endpoints TO zerosum_app;
GRANT UPDATE (disabled_at) ON webhook_endpoints TO zerosum_app;
GRANT SELECT, INSERT ON webhook_deliveries TO zerosum_app;
GRANT UPDATE (status, attempts, next_attempt_at, last_attempt_at, last_status_code,
              last_error, delivered_at)
    ON webhook_deliveries TO zerosum_app;
GRANT SELECT, INSERT ON demo_sinks TO zerosum_app;
GRANT UPDATE (fail_next) ON demo_sinks TO zerosum_app;
GRANT SELECT, INSERT ON demo_sink_requests TO zerosum_app;
