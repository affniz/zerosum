-- Self-serve sandbox tenants for the demo console, and account listing.
--
-- POST /sandbox only exists when DEMO_ENABLED is set. Each signup is recorded here so
-- the rate limit holds across every API worker and instance, not just per process.

CREATE TABLE sandbox_signups (
    tenant_id   uuid        PRIMARY KEY REFERENCES tenants (id),
    -- SHA-256 of the client address, which keeps raw IPs out of the table. The IPv4 space
    -- is small enough to brute-force, so this is tidiness rather than anonymity; rows
    -- older than the rate-limit window serve no purpose and can be purged.
    client_hash text        NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX sandbox_signups_client_created_idx ON sandbox_signups (client_hash, created_at);
CREATE INDEX sandbox_signups_created_at_idx ON sandbox_signups (created_at);

-- GET /accounts pages through a tenant's accounts by id (uuidv7, so creation order).
-- This index serves that keyset scan, and its leading column still covers the tenant FK,
-- so the old single-column index is redundant.
CREATE INDEX accounts_tenant_id_id_idx ON accounts (tenant_id, id);
DROP INDEX accounts_tenant_id_idx;
