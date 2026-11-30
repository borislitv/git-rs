-- Core tables for an empty cache. Blame ownership and physical encoding are
-- installed in the same transaction, from the same definitions used for upgrades.
CREATE SCHEMA IF NOT EXISTS git_rs_cache;
REVOKE ALL ON SCHEMA git_rs_cache FROM PUBLIC;
SET LOCAL search_path = git_rs_cache, pg_catalog;
CREATE TABLE schema_version (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    version integer NOT NULL CHECK (version = 4)
);
INSERT INTO schema_version VALUES (true, 4);

CREATE TABLE namespaces (
    id uuid PRIMARY KEY,
    owner uuid NOT NULL,
    owner_role name NOT NULL DEFAULT current_user,
    prefix text NOT NULL UNIQUE CHECK (prefix = 'cache/' || id::text || '/'),
    state text NOT NULL DEFAULT 'active' CHECK (state IN ('active', 'quiescing', 'retired')),
    max_rows integer NOT NULL CHECK (max_rows BETWEEN 16 AND 1000000),
    max_bytes bigint NOT NULL CHECK (max_bytes BETWEEN 1 AND 1099511627776),
    used_rows integer NOT NULL DEFAULT 0 CHECK (used_rows >= 0 AND used_rows <= max_rows),
    used_bytes bigint NOT NULL DEFAULT 0 CHECK (used_bytes >= 0 AND used_bytes <= max_bytes)
);
CREATE TABLE jobs (
    namespace uuid NOT NULL REFERENCES namespaces(id),
    key_hash bytea NOT NULL CHECK (octet_length(key_hash) = 32),
    canonical bytea NOT NULL CHECK (octet_length(canonical) BETWEEN 1 AND 8192),
    token uuid NOT NULL,
    generation bigint NOT NULL CHECK (generation > 0),
    lease_until timestamptz NOT NULL,
    hard_until timestamptz NOT NULL,
    state text NOT NULL CHECK (state IN ('computing', 'ready')),
    staged_payload uuid,
    PRIMARY KEY (namespace, key_hash)
);
CREATE TABLE payloads (
    namespace uuid NOT NULL REFERENCES namespaces(id),
    id uuid NOT NULL,
    key_hash bytea NOT NULL,
    token uuid NOT NULL,
    generation bigint NOT NULL,
    object_key text CHECK (length(object_key) <= 128),
    digest bytea NOT NULL CHECK (octet_length(digest) = 32),
    size bigint NOT NULL CHECK (size BETWEEN 0 AND 8388608),
    body bytea CHECK (octet_length(body) <= 8388608),
    state text NOT NULL CHECK (state IN ('staged', 'live', 'retired')),
    retired_at timestamptz,
    delete_after timestamptz,
    last_delete_at timestamptz,
    delete_attempts bigint NOT NULL DEFAULT 0 CHECK (delete_attempts >= 0),
    PRIMARY KEY (namespace, id),
    UNIQUE (object_key),
    CHECK (object_key IS NULL OR object_key = 'cache/' || namespace::text || '/' || id::text),
    CONSTRAINT payloads_check2 CHECK ((state = 'retired') = (retired_at IS NOT NULL AND delete_after IS NOT NULL)),
    FOREIGN KEY (namespace, key_hash) REFERENCES jobs(namespace, key_hash)
);
CREATE TABLE directory (
    namespace uuid NOT NULL,
    key_hash bytea NOT NULL,
    payload uuid NOT NULL,
    state text NOT NULL CHECK (state IN ('ready', 'expired')),
    expires_at timestamptz NOT NULL,
    PRIMARY KEY (namespace, key_hash),
    FOREIGN KEY (namespace, key_hash) REFERENCES jobs(namespace, key_hash),
    FOREIGN KEY (namespace, payload) REFERENCES payloads(namespace, id)
);
CREATE INDEX directory_expiry ON directory(namespace, expires_at, key_hash) WHERE state = 'ready';
CREATE INDEX directory_payload ON directory(namespace, payload);
CREATE TABLE read_holds (
    namespace uuid NOT NULL,
    reader uuid NOT NULL,
    payload uuid NOT NULL,
    lease_until timestamptz NOT NULL,
    PRIMARY KEY (namespace, reader),
    FOREIGN KEY (namespace, payload) REFERENCES payloads(namespace, id)
);
CREATE INDEX read_holds_expiry ON read_holds(namespace, lease_until, reader);
CREATE INDEX read_holds_payload ON read_holds(namespace, payload, lease_until);
CREATE TABLE upload_intents (
    namespace uuid NOT NULL,
    attempt uuid NOT NULL,
    state text NOT NULL CHECK (state IN ('planned', 'confirmed', 'unknown', 'retired')),
    last_result text NOT NULL DEFAULT 'planned' CHECK (length(last_result) <= 64),
    reconciled_at timestamptz,
    PRIMARY KEY (namespace, attempt),
    FOREIGN KEY (namespace, attempt) REFERENCES payloads(namespace, id)
);
CREATE INDEX pending_intents ON upload_intents(namespace, attempt) WHERE state IN ('planned', 'unknown', 'confirmed');
CREATE INDEX retired_payloads ON payloads(namespace, delete_after, id) WHERE state = 'retired';
CREATE TABLE maintenance_claims (
    namespace uuid PRIMARY KEY REFERENCES namespaces(id),
    token uuid NOT NULL,
    generation bigint NOT NULL CHECK (generation > 0),
    lease_until timestamptz NOT NULL
);
