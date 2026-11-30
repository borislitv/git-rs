CREATE TABLE blame_builds (
    namespace uuid NOT NULL REFERENCES namespaces(id),
    key_hash bytea NOT NULL CHECK (octet_length(key_hash) = 32),
    canonical bytea NOT NULL CHECK (octet_length(canonical) BETWEEN 1 AND 8192),
    protocol integer NOT NULL DEFAULT 1 CHECK (protocol = 1),
    token uuid NOT NULL,
    generation bigint NOT NULL CHECK (generation > 0),
    lease_until timestamptz NOT NULL,
    hard_until timestamptz NOT NULL,
    PRIMARY KEY(namespace, key_hash)
);
ALTER TABLE jobs
    ADD COLUMN build_key bytea,
    ADD COLUMN build_token uuid,
    ADD COLUMN build_generation bigint,
    ADD COLUMN checkpoint_write boolean NOT NULL DEFAULT false,
    ADD COLUMN checkpoint_previous uuid,
    ADD COLUMN checkpoint_digest bytea,
    ADD CONSTRAINT checkpoint_expected CHECK (
        (checkpoint_previous IS NULL AND checkpoint_digest IS NULL)
        OR (checkpoint_previous IS NOT NULL AND checkpoint_digest IS NOT NULL AND octet_length(checkpoint_digest)=32)),
    ADD CONSTRAINT job_build_owner CHECK (
        (build_key IS NULL AND build_token IS NULL AND build_generation IS NULL)
        OR (build_key IS NOT NULL AND octet_length(build_key)=32 AND build_token IS NOT NULL
            AND build_generation IS NOT NULL AND build_generation>0)),
    ADD FOREIGN KEY(namespace, build_key) REFERENCES blame_builds(namespace, key_hash);
-- Ordinary opaque takeover must not inherit an expired parent binding. Keep
-- the v1 claim API unchanged; a bound claim attaches its new parent afterward.
CREATE FUNCTION clear_job_build_owner() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
    IF NEW.token<>OLD.token THEN
        NEW.build_key := NULL; NEW.build_token := NULL; NEW.build_generation := NULL;
        NEW.checkpoint_write := false; NEW.checkpoint_previous := NULL; NEW.checkpoint_digest := NULL;
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER clear_job_build_owner BEFORE UPDATE OF token ON jobs
    FOR EACH ROW EXECUTE FUNCTION clear_job_build_owner();

CREATE TABLE build_chunks (
    namespace uuid NOT NULL,
    build_key bytea NOT NULL,
    token uuid NOT NULL,
    generation bigint NOT NULL,
    child uuid NOT NULL,
    PRIMARY KEY(namespace, build_key, token, generation, child),
    FOREIGN KEY(namespace, build_key) REFERENCES blame_builds(namespace, key_hash),
    FOREIGN KEY(namespace, child) REFERENCES payloads(namespace, id)
);
CREATE INDEX build_chunks_child ON build_chunks(namespace, child);
CREATE TABLE manifest_roots (
    namespace uuid NOT NULL,
    payload uuid NOT NULL,
    kind integer NOT NULL CHECK (kind BETWEEN 1 AND 3),
    children integer NOT NULL CHECK (children BETWEEN 0 AND 64),
    total_bytes bigint NOT NULL CHECK (total_bytes BETWEEN 0 AND 268435456),
    PRIMARY KEY(namespace, payload),
    FOREIGN KEY(namespace, payload) REFERENCES payloads(namespace, id)
);
CREATE TABLE manifest_children (
    namespace uuid NOT NULL,
    parent uuid NOT NULL,
    ordinal integer NOT NULL CHECK (ordinal BETWEEN 0 AND 63),
    child uuid NOT NULL,
    digest bytea NOT NULL CHECK (octet_length(digest) = 32),
    size bigint NOT NULL CHECK (size BETWEEN 1 AND 4194304),
    PRIMARY KEY(namespace, parent, ordinal),
    CHECK (parent <> child),
    FOREIGN KEY(namespace, parent) REFERENCES manifest_roots(namespace, payload),
    FOREIGN KEY(namespace, child) REFERENCES payloads(namespace, id)
);
CREATE INDEX manifest_children_child ON manifest_children(namespace, child);
