SET LOCAL search_path TO git_rs, pg_catalog;

-- The receive transaction records only fully checked, self-contained packs.
-- Retirement removes the proof; legacy catalog rows do not inherit one.
CREATE TABLE IF NOT EXISTS receive_closed_packs (
    pack_key text PRIMARY KEY REFERENCES packs(pack_key) ON DELETE CASCADE,
    operation_id uuid NOT NULL REFERENCES operations(id),
    storage_epoch bigint NOT NULL CHECK (storage_epoch >= 0),
    validator integer NOT NULL CHECK (validator > 0),
    entries integer NOT NULL CHECK (entries BETWEEN 1 AND 600000),
    native_hash text NOT NULL,
    idx_key text NOT NULL,
    pack_digest text NOT NULL,
    idx_digest text NOT NULL,
    pack_size bigint NOT NULL,
    idx_size bigint NOT NULL
);
REVOKE ALL ON receive_closed_packs FROM PUBLIC;

-- Serving and maintenance must agree on exactly which immutable publication
-- the proof belongs to. Callers must also match their held storage epoch.
CREATE OR REPLACE VIEW receive_closed_catalog AS
    SELECT p.repo_id,p.pack_key,p.native_hash,p.idx_key,p.pack_digest,p.idx_digest,
           p.pack_size,p.idx_size,c.storage_epoch,c.validator
    FROM receive_closed_packs c JOIN packs p ON p.pack_key=c.pack_key
    JOIN operations o ON o.id=p.operation_id AND o.repo_id=p.repo_id AND o.generation=p.generation
    WHERE (c.operation_id,c.native_hash,c.idx_key,c.pack_digest,c.idx_digest,c.pack_size,c.idx_size)
        = (p.operation_id,p.native_hash,p.idx_key,p.pack_digest,p.idx_digest,p.pack_size,p.idx_size);
REVOKE ALL ON receive_closed_catalog FROM PUBLIC;
