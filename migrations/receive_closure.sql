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
