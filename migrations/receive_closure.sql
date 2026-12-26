SET LOCAL search_path TO git_rs, pg_catalog;

-- The receive transaction records only fully checked, self-contained packs.
-- Retirement removes the proof; legacy catalog rows do not inherit one.
CREATE TABLE IF NOT EXISTS receive_closed_packs (
    pack_key text PRIMARY KEY REFERENCES packs(pack_key) ON DELETE CASCADE,
    operation_id uuid NOT NULL REFERENCES operations(id),
    storage_epoch bigint NOT NULL CHECK (storage_epoch >= 0),
    validator integer NOT NULL CHECK (validator > 0),
    entries integer NOT NULL CONSTRAINT receive_closed_entries_bound CHECK (entries BETWEEN 1 AND 64000000),
    native_hash text NOT NULL,
    idx_key text NOT NULL,
    pack_digest text NOT NULL,
    idx_digest text NOT NULL,
    pack_size bigint NOT NULL,
    idx_size bigint NOT NULL
);
REVOKE ALL ON receive_closed_packs FROM PUBLIC;

-- Existing layout-3 databases have the original 600k profile as a CHECK.
-- Keep the physical ceiling here; the configured admission runs before intake.
DO $upgrade$
BEGIN
    IF EXISTS (SELECT FROM pg_constraint WHERE conrelid='git_rs.receive_closed_packs'::regclass
               AND conname='receive_closed_packs_entries_check') THEN
        ALTER TABLE receive_closed_packs
            DROP CONSTRAINT receive_closed_packs_entries_check,
            ADD CONSTRAINT receive_closed_entries_bound CHECK (entries BETWEEN 1 AND 64000000);
    END IF;
END $upgrade$;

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

-- A warning-free target proves the typed graph below it. Its pack may
-- depend on other packs. Only object-preserving swaps carry these
-- facts across epochs. Truncation deletes ref_updates and cascades the facts.
CREATE TABLE IF NOT EXISTS receive_tip_catalog (
    repo_id uuid PRIMARY KEY REFERENCES repositories(id) ON DELETE CASCADE,
    storage_epoch bigint NOT NULL CHECK (storage_epoch>=0),
    manifest bytea NOT NULL CHECK (octet_length(manifest)=32)
);
REVOKE ALL ON receive_tip_catalog FROM PUBLIC;
CREATE TABLE IF NOT EXISTS receive_tips (
    repo_id uuid NOT NULL REFERENCES receive_tip_catalog(repo_id) ON DELETE CASCADE,
    oid bytea NOT NULL CHECK (octet_length(oid)=20),
    operation_id uuid NOT NULL,
    ordinal integer NOT NULL,
    generation bigint NOT NULL,
    validator integer NOT NULL,
    PRIMARY KEY (repo_id, oid),
    FOREIGN KEY (operation_id,ordinal) REFERENCES ref_updates(operation_id,ordinal) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS receive_tips_latest ON receive_tips(repo_id,generation DESC,oid);
CREATE INDEX IF NOT EXISTS receive_tips_update ON receive_tips(operation_id,ordinal);
REVOKE ALL ON receive_tips FROM PUBLIC;

-- The caller holds the repository row lock from publish. Drop stale facts
-- before appending any new pack. An unrecognized catalog must never inherit
-- a proof simply because its generation or epoch has caught up.
CREATE OR REPLACE FUNCTION receive_prepare_tips(p_repo uuid,p_epoch bigint)
RETURNS void LANGUAGE plpgsql SET search_path = pg_catalog, git_rs, pg_temp AS $$
DECLARE current_manifest bytea := maintenance_catalog_manifest(p_repo);
BEGIN
    DELETE FROM receive_tip_catalog WHERE repo_id=p_repo
        AND (storage_epoch<>p_epoch OR manifest<>current_manifest);
    INSERT INTO receive_tip_catalog VALUES(p_repo,p_epoch,current_manifest)
        ON CONFLICT (repo_id) DO NOTHING;
END $$;

-- Remove the all-or-none signature from earlier v3 preview installations.
DROP FUNCTION IF EXISTS git_rs.receive_record_tips(uuid,uuid,bigint,integer);
CREATE OR REPLACE FUNCTION receive_record_tips(p_repo uuid,p_operation uuid,p_epoch bigint,p_validator integer,p_clean boolean[])
RETURNS void LANGUAGE plpgsql SET search_path = pg_catalog, git_rs, pg_temp AS $$
BEGIN
    -- An alias or deduplicated push leaves the checked manifest unchanged.
    IF EXISTS (SELECT FROM packs WHERE repo_id=p_repo AND operation_id=p_operation) THEN
        UPDATE receive_tip_catalog SET manifest=maintenance_catalog_manifest(p_repo)
            WHERE repo_id=p_repo AND storage_epoch=p_epoch;
    END IF;
    -- publish has locked the repository. Neither the command names nor their
    -- previous values alone are evidence. Collapse aliases of the same target.
    INSERT INTO receive_tips(repo_id,oid,operation_id,ordinal,generation,validator)
        SELECT DISTINCT ON (u.new_oid) o.repo_id,u.new_oid,o.id,u.ordinal,o.generation,p_validator
        FROM operations o JOIN ref_updates u ON u.operation_id=o.id
        WHERE o.id=p_operation AND o.repo_id=p_repo AND u.new_oid IS NOT NULL AND p_clean[u.ordinal]
        ORDER BY u.new_oid,u.ordinal
        ON CONFLICT (repo_id,oid) DO UPDATE SET
            operation_id=excluded.operation_id, ordinal=excluded.ordinal, generation=excluded.generation,
            validator=excluded.validator;
    -- A long branch can depend on its last proof to accept even one more
    -- commit. Never evict that proof because unrelated refs were published.
    -- Both oid columns are NOT NULL. The refs cap bounds the live targets,
    -- and the generation index bounds the additional history we keep.
    DELETE FROM receive_tips WHERE repo_id=p_repo AND oid IN (
        SELECT oid FROM receive_tips WHERE repo_id=p_repo ORDER BY generation DESC,oid OFFSET 4096
    ) AND oid NOT IN (SELECT oid FROM refs WHERE repo_id=p_repo);
END $$;

CREATE OR REPLACE FUNCTION receive_carry_tips(p_repo uuid,p_epoch bigint,p_before bytea,p_after bytea)
RETURNS void LANGUAGE plpgsql SET search_path = pg_catalog, git_rs, pg_temp AS $$
BEGIN
    UPDATE receive_tip_catalog SET storage_epoch=p_epoch+1,manifest=p_after
        WHERE repo_id=p_repo AND storage_epoch=p_epoch AND manifest=p_before;
    IF NOT FOUND THEN DELETE FROM receive_tip_catalog WHERE repo_id=p_repo; END IF;
END $$;

-- Physical layout only. A pack of full objects may be left in place during
-- a partial swap; its objects can still reference history in other packs.
CREATE TABLE IF NOT EXISTS full_object_packs (
    pack_key text PRIMARY KEY REFERENCES packs(pack_key) ON DELETE CASCADE,
    operation_id uuid NOT NULL,
    entry_digest bytea NOT NULL CHECK (octet_length(entry_digest)=32)
);
REVOKE ALL ON full_object_packs FROM PUBLIC;
CREATE OR REPLACE VIEW full_object_catalog AS
    SELECT p.repo_id,p.native_hash,p.pack_key FROM packs p JOIN full_object_packs f
        ON p.pack_key=f.pack_key AND p.operation_id=f.operation_id
    WHERE f.entry_digest=sha256(maintenance_manifest_entry(p.native_hash,p.pack_key,p.idx_key,
        p.pack_digest,p.idx_digest,p.pack_size,p.idx_size));
REVOKE ALL ON full_object_catalog FROM PUBLIC;

CREATE OR REPLACE FUNCTION record_full_pack(p_repo uuid,p_operation uuid,p_key text)
RETURNS void LANGUAGE sql SET search_path = pg_catalog, git_rs, pg_temp AS $$
    INSERT INTO full_object_packs
        SELECT p.pack_key,p.operation_id,sha256(maintenance_manifest_entry(p.native_hash,p.pack_key,
            p.idx_key,p.pack_digest,p.idx_digest,p.pack_size,p.idx_size))
        FROM packs p WHERE p.repo_id=p_repo AND p.operation_id=p_operation AND p.pack_key=p_key
$$;

-- A truncate replaces the entire catalog with one indexed writer output.
-- Its REF deltas have in-pack bases, but are neither full entries nor a
-- warning-free receive. No existing or externally supplied pack inherits this.
CREATE TABLE IF NOT EXISTS self_contained_delta_packs (
    pack_key text PRIMARY KEY REFERENCES packs(pack_key) ON DELETE CASCADE,
    operation_id uuid NOT NULL REFERENCES operations(id),
    entry_digest bytea NOT NULL CHECK (octet_length(entry_digest)=32)
);
REVOKE ALL ON self_contained_delta_packs FROM PUBLIC;
CREATE OR REPLACE VIEW self_contained_delta_catalog AS
    SELECT p.repo_id,p.native_hash,p.pack_key FROM packs p JOIN self_contained_delta_packs d
        ON p.pack_key=d.pack_key AND p.operation_id=d.operation_id
    JOIN operations o ON o.id=p.operation_id AND o.repo_id=p.repo_id AND o.generation=p.generation
    WHERE d.entry_digest=sha256(maintenance_manifest_entry(p.native_hash,p.pack_key,p.idx_key,
        p.pack_digest,p.idx_digest,p.pack_size,p.idx_size));
REVOKE ALL ON self_contained_delta_catalog FROM PUBLIC;

REVOKE EXECUTE ON FUNCTION receive_prepare_tips(uuid,bigint),
    receive_record_tips(uuid,uuid,bigint,integer,boolean[]), receive_carry_tips(uuid,bigint,bytea,bytea),
    record_full_pack(uuid,uuid,text) FROM PUBLIC;
