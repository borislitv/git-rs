-- Installed under the metadata lock, after the effective access view.
-- Non-owner logins get worker access only by GRANT.
CREATE TABLE IF NOT EXISTS git_rs.warm_targets (
    worker name NOT NULL,
    slot integer NOT NULL CHECK (slot BETWEEN 1 AND 64),
    repo_id uuid NOT NULL REFERENCES git_rs.repositories ON DELETE CASCADE,
    principal text NOT NULL CHECK (principal ~ '^[A-Za-z0-9_.@-]{1,128}$'),
    branch bytea NOT NULL CHECK (octet_length(branch) BETWEEN 12 AND 1024
        AND substring(branch FOR 11) = decode('726566732f68656164732f','hex')),
    path bytea NOT NULL CHECK (octet_length(path) BETWEEN 1 AND 4096),
    PRIMARY KEY (worker, slot)
);

-- Independent of the target row lifetime: revocation must not remove an
-- in-progress reader's storage fence. Normal expiry/cleanup cascades here.
CREATE TABLE IF NOT EXISTS git_rs.warm_reader_holds (
    lease_id uuid PRIMARY KEY REFERENCES git_rs.repository_leases ON DELETE CASCADE,
    worker name NOT NULL,
    slot integer NOT NULL,
    principal text NOT NULL,
    branch bytea NOT NULL,
    path bytea NOT NULL
);
-- Only negative slots carry immutable queue and head coordinates. No FK
-- to the queue: losing a turn revokes authority, never the storage fence.
ALTER TABLE git_rs.warm_reader_holds
    ADD COLUMN IF NOT EXISTS claim uuid,
    ADD COLUMN IF NOT EXISTS delivery uuid,
    ADD COLUMN IF NOT EXISTS generation bigint,
    ADD COLUMN IF NOT EXISTS storage_epoch bigint,
    ADD COLUMN IF NOT EXISTS tip bytea;
CREATE INDEX IF NOT EXISTS warm_reader_holds_target ON git_rs.warm_reader_holds(worker,slot);
REVOKE ALL ON git_rs.warm_targets, git_rs.warm_reader_holds FROM PUBLIC;

-- Repository-wide discovery is a separate, explicit grant. Slot zero is internal
-- to these holds; it is never a configurable path slot. A scope may be installed
-- before its repository exists; it cannot grant its Git principal read access.
CREATE TABLE IF NOT EXISTS git_rs.warm_repositories (
    worker name PRIMARY KEY,
    slug text NOT NULL,
    principal text NOT NULL
);
-- A finite FIFO wave. Newly due retries cannot indefinitely postpone the next
-- discovery sweep, and every delivery still checks the current principal/tip.
ALTER TABLE git_rs.warm_repositories ADD COLUMN IF NOT EXISTS queued_through timestamptz;
REVOKE ALL ON git_rs.warm_repositories FROM PUBLIC;
CREATE OR REPLACE VIEW git_rs.warm_repository_heads AS
SELECT r.id AS repo_id, r.generation, r.storage_epoch, w.principal, f.name AS branch, f.oid
FROM git_rs.warm_repositories w
-- '*' is reserved to the worker binding. '/' remains an exact slug.
JOIN git_rs.repositories r ON (w.slug='*' OR r.slug=w.slug)
-- Bytewise [refs/heads/, refs/heads0) uses the (repo_id,name) key even
-- when the repository has many non-branch refs. No text decoding of names.
JOIN git_rs.refs f ON f.repo_id=r.id AND f.name>=decode('726566732f68656164732f','hex')
    AND f.name<decode('726566732f686561647330','hex')
WHERE w.worker=session_user AND w.principal <> 'anonymous:'
    AND EXISTS (SELECT FROM git_rs.permissions p WHERE p.repo_id=r.id AND p.principal=w.principal);
REVOKE ALL ON git_rs.warm_repository_heads FROM PUBLIC;

-- repositories.generation is the transactional event sequence. A push already
-- advances it with refs. Independent consumers track their own acknowledged
-- generation. No trigger, cache connection, or notification on the push path.
CREATE TABLE IF NOT EXISTS git_rs.warm_progress (
    worker name NOT NULL REFERENCES git_rs.warm_repositories(worker) ON DELETE CASCADE,
    repo_id uuid NOT NULL REFERENCES git_rs.repositories(id) ON DELETE CASCADE,
    observed bigint NOT NULL,
    principal text NOT NULL,
    due timestamptz NOT NULL,
    claim uuid,
    lease_until timestamptz NOT NULL,
    PRIMARY KEY (worker,repo_id)
);
-- The worker supplies the claim token and can reuse it. A new delivery
-- must not revive holds from an earlier turn, even at the same generation.
ALTER TABLE git_rs.warm_progress ADD COLUMN IF NOT EXISTS delivery uuid;
CREATE INDEX IF NOT EXISTS warm_progress_due ON git_rs.warm_progress(worker,due,repo_id);
REVOKE ALL ON git_rs.warm_progress FROM PUBLIC;

CREATE OR REPLACE VIEW git_rs.warm_live_scope AS
SELECT l.id, l.repo_id, r.generation, r.storage_epoch, h.principal, h.branch, h.path, f.oid
FROM git_rs.warm_reader_holds h
JOIN git_rs.repository_leases l ON l.id=h.lease_id
JOIN git_rs.warm_targets t ON t.worker=h.worker AND t.slot=h.slot AND t.repo_id=l.repo_id
    AND t.principal=h.principal AND t.branch=h.branch AND t.path=h.path
JOIN git_rs.repositories r ON r.id=l.repo_id
JOIN git_rs.refs f ON f.repo_id=r.id AND f.name=h.branch
WHERE h.worker=session_user AND NOT l.exclusive AND l.expires_at>clock_timestamp()
    AND EXISTS (SELECT FROM git_rs.permissions p WHERE p.repo_id=r.id AND p.principal=h.principal)
UNION ALL
SELECT l.id,l.repo_id,s.generation,s.storage_epoch,h.principal,h.branch,h.path,s.oid
FROM git_rs.warm_reader_holds h
JOIN git_rs.repository_leases l ON l.id=h.lease_id
JOIN git_rs.warm_repository_heads s ON s.repo_id=l.repo_id AND s.branch=h.branch AND s.principal=h.principal
WHERE h.slot=0 AND h.worker=session_user AND NOT l.exclusive AND l.expires_at>clock_timestamp()
UNION ALL
SELECT l.id,l.repo_id,s.generation,s.storage_epoch,h.principal,h.branch,h.path,s.oid
FROM git_rs.warm_reader_holds h
JOIN git_rs.repository_leases l ON l.id=h.lease_id
JOIN git_rs.warm_repository_heads s ON s.repo_id=l.repo_id AND s.branch=h.branch AND s.principal=h.principal
    AND s.generation=h.generation AND s.storage_epoch=h.storage_epoch AND s.oid=h.tip
JOIN git_rs.warm_repositories w ON w.worker=h.worker AND w.slug<>'*'
JOIN git_rs.warm_progress p ON p.worker=h.worker AND p.repo_id=l.repo_id AND p.principal=h.principal
    AND p.observed=h.generation AND p.claim=h.claim AND p.delivery=h.delivery
WHERE h.slot BETWEEN -64 AND -1 AND h.worker=session_user AND NOT l.exclusive
    AND l.expires_at>clock_timestamp() AND p.lease_until>clock_timestamp();
REVOKE ALL ON git_rs.warm_live_scope FROM PUBLIC;

CREATE OR REPLACE FUNCTION git_rs.warm_slots() RETURNS SETOF integer
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
    SELECT slot FROM git_rs.warm_targets WHERE worker=session_user ORDER BY slot;
$$;

CREATE OR REPLACE FUNCTION git_rs.warm_acquire(p_slot integer, p_lease uuid, p_seconds integer) RETURNS uuid
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE wanted uuid; locked uuid; target git_rs.warm_targets%ROWTYPE;
BEGIN
    IF p_seconds IS NULL OR p_seconds NOT BETWEEN 30 AND 330 OR p_lease IS NULL THEN
        RAISE EXCEPTION 'invalid warm reader hold';
    END IF;
    SELECT repo_id INTO wanted FROM git_rs.warm_targets WHERE worker=session_user AND slot=p_slot;
    IF NOT FOUND THEN RETURN NULL; END IF;
    -- Same repository serialization as exclusive maintenance and source ACL
    -- changes. Do not wait behind publication or an in-progress maintenance lock.
    SELECT id INTO locked FROM git_rs.repositories WHERE id=wanted FOR UPDATE SKIP LOCKED;
    IF NOT FOUND THEN RETURN NULL; END IF;
    SELECT t.* INTO target FROM git_rs.warm_targets t
    JOIN git_rs.refs f ON f.repo_id=t.repo_id AND f.name=t.branch
    WHERE t.worker=session_user AND t.slot=p_slot AND t.repo_id=locked
        AND EXISTS (SELECT FROM git_rs.permissions p WHERE p.repo_id=t.repo_id AND p.principal=t.principal);
    IF NOT FOUND THEN RETURN NULL; END IF;
    IF EXISTS (SELECT 1 FROM git_rs.repository_leases l WHERE l.repo_id=locked
        AND l.exclusive AND l.expires_at>clock_timestamp()) OR EXISTS (
        SELECT 1 FROM git_rs.warm_reader_holds h JOIN git_rs.repository_leases l ON l.id=h.lease_id
        WHERE h.worker=session_user AND h.slot=p_slot AND l.expires_at>clock_timestamp()
    ) THEN RETURN NULL; END IF;
    INSERT INTO git_rs.repository_leases(id,repo_id,exclusive,expires_at)
    VALUES (p_lease,locked,false,clock_timestamp()+make_interval(secs=>p_seconds));
    INSERT INTO git_rs.warm_reader_holds(lease_id,worker,slot,principal,branch,path)
    VALUES (p_lease,session_user,p_slot,target.principal,target.branch,target.path);
    RETURN locked;
END;
$$;

CREATE OR REPLACE FUNCTION git_rs.warm_identity(p_lease uuid) RETURNS TABLE(principal text, path64 text)
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
    SELECT principal, replace(encode(path,'base64'),chr(10),'')
    FROM git_rs.warm_live_scope WHERE id=p_lease;
$$;

CREATE OR REPLACE FUNCTION git_rs.warm_snapshot(p_lease uuid) RETURNS SETOF text
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
    WITH scope AS MATERIALIZED (SELECT * FROM git_rs.warm_live_scope WHERE id=p_lease)
    SELECT line_text FROM (
        SELECT 0 AS kind, concat_ws(chr(9),'repo',repo_id,generation,encode(branch,'hex'),storage_epoch) AS line_text FROM scope
        UNION ALL
        SELECT 1, concat_ws(chr(9),'ref',encode(branch,'hex'),encode(oid,'hex')) FROM scope
        UNION ALL
        SELECT 2, concat_ws(chr(9),'pack',q.native_hash,q.pack_key,q.idx_key,q.pack_digest,q.idx_digest,q.pack_size,q.idx_size)
        FROM scope s CROSS JOIN LATERAL (
            SELECT * FROM git_rs.packs WHERE repo_id=s.repo_id ORDER BY native_hash LIMIT 4097
        ) q
    ) framed ORDER BY kind;
$$;

CREATE OR REPLACE FUNCTION git_rs.warm_check(p_lease uuid,p_repo uuid,p_generation bigint,p_epoch bigint,p_tip bytea)
RETURNS boolean LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
    SELECT EXISTS (SELECT 1 FROM git_rs.warm_live_scope WHERE id=p_lease AND repo_id=p_repo
        AND generation=p_generation AND storage_epoch=p_epoch AND oid=p_tip);
$$;

CREATE OR REPLACE FUNCTION git_rs.warm_release(p_lease uuid) RETURNS void
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
    DELETE FROM git_rs.repository_leases l USING git_rs.warm_reader_holds h
    WHERE l.id=p_lease AND h.lease_id=l.id AND h.worker=session_user AND NOT l.exclusive;
$$;

REVOKE ALL ON FUNCTION git_rs.warm_slots(), git_rs.warm_acquire(integer,uuid,integer),
    git_rs.warm_identity(uuid), git_rs.warm_snapshot(uuid),
    git_rs.warm_check(uuid,uuid,bigint,bigint,bytea), git_rs.warm_release(uuid) FROM PUBLIC;

CREATE OR REPLACE FUNCTION git_rs.warm_heads()
RETURNS SETOF text LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
    -- Older workers have a single index. Never feed them a mixed list.
    SELECT concat_ws(chr(9),repo_id,principal,storage_epoch,encode(branch,'hex'),encode(oid,'hex'))
    FROM git_rs.warm_repository_heads
    WHERE EXISTS (SELECT FROM git_rs.warm_repositories WHERE worker=session_user AND slug<>'*')
    ORDER BY branch LIMIT 10001;
$$;

-- Discovery and scheduling need only one branch, not every head followed
-- by DISTINCT. Keep their permission and branch eligibility identical.
CREATE OR REPLACE VIEW git_rs.warm_eligible_repositories AS
SELECT w.worker,r.id AS repo_id,r.generation,w.principal
FROM git_rs.warm_repositories w
JOIN git_rs.repositories r ON (w.slug='*' OR r.slug=w.slug)
WHERE w.worker=session_user AND w.principal<>'anonymous:'
  AND EXISTS (SELECT FROM git_rs.permissions a WHERE a.repo_id=r.id AND a.principal=w.principal)
  AND EXISTS (SELECT FROM git_rs.refs f WHERE f.repo_id=r.id
              AND f.name>=decode('726566732f68656164732f','hex')
              AND f.name<decode('726566732f686561647330','hex'));
REVOKE ALL ON git_rs.warm_eligible_repositories FROM PUBLIC;

-- Keyset pagination never splits a repository's census across pages. Changes
-- behind the cursor are picked up on the next sweep. Listing grants no hold.
CREATE OR REPLACE FUNCTION git_rs.warm_repository_page(p_after uuid)
RETURNS SETOF uuid LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
    SELECT repo_id FROM git_rs.warm_eligible_repositories
    WHERE p_after IS NULL OR repo_id>p_after ORDER BY repo_id LIMIT 128;
$$;

CREATE OR REPLACE FUNCTION git_rs.warm_heads_for(p_repo uuid)
RETURNS SETOF text LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
    SELECT concat_ws(chr(9),repo_id,principal,storage_epoch,encode(branch,'hex'),encode(oid,'hex'))
    FROM git_rs.warm_repository_heads WHERE repo_id=p_repo ORDER BY branch LIMIT 10001;
$$;
REVOKE ALL ON FUNCTION git_rs.warm_repository_page(uuid),git_rs.warm_heads_for(uuid) FROM PUBLIC;

CREATE OR REPLACE FUNCTION git_rs.warm_acquire_head(p_repo uuid,p_principal text,p_epoch bigint,
    p_branch bytea,p_tip bytea,p_path bytea,p_lease uuid,p_seconds integer)
RETURNS uuid LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF p_lease IS NULL OR p_seconds IS NULL OR p_seconds NOT BETWEEN 30 AND 330
       OR p_path IS NULL OR octet_length(p_path)>4096 THEN RAISE EXCEPTION 'invalid warm hold'; END IF;
    -- Do not lock arbitrary repositories on behalf of the worker.
    PERFORM r.id FROM git_rs.repositories r JOIN git_rs.warm_repository_heads s ON r.id=s.repo_id
      WHERE r.id=p_repo AND s.principal=p_principal AND s.storage_epoch=p_epoch
        AND s.branch=p_branch AND s.oid=p_tip FOR UPDATE OF r SKIP LOCKED;
    IF NOT FOUND THEN RETURN NULL; END IF;
    IF NOT EXISTS (SELECT FROM git_rs.warm_repository_heads WHERE repo_id=p_repo AND
            principal=p_principal AND storage_epoch=p_epoch AND branch=p_branch AND oid=p_tip)
       OR EXISTS (SELECT FROM git_rs.repository_leases WHERE repo_id=p_repo AND exclusive AND expires_at>clock_timestamp())
       OR EXISTS (SELECT FROM git_rs.warm_reader_holds h JOIN git_rs.repository_leases l ON l.id=h.lease_id
            WHERE h.worker=session_user AND h.slot=0 AND l.repo_id=p_repo AND l.expires_at>clock_timestamp()) THEN RETURN NULL; END IF;
    INSERT INTO git_rs.repository_leases VALUES (p_lease,p_repo,false,clock_timestamp()+make_interval(secs=>p_seconds));
    INSERT INTO git_rs.warm_reader_holds(lease_id,worker,slot,principal,branch,path)
    VALUES (p_lease,session_user,0,p_principal,p_branch,p_path);
    RETURN p_repo;
END;
$$;
REVOKE ALL ON FUNCTION git_rs.warm_heads(),git_rs.warm_acquire_head(uuid,text,bigint,bytea,bytea,bytea,uuid,integer) FROM PUBLIC;

CREATE OR REPLACE VIEW git_rs.warm_due AS
SELECT r.repo_id,r.generation,r.principal,
       (p.observed IS DISTINCT FROM r.generation OR p.principal IS DISTINCT FROM r.principal) AS dirty,
       p.due
FROM git_rs.warm_eligible_repositories r
LEFT JOIN git_rs.warm_progress p ON p.worker=r.worker AND p.repo_id=r.repo_id
WHERE (p.claim IS NULL OR p.lease_until<=statement_timestamp())
  AND (p.observed IS DISTINCT FROM r.generation OR p.principal IS DISTINCT FROM r.principal
       OR p.due<=statement_timestamp());
REVOKE ALL ON git_rs.warm_due FROM PUBLIC;

CREATE OR REPLACE FUNCTION git_rs.warm_claim(p_token uuid) RETURNS uuid
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE item record; result uuid; cutoff timestamptz;
BEGIN
    IF p_token IS NULL THEN RAISE EXCEPTION 'missing warm token'; END IF;
    SELECT queued_through INTO cutoff FROM git_rs.warm_repositories WHERE worker=session_user;
    IF NOT FOUND THEN RETURN NULL; END IF;
    FOR pass IN 1..2 LOOP
        IF pass=2 THEN
            -- Discover dirty work once per wave, not once per delivered repo.
            -- Never move waiting items back or acknowledge an undelivered generation.
            cutoff := statement_timestamp();
            INSERT INTO git_rs.warm_progress AS p(worker,repo_id,observed,principal,due,lease_until)
            SELECT session_user,repo_id,-1,principal,cutoff,'-infinity'
            FROM git_rs.warm_due WHERE due IS NULL OR due>cutoff
            ORDER BY repo_id
            ON CONFLICT(worker,repo_id) DO UPDATE SET due=EXCLUDED.due
            WHERE p.claim IS NULL AND p.due>EXCLUDED.due;
        END IF;
        FOR item IN SELECT * FROM git_rs.warm_due WHERE due<=cutoff ORDER BY due,repo_id LIMIT 128 LOOP
            UPDATE git_rs.warm_progress p
            SET observed=item.generation,principal=item.principal,claim=p_token,
                lease_until=clock_timestamp()+interval '330 seconds',due=clock_timestamp(),delivery=gen_random_uuid()
            WHERE p.worker=session_user AND p.repo_id=item.repo_id AND p.due<=cutoff
              AND (p.claim IS NULL OR p.lease_until<=clock_timestamp())
            RETURNING repo_id INTO result;
            IF FOUND THEN
                IF pass=2 THEN
                    UPDATE git_rs.warm_repositories SET queued_through=cutoff
                    WHERE worker=session_user AND (queued_through IS NULL OR queued_through<cutoff);
                END IF;
                RETURN result;
            END IF;
        END LOOP;
    END LOOP;
    RETURN NULL;
END;
$$;

-- A newer publication is not acknowledged by a stale consumer. Source leases
-- remain separate, repository-local and subject to live ACL verification.
CREATE OR REPLACE FUNCTION git_rs.warm_renew(p_repo uuid,p_token uuid) RETURNS boolean
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
    -- A row-lock wait can outlive the delivery. Test the DB clock after
    -- obtaining the lock, not just while searching for the row to update.
    WITH locked AS MATERIALIZED (
        SELECT worker,repo_id,lease_until FROM git_rs.warm_progress
        WHERE worker=session_user AND repo_id=p_repo AND claim=p_token FOR NO KEY UPDATE
    ), updated AS (
        UPDATE git_rs.warm_progress p SET lease_until=clock_timestamp()+interval '330 seconds'
        FROM locked q
        WHERE p.worker=q.worker AND p.repo_id=q.repo_id AND p.claim=p_token AND q.lease_until>clock_timestamp()
          AND EXISTS (SELECT FROM git_rs.warm_repository_heads h WHERE h.repo_id=p.repo_id
                      AND h.generation=p.observed AND h.principal=p.principal)
        RETURNING 1
    ) SELECT EXISTS (SELECT FROM updated);
$$;

-- Short, overlapping reads for a single-repository queue consumer. Slot zero
-- remains the census hold; positive slots are configured paths only.
CREATE OR REPLACE FUNCTION git_rs.warm_acquire_lane(p_repo uuid,p_principal text,p_epoch bigint,
    p_branch bytea,p_tip bytea,p_path bytea,p_token uuid,p_lane integer,p_lease uuid,p_seconds integer)
RETURNS uuid LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE turn uuid; observed_generation bigint;
BEGIN
    IF p_lease IS NULL OR p_seconds IS NULL OR p_seconds NOT BETWEEN 30 AND 330
       OR p_lane IS NULL OR p_lane NOT BETWEEN 1 AND 64
       OR p_path IS NULL OR octet_length(p_path) NOT BETWEEN 1 AND 4096 THEN
        RAISE EXCEPTION 'invalid warm lane hold';
    END IF;
    -- Share the repository lock with other lanes but never wait behind
    -- maintenance or publication. Serialize admission on the exact queue row
    -- before testing occupancy, including leases from a previous delivery.
    SELECT p.delivery,p.observed INTO turn,observed_generation
    FROM git_rs.repositories r
    JOIN git_rs.warm_repositories w ON w.worker=session_user AND w.slug=r.slug AND w.slug<>'*'
    JOIN git_rs.warm_progress p ON p.worker=w.worker AND p.repo_id=r.id AND p.principal=w.principal
    JOIN git_rs.warm_repository_heads s ON s.repo_id=r.id AND s.principal=p.principal
    WHERE r.id=p_repo AND w.principal=p_principal AND r.storage_epoch=p_epoch
      AND s.branch=p_branch AND s.oid=p_tip AND p.observed=r.generation
      AND p.claim=p_token AND p.delivery IS NOT NULL AND p.lease_until>clock_timestamp()
    FOR SHARE OF r,w SKIP LOCKED FOR NO KEY UPDATE OF p;
    IF NOT FOUND THEN RETURN NULL; END IF;
    IF EXISTS (SELECT FROM git_rs.repository_leases WHERE repo_id=p_repo AND exclusive AND expires_at>clock_timestamp())
       OR EXISTS (SELECT FROM git_rs.warm_reader_holds h JOIN git_rs.repository_leases l ON l.id=h.lease_id
            WHERE h.worker=session_user AND h.slot=-p_lane AND l.repo_id=p_repo AND l.expires_at>clock_timestamp())
       THEN RETURN NULL; END IF;
    IF NOT git_rs.warm_renew(p_repo,p_token) THEN RETURN NULL; END IF;
    INSERT INTO git_rs.repository_leases(id,repo_id,exclusive,expires_at)
    VALUES (p_lease,p_repo,false,clock_timestamp()+make_interval(secs=>p_seconds));
    INSERT INTO git_rs.warm_reader_holds(lease_id,worker,slot,principal,branch,path,
        claim,delivery,generation,storage_epoch,tip)
    VALUES (p_lease,session_user,-p_lane,p_principal,p_branch,p_path,
        p_token,turn,observed_generation,p_epoch,p_tip);
    RETURN p_repo;
END;
$$;
REVOKE ALL ON FUNCTION git_rs.warm_acquire_lane(uuid,text,bigint,bytea,bytea,bytea,uuid,integer,uuid,integer) FROM PUBLIC;

CREATE OR REPLACE FUNCTION git_rs.warm_finish(p_repo uuid,p_token uuid,p_delay integer) RETURNS boolean
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
    WITH updated AS (
        UPDATE git_rs.warm_progress p SET claim=NULL,due=clock_timestamp()+make_interval(secs=>p_delay)
        WHERE p.worker=session_user AND p.repo_id=p_repo AND p.claim=p_token AND p.lease_until>clock_timestamp()
          AND p_delay BETWEEN 1 AND 3600 RETURNING 1
    ) SELECT EXISTS (SELECT FROM updated);
$$;
CREATE OR REPLACE FUNCTION git_rs.warm_pending() RETURNS boolean
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
    -- A stable repository that is due (including a suspended pass) needs a
    -- turn just as much as a newly published generation.
    SELECT EXISTS (SELECT FROM git_rs.warm_due);
$$;
REVOKE ALL ON FUNCTION git_rs.warm_claim(uuid),git_rs.warm_renew(uuid,uuid),
    git_rs.warm_finish(uuid,uuid,integer),git_rs.warm_pending() FROM PUBLIC;
