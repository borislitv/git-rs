-- Installed together after all required tables exist. Replace in place to keep grants.
-- Every mutation and read admission locks namespace first. The short lock makes
-- quota reservations, expiry-after-lock-wait and reader/retirement exclusion atomic.
CREATE OR REPLACE FUNCTION guard(n uuid, o uuid, active boolean DEFAULT true) RETURNS void
LANGUAGE plpgsql AS $$
DECLARE ns namespaces;
BEGIN
    SELECT * INTO STRICT ns FROM namespaces WHERE id = n FOR UPDATE;
    IF ns.owner <> o OR ns.owner_role <> current_user OR (active AND ns.state <> 'active') THEN
        RAISE EXCEPTION 'cache namespace not owned or active';
    END IF;
END $$;

CREATE OR REPLACE FUNCTION charge(n uuid, r integer, b bigint) RETURNS void
LANGUAGE plpgsql AS $$ BEGIN
    UPDATE namespaces SET used_rows = used_rows + r, used_bytes = used_bytes + b
      WHERE id = n AND used_rows + r >= 0 AND used_bytes + b >= 0
        AND (max_rows IS NULL OR used_rows + r <= max_rows)
        AND (max_bytes IS NULL OR used_bytes + b <= max_bytes);
    IF NOT FOUND THEN RAISE EXCEPTION 'cache namespace quota exceeded'; END IF;
END $$;

CREATE OR REPLACE FUNCTION register_namespace(n uuid, o uuid, r integer, b bigint) RETURNS void
LANGUAGE plpgsql AS $$ BEGIN
    IF r IS NULL OR b IS NULL THEN RAISE EXCEPTION 'missing cache quota'; END IF;
    PERFORM pg_advisory_xact_lock(91079170002);
    IF NOT EXISTS (SELECT 1 FROM namespaces WHERE id = n) THEN
        IF (SELECT count(*) FROM namespaces) >= 1024 THEN RAISE EXCEPTION 'cache namespace count limit exceeded'; END IF;
        INSERT INTO namespaces(id, owner, prefix, max_rows, max_bytes) VALUES(n, o, 'cache/' || n::text || '/', r, b);
    END IF;
    PERFORM guard(n, o);
    IF NOT EXISTS (SELECT 1 FROM namespaces WHERE id = n AND max_rows = r AND max_bytes = b) THEN
        RAISE EXCEPTION 'cache namespace configuration mismatch';
    END IF;
    -- This fixed authority slot is separate from the artifact-row budget.
    -- A completely full namespace must still be able to run reclamation. Never
    -- reset an existing token/generation when the migrator is run again.
    INSERT INTO maintenance_claims(namespace, token, generation, lease_until)
        VALUES(n, o, 1, '-infinity') ON CONFLICT DO NOTHING;
END $$;

-- Standalone immutable keys and completed manifests are retained. The separate
-- body-chunk domain and replaceable workset checkpoints keep finite lifetimes.
-- An expired chunk directory entry does not retire a child of a live manifest.
CREATE OR REPLACE FUNCTION history_result(c bytea, checkpoint boolean) RETURNS boolean
LANGUAGE sql IMMUTABLE STRICT AS $$
    SELECT NOT checkpoint AND substring(c FOR 21)=convert_to('git-rs-artifact-key','UTF8') || decode('0001','hex');
$$;

CREATE OR REPLACE FUNCTION register_history(n uuid, o uuid, upgrade boolean) RETURNS void
LANGUAGE plpgsql AS $$ BEGIN
    PERFORM pg_advisory_xact_lock(91079170002);
    IF NOT EXISTS (SELECT FROM namespaces WHERE id=n) THEN
        IF (SELECT count(*) FROM namespaces)>=1024 THEN RAISE EXCEPTION 'cache namespace count limit exceeded'; END IF;
        INSERT INTO namespaces(id,owner,prefix) VALUES(n,o,'cache/' || n::text || '/');
    END IF;
    PERFORM guard(n,o);
    IF EXISTS (SELECT FROM namespaces WHERE id=n AND (max_bytes IS NOT NULL OR max_rows IS NOT NULL)) THEN
        IF upgrade IS NOT TRUE THEN RAISE EXCEPTION 'explicit cache-migrate required'; END IF;
        UPDATE namespaces SET max_rows=NULL,max_bytes=NULL WHERE id=n;
        UPDATE directory d SET expires_at='infinity' FROM jobs j
          WHERE d.namespace=n AND j.namespace=n AND d.key_hash=j.key_hash
            AND d.state='ready' AND d.expires_at>clock_timestamp()
            AND history_result(j.canonical,j.checkpoint_write);
    END IF;
    INSERT INTO maintenance_claims(namespace,token,generation,lease_until)
        VALUES(n,o,1,'-infinity') ON CONFLICT DO NOTHING;
END $$;

CREATE OR REPLACE FUNCTION claim(n uuid, o uuid, k bytea, c bytea, t uuid, seconds integer, hard_seconds integer)
RETURNS TABLE(owned boolean, attempt bigint) LANGUAGE plpgsql AS $$
DECLARE j jobs; now_at timestamptz;
BEGIN
    PERFORM guard(n, o);
    IF seconds NOT BETWEEN 1 AND 60 OR hard_seconds NOT BETWEEN seconds AND 120 THEN
        RAISE EXCEPTION 'invalid cache job lifetime';
    END IF;
    SELECT * INTO j FROM jobs WHERE namespace = n AND key_hash = k FOR UPDATE;
    now_at := clock_timestamp();
    IF FOUND THEN
        IF j.canonical <> c THEN RAISE EXCEPTION 'cache key collision'; END IF;
        IF j.token = t THEN
            RETURN QUERY SELECT j.state = 'computing' AND j.lease_until > now_at AND j.hard_until > now_at, j.generation;
            RETURN;
        END IF;
        IF (j.state = 'computing' AND j.lease_until > now_at)
            OR EXISTS (SELECT 1 FROM directory WHERE namespace = n AND key_hash = k AND state = 'ready' AND expires_at > now_at) THEN
            RETURN QUERY SELECT false, j.generation;
            RETURN;
        END IF;
        UPDATE jobs SET token = t, generation = generation + 1, state = 'computing', staged_payload = NULL,
            lease_until = now_at + make_interval(secs => seconds), hard_until = now_at + make_interval(secs => hard_seconds)
          WHERE namespace = n AND key_hash = k RETURNING * INTO j;
    ELSE
        PERFORM charge(n, 1, 0);
        INSERT INTO jobs(namespace, key_hash, canonical, token, generation, lease_until, hard_until, state)
          VALUES(n, k, c, t, 1, now_at + make_interval(secs => seconds), now_at + make_interval(secs => hard_seconds), 'computing') RETURNING * INTO j;
    END IF;
    RETURN QUERY SELECT true, j.generation;
END $$;

CREATE OR REPLACE FUNCTION valid_job(n uuid,k bytea,t uuid,g bigint) RETURNS boolean
LANGUAGE plpgsql AS $$
DECLARE j jobs;
BEGIN
    SELECT * INTO j FROM jobs WHERE namespace=n AND key_hash=k FOR UPDATE;
    IF NOT FOUND OR j.token<>t OR j.generation<>g OR j.state<>'computing'
        OR j.lease_until<=clock_timestamp() OR j.hard_until<=clock_timestamp() THEN RETURN false; END IF;
    IF j.build_key IS NOT NULL AND NOT valid_blame_build(n,j.build_key,j.build_token,j.build_generation) THEN RETURN false; END IF;
    -- Parent authority may itself have waited on a row lock.
    RETURN j.lease_until>clock_timestamp() AND j.hard_until>clock_timestamp();
END $$;

CREATE OR REPLACE FUNCTION renew(n uuid, o uuid, k bytea, t uuid, g bigint, seconds integer) RETURNS boolean
LANGUAGE plpgsql AS $$ BEGIN
    PERFORM guard(n, o);
    IF seconds NOT BETWEEN 1 AND 60 THEN RAISE EXCEPTION 'invalid cache renewal'; END IF;
    IF NOT valid_job(n, k, t, g) THEN RETURN false; END IF;
    UPDATE jobs SET lease_until = least(hard_until, clock_timestamp() + make_interval(secs => seconds))
      WHERE namespace = n AND key_hash = k;
    RETURN true;
END $$;

-- A raw retry cannot confirm, overwrite or reinterpret a compressed attempt.
CREATE OR REPLACE FUNCTION prepare_payload(n uuid,o uuid,k bytea,t uuid,g bigint,p uuid,h bytea,s bigint,external boolean)
RETURNS boolean LANGUAGE plpgsql AS $$ BEGIN
    RETURN prepare_payload_v4(n,o,k,t,g,p,h,s,external,'raw-v1',h,s);
END $$;

CREATE OR REPLACE FUNCTION upload_result(n uuid, o uuid, p uuid, confirmed boolean) RETURNS boolean
LANGUAGE plpgsql AS $$ BEGIN
    PERFORM guard(n, o, false);
    UPDATE upload_intents SET state = CASE WHEN state = 'retired' THEN state WHEN confirmed THEN 'confirmed' ELSE 'unknown' END,
        last_result = CASE WHEN confirmed THEN 'PUT confirmed' ELSE 'PUT outcome unknown' END, reconciled_at = clock_timestamp()
      WHERE namespace = n AND attempt = p;
    RETURN FOUND;
END $$;

CREATE OR REPLACE FUNCTION publish(n uuid,o uuid,k bytea,t uuid,g bigint,p uuid,value bytea,seconds integer)
RETURNS boolean LANGUAGE plpgsql AS $$ BEGIN
    PERFORM guard(n,o);
    IF NOT EXISTS(SELECT 1 FROM payloads WHERE namespace=n AND id=p AND encoding='raw-v1') THEN RETURN false; END IF;
    RETURN publish_v4(n,o,k,t,g,p,value,seconds);
END $$;

CREATE OR REPLACE FUNCTION acquire_read(n uuid,o uuid,k bytea,c bytea,r uuid,seconds integer,max_size bigint)
RETURNS TABLE(payload text,digest bytea,size bigint,object_key text,lifetime_ms bigint) LANGUAGE plpgsql AS $$
DECLARE v payloads; expiry timestamptz;
BEGIN
    PERFORM guard(n,o);
    IF seconds NOT BETWEEN 1 AND 120 OR max_size NOT BETWEEN 1 AND 8388608 THEN RAISE EXCEPTION 'invalid cache read limits'; END IF;
    SELECT p.* INTO v FROM directory d JOIN jobs j USING(namespace,key_hash)
        JOIN payloads p ON p.namespace=d.namespace AND p.id=d.payload
        WHERE d.namespace=n AND d.key_hash=k AND j.canonical=c AND d.state='ready'
        AND d.expires_at>clock_timestamp() AND p.state='live' AND p.size<=max_size AND p.encoding='raw-v1'
        AND NOT EXISTS(SELECT FROM manifest_roots m WHERE m.namespace=n AND m.payload=p.id AND m.children>64);
    IF NOT FOUND THEN RETURN; END IF;
    PERFORM charge(n,1,0);
    expiry := clock_timestamp()+make_interval(secs=>seconds);
    INSERT INTO read_holds VALUES(n,r,v.id,expiry);
    RETURN QUERY SELECT v.id::text,v.digest,v.size,v.object_key,
        greatest(0,floor(extract(epoch FROM (expiry-clock_timestamp()))*1000)::bigint);
END $$;

CREATE OR REPLACE FUNCTION release_read(n uuid, o uuid, r uuid) RETURNS boolean
LANGUAGE plpgsql AS $$ BEGIN
    PERFORM guard(n, o, false);
    DELETE FROM read_holds WHERE namespace = n AND reader = r;
    IF NOT FOUND THEN RETURN false; END IF;
    PERFORM charge(n, -1, 0);
    RETURN true;
END $$;

CREATE OR REPLACE FUNCTION invalidate(n uuid, o uuid, k bytea, p uuid) RETURNS boolean
LANGUAGE plpgsql AS $$ BEGIN
    PERFORM guard(n, o);
    UPDATE directory SET state = 'expired' WHERE namespace = n AND key_hash = k AND payload = p AND state = 'ready';
    RETURN FOUND;
END $$;

CREATE OR REPLACE FUNCTION claim_maintenance(n uuid, o uuid, t uuid, seconds integer)
RETURNS TABLE(owned boolean, attempt bigint) LANGUAGE plpgsql AS $$
DECLARE m maintenance_claims;
BEGIN
    PERFORM guard(n, o, false);
    IF seconds NOT BETWEEN 1 AND 60 THEN RAISE EXCEPTION 'invalid cache maintenance lifetime'; END IF;
    SELECT * INTO m FROM maintenance_claims WHERE namespace = n FOR UPDATE;
    IF FOUND THEN
        IF m.token = t THEN RETURN QUERY SELECT m.lease_until > clock_timestamp(), m.generation; RETURN; END IF;
        IF m.lease_until > clock_timestamp() THEN RETURN QUERY SELECT false, m.generation; RETURN; END IF;
        UPDATE maintenance_claims SET token = t, generation = generation + 1, lease_until = clock_timestamp() + make_interval(secs => seconds)
            WHERE namespace = n RETURNING * INTO m;
    ELSE
        -- Compatibility with a namespace registered before the reserved slot
        -- was introduced. Its artifact quota must not block this singleton.
        INSERT INTO maintenance_claims VALUES(n, t, 1, clock_timestamp() + make_interval(secs => seconds)) RETURNING * INTO m;
    END IF;
    RETURN QUERY SELECT true, m.generation;
END $$;

CREATE OR REPLACE FUNCTION guard_maintenance(n uuid, o uuid, t uuid, g bigint) RETURNS void
LANGUAGE plpgsql AS $$ BEGIN
    PERFORM guard(n, o, false);
    IF NOT EXISTS(SELECT 1 FROM maintenance_claims WHERE namespace = n AND token = t AND generation = g AND lease_until > clock_timestamp()) THEN
        RAISE EXCEPTION 'expired cache maintenance authority';
    END IF;
END $$;

CREATE OR REPLACE FUNCTION expire_batch(n uuid, o uuid, t uuid, g bigint, amount integer) RETURNS bigint
LANGUAGE plpgsql AS $$
DECLARE expired bigint; released integer;
BEGIN
    PERFORM guard_maintenance(n, o, t, g);
    IF amount NOT BETWEEN 1 AND 100 THEN RAISE EXCEPTION 'invalid cache batch'; END IF;
    UPDATE directory SET state = 'expired' WHERE namespace = n AND key_hash IN (
        SELECT key_hash FROM directory WHERE namespace = n AND state = 'ready' AND expires_at <= clock_timestamp() ORDER BY expires_at, key_hash LIMIT amount);
    GET DIAGNOSTICS expired = ROW_COUNT;
    DELETE FROM read_holds WHERE namespace = n AND reader IN (
        SELECT reader FROM read_holds WHERE namespace = n AND lease_until <= clock_timestamp() ORDER BY lease_until, reader LIMIT amount);
    GET DIAGNOSTICS released = ROW_COUNT;
    PERFORM charge(n, -released, 0);
    -- A failed attempt can leave paid child pins without a published manifest.
    -- Guard holds the namespace lock, so no takeover/renewal can cross this test.
    DELETE FROM build_chunks c USING (
        SELECT p.build_key,p.token,p.generation,p.child
        FROM build_chunks p JOIN blame_builds b ON b.namespace=p.namespace AND b.key_hash=p.build_key
        WHERE p.namespace=n AND (p.token<>b.token OR p.generation<>b.generation
            OR b.lease_until<=clock_timestamp() OR b.hard_until<=clock_timestamp())
        LIMIT amount
    ) stale WHERE c.namespace=n AND c.build_key=stale.build_key AND c.token=stale.token
        AND c.generation=stale.generation AND c.child=stale.child;
    GET DIAGNOSTICS released = ROW_COUNT;
    IF released>0 THEN PERFORM charge(n,-released,0); END IF;
    RETURN expired;
END $$;

-- Keep retained_child's exact predicates visible to the retirement planner.
-- Its volatile SQL-function call otherwise runs before the cheap directory/job
-- exclusions for every protected candidate. Do not mark DB-clock work STABLE or
-- capture one timestamp: authority must still be checked at evaluation time.
CREATE OR REPLACE FUNCTION retire_payloads(n uuid,o uuid,t uuid,g bigint,amount integer,grace integer,intents_only boolean)
RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE retired bigint;
BEGIN
    PERFORM guard_maintenance(n,o,t,g);
    IF amount NOT BETWEEN 1 AND 100 OR grace NOT BETWEEN 1 AND 86400 THEN RAISE EXCEPTION 'invalid cache retirement limits'; END IF;
    WITH changed AS (UPDATE payloads SET state='retired',retired_at=clock_timestamp(),delete_after=clock_timestamp()+make_interval(secs=>grace)
        WHERE namespace=n AND id IN (
            SELECT p.id FROM payloads p WHERE p.namespace=n AND p.state<>'retired' AND (NOT intents_only OR p.state='staged')
                AND NOT EXISTS(SELECT 1 FROM directory d WHERE d.namespace=n AND d.payload=p.id AND d.state='ready' AND d.expires_at>clock_timestamp())
                AND NOT EXISTS(SELECT 1 FROM jobs j WHERE j.namespace=n AND j.staged_payload=p.id AND j.state='computing'
                    AND j.lease_until>clock_timestamp() AND j.hard_until>clock_timestamp())
                AND NOT EXISTS(SELECT 1 FROM manifest_children e WHERE e.namespace=n AND e.child=p.id AND (
                    EXISTS(SELECT 1 FROM directory d JOIN payloads root ON root.namespace=d.namespace AND root.id=d.payload
                        WHERE d.namespace=n AND d.payload=e.parent AND root.state='live' AND d.state='ready' AND d.expires_at>clock_timestamp())
                    OR EXISTS(SELECT 1 FROM read_holds h WHERE h.namespace=n AND h.payload=e.parent AND h.lease_until>clock_timestamp())))
                AND NOT EXISTS(SELECT 1 FROM build_chunks c JOIN blame_builds b ON b.namespace=c.namespace AND b.key_hash=c.build_key
                    WHERE c.namespace=n AND c.child=p.id AND b.token=c.token AND b.generation=c.generation
                        AND b.lease_until>clock_timestamp() AND b.hard_until>clock_timestamp())
                ORDER BY p.id LIMIT amount) RETURNING id),
        intents AS (UPDATE upload_intents i SET state='retired',last_result='retired; reconcile late PUT',reconciled_at=clock_timestamp()
            WHERE i.namespace=n AND i.attempt IN (SELECT id FROM changed) AND i.state<>'retired' RETURNING attempt)
    SELECT count(*) INTO retired FROM changed;
    RETURN retired;
END $$;

-- Exclude completed inline tombstones. External objects remain eligible for
-- reconciliation of late writes, behind first-time deletes.
CREATE INDEX IF NOT EXISTS pending_payload_deletes ON payloads(namespace,last_delete_at NULLS FIRST,id)
    WHERE state='retired' AND (last_delete_at IS NULL OR object_key IS NOT NULL);
CREATE OR REPLACE FUNCTION deletion_batch(n uuid, o uuid, t uuid, g bigint, amount integer)
RETURNS TABLE(payload text, object_key text) LANGUAGE plpgsql AS $$
DECLARE cutoff timestamptz;
BEGIN
    PERFORM guard_maintenance(n, o, t, g);
    IF amount NOT BETWEEN 1 AND 100 THEN RAISE EXCEPTION 'invalid cache deletion batch'; END IF;
    cutoff := clock_timestamp();
    RETURN QUERY SELECT p.id::text, p.object_key FROM payloads p WHERE p.namespace = n AND p.state = 'retired'
        AND p.delete_after <= cutoff
        AND (p.last_delete_at IS NULL OR (p.object_key IS NOT NULL AND p.last_delete_at < cutoff - interval '30 seconds'))
        AND NOT EXISTS(SELECT 1 FROM read_holds h WHERE h.namespace = n AND h.payload = p.id AND h.lease_until > clock_timestamp())
        ORDER BY p.last_delete_at NULLS FIRST, p.id LIMIT amount;
END $$;

CREATE OR REPLACE FUNCTION record_delete(n uuid, o uuid, t uuid, g bigint, p uuid) RETURNS void
LANGUAGE plpgsql AS $$
DECLARE v payloads;
BEGIN
    PERFORM guard_maintenance(n, o, t, g);
    SELECT * INTO STRICT v FROM payloads WHERE namespace = n AND id = p AND state = 'retired' AND delete_after <= clock_timestamp();
    IF EXISTS(SELECT 1 FROM read_holds WHERE namespace = n AND payload = p AND lease_until > clock_timestamp()) THEN
        RAISE EXCEPTION 'cache payload still held';
    END IF;
    IF v.object_key IS NULL AND v.last_delete_at IS NULL THEN PERFORM charge(n, 0, -v.size); END IF;
    UPDATE payloads SET body = NULL, last_delete_at = clock_timestamp(), delete_attempts = delete_attempts + 1 WHERE namespace = n AND id = p;
    -- Retain immutable identity, intents and S3 reservations. A delayed unknown
    -- PUT can recreate the object after DELETE; tombstones remain rediscoverable.
END $$;

-- All callers first take guard's namespace lock. Capture DB time only after
-- subsequent row-lock waits; neither retries nor renewal move hard_until.
CREATE OR REPLACE FUNCTION valid_blame_build(n uuid, k bytea, t uuid, g bigint) RETURNS boolean
LANGUAGE plpgsql AS $$
DECLARE b blame_builds;
BEGIN
    SELECT * INTO b FROM blame_builds WHERE namespace=n AND key_hash=k FOR UPDATE;
    RETURN FOUND AND b.token=t AND b.generation=g AND b.lease_until>clock_timestamp() AND b.hard_until>clock_timestamp();
END $$;

CREATE OR REPLACE FUNCTION claim_blame_build(n uuid, o uuid, k bytea, c bytea, t uuid, seconds integer, hard_seconds integer)
RETURNS TABLE(owned boolean, attempt bigint, remaining_ms bigint) LANGUAGE plpgsql AS $$
DECLARE b blame_builds; now_at timestamptz; released integer;
BEGIN
    PERFORM guard(n,o);
    IF hard_seconds NOT BETWEEN 1 AND 3600 OR seconds NOT BETWEEN 1 AND least(60,hard_seconds) THEN
        RAISE EXCEPTION 'invalid blame-build lifetime';
    END IF;
    SELECT * INTO b FROM blame_builds WHERE namespace=n AND key_hash=k FOR UPDATE;
    now_at := clock_timestamp();
    IF FOUND THEN
        IF b.canonical<>c THEN RAISE EXCEPTION 'blame-build key collision'; END IF;
        IF b.token=t THEN
            RETURN QUERY SELECT b.lease_until>now_at AND b.hard_until>now_at, b.generation,
                greatest(0,floor(extract(epoch FROM (b.hard_until-clock_timestamp()))*1000)::bigint);
            RETURN;
        END IF;
        IF b.lease_until>now_at AND b.hard_until>now_at THEN
            RETURN QUERY SELECT false,b.generation,0::bigint; RETURN;
        END IF;
        -- Release the expired owner's pins before admitting another attempt
        -- even when the namespace is full and GC has not run yet.
        DELETE FROM build_chunks WHERE namespace=n AND build_key=k AND token=b.token AND generation=b.generation;
        GET DIAGNOSTICS released = ROW_COUNT;
        IF released>0 THEN PERFORM charge(n,-released,0); END IF;
        now_at := clock_timestamp();
        UPDATE blame_builds SET token=t,generation=generation+1,
            lease_until=now_at+make_interval(secs=>seconds),hard_until=now_at+make_interval(secs=>hard_seconds)
            WHERE namespace=n AND key_hash=k RETURNING * INTO b;
    ELSE
        PERFORM charge(n,1,0);
        INSERT INTO blame_builds(namespace,key_hash,canonical,token,generation,lease_until,hard_until)
            VALUES(n,k,c,t,1,now_at+make_interval(secs=>seconds),now_at+make_interval(secs=>hard_seconds)) RETURNING * INTO b;
    END IF;
    RETURN QUERY SELECT true,b.generation,
        greatest(0,floor(extract(epoch FROM (b.hard_until-clock_timestamp()))*1000)::bigint);
END $$;

CREATE OR REPLACE FUNCTION check_blame_build(n uuid,o uuid,k bytea,t uuid,g bigint) RETURNS boolean
LANGUAGE plpgsql AS $$ BEGIN
    PERFORM guard(n,o); RETURN valid_blame_build(n,k,t,g);
END $$;

CREATE OR REPLACE FUNCTION renew_blame_build(n uuid,o uuid,k bytea,t uuid,g bigint,seconds integer) RETURNS boolean
LANGUAGE plpgsql AS $$ BEGIN
    PERFORM guard(n,o);
    IF seconds NOT BETWEEN 1 AND 60 THEN RAISE EXCEPTION 'invalid blame-build renewal'; END IF;
    IF NOT valid_blame_build(n,k,t,g) THEN RETURN false; END IF;
    UPDATE blame_builds SET lease_until=least(hard_until,clock_timestamp()+make_interval(secs=>seconds))
        WHERE namespace=n AND key_hash=k;
    RETURN true;
END $$;

CREATE OR REPLACE FUNCTION claim_blame_payload(n uuid,o uuid,k bytea,c bytea,t uuid,seconds integer,hard_seconds integer,
    bk bytea,bt uuid,bg bigint) RETURNS TABLE(owned boolean,attempt bigint) LANGUAGE plpgsql AS $$
DECLARE b blame_builds; j jobs; answer record;
BEGIN
    PERFORM guard(n,o);
    IF NOT valid_blame_build(n,bk,bt,bg) THEN RETURN QUERY SELECT false,0::bigint; RETURN; END IF;
    SELECT * INTO STRICT b FROM blame_builds WHERE namespace=n AND key_hash=bk;
    -- An existing bound job cannot block a fresh parent after its authority died.
    UPDATE jobs SET lease_until=least(lease_until,clock_timestamp())
        WHERE namespace=n AND key_hash=k AND build_key IS NOT NULL
        AND NOT valid_blame_build(n,build_key,build_token,build_generation);
    SELECT * INTO answer FROM claim(n,o,k,c,t,seconds,hard_seconds);
    IF NOT answer.owned THEN RETURN QUERY SELECT false,answer.attempt::bigint; RETURN; END IF;
    -- Idempotent confirmation must not extend a chunk's immutable hard deadline.
    UPDATE jobs SET build_key=bk,build_token=bt,build_generation=bg,
        hard_until=least(hard_until,b.hard_until),lease_until=least(lease_until,b.hard_until)
        WHERE namespace=n AND key_hash=k RETURNING * INTO j;
    IF NOT valid_job(n,k,t,j.generation) THEN RETURN QUERY SELECT false,j.generation; RETURN; END IF;
    RETURN QUERY SELECT true,j.generation;
END $$;

-- A checkpoint replacement owns a fresh payload attempt, but keeps the old
-- directory readable until the complete new manifest commits. Ordinary claim
-- deliberately still refuses replacing any live ready artifact.
CREATE OR REPLACE FUNCTION claim_checkpoint(n uuid,o uuid,k bytea,c bytea,t uuid,seconds integer,hard_seconds integer,
    bt uuid,bg bigint,previous uuid,previous_digest bytea)
RETURNS TABLE(owned boolean,attempt bigint) LANGUAGE plpgsql AS $$
DECLARE j jobs; b blame_builds; old_payload uuid; old_digest bytea;
BEGIN
    PERFORM guard(n,o);
    IF seconds NOT BETWEEN 1 AND 60 OR hard_seconds NOT BETWEEN seconds AND 120
        OR (previous IS NULL)<>(previous_digest IS NULL)
        OR (previous_digest IS NOT NULL AND octet_length(previous_digest)<>32) THEN
        RAISE EXCEPTION 'invalid checkpoint claim'; END IF;
    IF NOT valid_blame_build(n,k,bt,bg) THEN RETURN QUERY SELECT false,0::bigint; RETURN; END IF;
    SELECT * INTO STRICT b FROM blame_builds WHERE namespace=n AND key_hash=k;
    IF b.canonical<>c THEN RAISE EXCEPTION 'checkpoint key collision'; END IF;
    SELECT * INTO j FROM jobs WHERE namespace=n AND key_hash=k FOR UPDATE;
    IF FOUND THEN
        IF j.canonical<>c THEN RAISE EXCEPTION 'checkpoint key collision'; END IF;
        IF j.token=t THEN
            RETURN QUERY SELECT j.checkpoint_write AND j.build_key=k AND j.build_token=bt AND j.build_generation=bg
                AND j.checkpoint_previous IS NOT DISTINCT FROM previous AND j.checkpoint_digest IS NOT DISTINCT FROM previous_digest
                AND valid_job(n,k,t,j.generation),j.generation; RETURN;
        END IF;
        IF valid_job(n,k,j.token,j.generation) THEN RETURN QUERY SELECT false,j.generation; RETURN; END IF;
    END IF;
    -- Never convert an immutable body/opaque root into a replaceable checkpoint,
    -- even when that directory has expired. Missing/expired checkpoints may be
    -- replaced with expected=None, but a live one requires its exact version.
    IF EXISTS(SELECT 1 FROM directory d LEFT JOIN manifest_roots m ON m.namespace=d.namespace AND m.payload=d.payload
        WHERE d.namespace=n AND d.key_hash=k AND (m.kind IS NULL OR m.kind<>3)) THEN
        RETURN QUERY SELECT false,0::bigint; RETURN; END IF;
    SELECT d.payload,p.digest INTO old_payload,old_digest FROM directory d JOIN payloads p ON p.namespace=d.namespace AND p.id=d.payload
        WHERE d.namespace=n AND d.key_hash=k AND d.state='ready' AND d.expires_at>clock_timestamp() AND p.state='live';
    IF old_payload IS DISTINCT FROM previous OR old_digest IS DISTINCT FROM previous_digest THEN
        RETURN QUERY SELECT false,0::bigint; RETURN; END IF;
    IF j.namespace IS NULL THEN
        PERFORM charge(n,1,0);
        INSERT INTO jobs(namespace,key_hash,canonical,token,generation,lease_until,hard_until,state)
            VALUES(n,k,c,t,1,least(b.hard_until,clock_timestamp()+make_interval(secs=>seconds)),
                least(b.hard_until,clock_timestamp()+make_interval(secs=>hard_seconds)),'computing') RETURNING * INTO j;
    ELSE
        UPDATE jobs SET token=t,generation=generation+1,state='computing',staged_payload=NULL,
            lease_until=least(b.hard_until,clock_timestamp()+make_interval(secs=>seconds)),
            hard_until=least(b.hard_until,clock_timestamp()+make_interval(secs=>hard_seconds))
            WHERE namespace=n AND key_hash=k RETURNING * INTO j;
    END IF;
    UPDATE jobs SET build_key=k,build_token=bt,build_generation=bg,checkpoint_write=true,
        checkpoint_previous=previous,checkpoint_digest=previous_digest WHERE namespace=n AND key_hash=k;
    IF NOT valid_job(n,k,t,j.generation) THEN RAISE EXCEPTION 'checkpoint parent expired during claim'; END IF;
    RETURN QUERY SELECT true,j.generation;
END $$;

CREATE OR REPLACE FUNCTION pin_build_chunk(n uuid,o uuid,k bytea,t uuid,g bigint,p uuid,h bytea,s bigint,
    large_body boolean) RETURNS boolean
LANGUAGE plpgsql AS $$ BEGIN
    PERFORM guard(n,o);
    IF NOT valid_blame_build(n,k,t,g) THEN RETURN false; END IF;
    IF NOT EXISTS(SELECT 1 FROM payloads WHERE namespace=n AND id=p AND state='live' AND digest=h AND size=s
        AND size BETWEEN 1 AND 4194304)
        OR EXISTS(SELECT 1 FROM manifest_roots WHERE namespace=n AND payload=p) THEN RETURN false; END IF;
    IF NOT EXISTS(SELECT 1 FROM build_chunks WHERE namespace=n AND build_key=k AND token=t AND generation=g AND child=p) THEN
        IF (SELECT count(*) FROM build_chunks WHERE namespace=n AND build_key=k AND token=t AND generation=g)
            >= (CASE WHEN large_body THEN 512 ELSE 64 END) THEN
            RAISE EXCEPTION 'blame-build chunk limit exceeded'; END IF;
        PERFORM charge(n,1,0);
        INSERT INTO build_chunks VALUES(n,k,t,g,p);
    END IF;
    RETURN true;
END $$;

-- Existing callers and checkpoint staging retain their original live-pin cap.
CREATE OR REPLACE FUNCTION pin_build_chunk(n uuid,o uuid,k bytea,t uuid,g bigint,p uuid,h bytea,s bigint) RETURNS boolean
LANGUAGE sql AS $$ SELECT pin_build_chunk(n,o,k,t,g,p,h,s,false); $$;

CREATE OR REPLACE FUNCTION retained_child(n uuid,p uuid) RETURNS boolean LANGUAGE sql AS $$
    SELECT EXISTS(SELECT 1 FROM manifest_children e WHERE e.namespace=n AND e.child=p AND (
        EXISTS(SELECT 1 FROM directory d JOIN payloads root ON root.namespace=d.namespace AND root.id=d.payload
            WHERE d.namespace=n AND d.payload=e.parent AND root.state='live' AND d.state='ready' AND d.expires_at>clock_timestamp())
        OR EXISTS(SELECT 1 FROM read_holds h WHERE h.namespace=n AND h.payload=e.parent AND h.lease_until>clock_timestamp())))
    OR EXISTS(SELECT 1 FROM build_chunks c JOIN blame_builds b ON b.namespace=c.namespace AND b.key_hash=c.build_key
        WHERE c.namespace=n AND c.child=p AND b.token=c.token AND b.generation=c.generation
            AND b.lease_until>clock_timestamp() AND b.hard_until>clock_timestamp());
$$;

-- Raw and encoded publications use the same flat descriptor and bounds.
CREATE OR REPLACE FUNCTION manifest_total(artifact_kind integer,count_children integer,hashes bytea[],sizes bigint[])
RETURNS bigint LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE total bigint;
BEGIN
    IF artifact_kind IS NULL OR artifact_kind NOT BETWEEN 1 AND 3 OR count_children IS NULL
        OR count_children NOT BETWEEN 0 AND (CASE WHEN artifact_kind=1 THEN 512 ELSE 64 END)
        OR cardinality(hashes) IS DISTINCT FROM count_children
        OR cardinality(sizes) IS DISTINCT FROM count_children THEN
        RAISE EXCEPTION 'invalid artifact manifest'; END IF;
    IF EXISTS(SELECT 1 FROM unnest(sizes) AS s WHERE s IS NULL OR s NOT BETWEEN 1 AND 4194304) THEN
        RAISE EXCEPTION 'invalid artifact sizes'; END IF;
    SELECT coalesce(sum(s),0) INTO total FROM unnest(sizes) AS s;
    IF total > (CASE WHEN artifact_kind=1 THEN 2147483648 ELSE 268435456 END) THEN
        RAISE EXCEPTION 'invalid artifact sizes'; END IF;
    RETURN total;
END $$;

CREATE OR REPLACE FUNCTION publish_manifest(n uuid,o uuid,k bytea,t uuid,g bigint,p uuid,value bytea,seconds integer,
    bk bytea,bt uuid,bg bigint,ids text[],hashes bytea[],sizes bigint[],artifact_kind integer) RETURNS boolean LANGUAGE plpgsql AS $$
DECLARE total bigint; count_children integer; i integer;
BEGIN
    PERFORM guard(n,o);
    IF NOT valid_blame_build(n,bk,bt,bg) OR k<>bk OR NOT valid_job(n,k,t,g) THEN RETURN false; END IF;
    count_children := cardinality(ids);
    total := manifest_total(artifact_kind,count_children,hashes,sizes);
    FOR i IN 1..count_children LOOP
        IF NOT EXISTS(SELECT 1 FROM payloads child JOIN build_chunks c ON c.namespace=child.namespace AND c.child=child.id
            WHERE child.namespace=n AND child.id=ids[i]::uuid AND child.state='live' AND child.digest=hashes[i] AND child.size=sizes[i]
                AND c.build_key=bk AND c.token=bt AND c.generation=bg)
            OR EXISTS(SELECT 1 FROM manifest_roots WHERE namespace=n AND payload=ids[i]::uuid) THEN RETURN false; END IF;
    END LOOP;
    -- publish and edges share one transaction/namespace lock. No reader can see
    -- ready without all verified children, and GC cannot retire a child between.
    IF NOT publish(n,o,k,t,g,p,value,seconds) THEN RETURN false; END IF;
    PERFORM charge(n,count_children+1,0);
    INSERT INTO manifest_roots VALUES(n,p,artifact_kind,count_children,total);
    INSERT INTO manifest_children
        SELECT n,p,pos-1,ids[pos]::uuid,hashes[pos],sizes[pos]
        FROM generate_series(1,count_children) AS positions(pos);
    -- FK/row-lock waits above must not turn an expired build into a ready root.
    IF NOT valid_blame_build(n,bk,bt,bg) OR NOT EXISTS(SELECT 1 FROM jobs WHERE namespace=n AND key_hash=k
        AND token=t AND generation=g AND hard_until>clock_timestamp() AND lease_until>clock_timestamp()) THEN
        RAISE EXCEPTION 'blame-build expired during manifest publication';
    END IF;
    RETURN true;
END $$;

-- Only this explicit operation replaces a checkpoint. Publication, edges, CAS
-- and release of actual build-pin rows are one namespace-serialized transaction.
-- Old reader holds still retain the old root's children; payloads/intents and
-- their conservative byte/row reservations are never deleted/refunded here.
CREATE OR REPLACE FUNCTION publish_checkpoint(n uuid,o uuid,k bytea,t uuid,g bigint,p uuid,value bytea,seconds integer,
    bk bytea,bt uuid,bg bigint,ids text[],hashes bytea[],sizes bigint[],artifact_kind integer) RETURNS boolean LANGUAGE plpgsql AS $$
DECLARE j jobs; old_payload uuid; old_digest bytea; released integer;
BEGIN
    PERFORM guard(n,o);
    IF artifact_kind<>3 OR bk<>k OR NOT valid_blame_build(n,k,bt,bg) OR NOT valid_job(n,k,t,g) THEN RETURN false; END IF;
    SELECT * INTO STRICT j FROM jobs WHERE namespace=n AND key_hash=k;
    IF NOT j.checkpoint_write OR j.build_key IS DISTINCT FROM k OR j.build_token IS DISTINCT FROM bt
        OR j.build_generation IS DISTINCT FROM bg THEN RETURN false; END IF;
    SELECT d.payload,v.digest INTO old_payload,old_digest FROM directory d JOIN payloads v ON v.namespace=d.namespace AND v.id=d.payload
        WHERE d.namespace=n AND d.key_hash=k AND d.state='ready' AND d.expires_at>clock_timestamp() AND v.state='live';
    IF old_payload IS DISTINCT FROM j.checkpoint_previous OR old_digest IS DISTINCT FROM j.checkpoint_digest THEN RETURN false; END IF;
    IF NOT publish_manifest(n,o,k,t,g,p,value,seconds,bk,bt,bg,ids,hashes,sizes,artifact_kind) THEN RETURN false; END IF;
    -- Release only pins whose ownership has actually transferred to this root.
    -- Omitted, still-pending complete units remain owned by the finite build.
    -- This frees LIVE pin slots, not payload/intent/history evidence.
    DELETE FROM build_chunks c WHERE c.namespace=n AND c.build_key=k AND c.token=bt AND c.generation=bg
        AND EXISTS(SELECT 1 FROM manifest_children e WHERE e.namespace=n AND e.parent=p AND e.child=c.child);
    GET DIAGNOSTICS released = ROW_COUNT;
    IF released>0 THEN PERFORM charge(n,-released,0); END IF;
    IF NOT valid_blame_build(n,k,bt,bg) OR NOT EXISTS(SELECT 1 FROM jobs WHERE namespace=n AND key_hash=k AND token=t
        AND generation=g AND lease_until>clock_timestamp() AND hard_until>clock_timestamp())
        OR NOT EXISTS(SELECT 1 FROM directory WHERE namespace=n AND key_hash=k AND payload=p AND state='ready'
            AND expires_at>clock_timestamp()) THEN
        RAISE EXCEPTION 'checkpoint authority or root expired before pin release commit'; END IF;
    RETURN true;
END $$;

CREATE OR REPLACE FUNCTION check_manifest(n uuid,o uuid,p uuid,r uuid,artifact_kind integer,count_children integer,total bigint)
RETURNS boolean LANGUAGE plpgsql AS $$ BEGIN
    PERFORM guard(n,o);
    RETURN EXISTS(SELECT 1 FROM manifest_roots m JOIN read_holds h ON h.namespace=m.namespace AND h.payload=m.payload
        WHERE m.namespace=n AND m.payload=p AND m.kind=artifact_kind AND m.children=count_children AND m.total_bytes=total
            AND h.reader=r AND h.lease_until>clock_timestamp());
END $$;

CREATE OR REPLACE FUNCTION acquire_manifest_child(n uuid,o uuid,p uuid,r uuid,child_position integer,reader_id uuid,
    seconds integer,max_size bigint,expected_size bigint,expected_digest bytea)
RETURNS TABLE(payload text,digest bytea,size bigint,object_key text,lifetime_ms bigint) LANGUAGE plpgsql AS $$
DECLARE child payloads; expiry timestamptz;
BEGIN
    PERFORM guard(n,o);
    IF seconds NOT BETWEEN 1 AND 120 OR child_position NOT BETWEEN 0 AND 511 OR max_size NOT BETWEEN 1 AND 8388608 THEN
        RAISE EXCEPTION 'invalid manifest read limits'; END IF;
    SELECT h.lease_until INTO expiry FROM read_holds h WHERE h.namespace=n AND h.payload=p AND h.reader=r AND h.lease_until>clock_timestamp();
    IF NOT FOUND THEN RETURN; END IF;
    SELECT v.* INTO child FROM manifest_children e JOIN payloads v ON v.namespace=e.namespace AND v.id=e.child
        JOIN manifest_roots m ON m.namespace=e.namespace AND m.payload=e.parent AND e.ordinal<m.children
        WHERE e.namespace=n AND e.parent=p AND e.ordinal=child_position AND e.size=expected_size AND e.digest=expected_digest
            AND v.state='live' AND v.size=e.size AND v.digest=e.digest AND v.size<=max_size AND v.encoding='raw-v1';
    IF NOT FOUND THEN RETURN; END IF;
    PERFORM charge(n,1,0);
    expiry := least(expiry,clock_timestamp()+make_interval(secs=>seconds));
    INSERT INTO read_holds VALUES(n,reader_id,child.id,expiry);
    RETURN QUERY SELECT child.id::text,child.digest,child.size,child.object_key,
        greatest(0,floor(extract(epoch FROM (expiry-clock_timestamp()))*1000)::bigint);
END $$;

CREATE OR REPLACE FUNCTION prepare_payload_v4(n uuid,o uuid,k bytea,t uuid,g bigint,p uuid,h bytea,s bigint,
    external boolean,codec text,physical_hash bytea,physical_size bigint) RETURNS boolean LANGUAGE plpgsql AS $$
DECLARE previous uuid;
BEGIN
    PERFORM guard(n,o);
    IF codec IS NULL OR codec NOT IN ('raw-v1','zstd-v1') OR h IS NULL OR octet_length(h)<>32
        OR s IS NULL OR s NOT BETWEEN 0 AND 8388608 OR physical_hash IS NULL OR octet_length(physical_hash)<>32
        OR physical_size IS NULL OR physical_size NOT BETWEEN 0 AND 8388608 OR external IS NULL
        OR (codec='raw-v1' AND (physical_size<>s OR physical_hash<>h))
        OR (codec='zstd-v1' AND physical_size=0) THEN RAISE EXCEPTION 'invalid cache encoding metadata'; END IF;
    IF NOT valid_job(n,k,t,g) THEN RETURN false; END IF;
    SELECT staged_payload INTO previous FROM jobs WHERE namespace=n AND key_hash=k;
    IF previous IS NOT NULL THEN
        RETURN previous=p AND EXISTS(SELECT 1 FROM payloads WHERE namespace=n AND id=p
            AND key_hash=k AND token=t AND generation=g AND digest=h AND size=s AND encoding=codec
            AND coalesce(stored_digest,digest)=physical_hash AND coalesce(stored_size,size)=physical_size
            AND (object_key IS NOT NULL)=external AND state='staged');
    END IF;
    -- Keep the logical reservation even for compressed S3 data and tombstones.
    PERFORM charge(n,CASE WHEN external THEN 2 ELSE 1 END,s);
    INSERT INTO payloads(namespace,id,key_hash,token,generation,object_key,digest,size,state,
        encoding,stored_digest,stored_size) VALUES(n,p,k,t,g,
        CASE WHEN external THEN 'cache/' || n::text || '/' || p::text END,h,s,'staged',codec,
        CASE WHEN codec='zstd-v1' THEN physical_hash END,CASE WHEN codec='zstd-v1' THEN physical_size END);
    IF external THEN INSERT INTO upload_intents(namespace,attempt,state) VALUES(n,p,'planned'); END IF;
    UPDATE jobs SET staged_payload=p WHERE namespace=n AND key_hash=k;
    RETURN true;
END $$;

-- Previous readers treat an unsupported descriptor as corruption and retire
-- it. Make extended manifests invisible to them before granting a read hold.
CREATE OR REPLACE FUNCTION acquire_read_v5(n uuid,o uuid,k bytea,c bytea,r uuid,seconds integer,max_size bigint,extended boolean)
RETURNS TABLE(payload text,digest bytea,size bigint,object_key text,lifetime_ms bigint,
    encoding text,stored_size bigint,stored_digest bytea) LANGUAGE plpgsql AS $$
DECLARE v payloads; expiry timestamptz;
BEGIN
    PERFORM guard(n,o);
    IF seconds NOT BETWEEN 1 AND 3600 OR max_size NOT BETWEEN 1 AND 8388608 THEN RAISE EXCEPTION 'invalid cache read limits'; END IF;
    SELECT p.* INTO v FROM directory d JOIN jobs j USING(namespace,key_hash)
        JOIN payloads p ON p.namespace=d.namespace AND p.id=d.payload
        WHERE d.namespace=n AND d.key_hash=k AND j.canonical=c AND d.state='ready'
        AND d.expires_at>clock_timestamp() AND p.state='live' AND p.size<=max_size
        AND coalesce(p.stored_size,p.size)<=max_size
        AND (extended OR NOT EXISTS(SELECT FROM manifest_roots m WHERE m.namespace=n AND m.payload=p.id AND m.children>64));
    IF NOT FOUND THEN RETURN; END IF;
    PERFORM charge(n,1,0);
    expiry := clock_timestamp()+make_interval(secs=>seconds);
    INSERT INTO read_holds VALUES(n,r,v.id,expiry);
    RETURN QUERY SELECT v.id::text,v.digest,v.size,v.object_key,
        greatest(0,floor(extract(epoch FROM (expiry-clock_timestamp()))*1000)::bigint),
        v.encoding,coalesce(v.stored_size,v.size),coalesce(v.stored_digest,v.digest);
END $$;

CREATE OR REPLACE FUNCTION acquire_read_v4(n uuid,o uuid,k bytea,c bytea,r uuid,seconds integer,max_size bigint)
RETURNS TABLE(payload text,digest bytea,size bigint,object_key text,lifetime_ms bigint,
    encoding text,stored_size bigint,stored_digest bytea) LANGUAGE sql AS $$
    SELECT * FROM acquire_read_v5(n,o,k,c,r,seconds,max_size,false)
$$;

CREATE OR REPLACE FUNCTION acquire_manifest_child_v4(n uuid,o uuid,p uuid,r uuid,child_position integer,reader_id uuid,
    seconds integer,max_size bigint,expected_size bigint,expected_digest bytea)
RETURNS TABLE(payload text,digest bytea,size bigint,object_key text,lifetime_ms bigint,
    encoding text,stored_size bigint,stored_digest bytea) LANGUAGE plpgsql AS $$
DECLARE child payloads; expiry timestamptz;
BEGIN
    PERFORM guard(n,o);
    IF seconds NOT BETWEEN 1 AND 3600 OR child_position NOT BETWEEN 0 AND 511 OR max_size NOT BETWEEN 1 AND 8388608 THEN
        RAISE EXCEPTION 'invalid manifest read limits'; END IF;
    SELECT h.lease_until INTO expiry FROM read_holds h WHERE h.namespace=n AND h.payload=p AND h.reader=r AND h.lease_until>clock_timestamp();
    IF NOT FOUND THEN RETURN; END IF;
    SELECT v.* INTO child FROM manifest_children e JOIN payloads v ON v.namespace=e.namespace AND v.id=e.child
        JOIN manifest_roots m ON m.namespace=e.namespace AND m.payload=e.parent AND e.ordinal<m.children
        WHERE e.namespace=n AND e.parent=p AND e.ordinal=child_position AND e.size=expected_size AND e.digest=expected_digest
            AND v.state='live' AND v.size=e.size AND v.digest=e.digest AND v.size<=max_size
            AND coalesce(v.stored_size,v.size)<=max_size;
    IF NOT FOUND THEN RETURN; END IF;
    PERFORM charge(n,1,0);
    expiry := least(expiry,clock_timestamp()+make_interval(secs=>seconds));
    INSERT INTO read_holds VALUES(n,reader_id,child.id,expiry);
    RETURN QUERY SELECT child.id::text,child.digest,child.size,child.object_key,
        greatest(0,floor(extract(epoch FROM (expiry-clock_timestamp()))*1000)::bigint),
        child.encoding,coalesce(child.stored_size,child.size),coalesce(child.stored_digest,child.digest);
END $$;

CREATE OR REPLACE FUNCTION publish_v4(n uuid,o uuid,k bytea,t uuid,g bigint,p uuid,value bytea,seconds integer)
RETURNS boolean LANGUAGE plpgsql AS $$
DECLARE v payloads; finished jobs;
BEGIN
    PERFORM guard(n,o);
    IF seconds NOT BETWEEN 1 AND 86400 THEN RAISE EXCEPTION 'invalid cache TTL'; END IF;
    IF NOT valid_job(n,k,t,g) THEN RETURN false; END IF;
    SELECT * INTO v FROM payloads WHERE namespace=n AND id=p FOR UPDATE;
    IF NOT FOUND OR v.state<>'staged' OR v.key_hash<>k OR v.token<>t OR v.generation<>g THEN RETURN false; END IF;
    PERFORM 1 FROM directory WHERE namespace=n AND key_hash=k FOR UPDATE;
    IF NOT valid_job(n,k,t,g) THEN RETURN false; END IF;
    IF v.object_key IS NULL THEN
        IF value IS NULL OR octet_length(value)<>coalesce(v.stored_size,v.size) THEN RAISE EXCEPTION 'invalid inline cache payload'; END IF;
    ELSIF value IS NOT NULL OR NOT EXISTS(SELECT 1 FROM upload_intents WHERE namespace=n AND attempt=p AND state='confirmed') THEN
        RETURN false;
    END IF;
    IF NOT EXISTS(SELECT 1 FROM directory WHERE namespace=n AND key_hash=k) THEN PERFORM charge(n,1,0); END IF;
    UPDATE payloads SET state='live',body=value WHERE namespace=n AND id=p;
    INSERT INTO directory(namespace,key_hash,payload,state,expires_at)
        VALUES(n,k,p,'ready',CASE WHEN EXISTS (
            SELECT FROM namespaces ns JOIN jobs j ON ns.id=j.namespace
            WHERE ns.id=n AND ns.max_bytes IS NULL AND j.key_hash=k AND history_result(j.canonical,j.checkpoint_write)
        ) THEN 'infinity'::timestamptz ELSE clock_timestamp()+make_interval(secs=>seconds) END)
        ON CONFLICT(namespace,key_hash) DO UPDATE SET payload=excluded.payload,state='ready',expires_at=excluded.expires_at;
    UPDATE jobs SET state='ready' WHERE namespace=n AND key_hash=k AND token=t AND generation=g AND state='computing'
        RETURNING * INTO STRICT finished;
    -- The directory upsert and the job transition can both wait. valid_job
    -- requires 'computing', so fence the locked, just-finished row directly.
    IF finished.build_key IS NOT NULL AND NOT valid_blame_build(n,finished.build_key,finished.build_token,finished.build_generation) THEN
        RAISE EXCEPTION 'parent build expired during payload publication';
    END IF;
    IF finished.lease_until<=clock_timestamp() OR finished.hard_until<=clock_timestamp() THEN
        RAISE EXCEPTION 'job expired during payload publication';
    END IF;
    RETURN true;
END $$;

CREATE OR REPLACE FUNCTION publish_manifest_v4(n uuid,o uuid,k bytea,t uuid,g bigint,p uuid,value bytea,seconds integer,
    bk bytea,bt uuid,bg bigint,ids text[],hashes bytea[],sizes bigint[],artifact_kind integer) RETURNS boolean LANGUAGE plpgsql AS $$
DECLARE total bigint; count_children integer; i integer; released integer;
BEGIN
    PERFORM guard(n,o);
    IF NOT valid_blame_build(n,bk,bt,bg) OR k<>bk OR NOT valid_job(n,k,t,g) THEN RETURN false; END IF;
    count_children := cardinality(ids);
    total := manifest_total(artifact_kind,count_children,hashes,sizes);
    FOR i IN 1..count_children LOOP
        IF NOT EXISTS(SELECT 1 FROM payloads child JOIN build_chunks c ON c.namespace=child.namespace AND c.child=child.id
            WHERE child.namespace=n AND child.id=ids[i]::uuid AND child.state='live' AND child.digest=hashes[i] AND child.size=sizes[i]
                AND c.build_key=bk AND c.token=bt AND c.generation=bg)
            OR EXISTS(SELECT 1 FROM manifest_roots WHERE namespace=n AND payload=ids[i]::uuid) THEN RETURN false; END IF;
    END LOOP;
    IF NOT publish_v4(n,o,k,t,g,p,value,seconds) THEN RETURN false; END IF;
    PERFORM charge(n,count_children+1,0);
    INSERT INTO manifest_roots VALUES(n,p,artifact_kind,count_children,total);
    INSERT INTO manifest_children
        SELECT n,p,pos-1,ids[pos]::uuid,hashes[pos],sizes[pos]
        FROM generate_series(1,count_children) AS positions(pos);
    IF artifact_kind=1 THEN
        -- A complete body owns its children through the new edges. Transfer
        -- only the corresponding pins; an omitted chunk still needs its pin.
        DELETE FROM build_chunks c WHERE c.namespace=n AND c.build_key=bk AND c.token=bt AND c.generation=bg
            AND EXISTS(SELECT FROM manifest_children e WHERE e.namespace=n AND e.parent=p AND e.child=c.child);
        GET DIAGNOSTICS released = ROW_COUNT;
        IF released>0 THEN PERFORM charge(n,-released,0); END IF;
        -- Never declare success with no room to read the root and one child.
        IF EXISTS(SELECT FROM namespaces WHERE id=n AND used_rows+least(2,count_children+1)>max_rows) THEN
            RAISE EXCEPTION 'cache row quota insufficient for manifest read holds';
        END IF;
    END IF;
    IF NOT valid_blame_build(n,bk,bt,bg) OR NOT EXISTS(SELECT 1 FROM jobs WHERE namespace=n AND key_hash=k
        AND token=t AND generation=g AND hard_until>clock_timestamp() AND lease_until>clock_timestamp())
        OR NOT EXISTS(SELECT FROM directory WHERE namespace=n AND key_hash=k AND payload=p AND state='ready'
            AND expires_at>clock_timestamp()) THEN
        RAISE EXCEPTION 'blame-build expired during manifest publication';
    END IF;
    RETURN true;
END $$;

CREATE OR REPLACE FUNCTION publish_checkpoint_v4(n uuid,o uuid,k bytea,t uuid,g bigint,p uuid,value bytea,seconds integer,
    bk bytea,bt uuid,bg bigint,ids text[],hashes bytea[],sizes bigint[],artifact_kind integer) RETURNS boolean LANGUAGE plpgsql AS $$
DECLARE j jobs; old_payload uuid; old_digest bytea; released integer;
BEGIN
    PERFORM guard(n,o);
    IF artifact_kind<>3 OR bk<>k OR NOT valid_blame_build(n,k,bt,bg) OR NOT valid_job(n,k,t,g) THEN RETURN false; END IF;
    SELECT * INTO STRICT j FROM jobs WHERE namespace=n AND key_hash=k;
    IF NOT j.checkpoint_write OR j.build_key IS DISTINCT FROM k OR j.build_token IS DISTINCT FROM bt
        OR j.build_generation IS DISTINCT FROM bg THEN RETURN false; END IF;
    SELECT d.payload,v.digest INTO old_payload,old_digest FROM directory d JOIN payloads v ON v.namespace=d.namespace AND v.id=d.payload
        WHERE d.namespace=n AND d.key_hash=k AND d.state='ready' AND d.expires_at>clock_timestamp() AND v.state='live';
    IF old_payload IS DISTINCT FROM j.checkpoint_previous OR old_digest IS DISTINCT FROM j.checkpoint_digest THEN RETURN false; END IF;
    IF NOT publish_manifest_v4(n,o,k,t,g,p,value,seconds,bk,bt,bg,ids,hashes,sizes,artifact_kind) THEN RETURN false; END IF;
    DELETE FROM build_chunks c WHERE c.namespace=n AND c.build_key=k AND c.token=bt AND c.generation=bg
        AND EXISTS(SELECT 1 FROM manifest_children e WHERE e.namespace=n AND e.parent=p AND e.child=c.child);
    GET DIAGNOSTICS released = ROW_COUNT;
    IF released>0 THEN PERFORM charge(n,-released,0); END IF;
    IF NOT valid_blame_build(n,k,bt,bg) OR NOT EXISTS(SELECT 1 FROM jobs WHERE namespace=n AND key_hash=k AND token=t
        AND generation=g AND lease_until>clock_timestamp() AND hard_until>clock_timestamp())
        OR NOT EXISTS(SELECT 1 FROM directory WHERE namespace=n AND key_hash=k AND payload=p AND state='ready'
            AND expires_at>clock_timestamp()) THEN
        RAISE EXCEPTION 'checkpoint authority or root expired before pin release commit'; END IF;
    RETURN true;
END $$;

REVOKE ALL ON ALL TABLES IN SCHEMA git_rs_cache FROM PUBLIC;
REVOKE ALL ON ALL FUNCTIONS IN SCHEMA git_rs_cache FROM PUBLIC;
