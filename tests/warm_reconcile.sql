-- Disposable migrated PostgreSQL only; run as admin with ON_ERROR_STOP=1.
-- Everything, including fixture logins, rolls back. No source/cache S3 needed.
BEGIN;
CREATE ROLE warm_fixture_a LOGIN NOINHERIT;
CREATE ROLE warm_fixture_b LOGIN NOINHERIT;
GRANT USAGE ON SCHEMA git_rs TO warm_fixture_a, warm_fixture_b;
GRANT EXECUTE ON FUNCTION git_rs.warm_slots(), git_rs.warm_acquire(integer,uuid,integer),
    git_rs.warm_identity(uuid), git_rs.warm_snapshot(uuid),
    git_rs.warm_check(uuid,uuid,bigint,bigint,bytea), git_rs.warm_release(uuid)
TO warm_fixture_a, warm_fixture_b;

INSERT INTO git_rs.repositories(id,slug) VALUES ('ac000000-0000-0000-0000-000000000001','warm-example');
INSERT INTO git_rs.acl_subjects(id,kind) VALUES ('warm-reader','service'),('group:warmers','group');
INSERT INTO git_rs.acl_members VALUES ('group:warmers','warm-reader');
INSERT INTO git_rs.acl_grants(repo_id,principal,role) VALUES ('ac000000-0000-0000-0000-000000000001','group:warmers','reader');
INSERT INTO git_rs.refs VALUES
    ('ac000000-0000-0000-0000-000000000001',convert_to('refs/heads/main','UTF8'),decode(repeat('11',20),'hex')),
    ('ac000000-0000-0000-0000-000000000001',convert_to('refs/heads/unconfigured','UTF8'),decode(repeat('22',20),'hex'));
INSERT INTO git_rs.warm_targets VALUES (
    'warm_fixture_a',1,'ac000000-0000-0000-0000-000000000001','warm-reader',
    convert_to('refs/heads/main','UTF8'),decode('6469722fff','hex'));

-- Both advances happened while the worker was absent. No event or queue row.
UPDATE git_rs.refs SET oid=decode(repeat('33',20),'hex') WHERE name=convert_to('refs/heads/main','UTF8') AND repo_id='ac000000-0000-0000-0000-000000000001';
UPDATE git_rs.refs SET oid=decode(repeat('44',20),'hex') WHERE name=convert_to('refs/heads/main','UTF8') AND repo_id='ac000000-0000-0000-0000-000000000001';
UPDATE git_rs.repositories SET generation=2 WHERE id='ac000000-0000-0000-0000-000000000001';

SET SESSION AUTHORIZATION warm_fixture_a;
DO $$
DECLARE repo CONSTANT uuid := 'ac000000-0000-0000-0000-000000000001';
        hold CONSTANT uuid := 'ac000000-0000-0000-0000-000000000011';
BEGIN
    IF ARRAY(SELECT git_rs.warm_slots()) IS DISTINCT FROM ARRAY[1]
       OR git_rs.warm_acquire(1,hold,90) IS DISTINCT FROM repo THEN
        RAISE EXCEPTION 'did not acquire configured target';
    END IF;
    IF (SELECT count(*) FROM git_rs.warm_snapshot(hold)) <> 2 OR NOT EXISTS (
        SELECT FROM git_rs.warm_snapshot(hold) AS s(line)
        WHERE line = concat_ws(chr(9),'ref','726566732f68656164732f6d61696e',repeat('44',20))
    ) OR NOT EXISTS (
        SELECT FROM git_rs.warm_identity(hold) WHERE principal='warm-reader'
            AND decode(path64,'base64')=decode('6469722fff','hex')
    ) THEN RAISE EXCEPTION 'current branch or raw path mismatch'; END IF;
    IF NOT git_rs.warm_check(hold,repo,2,0,decode(repeat('44',20),'hex'))
       OR git_rs.warm_acquire(1,'ac000000-0000-0000-0000-000000000012',90) IS NOT NULL THEN
        RAISE EXCEPTION 'invalid live hold or duplicate per-target hold';
    END IF;
    IF has_table_privilege('git_rs.refs','INSERT, UPDATE, DELETE')
       OR has_table_privilege('git_rs.warm_targets','SELECT, INSERT, UPDATE, DELETE')
       OR has_function_privilege('git_rs.warm_acquire_lane(uuid,text,bigint,bytea,bytea,bytea,uuid,integer,uuid,integer)','EXECUTE') THEN
        RAISE EXCEPTION 'worker has unexpected direct access';
    END IF;
    IF EXISTS (SELECT FROM pg_proc p WHERE p.pronamespace='git_rs'::regnamespace
               AND p.proname IN ('maintenance_swap_group','receive_prepare_tips','receive_record_tips',
                                 'receive_carry_tips','record_full_pack')
               AND has_function_privilege(p.oid,'EXECUTE')) THEN
        RAISE EXCEPTION 'worker has unexpected publication privileges';
    END IF;
END $$;

SET SESSION AUTHORIZATION warm_fixture_b;
DO $$
DECLARE hold CONSTANT uuid := 'ac000000-0000-0000-0000-000000000011';
BEGIN
    IF EXISTS (SELECT FROM git_rs.warm_slots()) OR EXISTS (SELECT FROM git_rs.warm_snapshot(hold)) THEN
        RAISE EXCEPTION 'warm catalog not scoped to login';
    END IF;
    PERFORM git_rs.warm_release(hold);
END $$;

RESET SESSION AUTHORIZATION;
UPDATE git_rs.refs SET oid=decode(repeat('55',20),'hex') WHERE name=convert_to('refs/heads/main','UTF8') AND repo_id='ac000000-0000-0000-0000-000000000001';
SET SESSION AUTHORIZATION warm_fixture_a;
DO $$ BEGIN
    IF git_rs.warm_check('ac000000-0000-0000-0000-000000000011','ac000000-0000-0000-0000-000000000001',2,0,decode(repeat('44',20),'hex')) THEN
        RAISE EXCEPTION 'stale tip was accepted';
    END IF;
    IF NOT git_rs.warm_check('ac000000-0000-0000-0000-000000000011','ac000000-0000-0000-0000-000000000001',2,0,decode(repeat('55',20),'hex')) THEN
        RAISE EXCEPTION 'another login released the hold';
    END IF;
END $$;

RESET SESSION AUTHORIZATION;
UPDATE git_rs.repositories SET storage_epoch=1 WHERE id='ac000000-0000-0000-0000-000000000001';
SET SESSION AUTHORIZATION warm_fixture_a;
DO $$ BEGIN
    IF git_rs.warm_check('ac000000-0000-0000-0000-000000000011','ac000000-0000-0000-0000-000000000001',2,0,decode(repeat('55',20),'hex')) IS DISTINCT FROM false THEN
        RAISE EXCEPTION 'stale epoch was accepted';
    END IF;
    IF git_rs.warm_check('ac000000-0000-0000-0000-000000000011','ac000000-0000-0000-0000-000000000001',2,1,decode(repeat('55',20),'hex')) IS DISTINCT FROM true THEN
        RAISE EXCEPTION 'missing live hold before revocation';
    END IF;
END $$;

RESET SESSION AUTHORIZATION;
DELETE FROM git_rs.acl_members WHERE group_id='group:warmers' AND principal='warm-reader';
SET SESSION AUTHORIZATION warm_fixture_a;
DO $$
DECLARE hold CONSTANT uuid := 'ac000000-0000-0000-0000-000000000011';
BEGIN
    IF EXISTS (SELECT FROM git_rs.warm_snapshot(hold)) OR
       git_rs.warm_check(hold,'ac000000-0000-0000-0000-000000000001',2,1,decode(repeat('55',20),'hex')) IS DISTINCT FROM false THEN
        RAISE EXCEPTION 'revoked ACL still authorized source';
    END IF;
END $$;

RESET SESSION AUTHORIZATION;
-- Denial must not remove the storage fence. A release of a missing
-- lease is a no-op, so check the live pair before the worker releases it.
DO $$ BEGIN
    IF NOT EXISTS (SELECT FROM git_rs.repository_leases l JOIN git_rs.warm_reader_holds h ON h.lease_id=l.id
        WHERE l.id='ac000000-0000-0000-0000-000000000011' AND l.repo_id='ac000000-0000-0000-0000-000000000001'
          AND NOT l.exclusive AND l.expires_at>clock_timestamp() AND h.worker='warm_fixture_a' AND h.slot=1) THEN
        RAISE EXCEPTION 'revocation released the in-flight storage fence';
    END IF;
END $$;
SET SESSION AUTHORIZATION warm_fixture_a;
DO $$ BEGIN
    PERFORM git_rs.warm_release('ac000000-0000-0000-0000-000000000011');
END $$;
RESET SESSION AUTHORIZATION;
DO $$ BEGIN
    IF EXISTS (SELECT FROM git_rs.repository_leases WHERE repo_id='ac000000-0000-0000-0000-000000000001') THEN
        RAISE EXCEPTION 'revoked worker could not release its own hold';
    END IF;
END $$;

-- One continuously changing repository, two overdue stable peers and one
-- new arrival. Use explicit DB timestamps, never a sleep or UUID luck.
INSERT INTO git_rs.acl_members VALUES ('group:warmers','warm-reader');
INSERT INTO git_rs.warm_repositories VALUES ('warm_fixture_a','*','warm-reader');
GRANT EXECUTE ON FUNCTION git_rs.warm_claim(uuid),git_rs.warm_renew(uuid,uuid),
    git_rs.warm_finish(uuid,uuid,integer),git_rs.warm_pending(),
    git_rs.warm_repository_page(uuid),git_rs.warm_heads_for(uuid) TO warm_fixture_a;
INSERT INTO git_rs.repositories(id,slug) VALUES
    ('ac000000-0000-0000-0000-000000000002','warm-stable-one'),
    ('ac000000-0000-0000-0000-000000000003','warm-stable-two'),
    ('ac000000-0000-0000-0000-000000000004','warm-new'),
    ('ac000000-0000-0000-0000-000000000005','warm-nonheads');
INSERT INTO git_rs.refs VALUES
    ('ac000000-0000-0000-0000-000000000005',convert_to('refs/heads.foo','UTF8'),decode(repeat('66',20),'hex')),
    ('ac000000-0000-0000-0000-000000000005',convert_to('refs/heads0/foo','UTF8'),decode(repeat('66',20),'hex')),
    ('ac000000-0000-0000-0000-000000000003',convert_to('refs/heads/','UTF8')||decode('ff','hex'),decode(repeat('66',20),'hex'));
INSERT INTO git_rs.refs
SELECT id,convert_to('refs/heads/main','UTF8'),decode(repeat('77',20),'hex')
FROM git_rs.repositories WHERE slug IN ('warm-stable-one','warm-stable-two','warm-new');
INSERT INTO git_rs.acl_grants(repo_id,principal,role)
SELECT id,'group:warmers','reader' FROM git_rs.repositories
WHERE slug IN ('warm-stable-one','warm-stable-two','warm-nonheads');
INSERT INTO git_rs.warm_progress(worker,repo_id,observed,principal,due,lease_until)
SELECT 'warm_fixture_a',id,generation,'warm-reader',
       statement_timestamp()-CASE slug WHEN 'warm-example' THEN interval '3 minutes'
                                       WHEN 'warm-stable-one' THEN interval '2 minutes'
                                       ELSE interval '1 minute' END,'-infinity'
FROM git_rs.repositories WHERE slug IN ('warm-example','warm-stable-one','warm-stable-two');

SET SESSION AUTHORIZATION warm_fixture_a;
DO $$
BEGIN
    IF ARRAY(SELECT git_rs.warm_repository_page(NULL)) IS DISTINCT FROM ARRAY[
        'ac000000-0000-0000-0000-000000000001'::uuid,
        'ac000000-0000-0000-0000-000000000002'::uuid,
        'ac000000-0000-0000-0000-000000000003'::uuid]
       OR ARRAY(SELECT git_rs.warm_repository_page('ac000000-0000-0000-0000-000000000002'))
          IS DISTINCT FROM ARRAY['ac000000-0000-0000-0000-000000000003'::uuid]
       OR EXISTS (SELECT FROM git_rs.warm_heads_for('ac000000-0000-0000-0000-000000000005'))
       OR NOT EXISTS (SELECT FROM git_rs.warm_heads_for('ac000000-0000-0000-0000-000000000003') s(line)
                      WHERE split_part(line,chr(9),4)='726566732f68656164732fff')
       THEN RAISE EXCEPTION 'wrong repository page, branch range or raw head'; END IF;
    IF NOT git_rs.warm_pending() OR
       git_rs.warm_claim('ac000000-0000-0000-0000-000000000011')
           IS DISTINCT FROM 'ac000000-0000-0000-0000-000000000001'::uuid THEN
        RAISE EXCEPTION 'a stable overdue pass was not visible to the scheduler';
    END IF;
END $$;
RESET SESSION AUTHORIZATION;
UPDATE git_rs.refs SET oid=decode(repeat('88',20),'hex')
WHERE repo_id='ac000000-0000-0000-0000-000000000001' AND name=convert_to('refs/heads/main','UTF8');
UPDATE git_rs.repositories SET generation=generation+1 WHERE slug='warm-example';
INSERT INTO git_rs.acl_grants(repo_id,principal,role)
VALUES ('ac000000-0000-0000-0000-000000000004','group:warmers','reader');
SET SESSION AUTHORIZATION warm_fixture_a;
DO $$
DECLARE hot CONSTANT uuid := 'ac000000-0000-0000-0000-000000000001';
        peer CONSTANT uuid := 'ac000000-0000-0000-0000-000000000002';
        token CONSTANT uuid := 'ac000000-0000-0000-0000-000000000011';
BEGIN
    IF git_rs.warm_renew(hot,token) OR NOT git_rs.warm_finish(hot,token,3600) THEN
        RAISE EXCEPTION 'old generation was renewable or could not release its own claim';
    END IF;
    IF git_rs.warm_claim(token) IS DISTINCT FROM peer THEN
        RAISE EXCEPTION 'dirty or unobserved work jumped ahead of the oldest peer';
    END IF;
    IF NOT git_rs.warm_finish(peer,token,3600) THEN RAISE EXCEPTION 'first peer lost'; END IF;
END $$;
RESET SESSION AUTHORIZATION;
UPDATE git_rs.repositories SET generation=generation+1 WHERE slug='warm-example';
SET SESSION AUTHORIZATION warm_fixture_a;
DO $$
DECLARE hot CONSTANT uuid := 'ac000000-0000-0000-0000-000000000001';
        peer CONSTANT uuid := 'ac000000-0000-0000-0000-000000000003';
        token CONSTANT uuid := 'ac000000-0000-0000-0000-000000000011';
BEGIN
    IF git_rs.warm_claim(token) IS DISTINCT FROM peer THEN
        RAISE EXCEPTION 'repeated generation changes starved the second peer';
    END IF;
    IF NOT git_rs.warm_finish(peer,token,3600) THEN RAISE EXCEPTION 'second peer lost'; END IF;
    IF git_rs.warm_claim(token) IS DISTINCT FROM hot THEN
        RAISE EXCEPTION 'newest generation lost during rotation';
    END IF;
    IF NOT git_rs.warm_renew(hot,token) THEN RAISE EXCEPTION 'stale generation delivered'; END IF;
END $$;
RESET SESSION AUTHORIZATION;
-- The new arrival must not disappear behind a fresh stream of dirty pushes.
UPDATE git_rs.repositories SET generation=generation+1 WHERE slug='warm-example';
SET SESSION AUTHORIZATION warm_fixture_a;
DO $$
DECLARE hot CONSTANT uuid := 'ac000000-0000-0000-0000-000000000001';
        peer CONSTANT uuid := 'ac000000-0000-0000-0000-000000000004';
        token CONSTANT uuid := 'ac000000-0000-0000-0000-000000000011';
BEGIN
    IF NOT git_rs.warm_finish(hot,token,1) THEN RAISE EXCEPTION 'cannot yield claim'; END IF;
    IF git_rs.warm_claim(token) IS DISTINCT FROM peer THEN RAISE EXCEPTION 'new peer starved'; END IF;
    IF git_rs.warm_claim(token) IS DISTINCT FROM hot THEN
        RAISE EXCEPTION 'changed repository not scheduled after peers';
    END IF;
    IF NOT git_rs.warm_finish(hot,token,3600) THEN RAISE EXCEPTION 'changed generation lost'; END IF;
    IF git_rs.warm_pending() THEN RAISE EXCEPTION 'the live claim sees itself pending'; END IF;
END $$;
RESET SESSION AUTHORIZATION;
UPDATE git_rs.warm_progress SET lease_until='-infinity'
WHERE worker='warm_fixture_a' AND repo_id='ac000000-0000-0000-0000-000000000004';
SET SESSION AUTHORIZATION warm_fixture_a;
DO $$
DECLARE repo CONSTANT uuid := 'ac000000-0000-0000-0000-000000000004';
        lost CONSTANT uuid := 'ac000000-0000-0000-0000-000000000011';
        replacement CONSTANT uuid := 'ac000000-0000-0000-0000-000000000012';
BEGIN
    IF git_rs.warm_claim(replacement) IS DISTINCT FROM repo THEN
        RAISE EXCEPTION 'interrupted pass did not resume';
    END IF;
    IF git_rs.warm_finish(repo,lost,3600) OR git_rs.warm_renew(repo,lost)
       OR NOT git_rs.warm_finish(repo,replacement,3600) THEN
        RAISE EXCEPTION 'lost claim modified a replacement turn';
    END IF;
END $$;
RESET SESSION AUTHORIZATION;

-- A fixed slot, census and two short lane holds must coexist. Even a valid
-- queue delivery cannot be used for a lane with a wildcard binding.
GRANT EXECUTE ON FUNCTION git_rs.warm_acquire_head(uuid,text,bigint,bytea,bytea,bytea,uuid,integer),
    git_rs.warm_acquire_lane(uuid,text,bigint,bytea,bytea,bytea,uuid,integer,uuid,integer) TO warm_fixture_a;
UPDATE git_rs.repositories SET generation=10 WHERE slug='warm-example';
SET SESSION AUTHORIZATION warm_fixture_a;
DO $$
DECLARE repo CONSTANT uuid := 'ac000000-0000-0000-0000-000000000001';
        token CONSTANT uuid := 'ac000000-0000-0000-0000-000000000030';
BEGIN
    IF git_rs.warm_claim(token) IS DISTINCT FROM repo THEN RAISE EXCEPTION 'missing lane delivery'; END IF;
    IF git_rs.warm_acquire_lane(repo,'warm-reader',1,convert_to('refs/heads/main','UTF8'),
        decode(repeat('88',20),'hex'),decode('ff','hex'),token,1,'ac000000-0000-0000-0000-000000000031',90)
        IS NOT NULL THEN RAISE EXCEPTION 'wildcard worker acquired a lane'; END IF;
END $$;
RESET SESSION AUTHORIZATION;
UPDATE git_rs.warm_repositories SET slug='warm-example' WHERE worker='warm_fixture_a';
UPDATE git_rs.warm_progress SET lease_until=clock_timestamp()+interval '60 seconds'
WHERE worker='warm_fixture_a' AND repo_id='ac000000-0000-0000-0000-000000000001';
SET SESSION AUTHORIZATION warm_fixture_a;
DO $$
DECLARE repo CONSTANT uuid := 'ac000000-0000-0000-0000-000000000001';
        token CONSTANT uuid := 'ac000000-0000-0000-0000-000000000030';
        first_hold CONSTANT uuid := 'ac000000-0000-0000-0000-000000000031';
        last_hold CONSTANT uuid := 'ac000000-0000-0000-0000-000000000032';
        other CONSTANT uuid := 'ac000000-0000-0000-0000-000000000033';
        fixed CONSTANT uuid := 'ac000000-0000-0000-0000-000000000034';
        census CONSTANT uuid := 'ac000000-0000-0000-0000-000000000035';
        branch CONSTANT bytea := convert_to('refs/heads/main','UTF8');
        tip CONSTANT bytea := decode(repeat('88',20),'hex');
        raw_path CONSTANT bytea := decode('6469722fff','hex');
        lane integer;
BEGIN
    FOREACH lane IN ARRAY ARRAY[-1,0,65] LOOP
        BEGIN
            PERFORM git_rs.warm_acquire_lane(repo,'warm-reader',1,branch,tip,raw_path,token,lane,other,90);
        EXCEPTION WHEN raise_exception THEN CONTINUE;
        END;
        RAISE EXCEPTION 'invalid lane % accepted',lane;
    END LOOP;
    IF git_rs.warm_acquire_lane(repo,'warm-reader',1,branch,tip,raw_path,other,1,other,90) IS NOT NULL
       OR git_rs.warm_acquire_lane(repo,'wrong',1,branch,tip,raw_path,token,1,other,90) IS NOT NULL
       OR git_rs.warm_acquire_lane(repo,'warm-reader',0,branch,tip,raw_path,token,1,other,90) IS NOT NULL
       OR git_rs.warm_acquire_lane(repo,'warm-reader',1,branch,decode(repeat('55',20),'hex'),raw_path,token,1,other,90) IS NOT NULL
       THEN RAISE EXCEPTION 'lane accepted mismatched delivery or head'; END IF;
    IF git_rs.warm_acquire(1,fixed,90) IS DISTINCT FROM repo
       OR git_rs.warm_acquire_head(repo,'warm-reader',1,branch,tip,''::bytea,census,90) IS DISTINCT FROM repo
       OR git_rs.warm_acquire_lane(repo,'warm-reader',1,branch,tip,raw_path,token,1,first_hold,90) IS DISTINCT FROM repo
       OR git_rs.warm_acquire_lane(repo,'warm-reader',1,branch,tip,raw_path,token,64,last_hold,90) IS DISTINCT FROM repo
       THEN RAISE EXCEPTION 'independent warm holds collided'; END IF;
    IF git_rs.warm_acquire_lane(repo,'warm-reader',1,branch,tip,decode('ff','hex'),token,1,other,90) IS NOT NULL
       OR git_rs.warm_acquire_head(repo,'warm-reader',1,branch,tip,raw_path,other,90) IS NOT NULL
       OR ARRAY(SELECT git_rs.warm_slots()) IS DISTINCT FROM ARRAY[1]
       THEN RAISE EXCEPTION 'lane or census slot isolation failed'; END IF;
    IF NOT git_rs.warm_check(first_hold,repo,10,1,tip) OR NOT git_rs.warm_check(last_hold,repo,10,1,tip)
       OR NOT EXISTS (SELECT FROM git_rs.warm_identity(first_hold)
                      WHERE principal='warm-reader' AND decode(path64,'base64')=raw_path)
       OR NOT EXISTS (SELECT FROM git_rs.warm_snapshot(last_hold) s(line)
                      WHERE line=concat_ws(chr(9),'ref',encode(branch,'hex'),encode(tip,'hex')))
       THEN RAISE EXCEPTION 'wrong lane identity or snapshot'; END IF;
    PERFORM git_rs.warm_release(fixed);
    PERFORM git_rs.warm_release(census);
END $$;
RESET SESSION AUTHORIZATION;
DO $$ BEGIN
    IF NOT EXISTS (SELECT FROM git_rs.warm_progress WHERE worker='warm_fixture_a'
        AND repo_id='ac000000-0000-0000-0000-000000000001' AND lease_until>clock_timestamp()+interval '4 minutes')
        THEN RAISE EXCEPTION 'lane admission did not renew delivery'; END IF;
END $$;
UPDATE git_rs.warm_progress SET lease_until='-infinity',due='-infinity'
WHERE worker='warm_fixture_a' AND repo_id='ac000000-0000-0000-0000-000000000001';
SET SESSION AUTHORIZATION warm_fixture_a;
DO $$
DECLARE repo CONSTANT uuid := 'ac000000-0000-0000-0000-000000000001';
        token CONSTANT uuid := 'ac000000-0000-0000-0000-000000000030';
        old_hold CONSTANT uuid := 'ac000000-0000-0000-0000-000000000031';
        new_hold CONSTANT uuid := 'ac000000-0000-0000-0000-000000000033';
        branch CONSTANT bytea := convert_to('refs/heads/main','UTF8');
        tip CONSTANT bytea := decode(repeat('88',20),'hex');
        raw_path CONSTANT bytea := decode('ff','hex');
BEGIN
    IF EXISTS (SELECT FROM git_rs.warm_identity(old_hold)) OR EXISTS (SELECT FROM git_rs.warm_snapshot(old_hold))
       OR git_rs.warm_check(old_hold,repo,10,1,tip) OR git_rs.warm_renew(repo,token)
       OR git_rs.warm_acquire_lane(repo,'warm-reader',1,branch,tip,raw_path,token,2,new_hold,90) IS NOT NULL
       THEN RAISE EXCEPTION 'expired claim still authorized a lane'; END IF;
    -- Deliberately reuse the caller-controlled token at the same generation.
    IF git_rs.warm_claim(token) IS DISTINCT FROM repo THEN RAISE EXCEPTION 'missing redelivery'; END IF;
    IF git_rs.warm_check(old_hold,repo,10,1,tip)
       OR git_rs.warm_acquire_lane(repo,'warm-reader',1,branch,tip,raw_path,token,1,new_hold,90) IS NOT NULL
       THEN RAISE EXCEPTION 'redelivery revived the old hold or removed its fence'; END IF;
    PERFORM git_rs.warm_release(old_hold);
    IF git_rs.warm_acquire_lane(repo,'warm-reader',1,branch,tip,raw_path,token,1,new_hold,90) IS DISTINCT FROM repo
       THEN RAISE EXCEPTION 'released lane not reusable'; END IF;
    PERFORM git_rs.warm_release(old_hold);
    IF EXISTS (SELECT FROM git_rs.warm_identity(old_hold)) OR NOT git_rs.warm_check(new_hold,repo,10,1,tip)
       THEN RAISE EXCEPTION 'lane reuse mixed up leases'; END IF;
END $$;
RESET SESSION AUTHORIZATION;
DELETE FROM git_rs.acl_members WHERE group_id='group:warmers' AND principal='warm-reader';
SET SESSION AUTHORIZATION warm_fixture_a;
DO $$
DECLARE hold CONSTANT uuid := 'ac000000-0000-0000-0000-000000000033';
BEGIN
    IF EXISTS (SELECT FROM git_rs.warm_identity(hold)) OR EXISTS (SELECT FROM git_rs.warm_snapshot(hold))
       OR git_rs.warm_check(hold,'ac000000-0000-0000-0000-000000000001',10,1,decode(repeat('88',20),'hex'))
       THEN RAISE EXCEPTION 'lane survived ACL revocation'; END IF;
END $$;
RESET SESSION AUTHORIZATION;
INSERT INTO git_rs.acl_members VALUES ('group:warmers','warm-reader');
UPDATE git_rs.repositories SET generation=11 WHERE slug='warm-example';
SET SESSION AUTHORIZATION warm_fixture_a;
DO $$
DECLARE repo CONSTANT uuid := 'ac000000-0000-0000-0000-000000000001';
        hold CONSTANT uuid := 'ac000000-0000-0000-0000-000000000033';
        tip CONSTANT bytea := decode(repeat('88',20),'hex');
BEGIN
    IF EXISTS (SELECT FROM git_rs.warm_snapshot(hold)) OR git_rs.warm_check(hold,repo,11,1,tip)
       OR git_rs.warm_acquire_lane(repo,'warm-reader',1,convert_to('refs/heads/main','UTF8'),tip,decode('ff','hex'),
            'ac000000-0000-0000-0000-000000000030',2,'ac000000-0000-0000-0000-000000000036',90) IS NOT NULL
       THEN RAISE EXCEPTION 'old delivery followed a new generation'; END IF;
END $$;
RESET SESSION AUTHORIZATION;
DO $$ BEGIN
    IF (SELECT array_agg(h.slot ORDER BY h.slot) FROM git_rs.repository_leases l
        JOIN git_rs.warm_reader_holds h ON h.lease_id=l.id
        WHERE l.repo_id='ac000000-0000-0000-0000-000000000001' AND NOT l.exclusive
          AND l.expires_at>clock_timestamp() AND h.worker='warm_fixture_a') IS DISTINCT FROM ARRAY[-64,-1]
        THEN RAISE EXCEPTION 'lost lane authority removed an active storage fence'; END IF;
END $$;
SET SESSION AUTHORIZATION warm_fixture_a;
SELECT git_rs.warm_release('ac000000-0000-0000-0000-000000000032');
SELECT git_rs.warm_release('ac000000-0000-0000-0000-000000000033');
RESET SESSION AUTHORIZATION;

-- Optional: same disposable instance with cache schema migrated separately.
-- A contender for the same complete-body key observes Pending; an expired
-- owner is replaced without requiring a push event or manual job repair.
\if :{?warm_cache_fixture}
SET LOCAL search_path=git_rs_cache,pg_catalog;
DO $$
DECLARE n CONSTANT uuid := 'ac000000-0000-0000-0000-000000000021';
        o CONSTANT uuid := 'ac000000-0000-0000-0000-000000000022';
        a CONSTANT uuid := 'ac000000-0000-0000-0000-000000000023';
        b CONSTANT uuid := 'ac000000-0000-0000-0000-000000000024';
        k CONSTANT bytea := decode(repeat('cc',32),'hex');
        c CONSTANT bytea := convert_to('synthetic-complete-body-key','UTF8');
        r record;
BEGIN
    PERFORM git_rs_cache.register_namespace(n,o,100,1048576);
    SELECT * INTO STRICT r FROM git_rs_cache.claim_blame_build(n,o,k,c,a,15,90);
    IF NOT r.owned OR r.attempt<>1 THEN RAISE EXCEPTION 'fixture build was not claimed'; END IF;
    SELECT * INTO STRICT r FROM git_rs_cache.claim_blame_build(n,o,k,c,b,15,90);
    IF r.owned THEN RAISE EXCEPTION 'existing build did not yield Pending'; END IF;
    UPDATE git_rs_cache.blame_builds SET lease_until=clock_timestamp()-interval '1 second'
    WHERE namespace=n AND key_hash=k;
    SELECT * INTO STRICT r FROM git_rs_cache.claim_blame_build(n,o,k,c,b,15,90);
    IF NOT r.owned OR r.attempt<>2 THEN RAISE EXCEPTION 'expired build was not recovered'; END IF;
END $$;
\endif
ROLLBACK;
