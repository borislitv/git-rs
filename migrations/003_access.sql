-- The canonical login is a stable, case-sensitive ID. Group IDs and the
-- built-in anonymous subject are deliberately outside the login grammar.
SET LOCAL search_path = git_rs, pg_catalog;
DO $upgrade$ BEGIN
IF (SELECT version FROM schema_version) = 2 THEN
    CREATE TABLE acl_state (
        singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
        revision bigint NOT NULL DEFAULT 0 CHECK (revision >= 0)
    );
    INSERT INTO acl_state DEFAULT VALUES;
    CREATE TABLE acl_subjects (
        id text PRIMARY KEY,
        kind text NOT NULL,
        enabled boolean NOT NULL DEFAULT true,
        CHECK ((kind IN ('legacy','user','service') AND id COLLATE "C" ~ '^[A-Za-z0-9_.@-]{1,128}$')
            OR (kind='group' AND id COLLATE "C" ~ '^group:[A-Za-z0-9_.@-]{1,128}$')
            OR (kind='anonymous' AND id='anonymous:' AND enabled))
    );
    CREATE TABLE acl_members (
        group_id text REFERENCES acl_subjects(id) CHECK (group_id LIKE 'group:%'),
        principal text REFERENCES acl_subjects(id) CHECK (position(':' in principal)=0),
        PRIMARY KEY (group_id, principal)
    );
    CREATE INDEX acl_members_by_principal ON acl_members(principal,group_id);
    ALTER TABLE permissions RENAME TO acl_grants;
    INSERT INTO acl_subjects(id,kind) SELECT DISTINCT principal,'legacy' FROM acl_grants;
    INSERT INTO acl_subjects(id,kind) VALUES ('anonymous:','anonymous');
    ALTER TABLE acl_grants DROP CONSTRAINT permissions_pkey,
        ADD FOREIGN KEY (principal) REFERENCES acl_subjects(id),
        ADD CHECK (principal <> 'anonymous:' OR (role='reader' AND write_prefix=convert_to('refs/','UTF8')));
    -- Unbounded historical prefixes may exceed a btree key. Keep them intact;
    -- a new prefix cannot exceed the maximum accepted ref name.
    CREATE UNIQUE INDEX acl_grants_by_prefix ON acl_grants(repo_id,principal,write_prefix)
        WHERE octet_length(write_prefix)<=1024;
    CREATE INDEX acl_grants_by_subject ON acl_grants(principal,repo_id);
    ALTER TABLE schema_version DROP CONSTRAINT schema_version_version_check;
    UPDATE schema_version SET version=3;
    ALTER TABLE schema_version ADD CONSTRAINT schema_version_version_check CHECK (version=3);
END IF;
END $upgrade$;

-- Preserve every (role,prefix,source) pair. Use EXISTS for boolean checks:
-- a login may have multiple paths to the same repository or action.
CREATE OR REPLACE VIEW permissions AS
SELECT g.repo_id,g.principal,g.role,g.write_prefix,g.principal AS via
FROM acl_grants g JOIN acl_subjects s ON s.id=g.principal
WHERE s.enabled AND s.kind <> 'group'
UNION ALL
SELECT g.repo_id,m.principal,g.role,g.write_prefix,g.principal AS via
FROM acl_grants g JOIN acl_subjects team ON team.id=g.principal AND team.enabled
JOIN acl_members m ON m.group_id=g.principal
JOIN acl_subjects s ON s.id=m.principal AND s.enabled;
REVOKE ALL ON acl_state,acl_subjects,acl_members,acl_grants,permissions FROM PUBLIC;

-- One trusted administrative operation. The directory is DB-operator only;
-- repository patches also require a currently effective owner. No definer
-- rights, no client-supplied SQL. A dry run executes this in a rolled-back tx.
CREATE OR REPLACE FUNCTION acl_apply(p_slug text, p_actor text, expected bigint, changes jsonb)
RETURNS jsonb LANGUAGE plpgsql SET search_path = pg_catalog, git_rs, pg_temp AS $$
DECLARE
    rev bigint;
    repo uuid;
    patch jsonb;
    op text;
    subject text;
    prefix bytea;
    touched text[] := '{}';
    changed integer[] := '{}';
    idx integer := 0;
    affected uuid;
    previous text;
BEGIN
    SELECT revision INTO STRICT rev FROM acl_state FOR UPDATE;
    IF expected IS NOT NULL AND rev <> expected THEN
        RAISE EXCEPTION 'stale access revision' USING ERRCODE='40001';
    END IF;
    IF p_slug IS NOT NULL THEN
        SELECT id INTO STRICT repo FROM repositories WHERE slug=p_slug FOR UPDATE;
        IF NOT EXISTS (SELECT FROM permissions WHERE repo_id=repo AND principal=p_actor AND role='owner')
        THEN RAISE EXCEPTION 'owner required'; END IF;
    END IF;
    FOR patch IN SELECT value FROM jsonb_array_elements(changes) LOOP
        idx := idx+1;
        op := patch->>'op';
        subject := patch->>'subject';
        IF repo IS NULL AND op='subject' THEN
            SELECT kind INTO previous FROM acl_subjects WHERE id=subject;
            IF FOUND AND previous NOT IN ('legacy',patch->>'kind') THEN
                RAISE EXCEPTION 'subject kind is immutable';
            END IF;
            INSERT INTO acl_subjects AS s(id,kind,enabled)
                VALUES(subject,patch->>'kind',(patch->>'enabled')::boolean)
                ON CONFLICT(id) DO UPDATE SET kind=excluded.kind,enabled=excluded.enabled
                WHERE (s.kind,s.enabled) IS DISTINCT FROM (excluded.kind,excluded.enabled);
        ELSIF repo IS NULL AND op='member' THEN
            IF (patch->>'present')::boolean THEN
                INSERT INTO acl_members VALUES(subject,patch->>'principal') ON CONFLICT DO NOTHING;
            ELSE
                DELETE FROM acl_members WHERE group_id=subject AND principal=patch->>'principal';
            END IF;
        ELSIF repo IS NOT NULL AND op IN ('grant','revoke','replace') THEN
            prefix := decode(patch->>'prefix_hex','hex');
            -- The original grant command sets a single direct assignment. It
            -- cannot silently discard a newer multi-prefix policy.
            IF op='replace' THEN
                IF (SELECT count(*) FROM acl_grants WHERE repo_id=repo AND principal=subject)>1
                THEN RAISE EXCEPTION 'use a scoped change'; END IF;
                IF EXISTS (SELECT FROM acl_grants WHERE repo_id=repo AND principal=subject
                           AND role=patch->>'role' AND write_prefix=prefix) THEN CONTINUE; END IF;
                DELETE FROM acl_grants WHERE repo_id=repo AND principal=subject;
                IF patch->>'role' <> 'none' THEN
                    INSERT INTO acl_subjects(id,kind) VALUES(subject,'legacy') ON CONFLICT DO NOTHING;
                    INSERT INTO acl_grants VALUES(repo,subject,patch->>'role',prefix);
                END IF;
            ELSIF op='revoke' THEN
                DELETE FROM acl_grants WHERE repo_id=repo AND principal=subject AND write_prefix=prefix;
            ELSE
                INSERT INTO acl_grants AS g VALUES(repo,subject,patch->>'role',prefix)
                    ON CONFLICT(repo_id,principal,write_prefix) WHERE octet_length(write_prefix)<=1024
                    DO UPDATE SET role=excluded.role
                    WHERE g.role <> excluded.role;
            END IF;
        ELSE
            RAISE EXCEPTION 'invalid access change for scope';
        END IF;
        IF FOUND THEN
            changed := array_append(changed,idx);
            touched := array_append(touched,subject);
        END IF;
    END LOOP;
    IF cardinality(changed)>0 THEN
        -- Lock only affected repositories, in a consistent order. Concurrent
        -- publications either precede this commit or recheck the new grants.
        FOR affected IN SELECT r.id FROM repositories r WHERE r.id=repo OR
            (repo IS NULL AND EXISTS (SELECT FROM acl_grants g WHERE g.repo_id=r.id AND
                (g.principal=ANY(touched) OR g.principal IN
                    (SELECT group_id FROM acl_members WHERE principal=ANY(touched)))))
            ORDER BY r.id FOR UPDATE LOOP
            IF NOT EXISTS (SELECT FROM permissions WHERE repo_id=affected AND role='owner')
            THEN RAISE EXCEPTION 'last owner required'; END IF;
            UPDATE repositories SET generation=generation+1 WHERE id=affected;
        END LOOP;
        UPDATE acl_state SET revision=revision+1 RETURNING revision INTO rev;
    END IF;
    RETURN jsonb_build_object('revision',rev,'changed',changed);
END $$;
REVOKE ALL ON FUNCTION acl_apply(text,text,bigint,jsonb) FROM PUBLIC;
