-- Existing unencoded rows retain their original bytes and identities.
ALTER TABLE payloads ADD COLUMN encoding text NOT NULL DEFAULT 'raw-v1';
ALTER TABLE payloads ADD COLUMN stored_size bigint;
ALTER TABLE payloads ADD COLUMN stored_digest bytea;
ALTER TABLE payloads ADD CONSTRAINT payloads_physical_encoding_check CHECK (
    (encoding='raw-v1' AND (stored_size IS NULL OR stored_size=size)
        AND (stored_digest IS NULL OR stored_digest=digest))
    OR (encoding='zstd-v1' AND stored_size IS NOT NULL AND stored_digest IS NOT NULL
        AND stored_size BETWEEN 1 AND 8388608 AND octet_length(stored_digest)=32));
-- Locate the frozen v1 anonymous inline-size constraint by its referenced
-- columns, not by PostgreSQL's generated constraint-name numbering.
DO $$
DECLARE constraint_name name;
BEGIN
    IF (SELECT version FROM schema_version WHERE singleton) >= 4 THEN
        RETURN; -- A fresh schema never had the legacy inline-size constraint.
    END IF;
    SELECT c.conname INTO STRICT constraint_name FROM pg_constraint c
        WHERE c.conrelid='payloads'::regclass AND c.contype='c'
        AND c.conkey @> ARRAY[
            (SELECT attnum FROM pg_attribute WHERE attrelid='payloads'::regclass AND attname='body'),
            (SELECT attnum FROM pg_attribute WHERE attrelid='payloads'::regclass AND attname='size')
        ]::smallint[];
    EXECUTE format('ALTER TABLE payloads DROP CONSTRAINT %I',constraint_name);
END $$;
ALTER TABLE payloads ADD CONSTRAINT payloads_stored_body_size_check CHECK (
    body IS NULL OR (object_key IS NULL AND octet_length(body)=coalesce(stored_size,size)));
