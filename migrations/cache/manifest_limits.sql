-- The v1 descriptor already stores a 32-bit count and per-child lengths.
-- Widen only the flat body envelope; no payload, edge or quota row changes.
ALTER TABLE manifest_roots
    DROP CONSTRAINT manifest_roots_children_check,
    DROP CONSTRAINT manifest_roots_total_bytes_check,
    ADD CONSTRAINT manifest_roots_limits_check CHECK (
        children BETWEEN 0 AND 512 AND total_bytes BETWEEN 0 AND 2147483648
        AND (kind=1 OR (children<=64 AND total_bytes<=268435456)));
ALTER TABLE manifest_children
    DROP CONSTRAINT manifest_children_ordinal_check,
    ADD CONSTRAINT manifest_children_position_check CHECK (ordinal BETWEEN 0 AND 511);
