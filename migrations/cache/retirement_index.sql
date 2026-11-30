-- Reverse lookup for retirement, including old-attempt staged orphans after
-- takeover clears the job pointer. Time-varying lease checks stay in the query,
-- not in a partial-index predicate. Namespace leads the key for source isolation.
CREATE INDEX jobs_staged_payload ON jobs(namespace, staged_payload)
    WHERE state = 'computing' AND staged_payload IS NOT NULL;
