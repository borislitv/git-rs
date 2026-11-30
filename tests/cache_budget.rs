#![forbid(unsafe_code)]

use git_rs::{
    derived_cache::{ArtifactKey, CacheConfig, CacheMaintenance, DerivedCache, KeyParts, Lookup},
    process::Operation,
};
#[path = "support/blame_cache_support.rs"]
mod support;

#[test]
#[ignore = "requires an owned PostgreSQL cache fixture; tests/derived_cache.py provisions it"]
fn full_artifact_row_quota_does_not_prevent_first_maintenance_claim() {
    Operation::new(30).enter(|| {
        let mut config = CacheConfig::new(support::id(), support::id());
        config.namespace_rows = 16;
        config.max_payload_bytes = 8192;
        config.inline_bytes = 8192;
        config.memory_bytes = 128 * 1024;
        config.namespace_bytes = 65536;
        config.grace_seconds = 1;
        let cache = DerivedCache::open(config.clone()).unwrap();
        cache.migrate().unwrap();
        let access = support::authority();
        for index in 0..6 {
            let input = [index];
            let key = ArtifactKey::new(KeyParts { repository: b"synthetic/quota", security: b"fixture",
                object_format: "opaque", kind: "test", inputs: &[&input], options: b"",
                representation: "raw-v1", producer: "fixture-v1" }).unwrap();
            let Lookup::Claimed(claim) = cache.get_or_claim(&key, access.clone()).unwrap() else {
                panic!("fresh key should obtain a claim");
            };
            if index < 5 { assert!(cache.publish(&claim, access.as_ref(), &[index; 32]).unwrap()); }
        }
        // Five jobs/payloads/directory rows plus the sixth job use all 16
        // artifact rows. Authority must remain available without raising quotas.
        let maintenance = CacheMaintenance::new(&cache);
        let lease = maintenance.claim().expect("maintenance must remain available at the artifact row quota")
            .expect("no previous maintenance owner exists");
        let admin = support::Admin::new();
        admin.sql(&format!("UPDATE git_rs_cache.directory SET expires_at=clock_timestamp()-interval '1 second' WHERE namespace='{}'", config.namespace));
        assert_eq!(maintenance.expire_batch(&lease).unwrap(), 5);
        assert_eq!(maintenance.retire_payloads(&lease).unwrap(), 5);
        admin.sql(&format!("UPDATE git_rs_cache.payloads SET delete_after=clock_timestamp()-interval '1 second' WHERE namespace='{}'", config.namespace));
        assert_eq!(maintenance.delete_retired(&lease).unwrap(), 5);
    });
}
