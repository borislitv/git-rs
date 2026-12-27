//! Operator policy shared by all request and warm workers. Parse once before
//! starting threads; neither clients nor repository metadata select a profile.
use crate::{Result, invalid};
use git_rs_core::blame::BlameOptions;
use serde::Deserialize;
use std::sync::OnceLock;

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct Limits {
    pub index_bytes: u64,
    pub pack_objects: usize,
    pub bootstrap_objects: usize,
    pub export_edges: usize,
    pub export_bytes: u64,
    pub upload_job_bytes: usize,
    pub object_bytes: usize,
    pub decode_bytes: usize,
    pub warm_commits: usize,
    pub blame_commits: usize,
    pub blame_output_bytes: usize,
}

const DEFAULT: Limits = Limits {
    index_bytes: 128 << 20,
    pack_objects: 4_000_000,
    bootstrap_objects: 600_000,
    export_edges: 10_000_000,
    export_bytes: 64 << 30,
    upload_job_bytes: crate::cpu_jobs::JOB_BYTES,
    object_bytes: 128 << 20,
    decode_bytes: 256 << 20,
    warm_commits: 2_000_000,
    blame_commits: BlameOptions::DEFAULT_COMMIT_LIMIT,
    blame_output_bytes: git_rs_core::blame::MAX_BODY_BYTES,
};

impl Default for Limits {
    fn default() -> Self {
        DEFAULT
    }
}

impl Limits {
    fn parse(value: &str) -> Result<Self> {
        // Require an object. Serde also accepts positional arrays for structs;
        // positional configuration would silently change meaning on upgrade.
        if !value.trim_start().starts_with('{') {
            return Err(invalid("GIT_RS_CAPACITY_LIMITS requires a JSON object"));
        }
        let v: Self = serde_json::from_str(value)
            .map_err(|_| invalid("invalid GIT_RS_CAPACITY_LIMITS field or value"))?;
        if usize::BITS < 64
            || !(DEFAULT.index_bytes..=2 << 30).contains(&v.index_bytes)
            || !(DEFAULT.pack_objects..=64_000_000).contains(&v.pack_objects)
            || !(DEFAULT.bootstrap_objects..=v.pack_objects).contains(&v.bootstrap_objects)
            || 1072 + 36 * v.bootstrap_objects as u64 > v.index_bytes
            || !(DEFAULT.export_edges..=4_000_000_000).contains(&v.export_edges)
            || !(DEFAULT.export_bytes..=2 << 40).contains(&v.export_bytes)
            || !(DEFAULT.upload_job_bytes..=64 << 30).contains(&v.upload_job_bytes)
            || !(DEFAULT.object_bytes..=2 << 30).contains(&v.object_bytes)
            || !(DEFAULT.decode_bytes..=8 << 30).contains(&v.decode_bytes)
            || v.object_bytes > v.decode_bytes
            || !(DEFAULT.warm_commits..=8_000_000).contains(&v.warm_commits)
            || !(DEFAULT.blame_commits..=BlameOptions::MAX_COMMIT_LIMIT).contains(&v.blame_commits)
            || !(DEFAULT.blame_output_bytes..=BlameOptions::MAX_OUTPUT_LIMIT)
                .contains(&v.blame_output_bytes)
        {
            return Err(invalid("inconsistent or excessive GIT_RS_CAPACITY_LIMITS"));
        }
        Ok(v)
    }
}

static POLICY: OnceLock<Limits> = OnceLock::new();

/// Must precede CLI dispatch, database access and construction of any worker.
pub fn configure() -> Result<()> {
    let limits = match std::env::var("GIT_RS_CAPACITY_LIMITS") {
        Err(std::env::VarError::NotPresent) => DEFAULT,
        Err(_) => return Err(invalid("GIT_RS_CAPACITY_LIMITS must be UTF-8")),
        Ok(value) => Limits::parse(&value)?,
    };
    if POLICY.get_or_init(|| limits) != &limits {
        return Err(invalid("cannot change capacity limits during operation"));
    }
    Ok(())
}

pub(crate) fn get() -> &'static Limits {
    POLICY.get_or_init(|| DEFAULT)
}

/// History and ordinary receive need access to existing indexes, not the
/// larger checkout graph, decode budgets or upload admission.
pub(crate) fn catalog() -> Limits {
    let limits = get();
    Limits {
        index_bytes: limits.index_bytes,
        pack_objects: limits.pack_objects,
        ..DEFAULT
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bootstrap_must_fit_the_cold_index_and_entry_limits() {
        let limits = Limits::parse(
            r#"{"bootstrap_objects":5000000,"pack_objects":5000000,"index_bytes":180001072}"#,
        )
        .unwrap();
        assert_eq!(limits.bootstrap_objects, 5_000_000);
        assert_eq!(limits.export_bytes, DEFAULT.export_bytes);
        for input in [
            r#"{"bootstrap_objects":5000000,"pack_objects":5000000,"index_bytes":180001071}"#,
            r#"{"bootstrap_objects":5000000,"index_bytes":536870912}"#,
            r#"{"object_bytes":536870912}"#,
            r#"{"warm_commits":8000001}"#,
            r#"{"blame_commits":0}"#,
            r#"{"blame_output_bytes":268435455}"#,
            r#"{"blame_output_bytes":2147483649}"#,
            r#"{"export_edges":10000000,"export_edges":20000000}"#,
            r#"{"index_byte":536870912}"#,
            "[]",
        ] {
            assert!(Limits::parse(input).is_err(), "accepted {input}");
        }
    }
}
