use crate::{Result, invalid};
use git_rs_core::{ReadLimits, receive::ReceiveLimits};

/// Server-side selection; a client can never select its resource envelope.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ResourceProfile {
    #[default]
    BaselineV1,
    LargeBootstrapV1,
    MultipartBootstrapV1,
}

impl ResourceProfile {
    pub fn from_os_value(value: Option<&std::ffi::OsStr>) -> Result<Self> {
        match value {
            None => Ok(Self::BaselineV1),
            Some(v) if v == "baseline-v1" => Ok(Self::BaselineV1),
            Some(v) if v == "large-bootstrap-v1" => Ok(Self::LargeBootstrapV1),
            Some(v) if v == "multipart-bootstrap-v1" => Ok(Self::MultipartBootstrapV1),
            _ => Err(invalid("unknown GIT_RS_RECEIVE_RESOURCE_PROFILE")),
        }
    }

    pub fn validate_capacity(self, workers: usize, queued: usize) -> Result<()> {
        if self.is_bootstrap() && (workers != 1 || queued != 0 || usize::BITS < 64) {
            return Err(invalid(
                "bootstrap receive profiles require one worker, zero waiters and 64-bit Rust",
            ));
        }
        Ok(())
    }

    pub fn is_bootstrap(self) -> bool {
        self != Self::BaselineV1
    }

    pub(crate) fn job_bytes(self) -> usize {
        match self {
            Self::BaselineV1 => crate::cpu_jobs::JOB_BYTES,
            Self::LargeBootstrapV1 => {
                usize::try_from(10u64 << 30).expect("validated 64-bit profile")
            }
            Self::MultipartBootstrapV1 => {
                usize::try_from(13u64 << 30).expect("validated 64-bit profile")
            }
        }
    }

    pub(crate) const fn body_limit(self) -> Option<u64> {
        match self {
            Self::BaselineV1 => Some(crate::http::MAX_BODY),
            // Below the S3 single-PUT ceiling, even if measured in decimal GB.
            Self::LargeBootstrapV1 => Some(4608u64 << 20),
            // Framing has no byte ceiling; the job still charges every backing allocation.
            Self::MultipartBootstrapV1 => None,
        }
    }

    pub(super) fn limits(self) -> (ReadLimits, ReceiveLimits) {
        match self {
            Self::BaselineV1 => (ReadLimits::default(), ReceiveLimits::default()),
            Self::LargeBootstrapV1 | Self::MultipartBootstrapV1 => (
                ReadLimits {
                    max_graph_objects: crate::capacity_limits::get().bootstrap_objects,
                    max_graph_edges: crate::capacity_limits::get().export_edges.max(64_000_000),
                    ..ReadLimits::default()
                },
                ReceiveLimits {
                    max_incoming_objects: crate::capacity_limits::get().bootstrap_objects,
                    max_object_reads: crate::capacity_limits::get().export_edges.max(64_000_000),
                    max_decoded_bytes: 8u64 << 40,
                    ..ReceiveLimits::default()
                },
            ),
        }
    }
}
