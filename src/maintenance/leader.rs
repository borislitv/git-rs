//! Only a confirmed PostgreSQL campaign authorizes source maintenance. The
//! controller owns all SQL; probes and the watchdog only inspect local bounds.

use super::{
    queue::{Authority, Job},
    runtime::setting,
};
use crate::{
    Result, invalid,
    metadata::{self, text},
    process, scratch,
};
use std::{
    sync::{Arc, Mutex, MutexGuard},
    time::{Duration, Instant},
};

#[derive(Default)]
struct State {
    stopping: bool,
    primary_until: Option<Instant>,
    authority: Option<Arc<Authority>>,
}

impl State {
    fn ready(&self) -> bool {
        !self.stopping
            && self
                .primary_until
                .is_some_and(|until| Instant::now() < until)
    }

    fn active(&self) -> Option<&Arc<Authority>> {
        let authority = self.authority.as_ref()?;
        if !self.ready() {
            authority.lose();
            return None;
        }
        authority.check().is_ok().then_some(authority)
    }

    fn invalidate(&mut self) {
        self.primary_until = None;
        if let Some(authority) = &self.authority {
            authority.lose();
        }
    }

    fn publish(&mut self, authority: Arc<Authority>) -> Result<()> {
        // Retain even a late acquisition for fenced release after shutdown.
        self.authority = Some(authority);
        if self.active().is_none() {
            return Err(invalid("maintenance fence acquired too late"));
        }
        Ok(())
    }
}

pub(super) struct Leadership {
    owner: String,
    lease_seconds: u64,
    pub(super) heartbeat_seconds: u64,
    validity: Duration,
    state: Mutex<State>,
}

impl Leadership {
    pub(super) fn from_env() -> Result<Self> {
        let lease_seconds = setting("GIT_RS_LEADER_PG_FENCE_LEASE_SECONDS", 20, 10, 120)?;
        let heartbeat_seconds = setting("GIT_RS_LEADER_PG_FENCE_HEARTBEAT_SECONDS", 5, 1, 30)?;
        let safety = setting("GIT_RS_LEADER_EXPIRY_SAFETY_SECONDS", 2, 1, 10)?;
        if 2 * heartbeat_seconds + 5 + safety >= lease_seconds {
            return Err(invalid("leader lease/heartbeat margins are insufficient"));
        }
        let uid = match std::env::var("GIT_RS_POD_UID") {
            Ok(uid) => uid,
            Err(std::env::VarError::NotPresent) => "worker".into(),
            Err(_) => return Err(invalid("GIT_RS_POD_UID must be UTF-8")),
        };
        if uid.is_empty()
            || uid.len() > 128
            || !uid.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
        {
            return Err(invalid("invalid maintenance owner identity"));
        }
        Ok(Self {
            owner: format!("{uid}/{}", scratch::identifier()?),
            lease_seconds,
            heartbeat_seconds,
            validity: Duration::from_secs(lease_seconds - safety),
            state: Mutex::default(),
        })
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub(super) fn stopping(&self) -> bool {
        self.state().stopping
    }

    pub(super) fn stop(&self) {
        let mut state = self.state();
        state.stopping = true;
        state.invalidate();
    }

    pub(super) fn ready(&self) -> bool {
        self.state().ready()
    }

    pub(super) fn is_leader(&self) -> bool {
        self.state().active().is_some()
    }

    pub(super) fn authority(&self) -> Option<Arc<Authority>> {
        self.state().active().cloned()
    }

    pub(super) fn heartbeat(&self, job: Option<&Job>, job_lease: u64) {
        // One budget for the primary check, fence and job. Charge all elapsed
        // time against the new lease, never just the time after the reply.
        let deadline = Instant::now() + self.validity;
        let result = process::Operation::new(5).enter(|| {
            if !metadata::source_initialized()? {
                return Err(invalid("writable maintenance source unavailable"));
            }
            process::check_operation()?;
            let authority = {
                let mut state = self.state();
                // Expire the old observation before publishing a fresh one.
                let authority = state.active().cloned();
                if state.stopping {
                    return Err(invalid("maintenance stopping"));
                }
                state.primary_until = Some(deadline);
                authority
            };
            if let Some(authority) = authority {
                metadata::sql(&format!(
                    "BEGIN; SET LOCAL synchronous_commit=on; SELECT maintenance_renew({},{}); COMMIT;",
                    authority.args(),
                    self.lease_seconds
                ))?;
                process::check_operation()?;
                authority.renewed(deadline)?;
                if let Some(job) = job {
                    job.heartbeat(job_lease)?;
                }
            }
            process::check_operation()
        });
        if result.is_err() {
            // Even an unknown COMMIT loses local authority. Never retry a
            // renewal or resume work under the same fence.
            self.state().invalidate();
        }
    }

    pub(super) fn acquire(&self) {
        if self.try_acquire().is_err() {
            self.state().invalidate();
        }
    }

    fn try_acquire(&self) -> Result<()> {
        let campaign = scratch::identifier()?;
        let query = format!(
            "BEGIN; SET LOCAL synchronous_commit=on; SELECT maintenance_acquire({},{}::uuid,{}); COMMIT;",
            text(&self.owner),
            text(&campaign),
            self.lease_seconds
        );
        let deadline = Instant::now() + self.validity;
        let attempt = || -> Result<String> {
            let until = deadline.min(Instant::now() + Duration::from_secs(5));
            process::Operation::until(until).enter(|| {
                let row = metadata::sql(&query)?;
                process::check_operation()?;
                Ok(row)
            })
        };
        let row = attempt().or_else(|error| {
            if !self.ready() || Instant::now() >= deadline {
                return Err(error);
            }
            // Lost COMMIT: the same live campaign produces a WAL confirmation,
            // not a lease extension. Keep the original start and deadline.
            attempt()
        })?;
        if row.trim().is_empty() {
            return Ok(()); // A healthy standby.
        }
        let fence = row.trim().parse()?;
        if fence == 0 {
            return Err(invalid("invalid maintenance fence"));
        }
        self.state().publish(Authority::new(
            self.owner.clone(),
            campaign,
            fence,
            deadline,
        ))
    }

    /// Called only after dispatch has stopped and the worker has joined.
    pub(super) fn release(&self) -> Result<()> {
        let Some(authority) = self.state().authority.take() else {
            return Ok(());
        };
        process::Operation::new(5).enter(|| {
            metadata::sql(&format!(
                "BEGIN; SET LOCAL synchronous_commit=on; SELECT maintenance_release({}); COMMIT;",
                authority.args()
            ))
        })?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn standby() -> State {
        State {
            primary_until: Some(Instant::now() + Duration::from_secs(60)),
            ..State::default()
        }
    }

    fn campaign(fence: u64, deadline: Instant) -> Arc<Authority> {
        Authority::new("worker".into(), "campaign".into(), fence, deadline)
    }

    #[test]
    fn primary_recovery_requires_a_fresh_campaign() {
        let mut state = standby();
        assert!(state.ready());
        assert!(state.active().is_none());
        let until = state.primary_until.unwrap();
        let first = campaign(1, until);
        state.publish(first.clone()).unwrap();
        state.invalidate();
        assert!(!state.ready());
        state.primary_until = Some(until);
        assert!(state.active().is_none());
        assert!(first.renewed(until).is_err());
        state.publish(campaign(2, until)).unwrap();
        assert_eq!(state.active().unwrap().fence, 2);
    }

    #[test]
    fn delayed_acquisition_cannot_publish_after_expiry_or_shutdown() {
        let mut state = standby();
        assert!(state.publish(campaign(1, Instant::now())).is_err());
        assert!(state.active().is_none());
        let until = state.primary_until.unwrap();
        state.stopping = true;
        assert!(state.publish(campaign(2, until)).is_err());
        assert!(!state.ready());
        assert!(state.active().is_none());
    }
}
