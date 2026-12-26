//! One bounded application CPU runtime and admission shared by work types.
//!
//! Keep this owner outside its own jobs. Clone the `Arc<CpuJobs>`, not a pool;
//! callbacks must not own the last runtime/Engine handle whose Drop joins them.

use crate::{
    Result, invalid, process,
    receive_io::{IoControl, ReceiveInput},
};
use git_rs_core::{
    CapacityBudget, Control, CpuExecutor, ExecutorConfig, JobOptions, SubmitError, WaitError,
};
use std::{
    ops::Deref,
    os::fd::AsFd,
    sync::Arc,
    time::{Duration, Instant},
};

/// Baseline/generic live capacity shared by provider, decoder, vendor and serializer.
/// Blame and upload can select different allowances on this same runtime;
/// generic admission below always retains this baseline value.
/// Source mappings retain their separate catalog/file bounds. Admission counts
/// completed outputs too; a configured 2+1 admits at most three such owners.
pub const JOB_BYTES: usize = 1024 * 1024 * 1024;

/// Retain through output consumption/publication, not only computation. Drop
/// backing output/source/scratch before refunding its actual admission.
pub struct Completed<T> {
    pub(crate) value: T,
    pub(crate) _permit: Arc<process::Permit>,
}

impl<T> Deref for Completed<T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.value
    }
}

// A provider error can itself own backing storage or source pins. Preserve its
// cause, but do not refund admission while that returned owner is still live.
pub(crate) struct Failed {
    pub(crate) error: Box<dyn std::error::Error + Send + Sync>,
    pub(crate) _permit: Arc<process::Permit>,
}
impl std::fmt::Debug for Failed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("CpuJobFailure").field(&self.error).finish()
    }
}
impl std::fmt::Display for Failed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.error, f)
    }
}
impl std::error::Error for Failed {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.error.as_ref())
    }
}

/// Call only while the actual job owner/permit is still live. A panic payload
/// can itself own admitted storage or source pins: destroy it here, before the
/// executor's outer unwind boundary can acknowledge work or refund admission.
/// Payload destruction, like callback cleanup, must be finite and non-panicking.
pub(crate) fn catch_job_unwind<T>(run: impl FnOnce() -> Result<T>) -> Result<T> {
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(run)) {
        Ok(result) => result,
        Err(payload) => {
            drop(payload);
            Err(invalid("CPU job panicked"))
        }
    }
}

/// Trusted, finite CPU work with owned captures, not a transport callback.
///
/// Implementations must poll `control` in bounded quanta and cannot perform
/// SQL/source authorization acquisition or create nested workers. Acquire
/// authorized source holds outside the callback, then move source pins and input
/// into this owner. Return any resources needed by publication in `Output`.
/// Captured storage must already be admitted/bounded at its input boundary; the
/// supplied CPU-phase budget does not retrospectively charge opaque captures.
/// Destructors/cleanup must also be bounded: cancellation cannot preempt opaque
/// I/O or arbitrary Drop. Physical source reads use the controlled range adapter,
/// and stream writes use the admission's poll-bounded StreamOutput. Interactive
/// reads use CpuIoJob, never lifetime erasure or an arbitrary blocking Read.
pub trait CpuJob: Send + 'static {
    type Output: Send + 'static;

    fn run(self, control: &Control, budget: &CapacityBudget) -> Result<Self::Output>;
}

/// Trusted interactive work on the SAME pool. The only transport read is the
/// supplied owned, poll-bounded ReceiveInput. Do not acquire SQL/source authority,
/// use arbitrary stdio, or start nested workers here. Immutable range reads and
/// StreamOutput preserve that same admission and absolute stop context. Stop at
/// the protocol boundary, not at client/socket EOF. Neither
/// this trait nor a successful read grants EOF/publication authority.
pub trait CpuIoJob: Send + 'static {
    type Output: Send + 'static;

    fn run(
        self,
        input: &mut ReceiveInput,
        control: &Control,
        budget: &CapacityBudget,
    ) -> Result<Self::Output>;
}

struct WithInput<J> {
    input: ReceiveInput,
    job: J,
}
impl<J: CpuIoJob> CpuJob for WithInput<J> {
    type Output = J::Output;
    fn run(mut self, control: &Control, budget: &CapacityBudget) -> Result<Self::Output> {
        self.job.run(&mut self.input, control, budget)
    }
}

// Field order also covers submission rejection and cancelled queue discard:
// owned captures must be destroyed before their admission is returned.
struct Work<J> {
    job: J,
    operation: Arc<process::Operation>,
    budget: CapacityBudget,
    permit: Arc<process::Permit>,
}

impl<J: CpuJob> Work<J> {
    fn run(self, control: &Control) -> Result<Completed<J::Output>> {
        // Reverse local-drop order preserves the same capture-before-permit rule
        // on a check failure or unwind after the executor invokes this owner.
        let permit = self.permit;
        let operation = self.operation;
        let job = self.job;
        let budget = self.budget;
        operation
            .enter(|| {
                catch_job_unwind(|| {
                    control.check()?;
                    operation.check()?;
                    let value = job.run(control, &budget)?;
                    control.check()?;
                    operation.check()?;
                    Ok(Completed {
                        value,
                        _permit: permit.clone(),
                    })
                })
            })
            .map_err(|error| {
                Box::new(Failed {
                    error,
                    _permit: permit.clone(),
                }) as _
            })
    }
}

pub struct CpuJobs {
    // Only the existing Blame flight owner uses the raw seam: it already keeps
    // its independent operation, admission and result ownership through cleanup.
    pub(crate) executor: CpuExecutor,
    pub(crate) admission: Arc<process::Admission>,
    upload_waiters: Arc<process::Admission>,
    receive_reserve: Option<Arc<process::Admission>>,
    blame_job_bytes: usize,
    upload_job_bytes: usize,
    receive_profile: crate::receive::ResourceProfile,
}

impl CpuJobs {
    pub fn new(workers: usize, queued: usize) -> Result<Self> {
        Self::with_blame_job_bytes(workers, queued, JOB_BYTES)
    }

    pub(crate) fn with_blame_job_bytes(
        workers: usize,
        queued: usize,
        bytes: usize,
    ) -> Result<Self> {
        Self::build(workers, queued, bytes, JOB_BYTES, Default::default(), false)
    }

    pub(crate) fn with_profiles(
        workers: usize,
        queued: usize,
        blame: crate::blame::ResourceProfile,
        receive: crate::receive::ResourceProfile,
        jobs_budget: Option<usize>,
    ) -> Result<Self> {
        Self::with_upload_job_bytes(
            workers,
            queued,
            blame,
            receive,
            jobs_budget,
            crate::capacity_limits::get().upload_job_bytes,
        )
    }

    pub(crate) fn with_upload_job_bytes(
        workers: usize,
        queued: usize,
        blame: crate::blame::ResourceProfile,
        receive: crate::receive::ResourceProfile,
        jobs_budget: Option<usize>,
        upload_job_bytes: usize,
    ) -> Result<Self> {
        blame.validate_capacity(workers, queued)?;
        let large_reader =
            blame == crate::blame::ResourceProfile::LargeV1 && !receive.is_bootstrap();
        if upload_job_bytes > JOB_BYTES && (!large_reader || jobs_budget.is_none()) {
            return Err(invalid(
                "larger uploads require a sized large-v1 reader and ordinary receive",
            ));
        }
        // Never add a second owner to unsized installations. The extra worker
        // is private to ordinary receive; reads cannot borrow it or vice versa.
        let reserve = if let Some(available) = jobs_budget
            && large_reader
        {
            if blame
                .job_bytes()
                .max(upload_job_bytes)
                .checked_add(JOB_BYTES)
                .is_none_or(|need| need > available)
            {
                return Err(invalid(
                    "serving memory cannot fit the large reader, push reserve and caches",
                ));
            }
            true
        } else {
            false
        };
        Self::build(
            workers,
            queued,
            blame.job_bytes(),
            upload_job_bytes,
            receive,
            reserve,
        )
    }

    pub(crate) fn resized(&self, workers: usize, queued: usize) -> Result<Self> {
        Self::build(
            workers,
            queued,
            self.blame_job_bytes,
            self.upload_job_bytes,
            self.receive_profile,
            self.receive_reserve.is_some(),
        )
    }

    fn build(
        workers: usize,
        queued: usize,
        bytes: usize,
        upload_job_bytes: usize,
        receive_profile: crate::receive::ResourceProfile,
        reserve: bool,
    ) -> Result<Self> {
        receive_profile.validate_capacity(workers, queued)?;
        if reserve && (workers, queued) != (1, 0) {
            return Err(invalid("sized serving requires one direct read slot"));
        }
        if !(1..=4).contains(&workers) || queued > 3 || workers + queued > 4 {
            return Err(invalid(
                "CPU capacity requires concurrency in 1..=4, waiters in 0..=3 and total <=4",
            ));
        }
        let total = workers + queued;
        Ok(Self {
            // Initial submissions must fit even before workers pop the queue.
            // Work/result admission enforces the configured running+queued cap.
            executor: CpuExecutor::new(ExecutorConfig {
                workers: workers + usize::from(reserve),
                queue_capacity: total + usize::from(reserve),
            })?,
            admission: process::Admission::new(total),
            // Exclusive bootstrap must reject competing reads immediately.
            // Otherwise a large reader and two waiters leave room for a push
            // on the four-connection listener without adding CPU jobs.
            upload_waiters: process::Admission::new(if receive_profile.is_bootstrap() {
                0
            } else {
                2
            }),
            receive_reserve: reserve.then(|| process::Admission::new(1)),
            blame_job_bytes: bytes,
            upload_job_bytes,
            receive_profile,
        })
    }

    pub fn receive_profile(&self) -> crate::receive::ResourceProfile {
        self.receive_profile
    }

    pub(crate) fn blame_budget(&self) -> CapacityBudget {
        CapacityBudget::new(self.blame_job_bytes)
    }

    /// All admitted preparation, CPU work and retained outputs across callers.
    pub fn admitted(&self) -> usize {
        self.admission.active()
            + self
                .receive_reserve
                .as_ref()
                .map_or(0, |lane| lane.active())
    }

    /// Fail fast with `None` if full; otherwise synchronously await completion.
    /// Queue time consumes the original operation deadline. Cancellation of the
    /// supplied operation (including disconnect signalled by its transport owner)
    /// propagates to this job's Control within the bounded wait poll; no extra
    /// watcher or process-global interrupt state is created.
    ///
    /// A cancelled caller does NOT return while its captures are still live:
    /// wait through executor stop/cleanup acknowledgment. A timeout is not that
    /// acknowledgment. Output and job errors retain admission through consumption
    /// (a provider error may itself retain backing storage or source pins).
    pub fn try_run<J: CpuJob>(
        &self,
        operation: Arc<process::Operation>,
        job: J,
    ) -> Result<Option<Completed<J::Output>>> {
        let Some(admitted) = self.try_admit(operation)? else {
            return Ok(None);
        };
        admitted.run(job)
    }

    /// Reserve actual admission BEFORE framing, body spooling, source/scratch
    /// acquisition or capacity allocation. The caller builds owned resources
    /// under this token, then consumes it into run/run_io. No input is read here.
    /// On preparation errors destroy those resources before dropping the token.
    pub fn try_admit(
        &self,
        operation: Arc<process::Operation>,
    ) -> Result<Option<CpuAdmission<'_>>> {
        self.try_admit_bytes(operation, JOB_BYTES, &self.admission)
    }

    /// Discovery and fetch share the read lane with blame. Wait on the
    /// transport thread, before taking a source lease or reading a request body.
    pub(crate) fn admit_upload(
        &self,
        operation: Arc<process::Operation>,
        peer: &impl AsFd,
    ) -> Result<Option<CpuAdmission<'_>>> {
        let io = IoControl::new(operation)?;
        let permit = if let Some(permit) = self.admission.try_admit() {
            permit
        } else {
            let Some(_waiting) = self.upload_waiters.try_admit() else {
                return Ok(None);
            };
            let cutoff = Instant::now() + Duration::from_secs(30);
            loop {
                io.operation().check()?;
                if Instant::now() >= cutoff {
                    return Ok(None);
                }
                if let Some(permit) = self.admission.try_admit() {
                    break permit;
                }
                io.wait_for_admission(peer, cutoff)?;
            }
        };
        io.operation().check()?;
        Ok(Some(self.admitted_job(io, permit, self.upload_job_bytes)))
    }

    pub(crate) fn try_admit_receive(
        &self,
        operation: Arc<process::Operation>,
        bootstrap: bool,
    ) -> Result<Option<CpuAdmission<'_>>> {
        let bytes = if bootstrap {
            self.receive_profile.job_bytes()
        } else {
            JOB_BYTES
        };
        self.try_admit_bytes(
            operation,
            bytes,
            self.receive_reserve.as_ref().unwrap_or(&self.admission),
        )
    }

    fn try_admit_bytes(
        &self,
        operation: Arc<process::Operation>,
        bytes: usize,
        admission: &Arc<process::Admission>,
    ) -> Result<Option<CpuAdmission<'_>>> {
        let io = IoControl::new(operation)?;
        Ok(admission
            .try_admit()
            .map(|permit| self.admitted_job(io, permit, bytes)))
    }

    fn admitted_job(
        &self,
        io: IoControl,
        permit: process::Permit,
        bytes: usize,
    ) -> CpuAdmission<'_> {
        CpuAdmission {
            cpu: self,
            io,
            budget: CapacityBudget::new(bytes),
            permit: Arc::new(permit),
            #[cfg(test)]
            submitted: None,
        }
    }
}

/// Borrow the runtime outside its jobs; only owned input/work/budget/permit move
/// into its static callback. This is not a scoped-thread lifetime workaround.
pub struct CpuAdmission<'a> {
    cpu: &'a CpuJobs,
    io: IoControl,
    budget: CapacityBudget,
    permit: Arc<process::Permit>,
    #[cfg(test)]
    submitted: Option<std::sync::mpsc::Sender<()>>,
}

impl CpuAdmission<'_> {
    pub fn budget(&self) -> &CapacityBudget {
        &self.budget
    }

    pub fn io_control(&self) -> IoControl {
        self.io.clone()
    }

    pub fn run_io<J: CpuIoJob>(
        self,
        input: ReceiveInput,
        job: J,
    ) -> Result<Option<Completed<J::Output>>> {
        if !input.belongs_to(&self.io) {
            return Err(invalid("receive input belongs to another CPU admission"));
        }
        self.run(WithInput { input, job })
    }

    /// Consume the reserved slot without re-admitting or resetting its budget.
    /// Rare executor backpressure still returns None, never publication success.
    pub fn run<J: CpuJob>(self, job: J) -> Result<Option<Completed<J::Output>>> {
        let operation = self.io.operation().clone();
        operation.check()?;
        let work = Work {
            job,
            operation: operation.clone(),
            budget: self.budget,
            permit: self.permit,
        };
        let ticket = match self.cpu.executor.submit(
            self.io.control().clone(),
            JobOptions::default(),
            move |control, _| Ok(work.run(control)),
        ) {
            Ok(ticket) => ticket,
            Err(SubmitError::Full) => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        #[cfg(test)]
        if let Some(submitted) = self.submitted {
            submitted.send(()).unwrap();
        }
        loop {
            if operation.check().is_err() {
                ticket.cancel();
            }
            match ticket.wait_timeout(Duration::from_millis(10)) {
                Ok(result) => {
                    operation.check()?;
                    return result?.map(Some);
                }
                Err(WaitError::Timeout) => continue,
                Err(error) => return Err(error.into()),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{CpuIoJob, CpuJob, CpuJobs};
    use crate::{
        Result,
        blame::Jobs,
        process::Operation,
        receive_io::{IoControl, ReceiveInput},
    };
    use git_rs_core::{CapacityBudget, CapacityBuffer, Control};
    use std::{
        io::{Read, Write},
        os::unix::net::UnixStream,
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
            mpsc,
        },
        time::{Duration, Instant},
    };

    struct Value;
    impl CpuJob for Value {
        type Output = usize;
        fn run(self, control: &Control, _: &CapacityBudget) -> Result<usize> {
            assert_eq!(Operation::current().unwrap().deadline(), control.deadline());
            Ok(42)
        }
    }

    fn until(mut ready: impl FnMut() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(3);
        while !ready() {
            assert!(Instant::now() < deadline, "CPU ownership did not converge");
            std::thread::yield_now();
        }
    }

    #[test]
    fn blame_and_generic_outputs_share_the_default_single_actual_slot() {
        let jobs = Jobs::<usize>::new(1, 0).unwrap();
        let cpu = jobs.cpu();
        let first = Operation::new(5)
            .enter(|| jobs.run(b"first".to_vec(), 5, |_, _| Ok(7)))
            .unwrap()
            .unwrap();
        assert_eq!(**first, 7);
        assert_eq!(cpu.admitted(), 1);
        assert!(cpu.try_run(Operation::new(5), Value).unwrap().is_none());
        drop(first);
        until(|| cpu.admitted() == 0);
        let second = cpu.try_run(Operation::new(5), Value).unwrap().unwrap();
        assert_eq!(*second, 42);
        assert_eq!(jobs.admitted(), 1);
        assert!(
            Operation::new(5)
                .enter(|| jobs.run(b"blocked".to_vec(), 5, |_, _| panic!("full work ran")))
                .unwrap()
                .is_none()
        );
        drop(second);
        assert_eq!(cpu.admitted(), 0);
        assert_eq!(jobs.waiters(), 0);
        assert!(Operation::current().is_none());
    }

    #[cfg(target_pointer_width = "64")]
    #[test]
    fn exclusive_bootstrap_rejects_fetch_without_waiting_for_the_owner() {
        use crate::receive::ResourceProfile::{LargeBootstrapV1, MultipartBootstrapV1};

        for profile in [LargeBootstrapV1, MultipartBootstrapV1] {
            let cpu = CpuJobs::with_profiles(1, 0, Default::default(), profile, None).unwrap();
            let owner = cpu
                .try_admit_receive(Operation::new(5), true)
                .unwrap()
                .unwrap();
            let (socket, _client) = UnixStream::pair().unwrap();
            let discover = || cpu.admit_upload(Operation::new(1), &socket).unwrap();
            // The owner cannot leave until discovery has returned. Waiting
            // would expire the operation instead of returning busy.
            assert!(discover().is_none());
            drop(owner);
            assert!(discover().is_some());
        }
    }

    #[cfg(target_pointer_width = "64")]
    #[test]
    fn larger_uploads_require_sized_exclusive_reads_and_leave_the_push_reserve() {
        use super::JOB_BYTES;
        use crate::blame::ResourceProfile::{BaselineV1, LargeV1};

        let upload = 6 * JOB_BYTES;
        let need = upload + JOB_BYTES;
        let sized = |workers, queued, profile, available| {
            CpuJobs::with_upload_job_bytes(
                workers,
                queued,
                profile,
                Default::default(),
                available,
                upload,
            )
        };
        assert!(sized(1, 0, LargeV1, None).is_err());
        assert!(sized(1, 0, BaselineV1, Some(need)).is_err());
        assert!(sized(2, 0, LargeV1, Some(need)).is_err());
        assert!(sized(1, 1, LargeV1, Some(need)).is_err());
        assert!(sized(1, 0, LargeV1, Some(need - 1)).is_err());
        assert!(
            CpuJobs::with_upload_job_bytes(
                1,
                0,
                LargeV1,
                crate::receive::ResourceProfile::LargeBootstrapV1,
                Some(need),
                upload,
            )
            .is_err()
        );
        assert!(
            CpuJobs::with_upload_job_bytes(
                1,
                0,
                LargeV1,
                Default::default(),
                Some(LargeV1.job_bytes() + JOB_BYTES - 1),
                2 * JOB_BYTES,
            )
            .is_err()
        );
        let cpu = sized(1, 0, LargeV1, Some(need)).unwrap();
        assert!(cpu.resized(1, 1).is_err());
        let (socket, _peer) = UnixStream::pair().unwrap();
        let fetch = cpu
            .admit_upload(Operation::new(5), &socket)
            .unwrap()
            .unwrap();
        let _bytes = fetch.budget().reservation(upload).unwrap();
        assert!(fetch.budget().reservation(1).is_err());
        assert!(cpu.try_admit(Operation::new(5)).unwrap().is_none());
        let push = cpu
            .try_admit_receive(Operation::new(5), false)
            .unwrap()
            .unwrap();
        let _push_bytes = push.budget().reservation(JOB_BYTES).unwrap();
        assert!(push.budget().reservation(1).is_err());
    }

    #[cfg(target_pointer_width = "64")]
    #[test]
    fn waiting_fetches_share_one_read_slot_without_borrowing_push_capacity() {
        let cpu = CpuJobs::with_profiles(
            1,
            0,
            crate::blame::ResourceProfile::LargeV1,
            Default::default(),
            Some(5 * super::JOB_BYTES),
        )
        .unwrap();
        let held = cpu.try_run(Operation::new(5), Value).unwrap().unwrap();
        std::thread::scope(|scope| {
            let fetch = || {
                let (mut socket, mut client) = UnixStream::pair().unwrap();
                client.write_all(b"PACK").unwrap();
                client.shutdown(std::net::Shutdown::Write).unwrap();
                let op = Operation::new(5);
                let slot = cpu.admit_upload(op.clone(), &socket).unwrap().unwrap();
                assert!(Arc::ptr_eq(slot.io_control().operation(), &op));
                let mut input = [0; 4];
                socket.read_exact(&mut input).unwrap();
                assert_eq!(&input, b"PACK");
                assert_eq!(*slot.run(Value).unwrap().unwrap(), 42);
            };
            let first = scope.spawn(fetch);
            let second = scope.spawn(fetch);
            until(|| cpu.upload_waiters.active() == 2);
            assert_eq!(cpu.admitted(), 1);
            let (socket, _client) = UnixStream::pair().unwrap();
            let overflow = cpu.admit_upload(Operation::new(5), &socket).unwrap();
            assert!(overflow.is_none());
            let push = cpu
                .try_admit_receive(Operation::new(5), false)
                .unwrap()
                .unwrap();
            assert_eq!(*push.run(Value).unwrap().unwrap(), 42);
            drop(held);
            first.join().unwrap();
            second.join().unwrap();
        });
        assert_eq!(cpu.upload_waiters.active(), 0);
        assert_eq!(cpu.admitted(), 0);
    }

    #[test]
    fn cancelled_expired_and_disconnected_uploads_leave_the_reader_alone() {
        let cpu = CpuJobs::new(1, 0).unwrap();
        let held = cpu.try_admit(Operation::new(5)).unwrap().unwrap();
        let (socket, client) = UnixStream::pair().unwrap();
        let operation = Operation::new(5);
        let (tx, rx) = mpsc::channel();
        std::thread::scope(|scope| {
            let op = operation.clone();
            let wait = scope.spawn(|| {
                tx.send(cpu.admit_upload(op, &socket).is_err()).unwrap();
            });
            until(|| cpu.upload_waiters.active() == 1);
            operation.cancel();
            assert!(rx.recv_timeout(Duration::from_secs(2)).unwrap());
            wait.join().unwrap();
        });
        let short = Operation::until(Instant::now() + Duration::from_millis(30));
        assert!(cpu.admit_upload(short.clone(), &socket).is_err());
        assert!(short.check().is_err());
        drop(client);
        let live = Operation::new(5);
        assert!(cpu.admit_upload(live.clone(), &socket).is_err());
        live.check().unwrap();
        assert_eq!(cpu.upload_waiters.active(), 0);
        assert_eq!(cpu.admitted(), 1);
        assert_eq!(*held.run(Value).unwrap().unwrap(), 42);
    }

    #[test]
    fn expired_or_overlong_operations_are_rejected_without_retaining_admission() {
        let cpu = CpuJobs::new(1, 0).unwrap();
        let expired = Operation::until(Instant::now());
        assert!(cpu.try_run(expired, Value).is_err());
        let overlong = Operation::until(
            Instant::now() + Duration::from_secs(crate::process::MAX_OPERATION_SECONDS + 60),
        );
        assert!(cpu.try_run(overlong, Value).is_err());
        assert_eq!(cpu.admitted(), 0);
        assert_eq!(*cpu.try_run(Operation::new(5), Value).unwrap().unwrap(), 42);
    }

    #[derive(Debug)]
    struct FailedBytes(CapacityBuffer);
    impl std::fmt::Display for FailedBytes {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(
                f,
                "fixture CPU failure retaining {} bytes",
                self.0.capacity()
            )
        }
    }
    impl std::error::Error for FailedBytes {}
    impl CpuJob for FailedBytes {
        type Output = ();
        fn run(self, _: &Control, _: &CapacityBudget) -> Result<()> {
            Err(Box::new(self))
        }
    }

    #[test]
    fn a_returned_provider_error_keeps_its_backing_owner_admitted_until_drop() {
        let cpu = CpuJobs::new(1, 0).unwrap();
        let budget = CapacityBudget::new(8192);
        let job = FailedBytes(budget.buffer(4096).unwrap());
        let error = match cpu.try_run(Operation::new(5), job) {
            Err(error) => error,
            Ok(_) => panic!("provider failure was accepted"),
        };
        assert_eq!(
            error.to_string(),
            "fixture CPU failure retaining 4096 bytes"
        );
        assert!(error.source().unwrap().is::<FailedBytes>());
        assert_eq!(cpu.admitted(), 1);
        assert_eq!(budget.used(), 4096);
        assert!(cpu.try_run(Operation::new(5), Value).unwrap().is_none());
        drop(error);
        assert_eq!(budget.used(), 0);
        assert_eq!(cpu.admitted(), 0);
    }

    #[test]
    fn blame_failure_keeps_admission_after_the_executor_has_finished_flight_cleanup() {
        let cpu = Arc::new(CpuJobs::with_blame_job_bytes(1, 0, 4usize << 30).unwrap());
        let jobs = Jobs::<usize>::with_cpu(cpu.clone());
        let (sent, received) = mpsc::channel();
        let error = match Operation::new(5).enter(|| {
            jobs.run(b"owned-error".to_vec(), 5, move |_, budget| {
                sent.send(budget.clone()).unwrap();
                Err(Box::new(FailedBytes(budget.buffer(4096)?)))
            })
        }) {
            Err(error) => error,
            Ok(_) => panic!("provider error was accepted"),
        };
        let budget = received.recv_timeout(Duration::from_secs(2)).unwrap();
        // An executor-only sentinel is a cleanup barrier, not application work:
        // the single worker must drop the prior flight before processing it.
        // This avoids mistaking scheduler lag for retained-error admission.
        cpu.executor
            .submit(
                Control::new(Instant::now() + Duration::from_secs(3)),
                git_rs_core::JobOptions::default(),
                |_, _| Ok(()),
            )
            .unwrap()
            .wait_timeout(Duration::from_secs(2))
            .unwrap()
            .unwrap();
        assert_eq!(budget.used(), 4096);
        assert_eq!(cpu.admitted(), 1, "returned error still owns its backing");
        assert!(cpu.try_admit(Operation::new(5)).unwrap().is_none());
        drop(error);
        assert_eq!(budget.used(), 0);
        assert_eq!(cpu.admitted(), 0);
    }

    // Deliberately hold destruction after cancellation to observe the real
    // cleanup boundary, rather than mistaking a cancelled waiter for stop ack.
    struct Cleanup {
        bytes: Option<CapacityBuffer>,
        entered: mpsc::Sender<()>,
        release: mpsc::Receiver<()>,
    }
    impl Drop for Cleanup {
        fn drop(&mut self) {
            self.entered.send(()).unwrap();
            self.release.recv_timeout(Duration::from_secs(5)).unwrap();
            drop(self.bytes.take());
        }
    }

    struct UntilCancelled {
        _capture: Cleanup,
        entered: mpsc::Sender<()>,
        operation: Arc<Operation>,
    }
    impl CpuJob for UntilCancelled {
        type Output = ();
        fn run(self, control: &Control, _: &CapacityBudget) -> Result<()> {
            assert!(Arc::ptr_eq(&Operation::current().unwrap(), &self.operation));
            self.entered.send(()).unwrap();
            loop {
                // Only Control stops the CPU loop: Operation cancellation must
                // actually bridge, not just make its waiting caller return.
                control.check()?;
                std::thread::yield_now();
            }
        }
    }

    #[test]
    fn request_cancel_waits_for_running_capture_cleanup_and_retains_shared_admission() {
        let cpu = Arc::new(CpuJobs::new(1, 0).unwrap());
        let jobs = Jobs::<usize>::with_cpu(cpu.clone());
        let operation = Operation::new(10);
        let budget = CapacityBudget::new(8192);
        let (cleanup_entered, cleanup_started) = mpsc::channel();
        let (release, cleanup_release) = mpsc::channel();
        let (entered, started) = mpsc::channel();
        let job = UntilCancelled {
            _capture: Cleanup {
                bytes: Some(budget.buffer(4096).unwrap()),
                entered: cleanup_entered,
                release: cleanup_release,
            },
            entered,
            operation: operation.clone(),
        };
        let (returned, finished) = mpsc::channel();
        std::thread::scope(|scope| {
            let running_cpu = cpu.clone();
            let running_operation = operation.clone();
            let waiter = scope.spawn(move || {
                let result = running_cpu.try_run(running_operation, job);
                returned.send(result.is_err()).unwrap();
            });
            started.recv_timeout(Duration::from_secs(2)).unwrap();
            operation.cancel();
            cleanup_started
                .recv_timeout(Duration::from_secs(2))
                .unwrap();
            assert_eq!(cpu.admitted(), 1);
            assert_eq!(budget.used(), 4096);
            assert_eq!(finished.try_recv(), Err(mpsc::TryRecvError::Empty));
            assert!(
                Operation::new(2)
                    .enter(|| jobs.run(b"during-cleanup".to_vec(), 2, |_, _| {
                        panic!("cleanup admission was released early")
                    }))
                    .unwrap()
                    .is_none()
            );
            release.send(()).unwrap();
            assert!(finished.recv_timeout(Duration::from_secs(2)).unwrap());
            waiter.join().unwrap();
        });
        assert_eq!(budget.used(), 0);
        assert_eq!(cpu.admitted(), 0);
        assert_eq!(*cpu.try_run(Operation::new(5), Value).unwrap().unwrap(), 42);
    }

    struct NeverStart {
        _capture: Cleanup,
        executed: Arc<AtomicBool>,
    }
    impl CpuJob for NeverStart {
        type Output = ();
        fn run(self, _: &Control, _: &CapacityBudget) -> Result<()> {
            self.executed.store(true, Ordering::Release);
            panic!("cancelled queued CPU job executed")
        }
    }

    #[test]
    fn queued_request_cancel_discards_owned_capture_without_a_free_worker_or_early_refund() {
        let cpu = Arc::new(CpuJobs::new(1, 1).unwrap());
        let jobs = Jobs::<usize>::with_cpu(cpu.clone());
        let (running, started) = mpsc::channel();
        let (release_worker, worker_release) = mpsc::channel();
        assert!(
            jobs.try_background(10, move |control, _| {
                running.send(()).unwrap();
                loop {
                    control.check()?;
                    match worker_release.recv_timeout(Duration::from_millis(10)) {
                        Ok(()) => return Ok(()),
                        Err(mpsc::RecvTimeoutError::Timeout) => continue,
                        Err(error) => return Err(error.into()),
                    }
                }
            })
            .unwrap()
        );
        started.recv_timeout(Duration::from_secs(2)).unwrap();
        let operation = Operation::new(10);
        let budget = CapacityBudget::new(8192);
        let (cleanup_entered, cleanup_started) = mpsc::channel();
        let (release, cleanup_release) = mpsc::channel();
        let executed = Arc::new(AtomicBool::new(false));
        let job = NeverStart {
            _capture: Cleanup {
                bytes: Some(budget.buffer(4096).unwrap()),
                entered: cleanup_entered,
                release: cleanup_release,
            },
            executed: executed.clone(),
        };
        let (submitted, submission) = mpsc::channel();
        let mut queued = cpu.try_admit(operation.clone()).unwrap().unwrap();
        queued.submitted = Some(submitted);
        let (returned, finished) = mpsc::channel();
        std::thread::scope(|scope| {
            let waiter = scope.spawn(move || {
                returned.send(queued.run(job).is_err()).unwrap();
            });
            // Admission precedes submit. Only the ticket proves that we are
            // exercising queued cancellation while the sole worker is busy.
            submission.recv_timeout(Duration::from_secs(2)).unwrap();
            assert_eq!(cpu.admitted(), 2);
            operation.cancel();
            cleanup_started
                .recv_timeout(Duration::from_secs(2))
                .unwrap();
            assert!(!executed.load(Ordering::Acquire));
            assert_eq!(cpu.admitted(), 2);
            assert_eq!(budget.used(), 4096);
            assert_eq!(finished.try_recv(), Err(mpsc::TryRecvError::Empty));
            assert!(cpu.try_run(Operation::new(2), Value).unwrap().is_none());
            release.send(()).unwrap();
            assert!(finished.recv_timeout(Duration::from_secs(2)).unwrap());
            waiter.join().unwrap();
        });
        assert_eq!(budget.used(), 0);
        assert!(!executed.load(Ordering::Acquire));
        assert_eq!(cpu.admitted(), 1, "the Blame worker still owns its slot");
        release_worker.send(()).unwrap();
        until(|| cpu.admitted() == 0);
    }

    struct Budgeted {
        expected: CapacityBudget,
        bytes: CapacityBuffer,
    }
    impl CpuJob for Budgeted {
        type Output = CapacityBuffer;
        fn run(self, _: &Control, budget: &CapacityBudget) -> Result<CapacityBuffer> {
            assert!(
                budget.shares_with(&self.expected),
                "preparation budget was reset"
            );
            Ok(self.bytes)
        }
    }

    #[test]
    fn admission_precedes_body_preparation_and_reuses_its_budget_without_a_second_slot() {
        let jobs = Jobs::<usize>::new(1, 0).unwrap();
        let cpu = jobs.cpu();
        let admitted = cpu.try_admit(Operation::new(5)).unwrap().unwrap();
        assert_eq!(
            cpu.admitted(),
            1,
            "preparation already owns actual admission"
        );
        assert!(cpu.try_admit(Operation::new(5)).unwrap().is_none());
        assert!(
            !jobs
                .try_background(5, |_, _| panic!("preparation slot was bypassed"))
                .unwrap()
        );
        let budget = admitted.budget().clone();
        let job = Budgeted {
            bytes: budget.buffer(4096).unwrap(),
            expected: budget.clone(),
        };
        let complete = admitted.run(job).unwrap().unwrap();
        assert_eq!(budget.used(), 4096);
        assert_eq!(cpu.admitted(), 1);
        drop(complete);
        assert_eq!(budget.used(), 0);
        assert_eq!(cpu.admitted(), 0);
    }

    struct FourBytes;
    impl CpuIoJob for FourBytes {
        type Output = [u8; 4];
        fn run(self, input: &mut ReceiveInput, _: &Control, _: &CapacityBudget) -> Result<[u8; 4]> {
            let mut bytes = [0; 4];
            input.read_exact(&mut bytes)?;
            Ok(bytes)
        }
    }

    #[test]
    fn owned_io_finishes_its_boundary_while_client_input_stays_open_and_preserves_other_fd() {
        let cpu = CpuJobs::new(1, 0).unwrap();
        let admitted = cpu.try_admit(Operation::new(3)).unwrap().unwrap();
        let (server, mut peer) = UnixStream::pair().unwrap();
        let mut protected = server.try_clone().unwrap();
        protected
            .set_read_timeout(Some(Duration::from_secs(1)))
            .unwrap();
        let flags = rustix::fs::fcntl_getfl(&protected).unwrap();
        peer.write_all(b"PING").unwrap();
        let input = ReceiveInput::new(server.into(), admitted.io_control()).unwrap();
        let complete = admitted.run_io(input, FourBytes).unwrap().unwrap();
        assert_eq!(*complete, *b"PING");
        assert_eq!(cpu.admitted(), 1);
        peer.write_all(b"NEXT").unwrap();
        let mut next = [0; 4];
        protected.read_exact(&mut next).unwrap();
        assert_eq!(&next, b"NEXT", "job must not shutdown the shared socket");
        assert_eq!(rustix::fs::fcntl_getfl(&protected).unwrap(), flags);
        drop(complete);
        assert_eq!(cpu.admitted(), 0);
    }

    #[test]
    fn an_unrelated_io_context_is_rejected_without_consuming_input_or_releasing_foreign_state() {
        let cpu = CpuJobs::new(1, 0).unwrap();
        let operation = Operation::new(3);
        let admitted = cpu.try_admit(operation.clone()).unwrap().unwrap();
        let (server, mut peer) = UnixStream::pair().unwrap();
        let mut protected = server.try_clone().unwrap();
        protected
            .set_read_timeout(Some(Duration::from_secs(1)))
            .unwrap();
        peer.write_all(b"KEEP").unwrap();
        // Same operation/deadline is insufficient: reader must use the actual
        // admission's Control, not an unrelated cancellation flag.
        let foreign = IoControl::new(operation).unwrap();
        let input = ReceiveInput::new(server.into(), foreign).unwrap();
        assert!(admitted.run_io(input, FourBytes).is_err());
        assert_eq!(cpu.admitted(), 0);
        let mut bytes = [0; 4];
        protected.read_exact(&mut bytes).unwrap();
        assert_eq!(&bytes, b"KEEP");
    }

    struct BlockedRead {
        _capture: Cleanup,
        entered: mpsc::Sender<()>,
    }
    impl CpuIoJob for BlockedRead {
        type Output = ();
        fn run(self, input: &mut ReceiveInput, _: &Control, _: &CapacityBudget) -> Result<()> {
            self.entered.send(()).unwrap();
            let mut byte = [0];
            input.read_exact(&mut byte)?;
            panic!("idle client unexpectedly sent data")
        }
    }

    #[test]
    fn cancelled_blocked_read_stops_before_source_cleanup_and_admission_refund() {
        let cpu = Arc::new(CpuJobs::new(1, 0).unwrap());
        let jobs = Jobs::<usize>::with_cpu(cpu.clone());
        let operation = Operation::new(10);
        let (server, _open_peer) = UnixStream::pair().unwrap();
        let (entered, started) = mpsc::channel();
        let (cleanup_entered, cleanup_started) = mpsc::channel();
        let (release, cleanup_release) = mpsc::channel();
        let (returned, finished) = mpsc::channel();
        let admitted = cpu.try_admit(operation.clone()).unwrap().unwrap();
        let budget = admitted.budget().clone();
        let job = BlockedRead {
            _capture: Cleanup {
                bytes: Some(budget.buffer(4096).unwrap()),
                entered: cleanup_entered,
                release: cleanup_release,
            },
            entered,
        };
        let input = ReceiveInput::new(server.into(), admitted.io_control()).unwrap();
        std::thread::scope(|scope| {
            let waiter = scope.spawn(move || {
                returned.send(admitted.run_io(input, job).is_err()).unwrap();
            });
            started.recv_timeout(Duration::from_secs(2)).unwrap();
            operation.cancel();
            cleanup_started
                .recv_timeout(Duration::from_secs(2))
                .unwrap();
            assert_eq!(budget.used(), 4096);
            assert_eq!(cpu.admitted(), 1);
            assert_eq!(finished.try_recv(), Err(mpsc::TryRecvError::Empty));
            assert!(
                !jobs
                    .try_background(2, |_, _| panic!("source cleanup is still live"))
                    .unwrap()
            );
            release.send(()).unwrap();
            assert!(finished.recv_timeout(Duration::from_secs(2)).unwrap());
            waiter.join().unwrap();
        });
        assert_eq!(budget.used(), 0);
        assert_eq!(cpu.admitted(), 0);
    }
}
