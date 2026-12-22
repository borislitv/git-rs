use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};

use git_rs_core::{
    CapacityBudget, CapacityError, CapacityReservation, Control, CpuExecutor, ExecutorConfig,
    JobError, JobOptions, StopReason, SubmitError, WaitError,
};

const WAIT: Duration = Duration::from_secs(3);

fn pool(workers: usize, queue_capacity: usize) -> CpuExecutor {
    CpuExecutor::new(ExecutorConfig {
        workers,
        queue_capacity,
    })
    .unwrap()
}

fn control() -> Control {
    Control::new(Instant::now() + Duration::from_secs(10))
}

struct Hold(mpsc::Sender<()>);
impl Drop for Hold {
    fn drop(&mut self) {
        let _ = self.0.send(());
    }
}

#[test]
fn ticket_drop_does_not_drop_running_sources_or_capacity() {
    let executor = pool(1, 1);
    let budget = CapacityBudget::new(1024);
    let buffer = budget.buffer(1024).unwrap();
    let (dropped, dropped_rx) = mpsc::channel();
    let hold = Hold(dropped);
    let (started, started_rx) = mpsc::channel();
    let (release, release_rx) = mpsc::channel();
    let ticket = executor
        .submit(control(), JobOptions::default(), move |_, _| {
            let (_hold, _buffer) = (hold, buffer);
            started.send(()).unwrap();
            release_rx.recv_timeout(WAIT).unwrap();
            Ok(())
        })
        .unwrap();
    started_rx.recv_timeout(WAIT).unwrap();
    drop(ticket);
    assert_eq!(budget.used(), 1024);
    assert!(matches!(
        dropped_rx.try_recv(),
        Err(mpsc::TryRecvError::Empty)
    ));
    release.send(()).unwrap();
    dropped_rx.recv_timeout(WAIT).unwrap();
    // Joining establishes complete cleanup independent of destructor order.
    drop(executor);
    assert_eq!(budget.used(), 0);
}

#[test]
fn cancelled_running_job_keeps_ownership_until_callback_stops() {
    let executor = pool(1, 1);
    let (dropped, dropped_rx) = mpsc::channel();
    let hold = Hold(dropped);
    let (started, started_rx) = mpsc::channel();
    let (release, release_rx) = mpsc::channel();
    let ticket = executor
        .submit(control(), JobOptions::default(), move |control, _| {
            let _hold = hold;
            started.send(()).unwrap();
            release_rx.recv_timeout(WAIT).unwrap();
            control.check()?;
            Ok(())
        })
        .unwrap();
    started_rx.recv_timeout(WAIT).unwrap();
    ticket.cancel();
    assert_eq!(ticket.wait_timeout(Duration::ZERO), Err(WaitError::Timeout));
    assert!(matches!(
        dropped_rx.try_recv(),
        Err(mpsc::TryRecvError::Empty)
    ));
    release.send(()).unwrap();
    assert_eq!(ticket.wait(), Err(JobError::Stopped(StopReason::Cancelled)));
    dropped_rx.recv_timeout(WAIT).unwrap();
}

#[test]
fn bounded_queue_cancels_without_executing_queued_work() {
    let executor = pool(1, 1);
    let (started, started_rx) = mpsc::channel();
    let (release, release_rx) = mpsc::channel();
    let first = executor
        .submit(control(), JobOptions::default(), move |_, _| {
            started.send(()).unwrap();
            release_rx.recv_timeout(WAIT).unwrap();
            Ok(())
        })
        .unwrap();
    started_rx.recv_timeout(WAIT).unwrap();
    let ran = Arc::new(AtomicBool::new(false));
    let ran_job = ran.clone();
    let (dropped, dropped_rx) = mpsc::channel();
    let hold = Hold(dropped);
    let queued = executor
        .submit(control(), JobOptions::default(), move |_, _| {
            let _hold = hold;
            ran_job.store(true, Ordering::Release);
            Ok(())
        })
        .unwrap();
    assert!(matches!(
        executor.submit(control(), JobOptions::default(), |_, _| Ok(())),
        Err(SubmitError::Full)
    ));
    queued.cancel();
    assert_eq!(
        queued.wait_timeout(WAIT),
        Ok(Err(JobError::Stopped(StopReason::Cancelled)))
    );
    dropped_rx.recv_timeout(WAIT).unwrap();
    assert!(!ran.load(Ordering::Acquire));
    assert_eq!(first.wait_timeout(Duration::ZERO), Err(WaitError::Timeout));
    release.send(()).unwrap();
    assert_eq!(first.wait(), Ok(()));
}

#[test]
fn queued_discard_acknowledges_actual_cleanup_and_reuses_capacity_with_worker_busy() {
    for expired in [false, true] {
        let executor = pool(1, 1);
        let (started, started_rx) = mpsc::channel();
        let (release, release_rx) = mpsc::channel();
        let active = executor
            .submit(control(), JobOptions::default(), move |_, _| {
                started.send(()).unwrap();
                release_rx.recv_timeout(WAIT * 3).unwrap();
                Ok(1)
            })
            .unwrap();
        started_rx.recv_timeout(WAIT).unwrap();
        struct Cleanup {
            started: mpsc::Sender<()>,
            release: mpsc::Receiver<()>,
            _charge: CapacityReservation,
        }
        impl Drop for Cleanup {
            fn drop(&mut self) {
                self.started.send(()).unwrap();
                self.release.recv_timeout(WAIT).unwrap();
            }
        }
        let budget = CapacityBudget::new(128);
        let (cleanup_started, cleanup_rx) = mpsc::channel();
        let (cleanup_release, cleanup_release_rx) = mpsc::channel();
        let cleanup = Cleanup {
            started: cleanup_started,
            release: cleanup_release_rx,
            _charge: budget.reservation(128).unwrap(),
        };
        let queued_control = if expired {
            Control::new(Instant::now() + Duration::from_millis(200))
        } else {
            control()
        };
        let queued = executor
            .submit::<(), _>(queued_control, JobOptions::default(), move |_, _| {
                let _cleanup = cleanup;
                panic!("discarded queued callback executed")
            })
            .unwrap();
        if !expired {
            queued.cancel();
        }
        cleanup_rx
            .recv_timeout(WAIT)
            .expect("queued capture must be discarded while CPU worker remains gated");
        assert_eq!(budget.used(), 128);
        assert_eq!(queued.wait_timeout(Duration::ZERO), Err(WaitError::Timeout));
        // The destructor is outside the queue lock, but still owns its queue slot.
        assert!(matches!(
            executor.submit(control(), JobOptions::default(), |_, _| Ok(())),
            Err(SubmitError::Full)
        ));
        cleanup_release.send(()).unwrap();
        let reason = if expired {
            StopReason::Deadline
        } else {
            StopReason::Cancelled
        };
        assert_eq!(
            queued.wait_timeout(WAIT),
            Ok(Err(JobError::Stopped(reason)))
        );
        assert_eq!(
            budget.used(),
            0,
            "completion preceded actual capture cleanup"
        );
        let replacement = executor
            .submit(control(), JobOptions::default(), |_, _| Ok(2))
            .unwrap();
        assert_eq!(active.wait_timeout(Duration::ZERO), Err(WaitError::Timeout));
        assert_eq!(
            replacement.wait_timeout(Duration::ZERO),
            Err(WaitError::Timeout)
        );
        release.send(()).unwrap();
        assert_eq!(active.wait(), Ok(1));
        assert_eq!(replacement.wait(), Ok(2));
    }
}

#[test]
fn cancelled_middle_entry_is_discarded_without_reordering_survivors() {
    let executor = pool(1, 3);
    let (started, started_rx) = mpsc::channel();
    let (release, release_rx) = mpsc::channel();
    let active = executor
        .submit(control(), JobOptions::default(), move |_, _| {
            started.send(()).unwrap();
            release_rx.recv_timeout(WAIT).unwrap();
            Ok(())
        })
        .unwrap();
    started_rx.recv_timeout(WAIT).unwrap();
    let (order, observed) = mpsc::channel();
    let mut tickets = Vec::new();
    for index in 0..3 {
        let order = order.clone();
        tickets.push(
            executor
                .submit(control(), JobOptions::default(), move |_, _| {
                    order.send(index).unwrap();
                    Ok(index)
                })
                .unwrap(),
        );
    }
    tickets[1].cancel();
    assert_eq!(
        tickets[1].wait_timeout(WAIT),
        Ok(Err(JobError::Stopped(StopReason::Cancelled)))
    );
    let last = executor
        .submit(control(), JobOptions::default(), move |_, _| {
            order.send(3).unwrap();
            Ok(3)
        })
        .unwrap();
    assert_eq!(active.wait_timeout(Duration::ZERO), Err(WaitError::Timeout));
    release.send(()).unwrap();
    assert_eq!(active.wait(), Ok(()));
    assert_eq!(tickets.remove(0).wait(), Ok(0));
    drop(tickets.remove(0)); // consumed cancelled ticket
    assert_eq!(tickets.remove(0).wait(), Ok(2));
    assert_eq!(last.wait(), Ok(3));
    assert_eq!(
        (0..3)
            .map(|_| observed.recv_timeout(WAIT).unwrap())
            .collect::<Vec<_>>(),
        [0, 2, 3]
    );
}

#[test]
fn cancel_racing_worker_dequeue_keeps_capture_until_actual_stop() {
    for _ in 0..24 {
        let executor = pool(1, 1);
        let (started, started_rx) = mpsc::channel();
        let (release, release_rx) = mpsc::channel();
        let active = executor
            .submit(control(), JobOptions::default(), move |_, _| {
                started.send(()).unwrap();
                release_rx.recv_timeout(WAIT).unwrap();
                Ok(())
            })
            .unwrap();
        started_rx.recv_timeout(WAIT).unwrap();
        let (dropped, dropped_rx) = mpsc::channel();
        let hold = Hold(dropped);
        let (finish, finish_rx) = mpsc::channel();
        let queued_control = control();
        let racing = queued_control.clone();
        let queued = executor
            .submit(queued_control, JobOptions::default(), move |control, _| {
                let _hold = hold;
                finish_rx.recv_timeout(WAIT).unwrap();
                control.check()?;
                Ok(())
            })
            .unwrap();
        let barrier = std::sync::Barrier::new(3);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                barrier.wait();
                racing.cancel();
            });
            scope.spawn(|| {
                barrier.wait();
                release.send(()).unwrap();
            });
            barrier.wait();
        });
        let _ = finish.send(()); // receiver may already have been discarded
        assert_eq!(
            queued.wait_timeout(WAIT),
            Ok(Err(JobError::Stopped(StopReason::Cancelled)))
        );
        dropped_rx.recv_timeout(WAIT).unwrap();
        assert_eq!(active.wait(), Ok(()));
    }
}

#[test]
fn queued_destructor_nested_submit_and_panic_do_not_disable_discard() {
    let executor = Arc::new(pool(1, 1));
    let (started, started_rx) = mpsc::channel();
    let (release, release_rx) = mpsc::channel();
    let active = executor
        .submit(control(), JobOptions::default(), move |_, _| {
            started.send(()).unwrap();
            release_rx.recv_timeout(WAIT).unwrap();
            Ok(())
        })
        .unwrap();
    started_rx.recv_timeout(WAIT).unwrap();
    struct Cleanup {
        executor: std::sync::Weak<CpuExecutor>,
        nested: Arc<AtomicBool>,
    }
    impl Drop for Cleanup {
        fn drop(&mut self) {
            let executor = self.executor.upgrade().unwrap();
            self.nested.store(
                matches!(
                    executor.submit(control(), JobOptions::default(), |_, _| Ok(())),
                    Err(SubmitError::Nested)
                ),
                Ordering::Release,
            );
            panic!("synthetic queued destructor panic");
        }
    }
    let nested = Arc::new(AtomicBool::new(false));
    let cleanup = Cleanup {
        executor: Arc::downgrade(&executor),
        nested: nested.clone(),
    };
    let queued = executor
        .submit(control(), JobOptions::default(), move |_, _| {
            let _cleanup = cleanup;
            Ok(())
        })
        .unwrap();
    queued.cancel();
    assert_eq!(queued.wait_timeout(WAIT), Ok(Err(JobError::Panicked)));
    assert!(nested.load(Ordering::Acquire));
    let next = executor
        .submit(control(), JobOptions::default(), |_, _| Ok(4))
        .unwrap();
    next.cancel();
    assert_eq!(
        next.wait_timeout(WAIT),
        Ok(Err(JobError::Stopped(StopReason::Cancelled)))
    );
    release.send(()).unwrap();
    assert_eq!(active.wait(), Ok(()));
}

#[test]
fn queued_capture_can_drop_last_executor_owner_without_self_join() {
    let executor = Arc::new(pool(1, 1));
    let (started, started_rx) = mpsc::channel();
    let active = executor
        .submit::<(), _>(control(), JobOptions::default(), move |control, _| {
            started.send(()).unwrap();
            loop {
                control.check()?;
                std::thread::yield_now();
            }
        })
        .unwrap();
    started_rx.recv_timeout(WAIT).unwrap();
    struct Owner {
        entered: mpsc::Sender<()>,
        release: mpsc::Receiver<()>,
        _executor: Arc<CpuExecutor>,
    }
    impl Drop for Owner {
        fn drop(&mut self) {
            self.entered.send(()).unwrap();
            self.release.recv_timeout(WAIT).unwrap();
        }
    }
    let (entered, entered_rx) = mpsc::channel();
    let (release, release_rx) = mpsc::channel();
    let owner = Owner {
        entered,
        release: release_rx,
        _executor: executor.clone(),
    };
    let queued = executor
        .submit(control(), JobOptions::default(), move |_, _| {
            let _owner = owner;
            Ok(())
        })
        .unwrap();
    queued.cancel();
    entered_rx.recv_timeout(WAIT).unwrap();
    drop(executor); // the discard thread will destroy the sole remaining owner
    release.send(()).unwrap();
    assert_eq!(
        queued.wait_timeout(WAIT),
        Ok(Err(JobError::Stopped(StopReason::Cancelled)))
    );
    assert_eq!(
        active.wait_timeout(WAIT),
        Ok(Err(JobError::Stopped(StopReason::Cancelled)))
    );
}

#[test]
fn shutdown_discards_queued_captures_before_running_stop_acknowledgment() {
    let executor = pool(1, 1);
    let (started, started_rx) = mpsc::channel();
    let (release, release_rx) = mpsc::channel();
    let active = executor
        .submit(control(), JobOptions::default(), move |_, _| {
            started.send(()).unwrap();
            release_rx.recv_timeout(WAIT).unwrap();
            Ok(())
        })
        .unwrap();
    started_rx.recv_timeout(WAIT).unwrap();
    let (dropped, dropped_rx) = mpsc::channel();
    let hold = Hold(dropped);
    let queued = executor
        .submit(control(), JobOptions::default(), move |_, _| {
            let _hold = hold;
            panic!("shutdown callback ran");
            #[allow(unreachable_code)]
            Ok(())
        })
        .unwrap();
    let shutdown = std::thread::spawn(move || drop(executor));
    assert_eq!(
        queued.wait_timeout(WAIT),
        Ok(Err(JobError::Stopped(StopReason::Cancelled)))
    );
    dropped_rx.recv_timeout(WAIT).unwrap();
    assert_eq!(active.wait_timeout(Duration::ZERO), Err(WaitError::Timeout));
    release.send(()).unwrap();
    assert_eq!(
        active.wait_timeout(WAIT),
        Ok(Err(JobError::Stopped(StopReason::Cancelled)))
    );
    shutdown.join().unwrap();
}

#[test]
fn bounded_queued_cleanup_does_not_delay_a_running_jobs_deadline_flag() {
    let executor = pool(1, 2);
    let (busy, busy_rx) = mpsc::channel();
    let (resume, resume_rx) = mpsc::channel();
    let gate = executor
        .submit(control(), JobOptions::default(), move |_, _| {
            busy.send(()).unwrap();
            resume_rx.recv_timeout(WAIT * 2).unwrap();
            Ok(())
        })
        .unwrap();
    busy_rx.recv_timeout(WAIT).unwrap();

    struct Cleanup(mpsc::Sender<()>, mpsc::Receiver<()>);
    impl Drop for Cleanup {
        fn drop(&mut self) {
            let _ = self.0.send(());
            let _ = self.1.recv_timeout(WAIT * 4);
        }
    }
    let (entered, entered_rx) = mpsc::channel();
    let (release, release_rx) = mpsc::channel();
    let cleanup = Cleanup(entered, release_rx);
    let queued = executor
        .submit::<(), _>(control(), JobOptions::default(), move |_, _| {
            let _cleanup = cleanup;
            panic!("cancelled queued callback executed")
        })
        .unwrap();
    queued.cancel();
    entered_rx.recv_timeout(WAIT).unwrap();
    resume.send(()).unwrap();
    assert_eq!(gate.wait_timeout(WAIT), Ok(Ok(())));

    // Start the absolute clock only after the destructor has entered its gate.
    // The callback itself must see the flag before its final outer check.
    let (observed, observed_rx) = mpsc::channel();
    let deadline = Instant::now() + Duration::from_millis(500);
    let active = executor
        .submit(
            Control::new(deadline),
            JobOptions::default(),
            move |c, _| {
                let safety = Instant::now() + WAIT * 2;
                while !c.cancellation_flag().load(Ordering::Acquire) {
                    if Instant::now() >= safety {
                        return Err(JobError::Failed("deadline flag never set".into()));
                    }
                    std::thread::park_timeout(Duration::from_millis(1));
                }
                observed.send(Instant::now()).unwrap();
                Ok(())
            },
        )
        .unwrap();
    assert!(observed_rx.recv_timeout(WAIT).unwrap() >= deadline);
    assert_eq!(
        active.wait_timeout(WAIT),
        Ok(Err(JobError::Stopped(StopReason::Deadline)))
    );
    assert_eq!(queued.wait_timeout(Duration::ZERO), Err(WaitError::Timeout));
    release.send(()).unwrap();
    assert_eq!(
        queued.wait_timeout(WAIT),
        Ok(Err(JobError::Stopped(StopReason::Cancelled)))
    );
}

#[test]
fn watcher_sets_inner_atomic_flag_without_outer_poll() {
    let executor = pool(1, 1);
    let (started, started_rx) = mpsc::channel();
    let (observed, observed_rx) = mpsc::channel();
    let ticket = executor
        .submit(
            Control::new(Instant::now() + Duration::from_millis(500)),
            JobOptions::default(),
            move |control, _| {
                started.send(()).unwrap();
                let safety = Instant::now() + Duration::from_secs(2);
                // Represents an upstream loop polling only its AtomicBool argument.
                while !control.cancellation_flag().load(Ordering::Acquire) {
                    if Instant::now() >= safety {
                        observed.send(false).unwrap();
                        return Err(JobError::Failed("watcher did not interrupt".into()));
                    }
                    std::thread::yield_now();
                }
                observed.send(true).unwrap();
                Ok(42)
            },
        )
        .unwrap();
    started_rx.recv_timeout(WAIT).unwrap();
    // Final outer check alone would also report Deadline after the safety cap;
    // assert the inner loop actually saw the flag, independently of that result.
    assert!(observed_rx.recv_timeout(WAIT).unwrap());
    assert_eq!(ticket.wait(), Err(JobError::Stopped(StopReason::Deadline)));
}

#[test]
fn panic_cleans_up_and_worker_accepts_independent_job() {
    let executor = pool(1, 1);
    let budget = CapacityBudget::new(64);
    let buffer = budget.buffer(64).unwrap();
    let (dropped, dropped_rx) = mpsc::channel();
    let hold = Hold(dropped);
    let ticket = executor
        .submit::<(), _>(control(), JobOptions::default(), move |_, _| {
            let (_buffer, _hold) = (buffer, hold);
            panic!("synthetic job panic");
        })
        .unwrap();
    assert_eq!(ticket.wait(), Err(JobError::Panicked));
    dropped_rx.recv_timeout(WAIT).unwrap();
    assert_eq!(budget.used(), 0);
    let healthy = executor
        .submit(control(), JobOptions::default(), |_, _| Ok(7))
        .unwrap();
    assert_eq!(healthy.wait(), Ok(7));
}

#[test]
fn nested_submission_is_rejected_instead_of_deadlocking_or_spawning() {
    let executor = Arc::new(pool(1, 1));
    let nested = executor.clone();
    let ticket = executor
        .submit(control(), JobOptions::default(), move |_, _| {
            assert!(matches!(
                nested.submit(control(), JobOptions::default(), |_, _| Ok(())),
                Err(SubmitError::Nested)
            ));
            Ok(())
        })
        .unwrap();
    assert_eq!(ticket.wait(), Ok(()));
}

#[test]
fn options_and_cancellation_are_isolated_between_workers() {
    let executor = pool(2, 2);
    let (started, started_rx) = mpsc::channel();
    let (release, release_rx) = mpsc::channel();
    let first_options = JobOptions {
        max_object_bytes: 12,
        max_output_bytes: 34,
    };
    let first = executor
        .submit(control(), first_options, move |control, options| {
            assert_eq!(*options, first_options);
            started.send(()).unwrap();
            release_rx.recv_timeout(WAIT).unwrap();
            control.check()?;
            Ok(())
        })
        .unwrap();
    started_rx.recv_timeout(WAIT).unwrap();
    first.cancel();
    let second_options = JobOptions {
        max_object_bytes: 56,
        max_output_bytes: 78,
    };
    let second = executor
        .submit(control(), second_options, |control, options| {
            control.check()?;
            Ok(*options)
        })
        .unwrap();
    assert_eq!(second.wait(), Ok(second_options));
    release.send(()).unwrap();
    assert_eq!(first.wait(), Err(JobError::Stopped(StopReason::Cancelled)));
}

#[test]
fn live_capacity_not_logical_length_or_shared_slice_weight() {
    let budget = CapacityBudget::new(1024);
    let mut large = budget.buffer(1024).unwrap();
    large.resize(1024, 3).unwrap();
    large.resize(1, 0).unwrap();
    assert_eq!(large.as_slice(), &[3]);
    assert_eq!(budget.used(), large.capacity());
    assert!(matches!(budget.buffer(1), Err(CapacityError::Exhausted)));
    let pinned = Arc::new(large);
    let survivor = pinned.clone();
    drop(pinned);
    assert_eq!(survivor.as_slice(), &[3]);
    assert!(matches!(budget.buffer(1024), Err(CapacityError::Exhausted)));
    drop(survivor);
    assert_eq!(budget.used(), 0);
    let mut again = budget.buffer(1024).unwrap();
    again.resize(1025, 0).unwrap_err();
    assert_eq!(again.capacity(), 1024);
    drop(again);
    assert_eq!(budget.used(), 0);
}

#[test]
fn bounded_append_preserves_payload_across_chunk_boundary_without_growth() {
    let budget = CapacityBudget::new(64 * 1024);
    let mut buffer = budget.buffer(32 * 1024 + 1).unwrap();
    let capacity = buffer.capacity();
    let backing = buffer.as_slice().as_ptr();
    let charge = budget.used();
    buffer.extend_from_slice(&[0xa5; 32 * 1024]).unwrap();
    buffer.extend_from_slice(&[0xff]).unwrap();
    buffer.extend_from_slice(&[]).unwrap();
    assert_eq!(&buffer.as_slice()[..32 * 1024], &[0xa5; 32 * 1024]);
    assert_eq!(&buffer.as_slice()[32 * 1024..], &[0xff]);
    assert_eq!(buffer.as_slice().as_ptr(), backing);
    assert_eq!(buffer.capacity(), capacity);
    assert_eq!(budget.used(), charge);
    assert_eq!(charge, capacity);
    drop(buffer);
    assert_eq!(budget.used(), 0);
}

#[test]
fn bounded_append_rejects_excess_without_mutation_even_with_budget_available() {
    let budget = CapacityBudget::new(64 * 1024);
    let mut buffer = budget.buffer(8).unwrap();
    buffer.extend_from_slice(b"abc").unwrap();
    let capacity = buffer.capacity();
    let backing = buffer.as_slice().as_ptr();
    let too_large = vec![b'x'; capacity - 3 + 1];
    assert_eq!(
        buffer.extend_from_slice(&too_large),
        Err(CapacityError::Exhausted)
    );
    assert_eq!(buffer.as_slice(), b"abc");
    assert_eq!(buffer.as_slice().as_ptr(), backing);
    assert_eq!(buffer.capacity(), capacity);
    assert_eq!(budget.used(), capacity);
    buffer.extend_from_slice(b"\0\xff").unwrap();
    assert_eq!(buffer.as_slice(), b"abc\0\xff");
    drop(buffer);
    assert_eq!(budget.used(), 0);

    let mut empty = budget.buffer(0).unwrap();
    empty.extend_from_slice(&[]).unwrap();
    assert_eq!(empty.extend_from_slice(b"x"), Err(CapacityError::Exhausted));
    assert_eq!(empty.as_slice(), b"");
    assert_eq!(empty.capacity(), 0);
    assert_eq!(budget.used(), 0);
}

#[test]
fn result_keeps_capacity_reserved_until_consumer_releases_it() {
    let executor = pool(1, 1);
    let budget = CapacityBudget::new(512);
    let buffer = budget.buffer(512).unwrap();
    let ticket = executor
        .submit(control(), JobOptions::default(), move |_, _| Ok(buffer))
        .unwrap();
    let output = ticket.wait().unwrap();
    assert_eq!(budget.used(), output.capacity());
    assert!(matches!(budget.buffer(1), Err(CapacityError::Exhausted)));
    drop(output);
    assert_eq!(budget.used(), 0);
}

#[test]
fn invalid_admission_never_executes_callback() {
    let executor = pool(1, 1);
    let expired = Control::new(Instant::now());
    assert!(matches!(
        executor.submit(expired, JobOptions::default(), |_, _| {
            panic!("expired work must not execute");
            #[allow(unreachable_code)]
            Ok(())
        }),
        Err(SubmitError::Control(StopReason::Deadline))
    ));
    let options = JobOptions {
        max_object_bytes: 0,
        max_output_bytes: 1,
    };
    assert!(matches!(
        executor.submit(control(), options, |_, _| Ok(())),
        Err(SubmitError::InvalidOptions)
    ));
    assert!(
        CpuExecutor::new(ExecutorConfig {
            workers: 0,
            queue_capacity: 1
        })
        .is_err()
    );
}

#[test]
fn fixed_workers_do_not_start_a_third_job_until_a_worker_finishes() {
    let executor = pool(2, 1);
    let (started, started_rx) = mpsc::channel();
    let mut releases = Vec::new();
    let mut tickets = Vec::new();
    for _ in 0..2 {
        let started = started.clone();
        let (release, release_rx) = mpsc::channel();
        releases.push(release);
        tickets.push(
            executor
                .submit(control(), JobOptions::default(), move |_, _| {
                    started.send(()).unwrap();
                    release_rx.recv_timeout(WAIT).unwrap();
                    Ok(())
                })
                .unwrap(),
        );
        // Wait before the next admission so queue capacity is deterministic.
        started_rx.recv_timeout(WAIT).unwrap();
    }
    let (third_started, third_started_rx) = mpsc::channel();
    let third = executor
        .submit(control(), JobOptions::default(), move |_, _| {
            third_started.send(()).unwrap();
            Ok(3)
        })
        .unwrap();
    assert_eq!(third.wait_timeout(Duration::ZERO), Err(WaitError::Timeout));
    assert!(matches!(
        third_started_rx.recv_timeout(Duration::from_millis(50)),
        Err(mpsc::RecvTimeoutError::Timeout)
    ));
    releases[0].send(()).unwrap();
    third_started_rx.recv_timeout(WAIT).unwrap();
    assert_eq!(third.wait(), Ok(3));
    releases[1].send(()).unwrap();
    for ticket in tickets {
        assert_eq!(ticket.wait(), Ok(()));
    }
}

#[test]
fn failure_drops_captured_resources_before_completion() {
    let executor = pool(1, 1);
    let budget = CapacityBudget::new(128);
    let buffer = budget.buffer(128).unwrap();
    let ticket = executor
        .submit::<(), _>(control(), JobOptions::default(), move |_, _| {
            let _buffer = buffer;
            Err(JobError::Failed("synthetic dependency failure".into()))
        })
        .unwrap();
    assert_eq!(
        ticket.wait(),
        Err(JobError::Failed("synthetic dependency failure".into()))
    );
    assert_eq!(budget.used(), 0);
}

#[test]
fn reservation_growth_shrink_and_failed_growth_are_atomic() {
    let budget = CapacityBudget::new(16);
    let mut first = budget.reservation(8).unwrap();
    let second = budget.reservation(4).unwrap();
    assert_eq!(budget.used(), 12);
    first.resize(12).unwrap();
    assert_eq!(budget.used(), 16);
    assert_eq!(first.resize(13), Err(CapacityError::Exhausted));
    assert_eq!(budget.used(), 16);
    assert_eq!(first.resize(usize::MAX), Err(CapacityError::Exhausted));
    assert_eq!(budget.used(), 16);
    first.resize(5).unwrap();
    assert_eq!(budget.used(), 9);
    drop(second);
    assert_eq!(budget.used(), 5);
    first.resize(16).unwrap();
    assert_eq!(budget.used(), 16);
    drop(first);
    assert_eq!(budget.used(), 0);
}

#[test]
fn reservations_allocate_no_backing_storage_and_handle_zero_and_maximum() {
    let budget = CapacityBudget::new(usize::MAX);
    // A real backing allocation of this size is impossible. Admission itself
    // must only account for the requested capacity, without allocating bytes.
    let mut reservation = budget.reservation(usize::MAX).unwrap();
    assert_eq!(budget.used(), usize::MAX);
    assert!(matches!(
        budget.reservation(1),
        Err(CapacityError::Exhausted)
    ));
    reservation.resize(usize::MAX).unwrap();
    reservation.resize(0).unwrap();
    assert_eq!(budget.used(), 0);
    drop(reservation);
    assert_eq!(budget.used(), 0);
    let empty = CapacityBudget::new(0);
    let mut zero = empty.reservation(0).unwrap();
    assert_eq!(zero.resize(1), Err(CapacityError::Exhausted));
    assert_eq!(empty.used(), 0);
    assert!(matches!(
        empty.reservation(1),
        Err(CapacityError::Exhausted)
    ));
}

#[test]
fn impossible_buffer_allocation_rolls_back_its_preallocation_charge() {
    let budget = CapacityBudget::new(usize::MAX);
    // Vec rejects a byte capacity above isize::MAX before calling the allocator.
    assert!(matches!(
        budget.buffer(usize::MAX),
        Err(CapacityError::Allocation)
    ));
    assert_eq!(budget.used(), 0);
    let reservation = budget.reservation(16).unwrap();
    assert_eq!(budget.used(), 16);
    drop(reservation);
    assert_eq!(budget.used(), 0);
}

struct PinnedBacking {
    // Rust drops fields in declaration order: storage before its admission.
    bytes: Vec<u8>,
    _reservation: CapacityReservation,
}

#[test]
fn shared_external_backing_and_output_retain_one_actual_capacity_charge() {
    let executor = pool(1, 1);
    let budget = CapacityBudget::new(16);
    let mut reservation = budget.reservation(16).unwrap();
    let bytes = vec![11u8; 8];
    reservation.resize(bytes.capacity()).unwrap();
    let backing = Arc::new(PinnedBacking {
        bytes,
        _reservation: reservation,
    });
    let capacity = backing.bytes.capacity();
    assert_eq!(budget.used(), capacity);
    let captured = backing.clone();
    let (started, started_rx) = mpsc::channel();
    let (release, release_rx) = mpsc::channel();
    let ticket = executor
        .submit(control(), JobOptions::default(), move |_, _| {
            started.send(()).unwrap();
            release_rx.recv_timeout(WAIT).unwrap();
            Ok(captured)
        })
        .unwrap();
    started_rx.recv_timeout(WAIT).unwrap();
    drop(backing);
    assert_eq!(budget.used(), capacity);
    release.send(()).unwrap();
    let output = ticket.wait().unwrap();
    let survivor = output.clone();
    drop(output);
    assert_eq!(&survivor.bytes[..1], &[11]);
    assert_eq!(budget.used(), capacity);
    drop(survivor);
    assert_eq!(budget.used(), 0);
}

#[test]
fn controlled_fill_preserves_prefix_and_capacity_across_large_small_large() {
    let budget = CapacityBudget::new(65_539);
    let mut buffer = budget.buffer(65_539).unwrap();
    buffer.resize(3, 7).unwrap();
    buffer.resize_controlled(65_539, 5, &control()).unwrap();
    assert_eq!(&buffer.as_slice()[..3], &[7, 7, 7]);
    assert!(buffer.as_slice()[3..].iter().all(|byte| *byte == 5));
    buffer.resize_controlled(1, 0, &control()).unwrap();
    assert_eq!(buffer.as_slice(), &[7]);
    assert_eq!(budget.used(), 65_539);
    buffer.resize_controlled(65_539, 9, &control()).unwrap();
    assert_eq!(buffer.as_slice()[0], 7);
    assert!(buffer.as_slice()[1..].iter().all(|byte| *byte == 9));
    assert_eq!(budget.used(), 65_539);
    assert_eq!(
        buffer.resize_controlled(65_540, 0, &control()),
        Err(CapacityError::Exhausted)
    );
    assert_eq!(buffer.as_slice().len(), 65_539);
    drop(buffer);
    assert_eq!(budget.used(), 0);
}

#[test]
fn stopped_controlled_fill_does_not_publish_new_length_or_release_capacity() {
    let budget = CapacityBudget::new(65_539);
    let mut buffer = budget.buffer(65_539).unwrap();
    buffer.resize(3, 7).unwrap();
    let cancelled = control();
    cancelled.cancel();
    assert_eq!(
        buffer.resize_controlled(65_539, 5, &cancelled),
        Err(CapacityError::Stopped(StopReason::Cancelled))
    );
    assert_eq!(buffer.as_slice(), &[7, 7, 7]);
    let expired = Control::new(Instant::now());
    assert_eq!(
        buffer.resize_controlled(0, 0, &expired),
        Err(CapacityError::Stopped(StopReason::Deadline))
    );
    assert_eq!(buffer.as_slice(), &[7, 7, 7]);
    assert_eq!(budget.used(), 65_539);
}

#[test]
fn completion_waits_for_source_cleanup_not_just_callback_return() {
    struct Cleanup {
        started: mpsc::Sender<()>,
        release: mpsc::Receiver<()>,
        _reservation: CapacityReservation,
    }
    impl Drop for Cleanup {
        fn drop(&mut self) {
            self.started.send(()).unwrap();
            self.release.recv_timeout(WAIT).unwrap();
        }
    }
    let executor = pool(1, 1);
    let budget = CapacityBudget::new(128);
    let (started, started_rx) = mpsc::channel();
    let (release, release_rx) = mpsc::channel();
    let cleanup = Cleanup {
        started,
        release: release_rx,
        _reservation: budget.reservation(128).unwrap(),
    };
    let ticket = executor
        .submit(control(), JobOptions::default(), move |_, _| {
            let _cleanup = cleanup;
            Ok(4)
        })
        .unwrap();
    started_rx.recv_timeout(WAIT).unwrap();
    ticket.cancel();
    assert_eq!(ticket.wait_timeout(Duration::ZERO), Err(WaitError::Timeout));
    assert_eq!(budget.used(), 128);
    release.send(()).unwrap();
    assert_eq!(ticket.wait(), Err(JobError::Stopped(StopReason::Cancelled)));
    assert_eq!(budget.used(), 0);
}
