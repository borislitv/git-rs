#![forbid(unsafe_code)]

use git_rs::metrics::{
    CacheResult, Direction, Listener, Metric, Outcome, Phase, Registry, Stage, Transport,
};
use std::sync::Arc;
use std::time::Duration;

#[test]
fn histograms_preserve_boundaries_overflow_errors_and_prometheus_framing() {
    let registry = Registry::new();
    registry.observe(
        Metric::Phase(Phase::Snapshot),
        Duration::from_millis(25),
        true,
    );
    registry.observe(
        Metric::Phase(Phase::Snapshot),
        Duration::from_nanos(25_000_001),
        true,
    );
    registry.observe(
        Metric::Phase(Phase::Snapshot),
        Duration::from_secs(121),
        false,
    );
    registry.observe(
        Metric::Stage(Stage::SqlQuery),
        Duration::from_millis(2),
        false,
    );
    let text = registry.render(3, 8192);
    for expected in [
        "# TYPE git_rs_phase_duration_seconds histogram\n",
        "git_rs_phase_duration_seconds_bucket{phase=\"snapshot\",le=\"0.01\"} 0\n",
        "git_rs_phase_duration_seconds_bucket{phase=\"snapshot\",le=\"0.025\"} 1\n",
        "git_rs_phase_duration_seconds_bucket{phase=\"snapshot\",le=\"0.05\"} 2\n",
        "git_rs_phase_duration_seconds_bucket{phase=\"snapshot\",le=\"120\"} 2\n",
        "git_rs_phase_duration_seconds_bucket{phase=\"snapshot\",le=\"+Inf\"} 3\n",
        "git_rs_phase_duration_seconds_count{phase=\"snapshot\"} 3\n",
        "git_rs_phase_duration_seconds_sum{phase=\"snapshot\"} 121.050000001\n",
        "git_rs_phase_errors_total{phase=\"snapshot\"} 1\n",
        "git_rs_active_requests 3\n",
        "git_rs_cache_allocated_bytes 8192\n",
        "# TYPE git_rs_stage_duration_seconds histogram\n",
        "git_rs_stage_duration_seconds_bucket{stage=\"sql_query\",le=\"0.001\"} 0\n",
        "git_rs_stage_duration_seconds_bucket{stage=\"sql_query\",le=\"0.005\"} 1\n",
        "git_rs_stage_duration_seconds_count{stage=\"sql_query\"} 1\n",
        "git_rs_stage_duration_seconds_sum{stage=\"sql_query\"} 0.002000000\n",
        "git_rs_stage_errors_total{stage=\"sql_query\"} 1\n",
    ] {
        assert!(text.contains(expected), "missing sample: {expected}");
    }
    assert!(text.ends_with('\n'));
}

#[test]
fn concurrent_observations_do_not_lose_counts_or_change_series_cardinality() {
    let registry = Arc::new(Registry::new());
    let initial_series = registry
        .render(0, 0)
        .lines()
        .filter(|line| !line.starts_with('#'))
        .count();
    std::thread::scope(|scope| {
        for _ in 0..8 {
            let registry = &registry;
            scope.spawn(move || {
                for _ in 0..1000 {
                    registry.observe(Metric::Phase(Phase::Graph), Duration::from_millis(4), false);
                    registry.request(Transport::Ssh, Outcome::Success, Duration::from_millis(10));
                    registry.cache(CacheResult::Hit);
                    registry.reject(Listener::Http);
                    registry.transferred(Direction::Download, 23);
                }
            });
        }
    });
    let text = registry.render(0, 0);
    for expected in [
        "git_rs_phase_duration_seconds_bucket{phase=\"graph\",le=\"0.005\"} 8000\n",
        "git_rs_phase_duration_seconds_count{phase=\"graph\"} 8000\n",
        "git_rs_phase_duration_seconds_sum{phase=\"graph\"} 32.000000000\n",
        "git_rs_phase_errors_total{phase=\"graph\"} 8000\n",
        "git_rs_requests_total{transport=\"ssh\",outcome=\"success\"} 8000\n",
        "git_rs_cache_lookups_total{result=\"hit\"} 8000\n",
        "git_rs_admission_rejections_total{listener=\"http\"} 8000\n",
        "git_rs_s3_transferred_bytes_total{direction=\"download\"} 184000\n",
    ] {
        assert!(text.contains(expected), "missing sample: {expected}");
    }
    assert_eq!(
        text.lines().filter(|line| !line.starts_with('#')).count(),
        initial_series
    );
}

fn sample(name: &str) -> u64 {
    let text = git_rs::metrics::global().render(0, 0);
    text.lines()
        .find_map(|line| line.strip_prefix(&format!("{name} ")))
        .unwrap()
        .parse()
        .unwrap()
}

#[test]
fn real_cache_hits_misses_and_bypass_are_observable() {
    let hit = sample("git_rs_cache_lookups_total{result=\"hit\"}");
    let miss = sample("git_rs_cache_lookups_total{result=\"miss\"}");
    let bypass = sample("git_rs_cache_lookups_total{result=\"bypass\"}");
    let fills = sample("git_rs_stage_duration_seconds_count{stage=\"cache_fill\"}");
    let cache = git_rs::cache::Cache::new(4096, 4);
    let first = cache
        .get_or_load("private-repository:private-object", 4, |output| {
            output.copy_from_slice(b"data");
            Ok(())
        })
        .unwrap()
        .unwrap();
    let second = cache
        .get_or_load("private-repository:private-object", 4, |_| {
            panic!("cached bytes must be reused")
        })
        .unwrap()
        .unwrap();
    assert_eq!(&first[..], b"data");
    assert_eq!(&second[..], b"data");
    assert!(Arc::ptr_eq(&first, &second));
    assert!(
        cache
            .get_or_load("too-large", 5, |_| panic!("oversized entry must bypass"))
            .unwrap()
            .is_none()
    );
    assert_eq!(
        sample("git_rs_cache_lookups_total{result=\"hit\"}"),
        hit + 1
    );
    assert_eq!(
        sample("git_rs_cache_lookups_total{result=\"miss\"}"),
        miss + 1
    );
    assert_eq!(
        sample("git_rs_cache_lookups_total{result=\"bypass\"}"),
        bypass + 1
    );
    assert_eq!(
        sample("git_rs_stage_duration_seconds_count{stage=\"cache_fill\"}"),
        fills + 1
    );
    let text = git_rs::metrics::global().render(0, cache.allocated());
    assert!(!text.contains("private-repository"));
    assert!(!text.contains("private-object"));
}

#[test]
fn unwinding_phase_is_observable_without_subprocess_events() {
    let count = sample("git_rs_phase_duration_seconds_count{phase=\"upload\"}");
    let errors = sample("git_rs_phase_errors_total{phase=\"upload\"}");
    let panicked = std::panic::catch_unwind(|| {
        git_rs::metrics::measure::<()>(Metric::Phase(Phase::Upload), || panic!("interrupted phase"))
    });
    assert!(panicked.is_err());
    assert_eq!(
        sample("git_rs_phase_duration_seconds_count{phase=\"upload\"}"),
        count + 1
    );
    assert_eq!(
        sample("git_rs_phase_errors_total{phase=\"upload\"}"),
        errors + 1
    );
    assert_eq!(sample("git_rs_subprocess_errors_total{program=\"git\"}"), 0);
    assert_eq!(
        sample("git_rs_subprocess_errors_total{program=\"other\"}"),
        0
    );
    assert_eq!(
        sample("git_rs_stage_duration_seconds_count{stage=\"process_spawn\"}"),
        0
    );
}

#[test]
fn timing_log_fixture() {
    if std::env::var("GIT_RS_TIMING_FIXTURE").as_deref() != Ok("1") {
        return;
    }
    let _timing_guard = git_rs::metrics::init_timing_logs();
    let service_guard = if std::env::var("GIT_RS_TIMING_BACKPRESSURE").as_deref() == Ok("1") {
        git_rs::metrics::init_service_logs().unwrap()
    } else {
        None
    };
    use git_rs::{
        metrics::{self, RequestTimer, Timer},
        process::Operation,
    };
    use std::io::Write;
    let operation = Operation::new(2);
    operation.enter(|| {
        let mut request = RequestTimer::start(Transport::Ssh);
        std::thread::scope(|scope| {
            scope
                .spawn(|| {
                    operation.enter(|| {
                        let cache = git_rs::cache::Cache::new(4096, 4);
                        let bytes = cache
                            .get_or_load("private-repository:private-object", 4, |output| {
                                output.copy_from_slice(b"data");
                                Ok(())
                            })
                            .unwrap()
                            .unwrap();
                        let digest = metrics::measure(Metric::Stage(Stage::ObjectHash), || {
                            Ok(openssl::sha::sha256(&bytes))
                        })
                        .unwrap();
                        assert_eq!(
                            digest
                                .iter()
                                .map(|byte| format!("{byte:02x}"))
                                .collect::<String>(),
                            "3a6eb0790f39ac87c94f3856b2dd2c5d110e6811602261a9a923d3bb23adc8b7"
                        );
                    })
                })
                .join()
                .unwrap();
        });
        assert!(
            metrics::measure::<()>(Metric::Stage(Stage::RefValidate), || {
                Err(git_rs::invalid("private-ref:private-principal"))
            })
            .is_err()
        );
        drop(Timer::start(Metric::Stage(Stage::GitOutput)));
        operation.cancel();
        Operation::new(1).enter(|| {
            metrics::measure(
                Metric::Stage(Stage::LeaseRelease),
                git_rs::process::check_operation,
            )
            .unwrap();
        });
        request.outcome(Outcome::Success);
    });
    Operation::new(2).enter(|| {
        let mut request = RequestTimer::start(Transport::Http);
        assert!(
            metrics::measure::<()>(Metric::Phase(Phase::Snapshot), || {
                Err(git_rs::invalid("private-sql:private-object"))
            })
            .is_err()
        );
        request.outcome(Outcome::Unauthorized);
    });
    assert!(Operation::current().is_none());
    metrics::measure(Metric::Phase(Phase::Materialize), || Ok(())).unwrap();
    if std::env::var("GIT_RS_TIMING_BACKPRESSURE").as_deref() == Ok("1") {
        use std::fs;
        use std::os::unix::fs::DirBuilderExt;
        // External replacement is a reachable cleanup failure. Exercise the real
        // public RAII owners, not a mocked log call, with the sink already full.
        let root = std::env::temp_dir().join(format!(
            "git-rs-cleanup-{}",
            git_rs::scratch::identifier().unwrap()
        ));
        fs::DirBuilder::new().mode(0o700).create(&root).unwrap();
        let socket_path = root.join("serve.sock");
        let serving = git_rs::serving_socket::ServingSocket::bind(&socket_path).unwrap();
        let moved = root.with_extension("moved");
        fs::rename(&root, &moved).unwrap();
        fs::write(&root, b"replacement prevents traversal to the old socket").unwrap();
        let admission = git_rs::process::Admission::new(1);
        let permit = admission.try_admit().unwrap();
        Operation::new(1).with_interrupt(
            || {},
            || {
                let _permit = permit;
                drop(serving);
                for _ in 0..8192 {
                    assert!(metrics::service_event(
                        metrics::ServiceEvent::LeaseReleaseFailed
                    ));
                    metrics::measure(
                        Metric::Stage(Stage::GitOutput),
                        git_rs::process::check_operation,
                    )
                    .unwrap();
                }
            },
        );
        assert_eq!(admission.active(), 0);
        assert!(admission.try_admit().is_some());
        fs::remove_file(root).unwrap();
        fs::remove_dir_all(moved).unwrap();
        assert!(sample("git_rs_service_logs_dropped_total") > 0);
        assert!(
            sample("git_rs_timing_logs_dropped_total") > 0,
            "the full diagnostic queue must drop records rather than block"
        );
        // Let the parent fill stdout after the test harness startup output. Exit
        // directly after guard destruction so harness output cannot mask a hang.
        // With one test thread, libtest leaves its test-name prefix on this line.
        // Keep the control marker separate from harness output for the parent.
        println!("\ntiming_fixture_ready");
        std::io::stdout().flush().unwrap();
        use std::io::Read;
        std::io::stdin().read_exact(&mut [0]).unwrap();
        drop(_timing_guard);
        drop(service_guard);
        std::process::exit(0);
    }
}

#[test]
fn service_log_fixture() {
    if std::env::var("GIT_RS_SERVICE_LOG_FIXTURE").as_deref() != Ok("1") {
        return;
    }
    let _timings = git_rs::metrics::init_timing_logs();
    let _service = git_rs::metrics::init_service_logs().unwrap();
    use git_rs::metrics::{ServiceEvent::*, service_event};
    for event in [
        HttpOperationFailed,
        SshOperationFailed,
        HttpAcceptFailed,
        HealthAcceptFailed,
        HookRejected,
        HookSocketCleanupFailed,
        ServingSocketCleanupFailed,
        LeaseReleaseFailed,
        BackupCleanupFailed,
        ScratchCleanupFailed,
        MultipartAbortUnconfirmed,
        TerminalFailure,
    ] {
        assert!(service_event(event));
    }
}

#[test]
fn service_diagnostics_have_only_fixed_records_with_or_without_timing_logs() {
    for timings in ["0", "1"] {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "service_log_fixture", "--nocapture"])
            .env("GIT_RS_SERVICE_LOG_FIXTURE", "1")
            .env("GIT_RS_DEBUG_TIMINGS", timings)
            .output()
            .unwrap();
        assert!(output.status.success());
        assert_eq!(
            String::from_utf8(output.stderr).unwrap(),
            concat!(
                "git_rs_error event=http_operation_failed\n",
                "git_rs_error event=ssh_operation_failed\n",
                "git_rs_error event=http_accept_failed\n",
                "git_rs_error event=health_accept_failed\n",
                "git_rs_error event=hook_rejected\n",
                "git_rs_error event=hook_socket_cleanup_failed\n",
                "git_rs_error event=serving_socket_cleanup_failed\n",
                "git_rs_error event=lease_release_failed\n",
                "git_rs_error event=backup_cleanup_failed\n",
                "git_rs_error event=scratch_cleanup_failed\n",
                "git_rs_error event=multipart_abort_unconfirmed\n",
                "git_rs_error event=terminal_failure\n",
            )
        );
    }
}

#[test]
fn blocked_timing_sink_cannot_hold_request_admission() {
    use std::io::{BufRead, BufReader, Write};
    use std::os::{fd::OwnedFd, unix::net::UnixStream};
    use std::process::{Command, Stdio};
    use std::time::Instant;
    fn fill(writer: &mut UnixStream) {
        writer.set_nonblocking(true).unwrap();
        loop {
            match writer.write(&[b'x'; 8192]) {
                Ok(_) => {}
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => break,
                Err(error) => panic!("fill diagnostic sink: {error}"),
            }
        }
        writer.set_nonblocking(false).unwrap();
    }
    let (_unread, mut writer) = UnixStream::pair().unwrap();
    fill(&mut writer);
    let fd: OwnedFd = writer.into();
    let (reader, mut stdout_writer) = UnixStream::pair().unwrap();
    reader
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    let stdout_fd: OwnedFd = stdout_writer.try_clone().unwrap().into();
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "timing_log_fixture", "--nocapture"])
        .env("GIT_RS_TIMING_FIXTURE", "1")
        .env("GIT_RS_TIMING_BACKPRESSURE", "1")
        .env("GIT_RS_DEBUG_TIMINGS", "1")
        .stdin(Stdio::piped())
        .stdout(Stdio::from(stdout_fd))
        .stderr(Stdio::from(fd))
        .spawn()
        .unwrap();
    let mut output = BufReader::new(reader);
    loop {
        let mut line = String::new();
        if !matches!(output.read_line(&mut line), Ok(count) if count > 0) {
            child.kill().unwrap();
            child.wait().unwrap();
            panic!("a blocked diagnostic sink held the request and admission");
        }
        if line.trim() == "timing_fixture_ready" {
            break;
        }
    }
    fill(&mut stdout_writer);
    child.stdin.take().unwrap().write_all(b"x").unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if Instant::now() >= deadline {
            child.kill().unwrap();
            child.wait().unwrap();
            panic!("blocked stdout/stderr prevented diagnostic shutdown");
        }
        std::thread::yield_now();
    };
    assert!(
        status.success(),
        "request must complete even when diagnostic records are discarded"
    );
}

#[test]
fn timing_logs_are_opt_in_correlated_and_exclude_private_values() {
    use std::collections::BTreeMap;
    for enabled in [false, true] {
        let mut child = std::process::Command::new(std::env::current_exe().unwrap());
        child
            .args(["--exact", "timing_log_fixture", "--nocapture"])
            .env("GIT_RS_TIMING_FIXTURE", "1")
            .env_remove("GIT_RS_DEBUG_TIMINGS");
        if enabled {
            child.env("GIT_RS_DEBUG_TIMINGS", "1");
        }
        let output = child.output().unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let stderr = String::from_utf8(output.stderr).unwrap();
        assert!(
            !stderr.contains("private-"),
            "diagnostics must not include values or command arguments"
        );
        let records: Vec<BTreeMap<_, _>> = stderr
            .lines()
            .filter_map(|line| line.strip_prefix("git_rs_timing "))
            .map(|line| {
                line.split_ascii_whitespace()
                    .map(|field| field.split_once('=').unwrap())
                    .collect()
            })
            .collect();
        if !enabled {
            assert!(
                records.is_empty(),
                "timing logs must be disabled by default"
            );
            continue;
        }
        assert_eq!(records.len(), 9, "{stderr}");
        let find = |kind, name| {
            records
                .iter()
                .find(|row| row["kind"] == kind && row["name"] == name)
                .unwrap()
        };
        let first = find("request", "ssh")["operation"];
        let second = find("request", "http")["operation"];
        assert_ne!(first, "0");
        assert_ne!(
            first, second,
            "independent requests require independent IDs"
        );
        assert_ne!(second, "0");
        for (kind, name, outcome) in [
            ("stage", "cache_fill", "success"),
            ("stage", "object_hash", "success"),
            ("stage", "ref_validate", "error"),
            ("stage", "git_output", "error"),
            ("stage", "lease_release", "success"),
            ("request", "ssh", "success"),
        ] {
            let row = find(kind, name);
            assert_eq!(
                row["operation"], first,
                "worker and cleanup spans must retain request context"
            );
            assert_eq!(row["outcome"], outcome);
        }
        assert_eq!(find("phase", "snapshot")["operation"], second);
        assert_eq!(find("phase", "snapshot")["outcome"], "error");
        assert_eq!(find("request", "http")["outcome"], "unauthorized");
        assert_eq!(find("phase", "materialize")["operation"], "0");
        for row in records {
            assert_eq!(row.len(), 8);
            assert_eq!(row["level"], "debug");
            assert!(row["pid"].parse::<u32>().unwrap() > 0);
            let elapsed = row["elapsed_ms"].parse::<f64>().unwrap();
            let duration = row["duration_ms"].parse::<f64>().unwrap();
            assert!(
                elapsed.is_finite()
                    && duration.is_finite()
                    && elapsed >= duration
                    && duration >= 0.0
            );
        }
    }
}

#[test]
fn exposition_retains_legacy_contract_and_adds_rust_phases() {
    let registry = Registry::new();
    registry.observe(
        Metric::Phase(Phase::ReceivePackPrepare),
        Duration::from_millis(2),
        false,
    );
    registry.observe(
        Metric::Phase(Phase::UploadServe),
        Duration::from_millis(3),
        true,
    );
    let text = registry.render(0, 0);
    for expected in [
        "git_rs_phase_duration_seconds_count{phase=\"receive_pack_prepare\"} 1\n",
        "git_rs_phase_errors_total{phase=\"receive_pack_prepare\"} 1\n",
        "git_rs_phase_duration_seconds_sum{phase=\"upload_serve\"} 0.003000000\n",
        "git_rs_phase_duration_seconds_count{phase=\"git\"} 0\n",
        "git_rs_stage_duration_seconds_count{stage=\"process_spawn\"} 0\n",
        "# TYPE git_rs_subprocess_duration_seconds histogram\n",
        "# TYPE git_rs_subprocess_errors_total counter\n",
        "git_rs_subprocess_errors_total{program=\"git\"} 0\n",
        "# HELP git_rs_cache_waiters Callers currently in a single-flight cache wait scope.\n",
        "# TYPE git_rs_cache_waiters gauge\n",
        "git_rs_cache_waiters 0\n",
        "including multipart parts; excludes cache hits and protocol overhead; does not imply object validation or publication.",
        "Completed operations that failed or whose measurement scope ended without success;",
    ] {
        assert!(
            text.contains(expected),
            "missing exposition contract: {expected}"
        );
    }
}

#[test]
fn serving_exposition_has_fixed_cardinality_and_fits_with_full_width_samples() {
    // All values except the wall-clock start time are integers (up to 20
    // digits), or u64 nanoseconds printed as seconds (11 digits + '.' + 9).
    // Reserve extra width for the finite, variable-precision start time.
    let text = Registry::new().render(usize::MAX, usize::MAX);
    let mut series = std::collections::HashSet::new();
    let mut max_bytes = 0;
    for line in text.lines() {
        if line.starts_with('#') {
            max_bytes += line.len() + 1;
        } else {
            let (identity, value) = line.rsplit_once(' ').expect("sample value");
            assert!(series.insert(identity), "duplicate series: {identity}");
            let width = if identity == "git_rs_process_start_time_seconds" {
                32
            } else {
                21
            };
            assert!(value.len() <= width, "sample wider than budget: {identity}");
            max_bytes += identity.len() + width + 2; // separating space and newline
        }
    }
    assert!(series.contains("git_rs_blame_group_reuses_total"));
    for kind in ["fresh", "reused"] {
        let name = format!("git_rs_blame_lineage_extension_steps_total{{kind=\"{kind}\"}}");
        assert!(series.contains(name.as_str()));
    }
    assert_eq!(series.len(), 1051, "serving metric series changed");
    assert!(
        max_bytes <= 96 * 1024,
        "maximum exposition size is {max_bytes} bytes"
    );
}

#[test]
fn cache_wait_fixture() {
    if std::env::var("GIT_RS_CACHE_WAIT_FIXTURE").as_deref() != Ok("1") {
        return;
    }
    use git_rs_core::Control;
    use std::{sync::mpsc, time::Instant};

    // A separate process isolates exact global metric deltas from parallel tests.
    for cancel in [false, true] {
        let cache = git_rs::cache::Cache::new(4096, 4);
        let before = sample("git_rs_cache_wait_duration_seconds_count");
        let fills = sample("git_rs_stage_duration_seconds_count{stage=\"cache_fill\"}");
        let control = Control::new(Instant::now() + Duration::from_secs(10));
        let (started, loading) = mpsc::sync_channel(1);
        let (release, released) = mpsc::sync_channel(1);
        std::thread::scope(|scope| {
            let loader_cache = &cache;
            let loader = scope.spawn(move || {
                loader_cache.get_or_load("private-wait-key", 4, |out| {
                    started.send(()).unwrap();
                    released
                        .recv_timeout(Duration::from_secs(5))
                        .map_err(|_| git_rs::invalid("fixture loader release timed out"))?;
                    out.copy_from_slice(b"data");
                    Ok(())
                })
            });
            loading.recv_timeout(Duration::from_secs(2)).unwrap();
            let waiter = scope.spawn(|| {
                cache.get_or_load_controlled("private-wait-key", 4, &control, |_| {
                    panic!("a waiter must not load or take over the live fill")
                })
            });
            let deadline = Instant::now() + Duration::from_secs(2);
            while sample("git_rs_cache_waiters") != 1 {
                assert!(
                    Instant::now() < deadline,
                    "waiter never entered the real wait scope"
                );
                std::thread::yield_now();
            }
            assert_eq!(sample("git_rs_cache_wait_duration_seconds_count"), before);
            if cancel {
                control.cancel();
                assert!(waiter.join().unwrap().is_err());
                assert_eq!(sample("git_rs_cache_waiters"), 0);
                // The caller's cancellation must leave the actual loader alive.
                assert_eq!(
                    sample("git_rs_stage_duration_seconds_count{stage=\"cache_fill\"}"),
                    fills
                );
                release.send(()).unwrap();
            } else {
                release.send(()).unwrap();
                let bytes = waiter.join().unwrap().unwrap().unwrap();
                assert_eq!(&bytes[..], b"data");
            }
            let bytes = loader.join().unwrap().unwrap().unwrap();
            assert_eq!(&bytes[..], b"data");
        });
        assert_eq!(sample("git_rs_cache_waiters"), 0);
        assert_eq!(
            sample("git_rs_cache_wait_duration_seconds_count"),
            before + 1
        );
        assert_eq!(
            sample("git_rs_stage_duration_seconds_count{stage=\"cache_fill\"}"),
            fills + 1
        );
        assert_eq!(
            &cache
                .get_or_load("private-wait-key", 4, |_| panic!("fill must survive"))
                .unwrap()
                .unwrap()[..],
            b"data"
        );
        assert_eq!(
            sample("git_rs_cache_wait_duration_seconds_count"),
            before + 1
        );
        assert!(
            !git_rs::metrics::global()
                .render(0, cache.allocated())
                .contains("private-wait-key")
        );
    }
}

#[test]
fn actual_singleflight_wait_and_cancel_are_observable_once_per_caller() {
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "cache_wait_fixture", "--nocapture"])
        .env("GIT_RS_CACHE_WAIT_FIXTURE", "1")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}
