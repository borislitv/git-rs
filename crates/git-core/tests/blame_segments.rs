#[path = "support/blame_fixture.rs"]
mod fixture;

use fixture::{Fixture, control, render};
use git_rs_core::blame::{
    BlameError, CompletedUse, MAX_BODY_BYTES,
    segments::{Endpoint, LocalSegmentRun},
};
use git_rs_core::{BlameOptions, BlameRequest, CapacityBudget, Control, Porcelain, StopReason};
use gix_object::Kind;

#[test]
fn zero_context_shared_tail_matches_native_blame() {
    use git_rs_core::blame::lineage::Replay;
    let path = b"notes";
    let mut repo = Fixture::new();
    for (size, lf) in [(1023, true), (1024, true), (1025, true), (2048, false)] {
        // A repeated heading can be attributed to either end of the insert.
        // Vary only the amount of identical text following the edit.
        let mut tail = b"\nheading\n\n".to_vec();
        tail.resize(size - usize::from(lf), b'z');
        if lf {
            tail.push(b'\n');
        }
        let parent = [b"old\nintro\nfirst\nsecond\nthird".as_slice(), &tail].concat();
        let child = [
            b"new\nintro\nfirst\nsecond\nthird\nheading\n\nextra\nlast".as_slice(),
            &tail,
        ]
        .concat();
        let base = repo.commit(&[(path, &parent, "100644")], &[], 1, b"base\n", None);
        let tip = repo.commit(&[(path, &child, "100644")], &[base], 2, b"insert\n", None);
        let expected = repo.native(tip, path);
        let budget = CapacityBudget::new(32 << 20);
        let control = control();
        let session = repo.session(budget.clone(), control.clone());
        let req = BlameRequest { commit: &tip, path };
        let block = session.lineage_block(req, 2).unwrap().unwrap();
        let mut replay = Replay::new(tip.as_slice().try_into().unwrap(), &control, &budget);
        assert_eq!(replay.authenticated(block.bytes()).unwrap(), None);
        let actual = replay.render(&session, req, MAX_BODY_BYTES).unwrap();
        assert!(
            actual.chunks().flatten().copied().eq(expected),
            "tail={size}, lf={lf}"
        );
    }
}

#[test]
fn short_lineage_can_render_beyond_the_index_budget() {
    use git_rs_core::blame::lineage::Replay;
    let mut repo = Fixture::new();
    let path = b"rows";
    // A compact origin expands its summary once per output line.
    let rows = b"x\n".repeat(32_768);
    let summary = vec![b's'; 8192];
    let tip = repo.commit(&[(path, &rows, "100644")], &[], 1, &summary, None);
    let budget = CapacityBudget::new(384 << 20);
    let control = control();
    let session = repo.session(budget.clone(), control.clone());
    let req = BlameRequest { commit: &tip, path };
    let block = session.lineage_block(req, 1).unwrap().unwrap();
    let mut replay = Replay::new(tip.as_slice().try_into().unwrap(), &control, &budget);
    assert_eq!(replay.authenticated(block.bytes()).unwrap(), None);
    let options = BlameOptions::default()
        .with_output_limit(512 << 20)
        .unwrap();
    let actual = replay
        .render(&session, req, options.output_limit())
        .unwrap();
    assert!(actual.len() > MAX_BODY_BYTES as u64);
    assert!(actual.chunks().last().unwrap().ends_with(b"\tx\n"));
}

#[test]
fn shared_window_handles_shifts_long_lines_and_memory_pressure() {
    use git_rs_core::blame::lineage::{BLOCK_LIMIT, Replay};
    let path = b"rows";
    let mut repo = Fixture::new();
    let mut tip = None;
    let mut rows: Vec<_> = (0..4096)
        .map(|id| format!("row {id}\r\n").into_bytes())
        .collect();
    rows.insert(11, [vec![b'x'; 8207], vec![b'\n']].concat());
    for step in 1..=12 {
        match step {
            2 => rows.insert(9, b"row 12\r\n".to_vec()),
            3 => rows[12][8206] = b'y',
            4 => rows[42] = b"row 43\r\n".to_vec(),
            5 => {
                rows.remove(2);
            }
            6 => rows[100..155].reverse(),
            8 => rows.last_mut().unwrap().truncate(5),
            9 => rows.insert(0, b"prefix\n".to_vec()),
            10 => rows[12][8206] = b'x',
            11 => rows[18] = b"\n".to_vec(),
            _ => (),
        }
        tip = Some(repo.commit(
            &[(path, &rows.concat(), "100644")],
            tip.as_slice(),
            step,
            b"edit\n",
            None,
        ));
    }
    let tip = tip.unwrap();
    let req = BlameRequest { commit: &tip, path };
    let tight = CapacityBudget::new(BLOCK_LIMIT + (256 << 10));
    let session = repo.session(tight.clone(), control());
    assert!(matches!(
        session.lineage_block(req, 64),
        Err(BlameError::Capacity(_))
    ));
    drop(session);
    assert_eq!(tight.used(), 0);

    let expected = repo.native(tip, path);
    let budget = CapacityBudget::new(64 << 20);
    let control = control();
    {
        let session = repo.session(budget.clone(), control.clone());
        let block = session.lineage_block(req, 64).unwrap().unwrap();
        assert_eq!(block.steps(), 12);
        let mut replay = Replay::new(tip.as_slice().try_into().unwrap(), &control, &budget);
        assert_eq!(replay.authenticated(block.bytes()).unwrap(), None);
        let actual = replay.render(&session, req, MAX_BODY_BYTES).unwrap();
        assert!(actual.chunks().flatten().copied().eq(expected));
    }
    assert_eq!(budget.used(), 0);
}

#[test]
fn compact_spans_match_git_at_historical_tips() {
    use git_rs_core::blame::lineage::{LocalSpan, Replay};
    let path = b"file with spaces";
    let mut repo = Fixture::new();
    let mut history = Vec::new();
    let mut lines = vec![b"a\n".as_slice(), b"a\n", b"\n", b"x\r\n", b"x\r\n", b"b\n"];
    let mut state = 0x361b7u32;
    for i in 0..53 {
        state = state.wrapping_mul(1664525).wrapping_add(1013904223);
        let pos = state as usize % lines.len();
        match i % 7 {
            1 => {
                lines.remove(pos);
            }
            2 => lines.insert(pos, b"a\n"),
            3 => lines.reverse(),
            4 => lines.insert(pos, b"\n"),
            5 => lines[pos] = b"x\r\n",
            _ => (),
        }
        let mut data = if i == 0 || i == 18 {
            Vec::new()
        } else {
            lines.concat()
        };
        if i % 5 == 2 {
            data.extend_from_slice(b"end");
        }
        let mode = if i % 2 == 0 { "100644" } else { "100755" };
        let id = repo.commit(
            &[(path, &data, mode)],
            history.last().map(std::slice::from_ref).unwrap_or_default(),
            i + 1,
            b"edit\n",
            None,
        );
        history.push(id);
    }
    let budget = CapacityBudget::new(96 << 20);
    let control = control();
    let session = repo.session(budget.clone(), control.clone());
    for (i, tip) in history.iter().enumerate() {
        let expected = repo.native(*tip, path);
        let request = BlameRequest { commit: tip, path };
        let mut certs = Vec::new();
        let mut start = *tip;
        loop {
            let mut span = LocalSpan::new(start.as_slice().try_into().unwrap(), &budget).unwrap();
            for _ in 0..3 {
                let block = session
                    .lineage_block(
                        BlameRequest {
                            commit: &start,
                            path,
                        },
                        1 + i % 6,
                    )
                    .unwrap()
                    .unwrap();
                span.push(&block, &control).unwrap();
                let Some(next) = block.next() else {
                    break;
                };
                start = next.commit.into();
            }
            let cert = span.compact(&control).unwrap();
            let done = cert.next().is_none();
            certs.push(cert);
            if done {
                break;
            }
        }
        let mut replay = Replay::new(tip.as_slice().try_into().unwrap(), &control, &budget);
        for cert in &certs {
            assert_eq!(replay.authenticated(cert.bytes()).unwrap(), cert.next());
        }
        assert_eq!(replay.steps(), i + 1);
        let actual: Vec<u8> = replay
            .render(&session, request, MAX_BODY_BYTES)
            .unwrap()
            .chunks()
            .flatten()
            .copied()
            .collect();
        assert!(
            actual == expected,
            "different attribution at {i}: {:?} vs {:?}",
            String::from_utf8_lossy(&actual),
            String::from_utf8_lossy(&expected)
        );
    }
    drop(session);
    assert_eq!(budget.used(), 0);
}

#[test]
fn compact_lineage_counts_the_open_parent_and_caps_all_frames_together() {
    use git_rs_core::blame::lineage::Replay;

    // An empty-file projection has no rows, even across a long unchanged
    // history. Exercise the parser's bounds without constructing that graph.
    let frame = |start: u8, parent: u8, steps: u32| {
        let mut bytes = [0; 96];
        bytes[..4].copy_from_slice(b"GLP1");
        bytes[4..24].fill(start);
        bytes[24..44].fill(3);
        bytes[48..68].fill(parent);
        if parent != 0 {
            bytes[68..88].fill(3);
        }
        bytes[92..].copy_from_slice(&steps.to_be_bytes());
        bytes
    };
    let prefix = frame(1, 2, 1_000_000);
    let root = frame(2, 0, 1);
    let extra = frame(2, 0, 2);
    let budget = CapacityBudget::new(1 << 20);
    let control = control();
    let mut limits = BlameOptions::default()
        .with_commit_limit(1_000_001)
        .unwrap()
        .read_limits();
    let start = [1; 20];
    assert!(
        Replay::new(start, &control, &budget)
            .authenticated(&prefix)
            .is_err()
    );
    let mut replay = Replay::with_limits(start, &control, &budget, limits);
    let link = replay.authenticated(&prefix).unwrap().unwrap();
    assert_eq!(link.commit, [2; 20]);
    assert!(replay.authenticated(&root).unwrap().is_none());
    assert_eq!(replay.steps(), 1_000_001);
    let mut replay = Replay::with_limits(start, &control, &budget, limits);
    replay.authenticated(&prefix).unwrap();
    assert!(replay.authenticated(&extra).is_err());
    limits.max_graph_edges = 999_999;
    assert!(
        Replay::with_limits(start, &control, &budget, limits)
            .authenticated(&prefix)
            .is_err()
    );
    limits.max_graph_objects = usize::MAX;
    limits.max_graph_edges = usize::MAX;
    let excessive = frame(1, 0, 8_000_001);
    assert!(
        Replay::with_limits(start, &control, &budget, limits)
            .authenticated(&excessive)
            .is_err()
    );
}

#[test]
fn physical_lineage_charges_the_open_parent_but_not_the_terminal_marker() {
    use git_rs_core::SnapshotSession;
    let mut repo = Fixture::new();
    let path = b"rows";
    let root = repo.commit(&[(path, b"a\n", "100644")], &[], 1, b"root\n", None);
    let tip = repo.commit(&[(path, b"b\n", "100644")], &[root], 2, b"edit\n", None);
    let budget = CapacityBudget::new(64 << 20);
    let open = |objects| {
        let provider = repo.provider();
        let identity = provider.identity.clone();
        let mut limits = BlameOptions::default().read_limits();
        limits.max_graph_objects = objects;
        limits.max_graph_edges = 1;
        SnapshotSession::open(provider, &identity, control(), budget.clone(), limits).unwrap()
    };
    let request = BlameRequest { commit: &tip, path };
    assert!(matches!(
        open(1).lineage_block(request, 1),
        Err(BlameError::WorkLimit)
    ));
    let base = BlameRequest {
        commit: &root,
        path,
    };
    let terminal = open(1).lineage_block(base, 1).unwrap().unwrap();
    assert!(terminal.next().is_none());
    let block = open(2).lineage_block(request, 1).unwrap().unwrap();
    assert_eq!(block.next().unwrap().commit.as_slice(), root.as_slice());
    drop((terminal, block));
    assert_eq!(budget.used(), 0);
}

#[test]
fn physical_suffix_joins_only_the_matching_compact_base_within_the_job_limits() {
    use git_rs_core::SnapshotSession;
    use git_rs_core::blame::lineage::{LocalSpan, Replay};
    let mut repo = Fixture::new();
    let path = b"rows";
    let root = repo.commit(&[(path, b"a\nb\n", "100644")], &[], 1, b"root\n", None);
    let base = repo.commit(&[(path, b"a\nc\n", "100644")], &[root], 2, b"edit\n", None);
    let tip = repo.commit(
        &[(path, b"line\na\nc\n", "100755")],
        &[base],
        3,
        b"add\n",
        None,
    );
    let budget = CapacityBudget::new(64 << 20);
    let control = control();
    {
        let session = repo.session(budget.clone(), control.clone());
        let mut span = LocalSpan::new(base.as_slice().try_into().unwrap(), &budget).unwrap();
        let old = session
            .lineage_block(
                BlameRequest {
                    commit: &base,
                    path,
                },
                2,
            )
            .unwrap()
            .unwrap();
        span.push(&old, &control).unwrap();
        let certificate = span.compact(&control).unwrap();
        let request = BlameRequest { commit: &tip, path };
        let suffix = session.lineage_block(request, 1).unwrap().unwrap();
        let prefix = || {
            let mut r = Replay::new(tip.as_slice().try_into().unwrap(), &control, &budget);
            let link = r.authenticated(suffix.bytes()).unwrap().unwrap();
            assert_eq!(link.commit.as_slice(), base.as_slice());
            r
        };
        // Joining commit, blob and line count.
        for offset in [4, 24, 47] {
            let mut bad = certificate.bytes().to_vec();
            bad[offset] ^= 1;
            assert!(prefix().authenticated(&bad).is_err());
        }
        let compose = || {
            let mut r = prefix();
            assert!(r.authenticated(certificate.bytes()).unwrap().is_none());
            assert_eq!(r.steps(), 3);
            r
        };
        let mut limits = BlameOptions::default().read_limits();
        limits.max_graph_edges = 1;
        let tight = SnapshotSession::open(
            repo.provider(),
            session.identity(),
            control.clone(),
            budget.clone(),
            limits,
        )
        .unwrap();
        assert!(compose().render(&tight, request, MAX_BODY_BYTES).is_err());
        let expected = repo.native(tip, path);
        let selection = (1, u32::MAX);
        let headers = compose()
            .groups(&session, request, selection, MAX_BODY_BYTES)
            .unwrap()
            .header_bytes();
        assert!(matches!(
            compose().groups(&session, request, selection, headers as usize - 1),
            Err(BlameError::OutputTooLarge)
        ));
        assert!(matches!(
            compose().render(&session, request, expected.len() - 1),
            Err(BlameError::OutputTooLarge)
        ));
        let body = compose().render(&session, request, expected.len()).unwrap();
        assert!(body.chunks().flatten().copied().eq(expected));
        let pending = compose();
        control.cancel();
        assert!(matches!(
            pending.render(&session, request, MAX_BODY_BYTES),
            Err(BlameError::Stopped(StopReason::Cancelled))
        ));
    }
    assert_eq!(budget.used(), 0);
}

#[test]
fn independent_segments_match_flat_and_native_porcelain() {
    let mut repo = Fixture::new();
    let path = b"raw-\xff";
    let history: &[&[u8]] = &[
        b"start\nrepeat\nrepeat\nanchor\nold-a\nold-b\nold-c\nend\n",
        b"start\nrepeat\nrepeat\nanchor\nnew-a\nnew-b\nnew-c\nend\n",
        b"inserted\nstart\nrepeat\nanchor\nnew-a\nintervening\nnew-b\nnew-c\nend\n",
        b"inserted\nstart\nrepeat\nanchor\nnew-a\nnew-b\nchanged\nend\ntail",
    ];
    let mut points: Vec<Endpoint> = Vec::new();
    for (index, bytes) in history.iter().enumerate() {
        let blob = repo.insert(Kind::Blob, bytes);
        let parents: Vec<_> = points
            .last()
            .map(|point| point.commit)
            .into_iter()
            .collect();
        let commit = repo.commit(
            &[(path, bytes, "100644")],
            &parents,
            (index + 1) as u32,
            b"edit\n",
            None,
        );
        points.push(Endpoint { commit, blob });
    }
    let tip = points[3].commit;
    let budget = CapacityBudget::new(64 * 1024 * 1024);
    let control = control();
    let options = BlameOptions::default();
    let expected = repo.native(tip, path);
    assert_eq!(render(&repo, tip, path, &options), expected);

    let request = BlameRequest { commit: &tip, path };
    let session = repo.session(budget.clone(), control.clone());
    for width in [1, 2, 3, 4, 64] {
        let mut records = Vec::new();
        let mut start = tip;
        loop {
            let block = session
                .lineage_block(
                    BlameRequest {
                        commit: &start,
                        path,
                    },
                    width,
                )
                .unwrap()
                .unwrap();
            records.push(block.bytes().to_vec());
            let Some(link) = block.next() else { break };
            start = link.commit.into();
        }
        let mut replay = git_rs_core::blame::lineage::Replay::new(
            tip.as_slice().try_into().unwrap(),
            &control,
            &budget,
        );
        for record in &records {
            replay.authenticated(record).unwrap();
        }
        let recovered = replay
            .render(&session, request, options.output_limit())
            .unwrap();
        assert_eq!(
            recovered.chunks().flatten().copied().collect::<Vec<_>>(),
            expected,
            "lineage width {width}"
        );
        let mut bad = git_rs_core::blame::lineage::Replay::new(
            tip.as_slice().try_into().unwrap(),
            &control,
            &budget,
        );
        assert!(
            bad.authenticated(&records[0][..records[0].len() - 1])
                .is_err()
        );
    }
    let bad = Endpoint {
        commit: points[2].commit,
        blob: points[1].blob,
    };
    assert!(
        session
            .summarize_blame_segment(request, Some(bad), &options)
            .unwrap()
            .is_none()
    );
    let tiny_budget = CapacityBudget::new(1);
    let tiny = repo.session(tiny_budget.clone(), control.clone());
    assert!(matches!(
        tiny.summarize_blame_segment(request, Some(points[2]), &options),
        Err(BlameError::Capacity(_))
    ));
    drop(tiny);
    assert_eq!(tiny_budget.used(), 0);
    let [young, middle, tail] = std::thread::scope(|scope| {
        let spawn = |start: Endpoint, end| {
            let worker = repo.session(budget.clone(), control.clone());
            let options = &options;
            scope.spawn(move || {
                worker
                    .summarize_blame_segment(
                        BlameRequest {
                            commit: &start.commit,
                            path,
                        },
                        end,
                        options,
                    )
                    .unwrap()
                    .expect("eligible linear interval")
            })
        };
        let young = spawn(points[3], Some(points[2]));
        let middle = spawn(points[2], Some(points[1]));
        let tail = spawn(points[1], None);
        [
            young.join().unwrap(),
            middle.join().unwrap(),
            tail.join().unwrap(),
        ]
    });
    assert!(
        session
            .compose_blame_segments(&young, &tail, &options)
            .unwrap()
            .is_none()
    );
    let mut tuning = options.tuning();
    tuning.reuse_line_tokens = !tuning.reuse_line_tokens;
    assert!(
        session
            .compose_blame_segments(&young, &middle, &BlameOptions::native_root(tuning))
            .unwrap()
            .is_none()
    );
    let front = session
        .compose_blame_segments(&young, &middle, &options)
        .unwrap()
        .expect("first join");
    let complete = session
        .compose_blame_segments(&front, &tail, &options)
        .unwrap()
        .expect("second join");
    let result = session
        .finish_blame_segments(complete, request, &options)
        .unwrap()
        .expect("complete joined blame");
    assert_eq!(result.completed_use(), CompletedUse::NotRequested);
    let body = Porcelain::encode_complete(&result, &control, &budget, MAX_BODY_BYTES).unwrap();
    let actual = body.chunks().flatten().copied().collect::<Vec<_>>();
    // Clipping drops new-c, and deleting the intervening line must join two
    // fragments of the same older source group into one two-line group.
    let group = format!("{} 5 5 2\n", points[1].commit);
    assert!(
        expected
            .windows(group.len())
            .any(|window| window == group.as_bytes())
    );
    assert_eq!(
        String::from_utf8_lossy(&actual),
        String::from_utf8_lossy(&expected),
        "segment porcelain differs from native"
    );
    assert_eq!(actual, expected);
    drop((body, result, front, tail));
    let mut local = LocalSegmentRun::default();
    assert!(local.append_segment(&session, young, &options).unwrap());
    assert!(local.append_segment(&session, middle, &options).unwrap());
    drop(session);

    let renewed = Control::new(control.deadline());
    let session = repo.session(budget.clone(), renewed.clone());
    let tail_request = BlameRequest {
        commit: &points[1].commit,
        path,
    };
    let piece = session
        .summarize_blame_segment(tail_request, None, &options)
        .unwrap()
        .unwrap();
    assert!(local.append_segment(&session, piece, &options).unwrap());
    let result = local.finish(&session, request, &options).unwrap().unwrap();
    let body = Porcelain::encode_complete(&result, &renewed, &budget, MAX_BODY_BYTES).unwrap();
    assert!(body.chunks().flatten().eq(expected.iter()));
    drop((body, result));

    let foreign = repo.session(budget.clone(), control);
    let piece = foreign
        .summarize_blame_segment(request, None, &options)
        .unwrap()
        .unwrap();
    assert!(
        !LocalSegmentRun::default()
            .append_segment(&session, piece, &options)
            .unwrap()
    );
    drop((foreign, session));
    assert_eq!(budget.used(), 0);
}

#[test]
fn bounded_rename_declines_and_cancellation_is_an_error() {
    let mut repo = Fixture::new();
    let bytes = b"unmodified contents\n";
    let blob = repo.insert(Kind::Blob, bytes);
    let base = repo.commit(&[(b"old", bytes, "100644")], &[], 1, b"base\n", None);
    let tip = repo.commit(&[(b"new", bytes, "100644")], &[base], 2, b"rename\n", None);
    let budget = CapacityBudget::new(64 * 1024 * 1024);
    let control = control();
    let session = repo.session(budget.clone(), control.clone());
    let options = BlameOptions::default();
    let request = BlameRequest {
        commit: &tip,
        path: b"new",
    };
    let end = Some(Endpoint { commit: base, blob });
    assert!(
        session
            .summarize_blame_segment(request, end, &options)
            .unwrap()
            .is_none()
    );
    control.cancel();
    assert!(matches!(
        session.summarize_blame_segment(request, end, &options),
        Err(BlameError::Stopped(StopReason::Cancelled))
    ));
    drop(session);
    assert_eq!(budget.used(), 0);
}
