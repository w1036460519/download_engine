//! 指标以轮次终态计数，不从日志推断。覆盖丢弃中的 future 及不同阶段的取消。
use super::*;

#[test]
fn queue_timeout_rejection_and_cancellation_are_distinct() {
    let counters = Counters::default();
    let mut queued = Request::queued(&counters, true);
    assert!(!queued.dispatch.was_sent());
    queued.timeout();
    drop(queued);
    let cancelled = Request::queued(&counters, true);
    cancelled.dispatch.written();
    drop(cancelled);
    let mut timeout = Request::queued(&counters, true);
    timeout.dispatch.written();
    timeout.timeout();
    drop(timeout);
    let mut seeding = Request::queued(&counters, false);
    seeding.dispatch.written();
    seeding.rejected();
    drop(seeding);
    let view = counters.snapshot();
    let r = view.requests;
    assert_eq!((r.queued, r.sent, r.pending), (4, 3, 0));
    assert_eq!(
        (r.cancelled, r.unsent, r.timed_out, r.rejected),
        (1, 1, 1, 1)
    );
    assert_eq!(view.rates.response.settled, 2);
    assert_eq!(view.rates.connection.settled, 2);
    assert_eq!(view.rates.download.settled, 1);
    assert_eq!(view.rates.punch.settled, 0);
}

#[test]
fn pending_cancelled_unsent_and_repeated_syn_never_inflate_the_sample() {
    let counters = Counters::default();
    let activity = || {
        let a = Activity::default();
        a.route.set(Path::Initiator).unwrap();
        a
    };
    let a = activity();
    let refused = counters.observe(Some(&a), true);
    refused
        .finish(Err(NetworkError::Capacity.into()))
        .unwrap_err();
    let b = activity();
    let pending = counters.observe(Some(&b), true);
    counters.syn(&b);
    counters.syn(&b);
    let view = counters.snapshot();
    assert_eq!((view.initiator.syn_sent, view.initiator.pending), (1, 1));
    assert_eq!(
        (view.rates.connection.settled, view.rates.punch.settled),
        (1, 0)
    );
    drop(pending);
    let c = activity();
    let failed = counters.observe(Some(&c), true);
    counters.syn(&c);
    failed.finish(Err(BtError::Handshake)).unwrap_err();
    let d = activity();
    let open = counters.observe(Some(&d), true);
    counters.syn(&d);
    counters.connected(&d);
    let view = counters.snapshot();
    assert_eq!(
        (
            view.initiator.pending,
            view.initiator.cancelled,
            view.initiator.observing
        ),
        (0, 1, 1)
    );
    assert_eq!(
        view.rates.punch,
        Sample {
            successes: 1,
            settled: 2
        }
    );
    assert_eq!(
        view.rates.connection,
        Sample {
            successes: 1,
            settled: 3
        }
    );
    assert_eq!(
        view.rates.download,
        Sample {
            successes: 0,
            settled: 2
        }
    );
    drop(open);
    let next = counters.snapshot();
    assert_eq!(next.rates, view.rates);
    assert_eq!(
        (next.initiator.observing, next.initiator.download_cancelled),
        (0, 2)
    );
    assert_eq!(next.initiator.failures.capacity, 1);
    assert_eq!(next.initiator.failures.identity, 1);
    assert!(next.sequence > view.sequence);
    assert_eq!(next.run, view.run);
}

#[test]
fn metadata_cancellation_and_new_engine_do_not_reuse_counts() {
    let counters = Counters::default();
    drop(counters.metadata());
    counters
        .metadata()
        .finish::<()>(Err(BtError::Identity))
        .unwrap_err();
    let m = counters.snapshot().metadata;
    assert_eq!(
        (m.attempts, m.pending, m.cancelled, m.failures.identity),
        (2, 0, 1, 1)
    );
    let other = Counters::default().snapshot();
    assert_eq!(other.metadata, Metadata::default());
    assert_eq!(other.sequence, 1);
}
