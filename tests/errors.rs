//! 调度层需要区分等待、撤权和永久失败。对外错误不得携带原始 URL、路径或服务端文本。
use download_kernel::{
    Error,
    bt::{BtError as Bt, tracker::Failure as Tracker},
    ed2k::Ed2kError as Ed,
    http::HttpError as Http,
    network::{Failure, NetworkError as Net},
};
use std::{
    collections::HashSet,
    fmt::Display,
    io::{self, ErrorKind},
    time::Duration,
};

fn distinct(errors: impl IntoIterator<Item = impl Display>) {
    let mut seen = HashSet::new();
    for error in errors {
        let text = error.to_string();
        assert!(!text.trim().is_empty() && !text.contains(['\r', '\n']));
        assert!(seen.insert(text.clone()), "不同故障共用了同一提示 {text}");
    }
}

#[test]
fn nested_kernel_errors_preserve_actionable_reason_across_protocols() {
    use Error::*;
    let errors = [
        Closed,
        Storage,
        InvalidStore,
        FileChanged,
        NoRuntime,
        Busy,
        Blocked,
        TimedOut,
        UnknownOperation,
        IdExhausted,
        Missing,
        Conflict,
        InvalidInput,
        Paused,
        Draining,
        Deleting,
        Stale,
        Unsupported,
        NotVerified,
        HashConflict,
        SharingStopped,
        Completed,
    ];
    distinct(errors);
    for error in errors {
        let reason = error.to_string();
        assert_eq!(Net::from(error).to_string(), reason);
        assert_eq!(Http::from(error).to_string(), reason);
        assert_eq!(Bt::Kernel(error).to_string(), reason);
        assert_eq!(Ed::Kernel(error).to_string(), reason);
    }
}

#[test]
fn network_failure_and_retry_advice_survive_protocol_wrapping() {
    let errors = [
        Net::Capacity,
        Net::Policy,
        Net::Stale,
        Net::RetryAt(tokio::time::Instant::now()),
        Net::Failed(Failure::Credentials),
    ];
    distinct(errors);
    for error in errors {
        let reason = error.to_string();
        assert_eq!(Bt::from(error).to_string(), reason);
        assert_eq!(Ed::from(error).to_string(), reason);
        assert_eq!(Http::from(error).to_string(), reason);
    }
}

#[test]
fn interruption_and_timeout_are_classified_before_retry() {
    for (kind, bt, ed, http, tracker) in [
        (
            ErrorKind::Interrupted,
            Bt::Cancelled,
            Ed::Cancelled,
            Http::Cancelled,
            Tracker::Cancelled,
        ),
        (
            ErrorKind::TimedOut,
            Bt::Timeout,
            Ed::Timeout,
            Http::Timeout,
            Tracker::Timeout,
        ),
    ] {
        assert_eq!(Bt::from(io::Error::from(kind)), bt);
        assert_eq!(Ed::from(io::Error::from(kind)), ed);
        assert_eq!(Http::from(io::Error::from(kind)), http);
        assert_eq!(Tracker::from(io::Error::from(kind)), tracker);
    }
    assert_eq!(
        Tracker::from(io::Error::from(ErrorKind::WouldBlock)),
        Tracker::Busy
    );
    assert_eq!(Bt::from(Error::Stale), Bt::Cancelled);
    assert_eq!(Ed::from(Error::Stale), Ed::Cancelled);
    assert_eq!(Bt::from(Error::TimedOut), Bt::Timeout);
    assert_eq!(Ed::from(Error::TimedOut), Ed::Timeout);
}

#[test]
fn io_context_with_query_or_path_is_never_rendered_or_logged() {
    let raw = || {
        io::Error::new(
            ErrorKind::ConnectionReset,
            "/private/data?passkey=secret\nserver detail",
        )
    };
    let bt = Bt::from(raw());
    let ed = Ed::from(raw());
    let http = Http::from(raw());
    let tracker = Tracker::from(raw());
    for e in [&bt as &dyn std::error::Error, &ed, &http, &tracker] {
        let log = format!("{e} {e:?}");
        assert!(log.contains("ConnectionReset"));
        for secret in ["/private", "passkey", "secret", "server detail", "\n"] {
            assert!(!log.contains(secret));
        }
        assert!(e.source().is_none());
    }
}

#[test]
fn failed_piece_is_identifiable_and_hybrid_conflict_is_distinct() {
    distinct([
        Bt::Metainfo,
        Bt::Magnet,
        Bt::Identity,
        Bt::MetadataSize,
        Bt::MetadataRejected,
        Bt::Private,
        Bt::Unsupported,
        Bt::Layout,
        Bt::Handshake,
        Bt::Encryption,
        Bt::HandshakeInterrupted,
        Bt::Wire,
        Bt::Proof,
        Bt::Cancelled,
        Bt::Timeout,
        Bt::Integrity(42),
        Bt::HashConflict(42),
    ]);
    distinct([
        Ed::Link,
        Ed::HashSet,
        Ed::Handshake,
        Ed::ServerRejected,
        Ed::BothLowId,
        Ed::NoRoute,
        Ed::Capability,
        Ed::Wire,
        Ed::Unavailable,
        Ed::Compression,
        Ed::Cancelled,
        Ed::Timeout,
        Ed::Integrity(42),
    ]);
    for reason in [
        Bt::Integrity(42).to_string(),
        Bt::HashConflict(42).to_string(),
        Ed::Integrity(42).to_string(),
    ] {
        assert!(reason.contains("42"));
    }
}

#[test]
fn retry_after_preserves_status_and_wait_time_separately_from_framing_errors() {
    let retry = Http::RetryAfter {
        status: 429,
        delay: Duration::from_secs(37),
    };
    distinct([
        Http::Address,
        Http::Policy,
        Http::Redirect,
        Http::Header,
        Http::Encoding,
        Http::Range,
        Http::Incomplete,
        Http::Cancelled,
        Http::Timeout,
        Http::Status(429),
        retry,
    ]);
    let text = retry.to_string();
    assert!(text.contains("429") && text.contains("37"));
}
