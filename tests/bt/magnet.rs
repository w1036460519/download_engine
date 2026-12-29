//! 磁力解析与任务生命周期。临时库在解析期没有任何文件授权。
use super::*;
use download_kernel::{
    Error,
    bt::{Magnet, MagnetTask, Metadata},
};
use sha2::Sha256;
#[path = "magnet/wire.rs"]
pub(super) mod wire;

fn uri(raw: &[u8]) -> String {
    format!("magnet:?xt=urn:btih:{}", hex::encode(Sha1::digest(raw)))
}

pub(super) async fn add(f: &Fixture, uri: &str, paused: bool) -> MagnetTask {
    Magnet::parse(uri)
        .unwrap()
        .add(&f.h, f.dir.path(), paused)
        .await
        .unwrap()
}

pub(super) async fn resolve(seed: &Task, pending: &MagnetTask) -> Metadata {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a = l.local_addr().unwrap();
    let deadline = Instant::now() + TIME;
    let (server, metadata) = tokio::join!(
        async {
            let (socket, _) = timeout(TIME, l.accept()).await.unwrap().unwrap();
            seed.accept(socket, mse::required(), deadline).await
        },
        pending.fetch(
            a,
            Config {
                peer_id: THEIR,
                expected_peer: Some(OUR),
                ..mse::required()
            },
            deadline
        )
    );
    let metadata = metadata.unwrap();
    server.unwrap();
    metadata
}

#[test]
fn topics_names_hints_and_selection_are_bounded() {
    let xt = "urn:btih:ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";
    let m = Magnet::parse(&format!("MAGNET:?xt={xt}&xt=urn:btih:abcdefghijklmnopqrstuvwxyz234567&dn=A%2BB+%E4%B8%AD&tr=udp%3A%2F%2Fexample.org%3A80&x.pe=%5B%3A%3A1%5D%3A6001")).unwrap();
    assert_eq!(
        hex::encode(m.identity().sha1().unwrap()),
        "00443214c74254b635cf84653a56d7c675be77df"
    );
    assert_eq!(m.display_name(), Some("A+B 中"));
    assert_eq!(m.trackers()[0].port(), Some(80));
    assert_eq!(
        m.peers(),
        &["[::1]:6001".parse::<std::net::SocketAddr>().unwrap()]
    );
    let h = "01".repeat(32);
    let both = Magnet::parse(&format!("magnet:?xt={xt}&xt=urn%3Abtmh%3A1220{h}")).unwrap();
    assert_eq!(both.identity(), m.identity());
    let reversed = Magnet::parse(&format!("magnet:?xt=urn:btmh:1220{h}&xt={xt}")).unwrap();
    assert_eq!(reversed.identity(), m.identity());
    let full = Magnet::parse(&format!("magnet:?xt=urn:btmh:1220{h}&xt=urn:btih:bad")).unwrap();
    assert_eq!(full.identity().sha256(), Some([1; 32]));
    for s in [
        "xt=foo",
        "xt=urn:btmh:1220abcd",
        "xt=urn:btih:000",
        "so=4-3",
        "so=0-18446744073709551615",
        "so=,,",
    ] {
        let link = if s.starts_with("xt=") {
            format!("magnet:?{s}")
        } else {
            format!("magnet:?xt={xt}&{s}")
        };
        assert!(matches!(Magnet::parse(&link), Err(BtError::Magnet)), "{s}");
    }
    let conflict = format!("magnet:?xt={xt}&xt=urn:btih:{}", "02".repeat(20));
    assert!(matches!(Magnet::parse(&conflict), Err(BtError::Magnet)));
}

#[test]
fn pasted_magnet_retains_usable_hints_including_ipv6_and_skips_missing_udp_ports() {
    let mut link = format!("{}&dn=33", uri(b"info"));
    for i in 0..32 {
        link.push_str(&format!(r"&tr=http\://t{i}.example\.org:2086/announce"));
    }
    link.push_str(r"&tr=https\://example.org/announce");
    for i in 0..3 {
        link.push_str(&format!(r"&tr=udp\://t{i}.example.org/announce"));
    }
    for i in 1..=37 {
        link.push_str(&format!(r"&tr=udp\://[2001:db8::{i}]\:451/announce"));
    }
    link.push('\u{a0}');
    let m = Magnet::parse(&link).unwrap();
    assert_eq!(
        m.identity().sha1().unwrap().as_slice(),
        Sha1::digest(b"info").as_slice()
    );
    assert!(m.identity().sha256().is_none());
    assert_eq!(m.display_name(), Some("33"));
    assert_eq!(m.trackers().len(), 70);
    assert_eq!(
        m.trackers()[0].as_str(),
        "http://t0.example.org:2086/announce"
    );
    assert_eq!(m.trackers()[32].scheme(), "https");
    assert_eq!(
        m.trackers()[69].as_str(),
        "udp://[2001:db8::37]:451/announce"
    );
}

#[test]
fn pasted_tracker_repair_preserves_parameters_and_authority_checks() {
    let base = uri(b"info");
    let m = Magnet::parse(&format!(
        r"{base}&dn=A\:&tr=https\://example.org/a?token=one%252Btwo\:&tr=https://example.org/a?token=one%252Btwo\:"
    )).unwrap();
    assert_eq!(m.display_name(), Some(r"A\:"));
    assert_eq!(m.trackers().len(), 1);
    assert_eq!(m.trackers()[0].query(), Some(r"token=one%2Btwo\:"));
    for tr in [
        r"http\://a:b@example.org",
        r"udp\://host:0",
        r"http%5C://example.org",
    ] {
        let parsed = Magnet::parse(&format!("{base}&tr={tr}")).unwrap();
        assert!(parsed.trackers().is_empty());
    }
}

#[test]
fn malformed_hints_do_not_poison_other_magnet_fields() {
    let base = uri(b"info");
    let clean = format!("{base}&dn=ok&tr=udp://example.org:80&x.pe=127.0.0.1:6001&so=1-2");
    let pasted = format!(
        "magnet:?dn=%XX&dn=%00&dn=%FF&tr=%FF&x.pe=127.0.0.1:0&{}&tr=unce",
        &clean["magnet:?".len()..]
    );
    let saved = download_kernel::link::parse(&pasted).unwrap().address;
    assert_eq!(saved, clean);
    let parsed = Magnet::parse(&pasted).unwrap();
    assert_eq!(parsed.display_name(), Some("ok"));
    assert_eq!(parsed.trackers().len(), 1);
    assert_eq!(parsed.peers().len(), 1);
    assert!(Magnet::parse("magnet:?dn=ok&tr=unce").is_err());
}

#[test]
fn salvage_valid_topics_and_selection_items_in_any_order() {
    let base = uri(b"sample");
    let v2 = format!("urn:btmh:1220{}", "01".repeat(32));
    let raw = format!(
        "magnet:?xt=urn:btih:bad&{}&xt=urn:btmh:1220ff&xt={v2}&xt=%FF&so=bad&so=0,,%FF%2C3-5%2c8-2&so=%37&dn=ok",
        &base[8..]
    );
    let expected = format!("{base}&xt={v2}&so=0,3-5&so=7&dn=ok");
    let saved = download_kernel::link::parse(&raw).unwrap().address;
    assert_eq!(saved, expected);
    assert_eq!(download_kernel::link::parse(&saved).unwrap().address, saved);
    assert!(Magnet::parse(&format!("{base}&so=bad&so=%FF")).is_err());
    assert!(Magnet::parse(&format!("{base}&xt=urn:btih:{}", "00".repeat(20))).is_ok());
    assert!(Magnet::parse("magnet:?xt=%FF&xt=urn:btih:bad").is_err());
}

#[test]
fn magnet_keeps_separate_bounds_for_trackers_and_peers() {
    let mut link = uri(b"info");
    link.push_str("&tr=udp://no-port&tr=http://example.org/?peer_id=ignored");
    for i in 1..=512 {
        link.push_str(&format!(
            "&tr=udp://EXAMPLE.ORG:{i}&tr=udp://example.org:{i}"
        ));
    }
    for i in 1..=64 {
        link.push_str(&format!("&x.pe=127.0.0.1:{i}"));
    }
    let parsed = Magnet::parse(&link).unwrap();
    assert_eq!(parsed.trackers().len(), 512);
    assert_eq!(parsed.trackers().last().unwrap().port(), Some(512));
    let more = Magnet::parse(&format!("{link}&tr=udp://example.org:513&dn=end")).unwrap();
    assert_eq!(more.trackers(), parsed.trackers());
    assert_eq!(more.display_name(), Some("end"));
    let more = Magnet::parse(&format!("{link}&x.pe=127.0.0.1:65&dn=end")).unwrap();
    assert_eq!(more.peers(), parsed.peers());
    assert_eq!(more.display_name(), Some("end"));
    assert!(matches!(
        Magnet::parse(&format!("{link}&dn={}", "x".repeat(65536))),
        Err(BtError::Magnet)
    ));
}

#[tokio::test]
async fn duplicate_and_restart_preserve_pause_then_install_layout_in_place() {
    let data = mse::content();
    let a = Fixture::new().await;
    let seed = mse::seed(&a, &data).await;
    let meta = single(&data, 16384);
    let link = uri(&meta[7..meta.len() - 1]);
    let b = Fixture::new().await;
    let task = add(&b, &link, true).await;
    let id = task.id();
    assert_eq!(add(&b, &link, false).await.id(), id);
    assert_eq!(b.h.snapshot(id).await.unwrap().task.selected_size, None);
    let denied = task
        .fetch(
            "127.0.0.1:1".parse().unwrap(),
            config(),
            Instant::now() + TIME,
        )
        .await;
    assert!(matches!(denied, Err(BtError::Kernel(Error::Paused))));
    assert_eq!(b.h.network().usage().recent_dials, 0);
    let b = Fixture::open(b.close().await).await;
    let pending = add(&b, &link, false).await;
    assert_eq!(pending.id(), id);
    assert!(b.h.snapshot(id).await.unwrap().task.paused);
    b.h.submit(Command::Resume(Target::Task(id)))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    let metadata = resolve(&seed, &pending).await;
    assert_eq!(metadata.metainfo(), meta);
    assert!(!b.dir.path().join("out").exists());
    assert_eq!(b.h.bandwidth().usage(Scope::Direction(Down)).transferred, 0);
    let entry = b.selected("out", data.len() as u64);
    let bound = pending
        .bind(metadata.into_torrent(), vec![entry.clone()])
        .await
        .unwrap();
    assert_eq!(bound.id(), id);
    transfer_between(&seed, &bound, &b.h).await;
    assert_eq!(fs::read(b.dir.path().join("out")).unwrap(), data);
    let b = Fixture::open(b.close().await).await;
    let pending = add(&b, &link, false).await;
    let rebound = pending
        .bind(Torrent::parse(&meta).unwrap(), vec![entry])
        .await
        .unwrap();
    assert_eq!(rebound.id(), id);
    assert_eq!(
        b.h.snapshot(id).await.unwrap().task.recoverable,
        data.len() as u64
    );
    b.h.submit(Command::Purge(id))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert!(!b.dir.path().join("out").exists());
    assert_ne!(add(&b, &link, false).await.id(), id);
    let stale = pending
        .bind(
            Torrent::parse(&meta).unwrap(),
            vec![b.selected("out", data.len() as u64)],
        )
        .await;
    assert!(matches!(stale, Err(BtError::Kernel(Error::Missing))));
    assert!(!b.dir.path().join("out").exists());
    a.close().await;
    b.close().await;
}

#[tokio::test]
async fn same_content_different_addresses_keep_separate_intents_and_reject_unrelated_layouts() {
    let f = Fixture::new().await;
    let meta = single(b"abcdef", 4);
    let link = uri(&meta[7..meta.len() - 1]);
    let first = add(&f, &link, false).await;
    let other = add(&f, &format!("{link}&dn=other"), true).await;
    assert_ne!(first.id(), other.id());
    let wrong = Torrent::parse(&single(b"qwerty", 4)).unwrap();
    assert!(matches!(
        first.bind(wrong, vec![f.selected("out", 6)]).await,
        Err(BtError::Identity)
    ));
    assert!(!f.dir.path().join("out").exists());
    let dual = Magnet::parse(&format!(
        "{link}&xt=urn:btmh:1220{}",
        hex::encode(Sha256::digest(&meta[7..meta.len() - 1]))
    ))
    .unwrap();
    dual.verify(&Torrent::parse(&meta).unwrap()).unwrap();
    f.h.submit(Command::Purge(other.id()))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(
        f.h.snapshot(first.id()).await.unwrap().task.selected_size,
        None
    );
    f.close().await;
}

#[tokio::test]
async fn sharing_preserves_raw_info_when_outer_tracker_fields_change_length() {
    use crate::encoding::{LEAF, bytes, dict};
    let data = mse::content();
    let minimal = single(&data, LEAF);
    let raw = &minimal[7..minimal.len() - 1];
    let receiver = Fixture::new().await;
    let pending = add(&receiver, &uri(raw), false).await;
    for tracker in [
        "https://tracker.invalid/a",
        "https://tracker.invalid/announce?token=test-credential",
    ] {
        let sender = Fixture::new().await;
        let wrapped = dict(&[
            (b"announce", bytes(tracker.as_bytes())),
            (b"comment", bytes(b"outer envelope")),
            (b"info", raw.to_vec()),
        ]);
        let torrent = Torrent::parse(&wrapped).unwrap();
        drop(wrapped);
        let entry = sender.selected("out", data.len() as u64);
        let task = torrent.add(&sender.h, vec![entry], false).await.unwrap();
        let seed = mse::fill_seed(task, &data).await;
        let metadata = resolve(&seed, &pending).await;
        assert_eq!(metadata.metainfo(), minimal);
        assert_eq!(
            sender
                .h
                .bandwidth()
                .usage(Scope::Direction(Upload))
                .transferred,
            0
        );
        sender.close().await;
    }
    receiver.close().await;
}
