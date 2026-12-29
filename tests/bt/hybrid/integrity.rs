//! 使用选定校验依据写盘，并检查重新打开后的可恢复范围。
use super::*;
#[tokio::test]
async fn corrupt_selected_digest_never_publishes() {
    let f = Fixture::new().await;
    let mut sample = Sample::new(false);
    sample.hashes[0][0] ^= 1;
    let t = sample.add(&f).await;
    let (mut s, job) = open(&t).await;
    start(&mut s, 0x80, 0).await;
    assert_eq!(read(&mut s).await, request(6, 0, 0, 3));
    send(&mut s, &piece(0, 0, b"abc")).await;
    drop(s);
    assert!(job.await.unwrap().is_err());
    assert_eq!(f.h.snapshot(t.id()).await.unwrap().task.shareable, 0);
    f.close().await;
}
#[tokio::test]
async fn missing_hybrid_file_clears_only_its_pieces_and_download_repairs_the_gap() {
    let f = Fixture::new().await;
    let sample = Sample::new(true);
    let t = sample.seed(&f).await;
    let units = f.h.units(t.id()).await.unwrap();
    assert_eq!(units.len(), 2);
    for (unit, hash) in units.iter().zip(sample.hashes) {
        assert_eq!(unit.evidence, Evidence::BtSha1 { piece: hash });
    }
    let dir = f.close().await;
    fs::remove_file(dir.path().join("two")).unwrap();
    let f = Fixture::open(dir).await;
    assert_eq!(
        f.h.snapshot(t.id()).await.unwrap().task.recoverable,
        3 + sample.data.len() as u64
    );
    let recovered = sample.add(&f).await;
    assert_eq!(recovered.id(), t.id());
    f.h.management().prepare_task(t.id()).await.unwrap();
    let state = f.h.snapshot(t.id()).await.unwrap().task;
    assert_eq!((state.shareable, state.recoverable), (3, 3));
    assert_ne!(state.download, Download::Completed);
    let (mut s, job) = open(&recovered).await;
    start(&mut s, 0xc0, 0x80).await;
    sample.second(&mut s, false).await;
    assert_eq!(read(&mut s).await, [4, 0, 0, 0, 1]);
    assert_eq!(read(&mut s).await, [3]);
    drop(s);
    job.await.unwrap().unwrap();
    assert_eq!(
        f.h.snapshot(t.id()).await.unwrap().task.download,
        Download::Completed
    );
    f.close().await;
}

#[tokio::test]
async fn pause_then_reopen_via_same_identity_keeps_selection_and_no_unverified_data() {
    let sample = Sample::new(false);
    let f = Fixture::new().await;
    let mut t = sample.add(&f).await;
    let (mut s, job) = open(&t).await;
    start(&mut s, 0xc0, 0).await;
    assert_eq!(read(&mut s).await, request(6, 0, 0, 3));
    send(&mut s, &piece(0, 0, b"abc")).await;
    assert_eq!(read(&mut s).await, [4, 0, 0, 0, 0]);
    assert_eq!(read(&mut s).await, request(6, 1, 0, LEAF as u32));
    send(&mut s, &piece(1, 0, &sample.data[..LEAF])).await;
    assert_eq!(read(&mut s).await, request(6, 1, LEAF as u32, 3));
    let id = t.id();
    let op = f.h.submit(Command::Pause(Target::Task(id))).await.unwrap();
    timeout(TIME, op.wait()).await.unwrap().unwrap();
    assert_eq!(job.await.unwrap(), Err(BtError::Cancelled));
    let f = Fixture::open(f.close().await).await;
    t = sample.add(&f).await;
    assert_eq!(t.id(), id);
    let state = f.h.snapshot(id).await.unwrap().task;
    assert!(state.paused);
    assert_eq!((state.written, state.shareable), (3, 3));
    f.h.submit(Command::Resume(Target::Task(id)))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    f.h.management().prepare_task(id).await.unwrap();
    let (mut s, job) = open(&t).await;
    start(&mut s, 0xc0, 0x80).await;
    sample.second(&mut s, false).await;
    assert_eq!(read(&mut s).await, [4, 0, 0, 0, 1]);
    assert_eq!(read(&mut s).await, [3]);
    drop(s);
    job.await.unwrap().unwrap();
    assert_eq!(fs::read(f.dir.path().join("two")).unwrap(), sample.data);
    f.close().await;
}

#[tokio::test]
async fn selection_ignores_padding_but_preserves_the_empty_file_slot() {
    let f = Fixture::new().await;
    let sample = Sample::new(true);
    let t = sample
        .parse()
        .unwrap()
        .add(
            &f.h,
            vec![
                Entry::Skip(3),
                Entry::Padding((SIZE - 3) as u64),
                f.selected("empty", 0),
                f.selected("selected", sample.data.len() as u64),
                Entry::Padding((SIZE - sample.data.len()) as u64),
            ],
            false,
        )
        .await
        .unwrap();
    let (mut s, job) = open(&t).await;
    start(&mut s, 0xc0, 0).await;
    sample.second(&mut s, false).await;
    assert_eq!(read(&mut s).await, [4, 0, 0, 0, 1]);
    assert_eq!(read(&mut s).await, [3]);
    drop(s);
    job.await.unwrap().unwrap();
    let state = f.h.snapshot(t.id()).await.unwrap().task;
    assert_eq!(
        (state.download, state.selected_size, state.recoverable),
        (
            Download::Completed,
            Some(sample.data.len() as u64),
            sample.data.len() as u64
        )
    );
    assert_eq!(fs::metadata(f.dir.path().join("empty")).unwrap().len(), 0);
    assert!(!f.dir.path().join("hidden").exists());
    assert_eq!(
        fs::read(f.dir.path().join("selected")).unwrap(),
        sample.data
    );
    let (mut s, job) = open(&t).await;
    assert_eq!(read(&mut s).await, [5, 0x40]);
    send(&mut s, &[2]).await;
    assert_eq!(read(&mut s).await, [1]);
    send(&mut s, &request(6, 0, 0, 3)).await;
    assert_eq!(s.read(&mut [0]).await.unwrap(), 0);
    assert!(job.await.unwrap().is_err());
    f.close().await;
}

#[tokio::test]
async fn rebinding_rejects_corrupt_saved_piece_without_dialing() {
    let f = Fixture::new().await;
    let sample = Sample::new(false);
    let id = sample.seed(&f).await.id();
    let mut units = f.h.units(id).await.unwrap();
    let Evidence::BtSha1 { piece } = &mut units[0].evidence else {
        panic!("missing selected piece hash")
    };
    piece[0] ^= 1;
    let dir = f.close().await;
    legacy_progress(&dir, &units);
    let f = Fixture::open(dir).await;
    let result = sample
        .parse()
        .unwrap()
        .add(
            &f.h,
            vec![
                f.selected("one", 3),
                Entry::Padding((SIZE - 3) as u64),
                f.selected("empty", 0),
                f.selected("two", sample.data.len() as u64),
            ],
            false,
        )
        .await;
    assert_eq!(
        result.err(),
        Some(BtError::Kernel(download_kernel::Error::InvalidStore))
    );
    assert_eq!(f.h.network().usage().recent_dials, 0);
    f.close().await;
}
