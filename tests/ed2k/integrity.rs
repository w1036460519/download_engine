use super::*;

pub(super) async fn commit_file(f: &Fixture, data: &[u8]) -> download_kernel::TaskId {
    use download_kernel::{
        storage::{Evidence, Unit},
        transfer::DiskId,
    };

    // 直接经写入窗口提交一份真实磁盘断点，不依赖 Peer 或协议握手。
    let id = f.small(data).await.id();
    let lease = f.h.download_ready(id).await.unwrap();
    let range = 0..data.len() as u64;
    let mut request = lease
        .try_reserve(DiskId(1), range.clone(), Instant::now() + common::TIME)
        .unwrap();
    while !request.remaining().is_empty() {
        request.transfer(data.len(), Ok).await.unwrap();
    }
    f.h.write(request, data.to_vec()).await.unwrap();
    f.h.verify_unit(
        &lease,
        Unit {
            range,
            evidence: Evidence::Ed2k { part: digest(data) },
        },
    )
    .await
    .unwrap();
    f.h.complete(&lease).await.unwrap();
    id
}

#[tokio::test]
async fn restored_part_upload_uses_the_committed_bitmap_without_rehashing_local_content() {
    use download_kernel::transfer::DiskId;

    let f = Fixture::new().await;
    let id = commit_file(&f, b"data").await;
    let dir = f.close().await;
    // 只改动请求范围以外的内容。首次上传也只读取请求区间。
    fs::write(dir.path().join("out"), b"dart").unwrap();
    let f = Fixture::open(dir).await;
    let task = f.small(b"data").await;
    assert_eq!(task.id(), id);
    assert_eq!(f.h.snapshot(id).await.unwrap().task.recoverable, 4);
    let upload = f.h.upload_ready(id, 0..1).await.unwrap();
    let request = upload
        .try_reserve(DiskId(1), 0..1, Instant::now() + TIME)
        .unwrap();
    let mut data = f.h.read_upload(request).await.unwrap();
    data.send(|bytes| {
        assert_eq!(bytes, b"d");
        Ok(bytes.len())
    })
    .await
    .unwrap();
    drop(data);
    drop(upload);
    let state = f.h.snapshot(id).await.unwrap().task;
    assert_eq!(
        (state.recoverable, state.shareable, state.uploaded),
        (4, 4, 1)
    );
    assert!(task.finish_if_ready().await.unwrap());
    assert_eq!(f.h.units(id).await.unwrap().len(), 1);
    assert_eq!(f.h.network().usage().recent_dials, 0);
    let f = Fixture::open(f.close().await).await;
    assert_eq!(f.h.snapshot(id).await.unwrap().task.recoverable, 4);
    f.close().await;
}

#[tokio::test]
async fn restart_preserves_verified_data_and_purge_removes_hashes() {
    let f = Fixture::new().await;
    let old = commit_file(&f, b"data").await;
    let dir = f.close().await;
    let path = dir.path().join("kernel.db");
    let f = Fixture::open(dir).await;
    let restored = f.small(b"data").await;
    assert_eq!(restored.id(), old);
    assert_eq!(f.h.snapshot(old).await.unwrap().task.recoverable, 4);
    let hashes = [[42; 16], digest(&[])];
    let root = digest(hashes.as_flattened());
    let other = Link::parse(&with_parts(PART_SIZE, root, &hashes))
        .unwrap()
        .add(&f.h, f.dir.path().join("other"), false)
        .await
        .unwrap();
    let id = other.id();
    drop((other, restored));
    // 内核独占数据库，直接查表只在关库后进行。
    let dir = f.close().await;
    let sql = rusqlite::Connection::open(&path).unwrap();
    assert_eq!(
        sql.query_row("PRAGMA user_version", [], |r| r.get::<_, u32>(0))
            .unwrap(),
        10
    );
    let raw: Vec<u8> = sql
        .query_row(
            "SELECT hashes FROM task_metadata WHERE hashes IS NOT NULL",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(raw, hashes.as_flattened());
    drop(sql);
    let f = Fixture::open(dir).await;
    f.h.submit(Command::Purge(id))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(f.bytes(), b"data");
    let _dir = f.close().await;
    let sql = rusqlite::Connection::open(&path).unwrap();
    let count: i64 = sql
        .query_row(
            "SELECT count(*) FROM task_metadata WHERE hashes IS NOT NULL",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(count, 0);
}

fn with_parts(n: u64, root: Hash, parts: &[Hash]) -> String {
    let hashes = parts.iter().map(hex::encode).collect::<Vec<_>>().join(":");
    format!("ed2k://|file|x|{n}|{}|p={hashes}|/", hex::encode(root))
}

#[test]
fn zero_filled_files_match_independent_rhash_vectors() {
    let zeros = vec![0; PART];
    let first = digest(&zeros);
    let empty = digest(&[]);
    assert_eq!(hex::encode(empty), "31d6cfe0d16ae931b73c59d7e0c089c0");
    assert_eq!(
        hex::encode(digest(&zeros[..PART - 1])),
        "ac44b93fc9aff773ab0005c911f8396f"
    );
    for (n, parts, expected) in [
        (
            PART_SIZE,
            vec![first, empty],
            "fc21d9af828f92a8df64beac3357425d",
        ),
        (
            PART_SIZE + 1,
            vec![first, digest(&[0])],
            "06329e9dba1373512c06386fe29e3c65",
        ),
        (
            5 * PART_SIZE,
            vec![first, first, first, first, first, empty],
            "3b613901daba54f6c0671793e28a1205",
        ),
    ] {
        let root = digest(parts.as_flattened());
        assert_eq!(hex::encode(root), expected);
        let link = Link::parse(&with_parts(n, root, &parts)).unwrap();
        assert_eq!(link.part_hashes(), Some(parts.as_slice()));
    }
    let fake = [first, first];
    assert_eq!(
        Link::parse(&with_parts(PART_SIZE, digest(fake.as_flattened()), &fake)).err(),
        Some(Ed2kError::HashSet)
    );
}

#[test]
fn bounded_link_parser_checks_escape_sequences_and_only_returns_source_hints() {
    let hash = hex::encode(digest(b"x"));
    let s = format!(
        "ed2k://|file|%E4%B8%AD%20a|1|{hash}|h=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA|/|sources,127.0.0.1:1,127.0.0.1:1,[::1]:2|/"
    );
    let link = Link::parse(&s).unwrap();
    assert_eq!(link.name(), "中 a");
    assert_eq!(link.aich_root(), Some([0; 20]));
    assert_eq!(link.sources().len(), 2);
    assert_eq!(link.file_hash(), digest(b"x"));
    assert_eq!(link.size(), 1);
    for bad in ["..", "%2e%2e%2fhidden", "a%5cb", "%gg", "%00", "%FF", "%"] {
        assert!(Link::parse(&format!("ed2k://|file|{bad}|1|{hash}|/")).is_err());
    }
    for bad in [
        url(0, [0; 16]),
        url((1 << 38) + 1, [2; 16]),
        format!("ed2k://|file|x|1|{hash}|p=1234|/"),
        s.replace("127.0.0.1:1", "0.0.0.0:1"),
        format!("{}|", url(1, [1; 16])),
    ] {
        assert!(Link::parse(&bad).is_err());
    }
}

#[tokio::test]
async fn ed2k_identity_isolates_source_hints_and_empty_files_need_no_peer() {
    let f = Fixture::new().await;
    let raw = url(0, digest(&[]));
    let a = format!("{raw}|sources,127.0.0.1:1|/");
    let b = format!("{raw}|sources,127.0.0.1:2|/");
    let t = f.add(&a).await;
    let t2 = f.add(&b).await;
    assert_ne!(t2.id(), t.id());
    assert_eq!(t.id(), f.add(&a).await.id());
    assert_eq!(
        t.sources(),
        vec!["127.0.0.1:1".parse::<std::net::SocketAddr>().unwrap()]
    );
    assert_eq!(
        t2.sources(),
        vec!["127.0.0.1:2".parse::<std::net::SocketAddr>().unwrap()]
    );
    assert_eq!(
        f.h.management()
            .ed2k_output(t2.id())
            .await
            .unwrap()
            .file_name()
            .unwrap(),
        "out（1）"
    );
    assert!(t2.finish_if_ready().await.unwrap());
    assert!(t.finish_if_ready().await.unwrap());
    assert_eq!(f.h.network().usage().recent_dials, 0);
    assert_eq!(
        f.h.snapshot(t.id()).await.unwrap().task.download,
        Download::Completed
    );
    f.close().await;
}

#[tokio::test]
async fn ed2k_resume_refreshes_only_the_affected_task_bitmap() {
    use download_kernel::{
        storage::{Evidence, Unit},
        transfer::DiskId,
    };
    let f = Fixture::new().await;
    let raw = url(4, digest(b"data"));
    let other = format!("{raw}|sources,127.0.0.1:1|/");
    let first = f.add(&raw).await;
    let second = f.add(&other).await;
    for task in [&first, &second] {
        let lease = f.h.download_ready(task.id()).await.unwrap();
        let mut request = lease
            .try_reserve(DiskId(1), 0..4, Instant::now() + TIME)
            .unwrap();
        request.transfer(4, Ok).await.unwrap();
        f.h.write(request, b"data".to_vec()).await.unwrap();
        f.h.verify_unit(
            &lease,
            Unit {
                range: 0..4,
                evidence: Evidence::Ed2k {
                    part: digest(b"data"),
                },
            },
        )
        .await
        .unwrap();
        f.h.complete(&lease).await.unwrap();
    }
    // 重新附加从控制器读取已提交的分片。原任务句柄仍共享同一份分片状态。
    for source in [&raw, &other] {
        assert!(f.add(source).await.finish_if_ready().await.unwrap());
    }
    let upload = f.h.upload_ready(first.id(), 0..4).await.unwrap();
    let request = upload
        .try_reserve(DiskId(1), 0..4, Instant::now() + TIME)
        .unwrap();
    let mut data = f.h.read_upload(request).await.unwrap();
    fs::remove_file(f.dir.path().join("out")).unwrap();
    data.send(|bytes| {
        assert_eq!(bytes, b"data");
        Ok(bytes.len())
    })
    .await
    .unwrap();
    drop(data);
    drop(upload);
    assert!(first.finish_if_ready().await.unwrap());
    assert_eq!(f.h.units(first.id()).await.unwrap().len(), 1);
    let target = Target::Task(first.id());
    for command in [Command::Pause(target), Command::Resume(target)] {
        f.h.submit(command).await.unwrap().wait().await.unwrap();
    }
    f.h.management().prepare_task(first.id()).await.unwrap();
    assert!(!first.finish_if_ready().await.unwrap());
    assert!(second.finish_if_ready().await.unwrap());
    assert!(f.h.units(first.id()).await.unwrap().is_empty());
    assert_eq!(f.h.units(second.id()).await.unwrap().len(), 1);
    assert_eq!(f.h.network().usage().recent_dials, 0);
    f.close().await;
}

#[tokio::test]
async fn malformed_hashset_is_rejected_before_queueing_or_requesting_a_block() {
    let f = Fixture::new().await;
    let root = [5; 16];
    let t = f.add(&url(PART_SIZE, root)).await;
    for count in [1, 2] {
        let (mut s, job) = dial(&t).await;
        identify(&mut s, root).await;
        assert_eq!(read(&mut s).await, (BASE, 0x51, root.to_vec()));
        let mut set = root.to_vec();
        set.extend([count, 0]);
        set.extend([6; 16]);
        if count == 2 {
            set.extend(digest(&[]));
        }
        s.write_all(&packet(BASE, 0x52, &set)).await.unwrap();
        assert_eq!(job.await.unwrap(), Err(Ed2kError::HashSet));
        assert!(t.peers().is_empty());
    }
    assert!(f.bytes().is_empty());
    assert_eq!(f.h.bandwidth().usage(Scope::Direction(Down)).transferred, 0);
    f.close().await;
}

#[tokio::test]
async fn wrong_md4_is_charged_but_never_shared_and_retry_can_overwrite_it() {
    let f = Fixture::new().await;
    let t = f.small(b"real").await;
    let root = digest(b"real");
    let (mut s, job) = start(&t, root).await;
    assert_eq!(read(&mut s).await.1, 0x47);
    s.write_all(&response(root, 0, b"fake")).await.unwrap();
    assert_eq!(job.await.unwrap(), Err(Ed2kError::Integrity(0)));
    let state = f.h.snapshot(t.id()).await.unwrap().task;
    assert_eq!((state.recoverable, state.shareable), (0, 0));
    assert!(f.h.units(t.id()).await.unwrap().is_empty());
    assert_eq!(seed(&f, b"real").await.id(), t.id());
    assert_eq!(f.bytes(), b"real");
    assert_eq!(f.h.bandwidth().usage(Scope::Direction(Down)).transferred, 8);
    f.close().await;
}

#[tokio::test]
async fn full_part_hashset_and_bitmap_survive_pause_and_reopen_with_only_tail_missing() {
    let f = Fixture::new().await;
    let first = vec![0; PART];
    let hashes = [digest(&first), digest(b"!")];
    let root = digest(hashes.as_flattened());
    let raw = url(PART_SIZE + 1, root);
    let t = f.add(&raw).await;
    let (mut s, job) = dial(&t).await;
    identify(&mut s, root).await;
    assert_eq!(read(&mut s).await.1, 0x4f);
    let mut status = root.to_vec();
    status.extend([0, 0]);
    s.write_all(&packet(BASE, 0x50, &status)).await.unwrap();
    assert_eq!(read(&mut s).await, (BASE, 0x51, root.to_vec()));
    let mut set = root.to_vec();
    set.extend([2, 0]);
    set.extend(hashes.as_flattened());
    s.write_all(&packet(BASE, 0x52, &set)).await.unwrap();
    assert_eq!(read(&mut s).await.1, 0x54);
    s.write_all(&packet(BASE, 0x55, &[])).await.unwrap();
    for start in (0..PART).step_by(BLOCK_SIZE) {
        let end = PART.min(start + BLOCK_SIZE);
        assert_eq!(
            read(&mut s).await,
            (BASE, 0x47, ranges(root, start as u32, end as u32))
        );
        s.write_all(&response(root, start as u32, &first[start..end]))
            .await
            .unwrap();
    }
    let tail = ranges(root, PART as u32, PART as u32 + 1);
    assert_eq!(read(&mut s).await.2, tail);
    let state = f.h.snapshot(t.id()).await.unwrap().task;
    assert_eq!((state.recoverable, state.shareable), (PART_SIZE, PART_SIZE));
    // 最后一个请求仍在等待。同一物理连接可独立申请上传，取消上传不撤销下载。
    s.write_all(&packet(BASE, 0x54, &root)).await.unwrap();
    assert_eq!(read(&mut s).await.1, 0x60);
    assert_eq!(read(&mut s).await.1, 0x55);
    assert_eq!(f.h.network().usage().connected, 1);
    assert_eq!(f.h.network().usage().streams, 2);
    s.write_all(&packet(BASE, 0x47, &ranges(root, 0, 4)))
        .await
        .unwrap();
    let (p, code, data) = read(&mut s).await;
    assert_eq!(packet(p, code, &data), response(root, 0, &[0; 4]));
    s.write_all(&packet(BASE, 0x56, &[])).await.unwrap();
    timeout(TIME, async {
        while f.h.network().usage().streams != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(f.h.window_usage().requests, 1);
    let (mut peer, serving) = inbound(&t).await;
    peer.write_all(&packet(BASE, 0x4f, &root)).await.unwrap();
    let mut partial = root.to_vec();
    partial.extend([2, 0, 1]);
    assert_eq!(read(&mut peer).await, (BASE, 0x50, partial));
    peer.write_all(&packet(BASE, 0x54, &root)).await.unwrap();
    assert_eq!(read(&mut peer).await.1, 0x60);
    assert_eq!(read(&mut peer).await.1, 0x55);
    peer.write_all(&packet(BASE, 0x47, &ranges(root, 0, 4)))
        .await
        .unwrap();
    let (p, code, bytes) = read(&mut peer).await;
    assert_eq!(packet(p, code, &bytes), response(root, 0, &[0; 4]));
    peer.write_all(&packet(BASE, 0x47, &tail)).await.unwrap();
    assert_eq!(serving.await.unwrap(), Err(Ed2kError::Wire));
    assert_eq!(peer.read(&mut [0; 1]).await.unwrap(), 0);
    let pause =
        f.h.submit(Command::Pause(Target::Task(t.id())))
            .await
            .unwrap();
    timeout(TIME, pause.wait()).await.unwrap().unwrap();
    assert_eq!(job.await.unwrap(), Err(Ed2kError::Cancelled));
    let f = Fixture::open(f.close().await).await;
    let recovered = f.add(&raw).await;
    assert_eq!(t.id(), recovered.id());
    assert!(f.h.snapshot(t.id()).await.unwrap().task.paused);
    f.h.submit(Command::Resume(Target::Task(t.id())))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    f.h.submit(Command::Sharing(t.id(), false))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    f.h.management().prepare_task(recovered.id()).await.unwrap();
    let (mut s, job) = dial_extended(&recovered, config(), 2).await;
    // 已经恢复首片，但停止分享后不可在扩展请求或反向查询中公开该片。
    let mut private = root.to_vec();
    private.extend([2, 0, 0, 0, 0]);
    assert_eq!(read(&mut s).await, (BASE, 0x58, private));
    s.write_all(&packet(BASE, 0x4f, &root)).await.unwrap();
    assert_eq!(read(&mut s).await, (BASE, 0x48, root.to_vec()));
    send_name(&mut s, root).await;
    assert_eq!(read(&mut s).await.1, 0x4f);
    s.write_all(&packet(BASE, 0x50, &status)).await.unwrap();
    assert_eq!(read(&mut s).await.1, 0x54);
    s.write_all(&packet(BASE, 0x55, &[])).await.unwrap();
    assert_eq!(read(&mut s).await.2, tail);
    s.write_all(&response(root, PART as u32, b"!"))
        .await
        .unwrap();
    assert_eq!(read(&mut s).await.1, 0x56);
    job.await.unwrap().unwrap();
    assert_eq!(f.h.bandwidth().usage(Scope::Direction(Down)).transferred, 1);
    assert_eq!(f.bytes()[PART], b'!');
    assert_eq!(
        f.h.snapshot(t.id()).await.unwrap().task.download,
        Download::Completed
    );
    f.close().await;
}
