use super::*;

pub(super) const PARTIAL: &str =
    "HTTP/1.1 200 OK\r\nContent-Length: 12\r\nETag: \"v1\"\r\n\r\nabcdefgh";
pub(super) const REST: &str = "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 8-11/12\r\nContent-Length: 4\r\nETag: \"v1\"\r\n\r\nijkl";

async fn run(c: &Client, f: &Fixture, id: TaskId, url: &str) -> Result<(), HttpError> {
    c.run(&f.h, id, url, DISK, Instant::now() + TIME).await
}
async fn pause(f: &Fixture, id: TaskId) {
    f.h.submit(Command::Pause(Target::Task(id)))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
}
async fn resume(f: &Fixture, id: TaskId) {
    f.h.submit(Command::Resume(Target::Task(id)))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
}
async fn wait_written(f: &Fixture, id: TaskId, expected: u64) {
    timeout(TIME, async {
        loop {
            if f.h.snapshot(id).await.unwrap().task.written == expected {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pause_drains_socket_and_restart_resumes_from_verified_prefix() {
    let f = Fixture::new().await;
    let c = client();
    let (listener, addr) = listen().await;
    let url = format!("http://{addr}/data");
    let id = f.add(&c, &url).await;
    let job = tokio::spawn(async move {
        let (mut s, _) = listener.accept().await.unwrap();
        let first = exchange(&mut s, PARTIAL).await;
        assert!(!first.contains("Range:"));
        assert_eq!(s.read(&mut [0u8; 1]).await.unwrap(), 0);
        let (s, _) = listener.accept().await.unwrap();
        exchange(s, REST).await
    });
    let client = c.clone();
    let h = f.h.clone();
    let addr = url.clone();
    let transfer =
        tokio::spawn(async move { client.run(&h, id, &addr, DISK, Instant::now() + TIME).await });
    wait_written(&f, id, 8).await;
    assert_eq!(
        run(&c, &f, id, &url).await,
        Err(HttpError::Kernel(Error::Busy))
    );
    pause(&f, id).await;
    assert_eq!(transfer.await.unwrap(), Err(HttpError::Cancelled));
    assert_eq!(f.bytes(), b"abcdefgh");
    assert_eq!(f.h.snapshot(id).await.unwrap().task.selected_size, Some(12));
    let f = Fixture::open(f.close().await).await;
    let state = f.h.snapshot(id).await.unwrap().task;
    assert_eq!(
        (state.paused, state.recoverable, state.written),
        (true, 8, 8)
    );
    assert_eq!(
        run(&c, &f, id, &url).await,
        Err(HttpError::Kernel(Error::Paused))
    );
    resume(&f, id).await;
    run(&c, &f, id, &url).await.unwrap();
    let r = job.await.unwrap();
    assert!(r.contains("\r\nRange: bytes=8-\r\nIf-Range: \"v1\"\r\n"));
    assert_eq!(f.bytes(), b"abcdefghijkl");
    assert_eq!(f.h.bandwidth().usage(Scope::Direction(Down)).transferred, 4);
    f.close().await;
}

#[tokio::test]
async fn pause_syncs_short_writes_even_in_the_middle_of_a_window() {
    let f = Fixture::new().await;
    let c = client();
    let (listener, addr) = listen().await;
    let url = format!("http://{addr}/data");
    let id = f.add(&c, &url).await;
    let transfer = run_job(&f, &c, id, &url);
    let (mut socket, _) = timeout(TIME, listener.accept()).await.unwrap().unwrap();
    exchange(
        &mut socket,
        "HTTP/1.1 200 OK\r\nContent-Length: 8\r\nETag: \"v1\"\r\n\r\nabcdef",
    )
    .await;

    // 进度已包含最后两字节，未达到刷盘阈值，暂停前仍不能作为断点。
    wait_written(&f, id, 6).await;
    assert_eq!(f.bytes(), b"abcdef");
    assert_eq!(f.h.snapshot(id).await.unwrap().task.recoverable, 0);
    pause(&f, id).await;
    assert_eq!(transfer.await.unwrap(), Err(HttpError::Cancelled));
    assert_eq!(f.h.snapshot(id).await.unwrap().task.recoverable, 6);
    drop(socket);

    resume(&f, id).await;
    let transfer = run_job(&f, &c, id, &url);
    let (socket, _) = timeout(TIME, listener.accept()).await.unwrap().unwrap();
    let head = exchange(socket, "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 6-7/8\r\nContent-Length: 2\r\nETag: \"v1\"\r\n\r\ngh").await;
    assert!(head.contains("Range: bytes=6-\r\nIf-Range: \"v1\""));
    transfer.await.unwrap().unwrap();
    assert_eq!(f.bytes(), b"abcdefgh");
    f.close().await;
}

#[tokio::test]
async fn ignored_range_commits_revocation_before_replacing_shorter_representation() {
    let f = Fixture::new().await;
    let (url, job) = server(vec![
        PARTIAL,
        "HTTP/1.1 200 OK\r\nContent-Length: 5\r\nETag: \"v2\"\r\n\r\n12345",
    ])
    .await;
    let c = client();
    let id = f.add(&c, &url).await;
    assert_eq!(run(&c, &f, id, &url).await, Err(HttpError::Incomplete));
    assert_eq!(f.h.units(id).await.unwrap()[0].range, 0..8);
    run(&c, &f, id, &url).await.unwrap();
    assert!(job.await.unwrap()[1].contains("Range: bytes=8-"));
    assert_eq!(f.bytes(), b"12345");
    let blocks = f.h.units(id).await.unwrap();
    assert_eq!(blocks.len(), 1);
    assert!(
        matches!(&blocks[0].evidence,download_kernel::storage::Evidence::Http{strong_etag,..} if strong_etag=="\"v2\"")
    );
    let f = Fixture::open(f.close().await).await;
    let state = f.h.snapshot(id).await.unwrap().task;
    assert_eq!(
        (state.selected_size, state.recoverable, state.download),
        (Some(5), 5, Download::Completed)
    );
    f.close().await;
}

#[tokio::test]
async fn changed_validator_wrong_interval_or_length_never_append_to_old_bytes() {
    let mut replies = vec![PARTIAL];
    replies.extend([
        "HTTP/1.1 206 OK\r\nContent-Range: bytes 8-11/12\r\nContent-Length: 4\r\nETag: \"v2\"\r\n\r\nxxxx",
        "HTTP/1.1 206 OK\r\nContent-Range: bytes 7-11/12\r\nContent-Length: 5\r\nETag: \"v1\"\r\n\r\nxxxxx",
        "HTTP/1.1 206 OK\r\nContent-Range: bytes 8-12/13\r\nContent-Length: 5\r\nETag: \"v1\"\r\n\r\nxxxxx",
        "HTTP/1.1 206 OK\r\nContent-Range: bytes 8-11/12\r\nContent-Length: 3\r\nETag: \"v1\"\r\n\r\nxxx",
        "HTTP/1.1 206 OK\r\nContent-Range: bytes 8-11/12\r\nContent-Length: 4\r\n\r\nxxxx",
        REST,
    ]);
    let (url, job) = server(replies).await;
    let f = Fixture::new().await;
    let c = client();
    let id = f.add(&c, &url).await;
    assert_eq!(run(&c, &f, id, &url).await, Err(HttpError::Incomplete));
    for _ in 0..5 {
        assert_eq!(run(&c, &f, id, &url).await, Err(HttpError::Range));
        assert_eq!(f.bytes(), b"abcdefgh");
        assert_eq!(f.h.snapshot(id).await.unwrap().task.recoverable, 8);
    }
    run(&c, &f, id, &url).await.unwrap();
    assert_eq!(f.bytes(), b"abcdefghijkl");
    job.await.unwrap();
    f.close().await;
}

#[tokio::test]
async fn weak_etag_allows_full_retry_only() {
    let (url, job) = server(vec![
        "HTTP/1.1 200 OK\r\nContent-Length: 12\r\nETag: W/\"weak\"\r\n\r\nabcdefgh",
        "HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nnew",
    ])
    .await;
    let f = Fixture::new().await;
    let c = client();
    let id = f.add(&c, &url).await;
    assert_eq!(run(&c, &f, id, &url).await, Err(HttpError::Incomplete));
    let state = f.h.snapshot(id).await.unwrap().task;
    assert_eq!((state.written, state.recoverable), (8, 0));
    run(&c, &f, id, &url).await.unwrap();
    assert!(!job.await.unwrap()[1].contains("Range:"));
    assert_eq!(f.bytes(), b"new");
    f.close().await;
}

#[tokio::test]
async fn unsatisfied_range_retries_once_without_conditions() {
    let (url,job)=server(vec![PARTIAL,
        "HTTP/1.1 416 Range Not Satisfiable\r\nContent-Range: bytes */3\r\nContent-Length: 0\r\n\r\n",
        "HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nnew",
    ]).await;
    let f = Fixture::new().await;
    let c = client();
    let id = f.add(&c, &url).await;
    assert_eq!(run(&c, &f, id, &url).await, Err(HttpError::Incomplete));
    run(&c, &f, id, &url).await.unwrap();
    let requests = job.await.unwrap();
    assert!(requests[1].contains("If-Range:"));
    assert!(!requests[2].contains("Range:"));
    assert_eq!(f.bytes(), b"new");
    f.close().await;
}

#[tokio::test]
async fn previous_single_prefix_layout_can_still_finish_without_restarting_from_zero() {
    let (url, job) = server(vec![PARTIAL, REST]).await;
    let f = Fixture::new().await;
    let c = client();
    let id = f.add(&c, &url).await;
    assert_eq!(run(&c, &f, id, &url).await, Err(HttpError::Incomplete));
    // 早期任务只把连续 Unit 数组写入 task_resume.progress，没有固定的分片信息。
    let legacy = serde_json::to_vec(&f.h.units(id).await.unwrap()).unwrap();
    let dir = f.close().await;
    let db = rusqlite::Connection::open(dir.path().join("kernel.db")).unwrap();
    db.execute("UPDATE task_resume SET progress = ?1", [legacy])
        .unwrap();
    drop(db);

    let f = Fixture::open(dir).await;
    let pieces = f.h.http_pieces(id).await.unwrap();
    assert_eq!(pieces.len(), 1);
    let p = &pieces[0];
    assert_eq!((p.start, p.end, p.next, p.written), (0, 12, 8, 8));
    run(&c, &f, id, &url).await.unwrap();
    assert!(job.await.unwrap()[1].contains("Range: bytes=8-\r\nIf-Range: \"v1\""));
    assert_eq!(f.bytes(), b"abcdefghijkl");
    f.close().await;
}

#[tokio::test]
async fn existing_prefix_uses_the_saved_range_without_rehashing_on_restart() {
    let (url, job) = server(vec![
        PARTIAL,
        "HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nnew",
    ])
    .await;
    let f = Fixture::new().await;
    let c = client();
    let id = f.add(&c, &url).await;
    assert_eq!(run(&c, &f, id, &url).await, Err(HttpError::Incomplete));
    let saved = f.h.units(id).await.unwrap();
    let dir = f.close().await;
    fs::write(dir.path().join("output"), b"xxxxefgh").unwrap();
    let f = Fixture::open(dir).await;
    f.h.management().prepare_task(id).await.unwrap();
    let state = f.h.snapshot(id).await.unwrap().task;
    assert_eq!((state.recoverable, state.written), (8, 8));
    assert_eq!(f.h.units(id).await.unwrap(), saved);
    assert_eq!(f.bytes(), b"xxxxefgh");
    // 断点来自数据库。远端仍可拒绝条件续传并返回完整的新表示。
    run(&c, &f, id, &url).await.unwrap();
    let requests = job.await.unwrap();
    assert!(requests[1].contains("Range: bytes=8-"));
    assert!(requests[1].contains("If-Range: \"v1\""));
    assert_eq!(f.bytes(), b"new");
    f.close().await;
}

#[tokio::test]
async fn missing_prefix_invalidates_all_ranges_before_the_next_request() {
    let (url, job) = server(vec![
        PARTIAL,
        "HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nnew",
    ])
    .await;
    let f = Fixture::new().await;
    let c = client();
    let id = f.add(&c, &url).await;
    assert_eq!(run(&c, &f, id, &url).await, Err(HttpError::Incomplete));
    let dir = f.close().await;
    fs::remove_file(dir.path().join("output")).unwrap();
    let f = Fixture::open(dir).await;
    // 只加载数据库时仍展示原断点。真正调度前不会创建文件或更改位图。
    assert_eq!(f.h.snapshot(id).await.unwrap().task.recoverable, 8);
    assert!(!f.dir.path().join("output").exists());
    run(&c, &f, id, &url).await.unwrap();
    assert!(!job.await.unwrap()[1].contains("Range:"));
    assert_eq!(f.bytes(), b"new");
    f.close().await;
}

#[tokio::test]
async fn resume_keeps_saved_prefix_until_dispatch_checks_for_missing_output() {
    let (url, job) = server(vec![
        PARTIAL,
        "HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nnew",
    ])
    .await;
    let f = Fixture::new().await;
    let c = client();
    let id = f.add(&c, &url).await;
    assert_eq!(run(&c, &f, id, &url).await, Err(HttpError::Incomplete));
    for _ in 0..3 {
        pause(&f, id).await;
        resume(&f, id).await;
        let state = f.h.snapshot(id).await.unwrap().task;
        assert_eq!((state.recoverable, state.written), (8, 8));
    }
    pause(&f, id).await;
    fs::remove_file(f.dir.path().join("output")).unwrap();
    assert_eq!(
        run(&c, &f, id, &url).await,
        Err(HttpError::Kernel(Error::Paused))
    );
    resume(&f, id).await;
    assert_eq!(
        run(&c, &f, id, &format!("{url}-other")).await,
        Err(HttpError::Kernel(Error::InvalidInput))
    );
    assert_eq!(f.h.snapshot(id).await.unwrap().task.recoverable, 8);
    assert!(!f.dir.path().join("output").exists());
    run(&c, &f, id, &url).await.unwrap();
    assert!(!job.await.unwrap()[1].contains("Range:"));
    assert_eq!(f.bytes(), b"new");
    f.close().await;
}

#[tokio::test]
async fn completed_stream_trusts_presence_but_missing_output_clears_completion_and_ranges() {
    let reply = "HTTP/1.1 200 OK\r\nContent-Length: 8\r\nETag: \"v1\"\r\n\r\nabcdefgh";
    let (url, job) = server(vec![reply, reply]).await;
    let f = Fixture::new().await;
    let c = client();
    let id = f.add(&c, &url).await;
    run(&c, &f, id, &url).await.unwrap();
    assert!(!f.h.units(id).await.unwrap().is_empty());
    let dir = f.close().await;

    // 即使长度和内容均有变化，重启也只恢复已提交的记录，不读写输出正文。
    fs::write(dir.path().join("output"), b"x").unwrap();
    let f = Fixture::open(dir).await;
    f.h.management().prepare_task(id).await.unwrap();
    let state = f.h.snapshot(id).await.unwrap().task;
    assert_eq!(state.download, Download::Completed);
    assert_eq!((state.recoverable, state.written), (8, 8));
    assert_eq!(f.bytes(), b"x");
    let dir = f.close().await;

    fs::remove_file(dir.path().join("output")).unwrap();
    let f = Fixture::open(dir).await;
    assert_eq!(
        f.h.snapshot(id).await.unwrap().task.download,
        Download::Completed
    );
    assert!(!f.dir.path().join("output").exists());
    f.h.management().prepare_task(id).await.unwrap();
    let state = f.h.snapshot(id).await.unwrap().task;
    assert_ne!(state.download, Download::Completed);
    assert_eq!((state.recoverable, state.written), (0, 0));
    assert!(f.h.units(id).await.unwrap().is_empty());
    // 重建的空文件再次启动时已存在，不能因此恢复已撤销的旧进度。
    let f = Fixture::open(f.close().await).await;
    assert_eq!(f.h.snapshot(id).await.unwrap().task.recoverable, 0);
    run(&c, &f, id, &url).await.unwrap();
    assert!(!job.await.unwrap()[1].contains("Range:"));
    assert_eq!(f.bytes(), b"abcdefgh");
    f.close().await;
}

#[tokio::test]
async fn reset_transaction_failure_preserves_verified_data_and_old_checkpoint() {
    let (url, job) = server(vec![
        PARTIAL,
        "HTTP/1.1 200 OK\r\nContent-Length: 3\r\nETag: \"v2\"\r\n\r\nnew",
        REST,
    ])
    .await;
    let f = Fixture::new().await;
    let c = client();
    let id = f.add(&c, &url).await;
    assert_eq!(run(&c, &f, id, &url).await, Err(HttpError::Incomplete));
    let dir = f.close().await;
    let path = dir.path().join("kernel.db");
    rusqlite::Connection::open(&path).unwrap().execute_batch(
        "CREATE TRIGGER fail_reset BEFORE UPDATE OF progress ON task_resume WHEN NEW.progress IS NULL BEGIN SELECT RAISE(ABORT, 'failed reset'); END;"
    ).unwrap();
    let f = Fixture::open(dir).await;
    assert_eq!(
        run(&c, &f, id, &url).await,
        Err(HttpError::Kernel(Error::Storage))
    );
    assert_eq!(f.bytes(), b"abcdefgh");
    timeout(TIME, f.w).await.unwrap().unwrap();
    drop(f.h);
    rusqlite::Connection::open(path)
        .unwrap()
        .execute_batch("DROP TRIGGER fail_reset")
        .unwrap();
    let f = Fixture::open(f.dir).await;
    assert_eq!(f.h.snapshot(id).await.unwrap().task.recoverable, 8);
    run(&c, &f, id, &url).await.unwrap();
    assert!(job.await.unwrap()[2].contains("Range: bytes=8-"));
    assert_eq!(f.bytes(), b"abcdefghijkl");
    f.close().await;
}

#[tokio::test]
async fn a_redirect_to_another_representation_never_gets_the_old_range_or_etag() {
    let (url, job) = server(vec![
        "HTTP/1.1 302 Found\r\nLocation: /first\r\n\r\n",
        PARTIAL,
        "HTTP/1.1 302 Found\r\nLocation: /second\r\n\r\n",
        "HTTP/1.1 200 OK\r\nContent-Length: 3\r\nETag: \"v1\"\r\n\r\nnew",
    ])
    .await;
    let f = Fixture::new().await;
    let c = client();
    let id = f.add(&c, &url).await;
    assert_eq!(run(&c, &f, id, &url).await, Err(HttpError::Incomplete));
    let oversized = Client::new(HttpConfig {
        block_size: 65.try_into().unwrap(),
        ..config()
    })
    .unwrap();
    assert_eq!(
        run(&oversized, &f, id, &url).await,
        Err(HttpError::Kernel(Error::InvalidInput))
    );
    assert_eq!(f.bytes(), b"abcdefgh");
    assert_eq!(f.h.snapshot(id).await.unwrap().task.recoverable, 8);
    run(&c, &f, id, &url).await.unwrap();
    let requests = job.await.unwrap();
    assert!(requests[3].starts_with("GET /second "));
    assert!(requests.iter().all(|r| !r.contains("Range:")));
    assert_eq!(f.bytes(), b"new");
    f.close().await;
}
