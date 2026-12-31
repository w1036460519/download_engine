//! 应用只提交来源和管理意图。通过回环对端观察自动启动、停传、重试与恢复。
use super::*;
use download_kernel::{
    Limit, Protocol, Snapshot,
    controller::{Outcome, Slots},
    runtime::{Config, HttpState, HttpTask, RetryPolicy, Runtime},
};
use tokio::net::{TcpListener, TcpStream};

const OK: &str = "HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\ndata";
const BUSY: &str = "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\n\r\n";

pub(super) fn settings() -> Config {
    Config {
        controller: common::controller(WindowConfig {
            requests: 8,
            task_requests: 4,
            bytes: 128,
            disk_jobs: 4,
            disk_high: 64,
            disk_low: 32,
        }),
        network: limits(),
        policy: Policy::default(),
        control_download: common::control(),
        control_upload: common::control(),
        http: client(),
        http_jobs: 1.try_into().unwrap(),
        retry: RetryPolicy {
            max_retries: 2,
            initial_delay: Duration::from_millis(25),
            max_delay: Duration::from_secs(3),
            attempt_timeout: TIME,
        },
    }
}

#[tokio::test]
async fn invalid_retry_policy_is_rejected_before_the_trial_database_is_created() {
    let dir = tempfile::tempdir().unwrap();
    let valid = settings().retry;
    for retry in [
        RetryPolicy {
            initial_delay: Duration::ZERO,
            ..valid
        },
        RetryPolicy {
            initial_delay: valid.max_delay + Duration::from_nanos(1),
            ..valid
        },
        RetryPolicy {
            max_delay: Duration::MAX,
            ..valid
        },
        RetryPolicy {
            attempt_timeout: Duration::ZERO,
            ..valid
        },
        RetryPolicy {
            attempt_timeout: Duration::MAX,
            ..valid
        },
    ] {
        let config = Config {
            retry,
            ..settings()
        };
        assert_eq!(
            Runtime::open_trial(config, dir.path()).await.err(),
            Some(Error::InvalidInput)
        );
        assert!(fs::read_dir(dir.path()).unwrap().next().is_none());
    }
    open(&dir).await.shutdown().await.unwrap();
}

async fn open(dir: &TempDir) -> Runtime {
    Runtime::open_trial(settings(), dir.path()).await.unwrap()
}

#[tokio::test]
async fn http_identity_requires_original_request_and_never_uses_the_representation_digest() {
    use download_kernel::{TaskKey, storage::Layout};
    use sha2::{Digest, Sha256};

    let dir = tempfile::tempdir().unwrap();
    let output = dir.path().canonicalize().unwrap().join("item");
    let app = open(&dir).await;
    let base = "http://127.0.0.1/item";
    let first = format!("{base}#one");
    let second = format!("{base}#two");
    // 规范化后两者发送同一请求，但表示摘要只能校验续传，不能授权任务。
    let key = TaskKey {
        protocol: Protocol::Http,
        fingerprint: format!("http1:{}", hex::encode(Sha256::digest(base))),
        destination: output.to_str().unwrap().into(),
    };
    let Outcome::Added(other) = app
        .management()
        .submit(Command::AddLayout {
            key,
            layout: Layout::Stream(output.clone()),
            paused: true,
        })
        .await
        .unwrap()
        .wait()
        .await
        .unwrap()
    else {
        panic!()
    };
    let add = |url: &str| {
        let url = url.to_owned();
        let output = output.clone();
        let app = &app;
        async move { app.add_http(&url, output, DISK, true).await.unwrap().id() }
    };
    let a = add(&first).await;
    let b = add(&second).await;
    assert_ne!(a, other);
    assert_ne!(a, b);
    assert_eq!(add(&first).await, a);
    app.shutdown().await.unwrap();

    let app = open(&dir).await;
    for (id, wrong) in [(a, &second), (b, &first), (other, &first)] {
        assert_eq!(
            app.restore_http(id, wrong, DISK).await.err(),
            Some(HttpError::Kernel(Error::InvalidInput))
        );
    }
    for (id, url) in [(a, &first), (b, &second)] {
        assert_eq!(
            app.management()
                .find_http(url, output.clone())
                .await
                .unwrap(),
            Some(id)
        );
        assert_eq!(app.restore_http(id, url, DISK).await.unwrap().id(), id);
    }
    assert_eq!(
        app.management()
            .session()
            .await
            .unwrap()
            .network
            .recent_dials,
        0
    );
    app.shutdown().await.unwrap();
}

async fn apply(app: &Runtime, cmd: Command) {
    let receipt = app.management().submit(cmd).await.unwrap();
    assert_eq!(
        timeout(TIME, receipt.wait()).await.unwrap(),
        Ok(Outcome::Applied)
    );
}

async fn wait(task: &mut HttpTask, state: HttpState) {
    assert_eq!(
        timeout(TIME, task.wait_for(|s| *s == state)).await.unwrap(),
        Ok(state)
    );
}

async fn next(l: &TcpListener) -> TcpStream {
    timeout(TIME, l.accept()).await.unwrap().unwrap().0
}

#[tokio::test]
async fn io_events_report_connection_body_and_release_without_polling() {
    use std::collections::HashSet;
    let dir = tempfile::tempdir().unwrap();
    let app = open(&dir).await;
    let mut io = app.io_events();
    let (listener, addr) = listen().await;
    let task = app
        .add_http(
            &format!("http://{addr}/body"),
            dir.path().join("data"),
            DISK,
            false,
        )
        .await
        .unwrap();
    let id = task.id();
    let mut peer = next(&listener).await;
    // 仅发送响应头。建立物理连接即可收到详情变更，尚无正文或写盘进度。
    exchange(&mut peer, "HTTP/1.1 200 OK\r\nContent-Length: 8\r\n\r\n").await;
    timeout(TIME, io.changed()).await.unwrap().unwrap();
    assert_eq!(app.take_io_changes(), Some(HashSet::from([id])));
    assert_eq!(app.management().connections(id).await.unwrap().len(), 1);
    assert_eq!(app.task_transferred(id, Down), 0);
    peer.write_all(b"abcd").await.unwrap();
    timeout(TIME, io.changed()).await.unwrap().unwrap();
    assert_eq!(app.take_io_changes(), Some(HashSet::from([id])));
    assert_eq!(app.task_transferred(id, Down), 4);
    // 保持余下正文未发送，暂停后连接释放且已结算流量不变。
    apply(&app, Command::Pause(Target::Task(id))).await;
    timeout(TIME, io.changed()).await.unwrap().unwrap();
    assert_eq!(app.take_io_changes(), Some(HashSet::from([id])));
    assert_eq!(app.task_transferred(id, Down), 4);
    assert!(app.management().connections(id).await.unwrap().is_empty());
    assert!(!io.has_changed().unwrap());
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn task_events_deliver_writes_completion_and_removal_without_polling() {
    let dir = tempfile::tempdir().unwrap();
    let app = open(&dir).await;
    let mut events = app.task_events();
    let (listener, addr) = listen().await;
    let path = dir.path().join("data");
    let mut task = app
        .add_http(&format!("http://{addr}/body"), path.clone(), DISK, true)
        .await
        .unwrap();
    let id = task.id();
    wait(&mut task, HttpState::Paused).await;
    assert!(events.has_changed().unwrap());
    app.task_status(id).await.unwrap();
    events.borrow_and_update();
    // 查询不会触发第二轮通知，空闲的数据库定期保存也不会唤醒订阅者。
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(91)).await;
    for _ in 0..3 {
        app.task_list().await.unwrap();
        app.task_status(id).await.unwrap();
        app.management().connections(id).await.unwrap();
        app.management().session().await.unwrap();
    }
    tokio::time::resume();
    assert!(!events.has_changed().unwrap());

    apply(&app, Command::Resume(Target::Task(id))).await;
    let mut peer = next(&listener).await;
    exchange(&mut peer, "HTTP/1.1 200 OK\r\nContent-Length: 8\r\n\r\n").await;
    timeout(TIME, async {
        loop {
            events.changed().await.unwrap();
            if app.task_status(id).await.unwrap().view.task.selected_size == Some(8) {
                break;
            }
        }
    })
    .await
    .unwrap();
    // 只发送第一个块，再等待主动通知。无 ETag 时不会额外提交中间断点。
    peer.write_all(b"abcd").await.unwrap();
    timeout(TIME, async {
        loop {
            events.changed().await.unwrap();
            if app.task_status(id).await.unwrap().view.task.written == 4 {
                break;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(fs::read(&path).unwrap(), b"abcd");
    peer.write_all(b"efgh").await.unwrap();
    timeout(TIME, async {
        loop {
            events.changed().await.unwrap();
            if app.http_state(id).await.unwrap() == HttpState::Completed {
                break;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(fs::read(path).unwrap(), b"abcdefgh");
    events.borrow_and_update();
    apply(&app, Command::Remove(id)).await;
    assert!(events.has_changed().unwrap());
    assert!(app.task_list().await.unwrap().is_empty());
    app.shutdown().await.unwrap();
    assert!(events.has_changed().is_err());
}

#[tokio::test]
async fn task_events_wake_when_http_driver_fails_without_a_command() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = settings();
    config.retry.max_retries = 0;
    let app = Runtime::open_trial(config, dir.path()).await.unwrap();
    let (listener, addr) = listen().await;
    let task = app
        .add_http(
            &format!("http://{addr}/busy"),
            dir.path().join("data"),
            DISK,
            false,
        )
        .await
        .unwrap();
    let mut peer = next(&listener).await;
    exchange(&mut peer, "").await;
    let mut events = app.task_events();
    peer.write_all(BUSY.as_bytes()).await.unwrap();
    timeout(TIME, async {
        loop {
            events.changed().await.unwrap();
            if matches!(
                app.http_state(task.id()).await.unwrap(),
                HttpState::Failed(_)
            ) {
                break;
            }
        }
    })
    .await
    .unwrap();
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn disconnect_during_header_wait_restores_without_spending_the_retry_budget() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = settings();
    config.retry.max_retries = 0;
    let app = Runtime::open_trial(config, dir.path()).await.unwrap();
    let (listener, addr) = listen().await;
    let mut task = app
        .add_http(
            &format!("http://{addr}/offline"),
            dir.path().join("offline"),
            DISK,
            false,
        )
        .await
        .unwrap();
    let mut first = next(&listener).await;
    exchange(&mut first, "").await;
    app.set_online(false).await.unwrap();
    wait(&mut task, HttpState::Offline).await;
    assert_eq!(
        timeout(TIME, first.read(&mut [0; 1]))
            .await
            .unwrap()
            .unwrap(),
        0
    );
    let state = app.management().session().await.unwrap();
    assert!(!state.online);
    assert_eq!(
        (
            state.active.downloads,
            state.network.connected,
            state.windows.bytes
        ),
        (0, 0, 0)
    );
    app.set_online(true).await.unwrap();
    exchange(next(&listener).await, OK).await;
    wait(&mut task, HttpState::Completed).await;
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn receipt_lookup_works_before_and_after_commit_when_parent_is_missing() {
    let dir = tempfile::tempdir().unwrap();
    let app = open(&dir).await;
    let dest = dir.path().canonicalize().unwrap().join("volume");
    let output = dest.join("out");
    let url = "https://localhost/data";
    let m = app.management();
    assert_eq!(m.find_http(url, output.clone()).await.unwrap(), None);
    assert!(!dest.exists());
    fs::create_dir(&dest).unwrap();
    let id = app
        .add_http(url, output.clone(), DISK, true)
        .await
        .unwrap()
        .id();
    fs::rename(&dest, dest.with_file_name("moved")).unwrap();
    assert_eq!(m.find_http(url, output.clone()).await.unwrap(), Some(id));
    assert_eq!(
        m.find_http("https://localhost/other", output)
            .await
            .unwrap(),
        None
    );
    assert!(!dest.exists());
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn explicit_parent_alias_is_not_a_new_download_destination() {
    let dir = tempfile::tempdir().unwrap();
    let app = open(&dir).await;
    fs::create_dir(dir.path().join("child")).unwrap();
    let url = "https://localhost/data";
    let first = app
        .add_http(url, dir.path().join("child/../out"), DISK, true)
        .await
        .unwrap();
    let second = app
        .add_http(url, dir.path().join("out"), DISK, false)
        .await
        .unwrap();
    assert_eq!(first.id(), second.id());
    assert_eq!(app.management().task_ids().await.unwrap(), [first.id()]);
    assert!(!dir.path().join("out（1）").exists());
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn one_job_per_instance_honors_all_gates_and_priority() {
    let dir = tempfile::tempdir().unwrap();
    let app = open(&dir).await;
    let m = app.management();
    let (listener, addr) = listen().await;
    let first = format!("http://{addr}/one?token=local-secret");
    let second = format!("http://{addr}/two");
    let path = dir.path().join("same.bin");
    let mut a = app
        .add_http(&first, path.clone(), DISK, true)
        .await
        .unwrap();
    let again = app
        .add_http(&first, path.clone(), DISK, false)
        .await
        .unwrap();
    assert_eq!(a.id(), again.id());
    wait(&mut a, HttpState::Paused).await;
    assert_eq!(
        app.restore_http(a.id(), &first, DiskId(2)).await.err(),
        Some(HttpError::Kernel(Error::Conflict))
    );
    apply(&app, Command::Pause(Target::Protocol(Protocol::Http))).await;
    apply(&app, Command::Resume(Target::Task(a.id()))).await;
    let mut b = app.add_http(&second, path, DISK, false).await.unwrap();
    wait(&mut b, HttpState::Paused).await;
    assert_ne!(a.id(), b.id());
    let original = app.http_output(a.id()).await.unwrap();
    let renamed = app.http_output(b.id()).await.unwrap();
    assert_ne!(original, renamed);
    apply(&app, Command::Priority(b.id(), 5)).await;
    app.set_online(false).await.unwrap();
    apply(&app, Command::Resume(Target::Protocol(Protocol::Http))).await;
    wait(&mut b, HttpState::Offline).await;
    let scope = Scope::Direction(Down);
    let set = |expected, limit| Command::SetLimit {
        scope,
        expected,
        limit,
    };
    apply(&app, set(None, Limit::Blocked)).await;
    app.set_online(true).await.unwrap();
    wait(&mut a, HttpState::Blocked).await;
    wait(&mut b, HttpState::Blocked).await;
    assert_eq!(m.session().await.unwrap().network.recent_dials, 0);
    let version = m.limit(scope).await.unwrap().saved.unwrap().revision;
    apply(&app, set(Some(version), Limit::Unlimited)).await;
    let mut high = next(&listener).await;
    let head = exchange(&mut high, "").await;
    assert!(head.starts_with("GET /two "));
    assert_eq!(a.state(), HttpState::Queued);
    assert_eq!(m.connections(a.id()).await.unwrap().len(), 0);
    let mut same = app
        .add_http(&second, original.clone(), DISK, false)
        .await
        .unwrap();
    assert_eq!(same.id(), b.id());
    high.write_all(OK.as_bytes()).await.unwrap();
    wait(&mut same, HttpState::Completed).await;
    assert!(
        exchange(next(&listener).await, OK)
            .await
            .starts_with("GET /one?token=")
    );
    wait(&mut a, HttpState::Completed).await;
    assert_eq!(again.state(), HttpState::Completed);
    assert_eq!(m.task_ids().await.unwrap(), [a.id(), b.id()]);
    for file in [original, renamed] {
        assert_eq!(fs::read(file).unwrap(), b"data");
    }
    app.shutdown().await.unwrap();
    assert_eq!(m.list().await, Err(Error::Closed));
    let db = fs::read(dir.path().join("application/db/tasks.sqlite3")).unwrap();
    assert!(
        !db.windows(b"local-secret".len())
            .any(|s| s == b"local-secret")
    );
}

async fn wait_written(app: &Runtime, id: TaskId, expected: u64) -> Snapshot {
    timeout(TIME, async {
        loop {
            let state = app.management().snapshot(id).await.unwrap().task;
            if state.written == expected {
                return state;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_syncs_a_partial_http_window_before_closing_the_database() {
    let dir = tempfile::tempdir().unwrap();
    let app = open(&dir).await;
    let (listener, addr) = listen().await;
    let url = format!("http://{addr}/file");
    let output = dir.path().join("file");
    let task = app
        .add_http(&url, output.clone(), DISK, false)
        .await
        .unwrap();
    let id = task.id();
    let mut stream = next(&listener).await;
    exchange(
        &mut stream,
        "HTTP/1.1 200 OK\r\nContent-Length: 8\r\nETag: \"v1\"\r\n\r\nabcdef",
    )
    .await;
    assert_eq!(wait_written(&app, id, 6).await.recoverable, 0);

    // 保持对端连接，直接关应用。断点只能由关停流程提交，不能借助暂停或断网。
    timeout(TIME, app.shutdown()).await.unwrap().unwrap();
    assert_eq!(task.state(), HttpState::Closed);
    assert_eq!(
        timeout(TIME, stream.read(&mut [0])).await.unwrap().unwrap(),
        0
    );
    let app = open(&dir).await;
    let saved = app.management().snapshot(id).await.unwrap().task;
    assert_eq!(
        (saved.written, saved.recoverable, saved.paused),
        (6, 6, false)
    );
    let mut task = app.restore_http(id, &url, DISK).await.unwrap();
    let head = exchange(
        next(&listener).await,
        "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 6-7/8\r\nContent-Length: 2\r\nETag: \"v1\"\r\n\r\ngh",
    ).await;
    assert!(head.contains("\r\nRange: bytes=6-\r\nIf-Range: \"v1\"\r\n"));
    wait(&mut task, HttpState::Completed).await;
    assert_eq!(fs::read(output).unwrap(), b"abcdefgh");
    app.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn paused_restart_validates_address_before_resuming_one_verified_prefix() {
    let dir = tempfile::tempdir().unwrap();
    let app = open(&dir).await;
    let (listener, addr) = listen().await;
    let url = format!("http://{addr}/item?q=test");
    let output = dir.path().join("file");
    let mut task = app
        .add_http(&url, output.clone(), DISK, false)
        .await
        .unwrap();
    let id = task.id();
    let mut stream = next(&listener).await;
    exchange(&mut stream, resume::PARTIAL).await;
    wait_written(&app, id, 8).await;
    apply(&app, Command::Pause(Target::Task(id))).await;
    wait(&mut task, HttpState::Paused).await;
    assert_eq!(
        timeout(TIME, stream.read(&mut [0u8; 1]))
            .await
            .unwrap()
            .unwrap(),
        0
    );
    app.shutdown().await.unwrap();
    assert_eq!(task.state(), HttpState::Closed);
    let app = open(&dir).await;
    let wrong = format!("http://{addr}/item?q=other");
    assert_eq!(app.http_state(id).await.unwrap(), HttpState::AwaitingSource);
    assert_eq!(
        app.restore_http(id, &wrong, DISK).await.err(),
        Some(HttpError::Kernel(Error::InvalidInput))
    );
    let mut task = app.restore_http(id, &url, DISK).await.unwrap();
    wait(&mut task, HttpState::Paused).await;
    assert_eq!(app.http_state(id).await.unwrap(), HttpState::Paused);
    assert_eq!(
        app.management()
            .session()
            .await
            .unwrap()
            .network
            .recent_dials,
        0
    );
    assert_eq!(fs::read(&output).unwrap(), b"abcdefgh");
    apply(&app, Command::Resume(Target::Task(id))).await;
    let head = exchange(next(&listener).await, resume::REST).await;
    assert!(head.contains("\r\nRange: bytes=8-\r\nIf-Range: \"v1\"\r\n"));
    wait(&mut task, HttpState::Completed).await;
    assert_eq!(fs::read(output).unwrap(), b"abcdefghijkl");
    assert_eq!(
        app.management()
            .limit(Scope::Combined)
            .await
            .unwrap()
            .usage
            .transferred,
        4
    );
    app.shutdown().await.unwrap();
    let app = open(&dir).await;
    assert_eq!(app.http_state(id).await.unwrap(), HttpState::Completed);
    assert_eq!(
        app.management()
            .session()
            .await
            .unwrap()
            .network
            .recent_dials,
        0
    );
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn restored_output_is_not_created_by_listing_binding_or_resuming_offline() {
    let dir = tempfile::tempdir().unwrap();
    let app = open(&dir).await;
    let (listener, addr) = listen().await;
    let url = format!("http://{addr}/idle");
    let output = dir.path().join("idle");
    let id = app
        .add_http(&url, output.clone(), DISK, true)
        .await
        .unwrap()
        .id();
    app.shutdown().await.unwrap();
    fs::remove_file(&output).unwrap();

    let app = open(&dir).await;
    app.set_online(false).await.unwrap();
    assert_eq!(app.management().list().await.unwrap().len(), 1);
    assert!(!output.exists());
    let mut task = app.restore_http(id, &url, DISK).await.unwrap();
    wait(&mut task, HttpState::Paused).await;
    assert!(!output.exists());
    apply(&app, Command::Resume(Target::Task(id))).await;
    wait(&mut task, HttpState::Offline).await;
    assert!(!output.exists());

    app.set_online(true).await.unwrap();
    let request = exchange(next(&listener).await, OK).await;
    assert!(!request.contains("Range:"));
    wait(&mut task, HttpState::Completed).await;
    assert_eq!(fs::read(output).unwrap(), b"data");
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn automatic_recovery_after_interrupted_get_reuses_only_synced_bytes() {
    let log = download_kernel::diagnostics::TransferLog::default();
    log.attach_worker();
    let dir = tempfile::tempdir().unwrap();
    let app = open(&dir).await;
    let (url, requests) = server(vec![resume::PARTIAL, resume::REST]).await;
    let path = dir.path().join("auto");
    let mut task = app.add_http(&url, path.clone(), DISK, false).await.unwrap();
    wait(&mut task, HttpState::Completed).await;
    let headers = requests.await.unwrap();
    let events = serde_json::to_value(log.drain()).unwrap();
    let rows = events.as_array().unwrap();
    assert!(
        rows.iter()
            .any(|e| e["op"] == "http_retry" && e["warn"] == true)
    );
    assert!(
        rows.iter()
            .any(|e| e["op"] == "ranges"
                && e["detail"].as_str().unwrap().contains("resumed_bytes=8"))
    );
    assert!(!events.to_string().contains("127.0.0.1"));
    assert!(headers[1].contains("\r\nRange: bytes=8-\r\nIf-Range: \"v1\"\r\n"));
    assert_eq!(fs::read(path).unwrap(), b"abcdefghijkl");
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn retry_after_releases_slots_and_removal_never_recreates_a_task() {
    let dir = tempfile::tempdir().unwrap();
    let app = open(&dir).await;
    let (listener, addr) = listen().await;
    let url = format!("http://{addr}/busy");
    let path = dir.path().join("file");
    let mut old = app.add_http(&url, path.clone(), DISK, false).await.unwrap();
    exchange(
        next(&listener).await,
        "HTTP/1.1 429 Too Many Requests\r\nRetry-After: 2\r\nContent-Length: 0\r\n\r\n",
    )
    .await;
    let waiting = timeout(
        TIME,
        old.wait_for(|s| matches!(s, HttpState::Waiting { .. })),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(
        matches!(waiting,HttpState::Waiting {reason: HttpError::RetryAfter {status:429,delay},..} if delay==Duration::from_secs(2))
    );
    assert_eq!(
        app.retry_http(old.id()).await.err(),
        Some(HttpError::Kernel(Error::Conflict))
    );
    let session = app.management().session().await.unwrap();
    assert_eq!(
        (
            session.active.downloads,
            session.windows.bytes,
            session.network.connected
        ),
        (0, 0, 0)
    );
    let mut other = app
        .add_http(
            &format!("http://{addr}/ok"),
            dir.path().join("ok"),
            DISK,
            false,
        )
        .await
        .unwrap();
    assert!(
        exchange(next(&listener).await, OK)
            .await
            .starts_with("GET /ok ")
    );
    wait(&mut other, HttpState::Completed).await;
    apply(&app, Command::Pause(Target::All)).await;
    wait(&mut old, HttpState::Paused).await;
    apply(&app, Command::Remove(old.id())).await;
    wait(&mut old, HttpState::Removed).await;
    assert_eq!(app.http_state(old.id()).await, Err(Error::Missing));
    assert_eq!(
        app.restore_http(old.id(), &url, DISK).await.err(),
        Some(HttpError::Kernel(Error::Missing))
    );
    let mut new = app.add_http(&url, path, DISK, false).await.unwrap();
    assert_ne!(new.id(), old.id());
    apply(&app, Command::Resume(Target::All)).await;
    exchange(next(&listener).await, OK).await;
    wait(&mut new, HttpState::Completed).await;
    assert_eq!(old.state(), HttpState::Removed);
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn exhausted_or_permanent_failures_require_explicit_retry() {
    let dir = tempfile::tempdir().unwrap();
    let app = open(&dir).await;
    let (url, requests) = server(vec![
        BUSY,
        BUSY,
        BUSY,
        "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n",
        OK,
    ])
    .await;
    let path = dir.path().join("fail");
    let mut task = app.add_http(&url, path.clone(), DISK, false).await.unwrap();
    wait(&mut task, HttpState::Failed(HttpError::Status(503))).await;
    let same = app.add_http(&url, path, DISK, false).await.unwrap();
    assert_eq!(same.state(), task.state());
    app.retry_http(task.id()).await.unwrap();
    wait(&mut task, HttpState::Failed(HttpError::Status(404))).await;
    assert_ne!(
        app.management()
            .snapshot(task.id())
            .await
            .unwrap()
            .task
            .download,
        Download::Completed
    );
    let mut observer = app.retry_http(task.id()).await.unwrap();
    drop(task);
    wait(&mut observer, HttpState::Completed).await;
    assert_eq!(requests.await.unwrap().len(), 5);
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn server_wait_above_budget_stays_failed_and_shutdown_releases_running_probe() {
    let dir = tempfile::tempdir().unwrap();
    let app = open(&dir).await;
    let (url, requests) = server(vec![
        "HTTP/1.1 503 Busy\r\nRetry-After: 100\r\nContent-Length: 0\r\n\r\n",
    ])
    .await;
    let mut failed = app
        .add_http(&url, dir.path().join("budget"), DISK, false)
        .await
        .unwrap();
    wait(
        &mut failed,
        HttpState::Failed(HttpError::RetryAfter {
            status: 503,
            delay: Duration::from_secs(100),
        }),
    )
    .await;
    requests.await.unwrap();
    apply(
        &app,
        Command::SetSlots(Slots {
            downloads: 0,
            uploads: 1,
        }),
    )
    .await;
    let (listener, addr) = listen().await;
    let url = format!("http://{addr}/pending");
    let mut task = app
        .add_http(&url, dir.path().join("pending"), DISK, false)
        .await
        .unwrap();
    wait(&mut task, HttpState::Blocked).await;
    apply(
        &app,
        Command::SetSlots(Slots {
            downloads: 1,
            uploads: 1,
        }),
    )
    .await;
    let mut socket = next(&listener).await;
    exchange(&mut socket, "").await;
    timeout(TIME, app.shutdown()).await.unwrap().unwrap();
    assert_eq!(task.state(), HttpState::Closed);
    assert_eq!(
        timeout(TIME, socket.read(&mut [0u8; 1]))
            .await
            .unwrap()
            .unwrap(),
        0
    );
    let app = open(&dir).await;
    assert_eq!(app.management().list().await.unwrap().len(), 2);
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn task_scoped_pause_drains_a_partial_http_window_before_resume() {
    let dir = tempfile::tempdir().unwrap();
    let app = Runtime::open_task_scoped(settings(), dir.path())
        .await
        .unwrap();
    let (listener, addr) = listen().await;
    let file = dir.path().join("out");
    let mut task = app
        .add_http(&format!("http://{addr}/file"), file.clone(), DISK, false)
        .await
        .unwrap();
    let id = task.id();
    let mut s = next(&listener).await;
    exchange(
        &mut s,
        "HTTP/1.1 200 OK\r\nContent-Length: 8\r\nETag: \"v1\"\r\n\r\nabcdef",
    )
    .await;
    assert_eq!(wait_written(&app, id, 6).await.recoverable, 0);
    apply(&app, Command::Pause(Target::Task(id))).await;
    wait(&mut task, HttpState::Paused).await;
    assert_eq!(
        app.management()
            .snapshot(id)
            .await
            .unwrap()
            .task
            .recoverable,
        6
    );
    apply(&app, Command::Resume(Target::Task(id))).await;
    let head=exchange(next(&listener).await,"HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 6-7/8\r\nContent-Length: 2\r\nETag: \"v1\"\r\n\r\ngh").await;
    assert!(head.contains("\r\nRange: bytes=6-\r\nIf-Range: \"v1\"\r\n"));
    wait(&mut task, HttpState::Completed).await;
    assert_eq!(fs::read(&file).unwrap(), b"abcdefgh");
    app.shutdown().await.unwrap();
}
