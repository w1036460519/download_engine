//! 同一请求路径只影响输出命名。重复添加和重启沿用原实例，其他 URL 独立占用文件。
use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_collisions_survive_restart_even_if_preferred_name_becomes_free() {
    let f = Fixture::new().await;
    let c = client();
    let original = f.dir.path().join("movie.mp4");
    fs::write(&original, b"original").unwrap();
    let (a, b) = ("https://127.0.0.1/file?v=1", "https://127.0.0.1/file?v=2");
    let (first, second) = tokio::join!(
        c.add(&f.h, a, original.clone(), true),
        c.add(&f.h, b, original.clone(), false)
    );
    let (first, second) = (first.unwrap(), second.unwrap());
    assert_ne!(first, second);
    let path = f.h.http_output(first).await.unwrap();
    let other = f.h.http_output(second).await.unwrap();
    let mut names = [path.file_name().unwrap(), other.file_name().unwrap()];
    names.sort();
    assert_eq!(names[0], "movie (1).mp4");
    assert_eq!(names[1], "movie (2).mp4");
    assert_eq!(fs::read(&original).unwrap(), b"original");
    let dir = f.close().await;
    fs::rename(&original, dir.path().join("moved.mp4")).unwrap();
    let f = Fixture::open(dir).await;
    assert_eq!(
        c.add(&f.h, a, original.clone(), false).await.unwrap(),
        first
    );
    assert!(f.h.snapshot(first).await.unwrap().task.paused);
    assert_eq!(f.h.http_output(first).await.unwrap(), path);
    assert_eq!(f.h.http_output(second).await.unwrap(), other);
    assert!(!original.exists());
    f.h.submit(Command::Purge(first))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(f.h.http_output(first).await, Err(Error::Missing));
    assert!(!path.exists() && other.exists());
    assert_eq!(
        fs::read(f.dir.path().join("moved.mp4")).unwrap(),
        b"original"
    );
    f.close().await;
}

#[tokio::test]
async fn different_urls_with_identical_etags_and_content_do_not_share_checkpoints() {
    let f = Fixture::new().await;
    let c = client();
    let (l, addr) = listen().await;
    let a = format!("http://{addr}/one");
    let b = format!("http://{addr}/two");
    let first = f.add(&c, &a).await;
    let second = f.add(&c, &b).await;
    assert_ne!(first, second);
    let mut job = run_job(&f, &c, first, &a);
    let (s, _) = l.accept().await.unwrap();
    let req = exchange(
        s,
        "HTTP/1.1 200 OK\r\nETag: \"v\"\r\nContent-Length: 8\r\n\r\nabcd",
    )
    .await;
    assert!(req.starts_with("GET /one "));
    assert_eq!(job.await.unwrap(), Err(HttpError::Incomplete));
    assert_eq!(f.h.snapshot(first).await.unwrap().task.recoverable, 4);
    assert_eq!(
        c.run(&f.h, first, &b, DISK, Instant::now() + TIME).await,
        Err(HttpError::Kernel(Error::InvalidInput))
    );
    job = run_job(&f, &c, second, &b);
    let (s, _) = l.accept().await.unwrap();
    let req = exchange(
        s,
        "HTTP/1.1 200 OK\r\nETag: \"v\"\r\nContent-Length: 8\r\n\r\nabcdefgh",
    )
    .await;
    assert!(req.starts_with("GET /two ") && !req.contains("Range:"));
    job.await.unwrap().unwrap();
    assert_eq!(f.bytes(), b"abcd");
    let path = f.h.http_output(second).await.unwrap();
    assert_eq!(path.file_name().unwrap(), "output (1)");
    assert_eq!(fs::read(path).unwrap(), b"abcdefgh");
    f.close().await;
}
