use super::*;
use crate::config::Settings;
use download_kernel::bt::Torrent;
use serde_json::{Value, json};
use std::{fmt::Write, fs};

async fn service(root: &Path) -> Service {
    let config = json!({
        "client_id":"duplicates", "document_path":root,
        "loopback_only":true, "start_offline": true, "bt_port": 54666
    });
    let settings = Settings::local(&serde_json::to_vec(&config).unwrap()).unwrap();
    Service::open(settings, Default::default()).await.unwrap()
}

async fn add(app: &Service, source: Value) -> Result<Value, Error> {
    let data = serde_json::to_vec(&json!({"source":source,"paused": true})).unwrap();
    let bytes = if source["kind"] == "imported_torrent" {
        fs::read(app.settings.document_path.join("fixture.torrent")).unwrap()
    } else {
        Vec::new()
    };
    app.dispatch("POST", "/tasks/add", &data, bytes).await
}

fn magnet(directory: &Path, hash: &str) -> Value {
    json!({"kind":"public_magnet","directory":directory,
        "uri":format!("magnet:?xt=urn:btih:{hash}")})
}

async fn preview(app: &Service, directory: &Path, private: bool) -> (Value, String) {
    let site = "http://127.0.0.1/announce";
    let flag = if private { "7:privatei1e" } else { "" };
    let mut raw = format!(
        "d8:announce{}:{site}4:infod5:filesld6:lengthi2e4:pathl1:aeed6:lengthi2e4:pathl1:beee4:name4:root12:piece lengthi4e6:pieces20:",
        site.len()
    ).into_bytes();
    // data 的 BT v1 片摘要。该片横跨两个两字节文件。
    raw.extend_from_slice(
        b"\xa1\x7c\x9a\xaa\x61\xe8\x0a\x1b\xf7\x1d\x0d\x85\x0a\xf4\xe5\xba\xa9\x80\x0b\xbd",
    );
    raw.extend_from_slice(flag.as_bytes());
    raw.extend_from_slice(b"ee");
    let mut hash = String::new();
    for byte in Torrent::parse(&raw).unwrap().info_hash() {
        write!(hash, "{byte:02x}").unwrap();
    }
    let path = directory.join("fixture.torrent");
    fs::write(&path, &raw).unwrap();
    let meta = app
        .dispatch("POST", "/bt/preview", b"{}", raw)
        .await
        .unwrap();
    (
        json!({"kind":"imported_torrent","directory":directory,"name":"root","selected":[0],
        "fingerprint":meta["fingerprint"],"request":"1".repeat(64)}),
        hash,
    )
}

#[tokio::test]
async fn pending_magnet_matches_by_hash_and_invalid_destination_keeps_the_original() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let app = service(&root).await;
    let hash = "ab".repeat(20);
    let original = add(&app, magnet(&root, &hash)).await.unwrap();
    let mut alternate = magnet(&root, &hash);
    alternate["uri"] = json!(format!("magnet:?xt=urn:btih:{hash}&dn=other"));
    assert_eq!(add(&app, alternate).await.unwrap(), original);
    let target = root.join("target");
    assert!(add(&app, magnet(&target, &hash)).await.is_err());
    assert_eq!(add(&app, magnet(&root, &hash)).await.unwrap(), original);
    fs::create_dir(&target).unwrap();
    let moved = add(&app, magnet(&target, &hash)).await.unwrap();
    assert_ne!(moved, original);
    assert_eq!(app.kernel.management().task_ids().await.unwrap().len(), 1);
    app.kernel.shutdown().await.unwrap();
}

#[tokio::test]
async fn imported_hash_matches_magnet_and_replacement_preserves_files_and_parts() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let app = service(&root).await;
    let (source, hash) = preview(&app, &root, false).await;
    let original = add(&app, source).await.unwrap();
    let file = original["outputs"][0].as_str().unwrap();
    fs::write(file, b"da").unwrap();
    // 磁盘上已有内容不能代替 BT 的分片校验。
    let old_id = serde_json::from_value(original["task_id"].clone()).unwrap();
    assert_eq!(
        app.kernel
            .management()
            .media_available(old_id, std::path::PathBuf::from(file).into(), 0)
            .await
            .unwrap(),
        0
    );
    let parts = root.join("application/.parts").join(&hash);
    fs::create_dir_all(&parts).unwrap();
    fs::write(parts.join("0"), b"data").unwrap();
    let again = add(&app, magnet(&root, &hash)).await.unwrap();
    assert_eq!(again["task_id"], original["task_id"]);
    let target = root.join("target");
    fs::create_dir(&target).unwrap();
    let moved = add(&app, magnet(&target, &hash)).await.unwrap();
    assert_ne!(moved["task_id"], original["task_id"]);
    assert_eq!(fs::read(file).unwrap(), b"da");
    assert_eq!(fs::read(parts.join("0")).unwrap(), b"data");
    let id = serde_json::from_value(moved["task_id"].clone()).unwrap();
    let files = app.kernel.management().bt_outputs(id).await.unwrap();
    assert_eq!(files.verified_bytes, [Some(2), Some(2)]);
    // 即使相邻文件共享同一校验片，读取也不能越过所选文件的末尾。
    for path in files.outputs.iter().flatten() {
        assert_eq!(
            app.kernel
                .management()
                .media_available(id, path.clone().into(), 1)
                .await
                .unwrap(),
            1
        );
    }
    assert_eq!(app.kernel.management().task_ids().await.unwrap().len(), 1);
    app.kernel.shutdown().await.unwrap();
}

#[tokio::test]
async fn public_magnet_cannot_reuse_or_replace_a_private_import() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let app = service(&root).await;
    let (source, hash) = preview(&app, &root, true).await;
    let original = add(&app, source.clone()).await.unwrap();
    let target = root.join("target");
    fs::create_dir(&target).unwrap();
    for path in [&root, &target] {
        assert_eq!(add(&app, magnet(path, &hash)).await, Err(Error::Blocked));
    }
    assert_eq!(add(&app, source).await.unwrap(), original);
    app.kernel.shutdown().await.unwrap();
}

#[tokio::test]
async fn rejected_file_selection_and_conflicting_hashes_do_not_retire_the_previous_task() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let app = service(&root).await;
    let (source, hash) = preview(&app, &root, false).await;
    let original = add(&app, source.clone()).await.unwrap();
    let target = root.join("second");
    fs::create_dir(&target).unwrap();
    let mut wrong = source.clone();
    wrong["directory"] = json!(target);
    assert_eq!(add(&app, wrong.clone()).await, Err(Error::Conflict));
    let _ = preview(&app, &root, false).await;
    wrong["request"] = json!("2".repeat(64));
    wrong["selected"] = json!([2]);
    assert_eq!(add(&app, wrong).await, Err(Error::InvalidInput));
    let mut candidate = magnet(&target, &hash);
    candidate["uri"] = json!(format!("magnet:?xt=urn:btih:{hash}&so=99"));
    assert_eq!(add(&app, candidate.clone()).await, Err(Error::InvalidInput));
    candidate["uri"] = json!(format!(
        "magnet:?xt=urn:btih:{hash}&xt=urn:btmh:1220{}",
        "ab".repeat(32)
    ));
    candidate["directory"] = json!(root);
    assert_eq!(
        add(&app, candidate).await.unwrap()["task_id"],
        original["task_id"]
    );
    assert_eq!(add(&app, source).await.unwrap(), original);
    app.kernel.shutdown().await.unwrap();
}

#[tokio::test]
async fn unresolved_magnet_can_be_replaced_with_a_local_file_and_reopened() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let app = service(&root).await;
    let (source, hash) = preview(&app, &root, false).await;
    let original = add(&app, magnet(&root, &hash)).await.unwrap();
    let imported = add(&app, source).await.unwrap();
    assert_ne!(imported["task_id"], original["task_id"]);
    assert!(imported["outputs"][0].is_string());
    app.kernel.shutdown().await.unwrap();
    let app = service(&root).await;
    let after = add(&app, magnet(&root, &hash)).await.unwrap();
    assert_eq!(after["task_id"], imported["task_id"]);
    assert_eq!(app.kernel.management().task_ids().await.unwrap().len(), 1);
    app.kernel.shutdown().await.unwrap();
}

#[tokio::test]
async fn complete_digest_is_unique_across_restart_even_with_identical_wire_prefix() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let short = "ab".repeat(20);
    let long = format!("{short}{}", "cd".repeat(12));
    let mut full = magnet(&root, &short);
    full["uri"] = json!(format!("magnet:?xt=urn:btmh:1220{long}"));
    let mut dual = full.clone();
    dual["uri"] = json!(format!(
        "magnet:?xt=urn:btmh:1220{long}&xt=urn:btih:{short}"
    ));
    let app = service(&root).await;
    let a = add(&app, dual.clone()).await.unwrap();
    let b = add(&app, full.clone()).await.unwrap();
    assert_ne!(a["task_id"], b["task_id"]);
    assert_eq!(a, add(&app, magnet(&root, &short)).await.unwrap());
    app.kernel.shutdown().await.unwrap();
    let app = service(&root).await;
    assert_eq!(add(&app, dual).await.unwrap(), a);
    assert_eq!(add(&app, full).await.unwrap(), b);
    app.kernel.shutdown().await.unwrap();
}
