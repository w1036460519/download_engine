use super::*;
use crate::{api::Service, config::Settings};
use serde_json::json;
use std::time::Duration;
use tokio::time::{Instant, sleep, timeout};

fn fields(driver: DriverState) -> Value {
    let mut data = json!({});
    apply_state(&mut data, driver);
    data
}

#[test]
fn retry_and_terminal_failure_expose_codes_without_private_driver_data() {
    let retry = HttpError::RetryAfter {
        status: 429,
        delay: Duration::from_secs(10),
    };
    assert_eq!(
        fields(DriverState::Http(HttpState::Waiting {
            reason: retry,
            until: Instant::now(),
        })),
        json!({"state":"Waiting","failure_kind":"http_status","http_status":429}),
    );
    assert_eq!(
        fields(DriverState::Http(HttpState::Failed(HttpError::Status(503)))),
        json!({"state":"Failed","failure_kind":"http_status","http_status":503}),
    );
    assert_eq!(
        fields(DriverState::Bt(BtState::Failed(discovery::Failure::Peer(
            BtError::Integrity(123),
        )))),
        json!({"state":"Failed","failure_kind":"torrent"}),
    );
    assert_eq!(
        fields(DriverState::Ed2k(Ed2kState::Failed(Ed2kError::Kernel(
            Error::Storage
        )))),
        json!({"state":"Failed","failure_kind":"disk_io"}),
    );
    for (driver, expected) in [
        (DriverState::Bt(BtState::AwaitingLayout), "AwaitingLayout"),
        (DriverState::Bt(BtState::Resolving), "Resolving"),
        (DriverState::Ed2k(Ed2kState::Blocked), "Blocked"),
        (DriverState::Http(HttpState::Offline), "Offline"),
    ] {
        assert_eq!(fields(driver), json!({"state":expected}));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn list_preserves_order_and_matches_detail_before_and_after_restart() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let config = json!({
        "auth_token": "0".repeat(64), "client_id":"states", "document_path":root,
        "loopback_only":true, "start_offline": true, "bt_port": 54666, "ed2k_port": 54662
    });
    let sources = [
        json!({"kind":"public_magnet","directory":root,
            "uri":"magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567"}),
        json!({"kind":"http","url":"http://127.0.0.1:4545/secret?token=x","output":root.join("private.bin")}),
        json!({"kind":"ed2k","link":"ed2k://|file|a|1|BDE52CB31DE33E46245E05FBDBD6FB24|/","output":root.join("a")}),
    ];
    let mut ids = Vec::new();
    for _ in 0..2 {
        let (_, settings) = Settings::parse(&serde_json::to_vec(&config).unwrap()).unwrap();
        let service =
            std::sync::Arc::new(Service::open(settings, Default::default()).await.unwrap());
        let session = service.route("GET", "/v1/session", &[]).await.unwrap();
        assert_eq!(session["kernel"]["task_states"], true);
        assert_eq!(session["online"], false);
        if ids.is_empty() {
            assert_eq!(
                service.route("GET", "/v1/tasks", &[]).await.unwrap(),
                json!([])
            );
            for source in &sources {
                let body = serde_json::to_vec(&json!({"source":source,"paused":true})).unwrap();
                let result = service.route("POST", "/v1/tasks/add", &body).await.unwrap();
                ids.push(result["task_id"].clone());
            }
        }
        // 首次添加会短暂经历 Queued，等待驱动确认暂停后再比较两个独立快照。
        let rows = timeout(Duration::from_secs(5), async {
            loop {
                let list = service.route("GET", "/v1/tasks", &[]).await.unwrap();
                let rows = list.as_array().unwrap();
                assert_eq!(rows.len(), ids.len());
                if rows.iter().all(|r| r["state"] == "Paused") {
                    break list;
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        for (row, id) in rows.as_array().unwrap().iter().zip(&ids) {
            assert_eq!(row["task_id"], *id);
            assert_eq!(row["view"]["task"]["paused"], true);
            assert_eq!(row.as_object().unwrap().len(), 3);
            let body = serde_json::to_vec(&json!({"task_id":id})).unwrap();
            let detail = service
                .route("POST", "/v1/tasks/detail", &body)
                .await
                .unwrap();
            assert_eq!(row["state"], detail["state"]);
            assert_eq!(row["view"], detail["view"]);
        }
        assert!(!rows.to_string().contains("secret"));
        assert!(!rows.to_string().contains("private.bin"));
        std::sync::Arc::into_inner(service)
            .unwrap()
            .kernel
            .shutdown()
            .await
            .unwrap();
    }
}
