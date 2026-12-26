//! 宿主配置只接受 JSON，内核配置由管理命令单独维护。
use super::{Error, Service, Value, decode, json};
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Key {
    key: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    key: String,
    value: Value,
}

fn check_public_key(key: &str) -> Result<(), Error> {
    if key.starts_with("internal/") {
        return Err(Error::InvalidInput);
    }
    Ok(())
}
impl Service {
    pub(super) async fn config_get(&self, body: &[u8]) -> Result<Value, Error> {
        let key = decode::<Key>(body)?.key;
        check_public_key(&key)?;
        let raw = self.kernel.management().get_config(&key).await?;
        let value = raw
            .as_deref()
            .map(serde_json::from_slice::<Value>)
            .transpose()
            .map_err(|_| Error::InvalidStore)?;
        // 显式保存的 null 和不存在的键需要区分。
        Ok(json!({"found": value.is_some(), "value": value}))
    }

    pub(super) async fn config_set(&self, body: &[u8]) -> Result<Value, Error> {
        let Entry { key, value } = decode(body)?;
        check_public_key(&key)?;
        let bytes = serde_json::to_vec(&value).map_err(|_| Error::InvalidInput)?;
        self.kernel
            .management()
            .set_config(&key, Some(bytes))
            .await?;
        Ok(Value::Null)
    }

    pub(super) async fn config_delete(&self, body: &[u8]) -> Result<Value, Error> {
        let key = decode::<Key>(body)?.key;
        check_public_key(&key)?;
        self.kernel.management().set_config(&key, None).await?;
        Ok(Value::Null)
    }
}

#[cfg(test)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn app_config_round_trips_objects_null_and_deletion_across_restarts() {
    let dir = tempfile::tempdir().unwrap();
    let config = json!({
        "client_id":"config", "document_path":dir.path().canonicalize().unwrap(),
        "loopback_only":true, "start_offline":true, "bt_port": 54766, "ed2k_port": 54762
    });
    let key = br#"{"key":"kernel/settings"}"#;
    for restart in [false, true] {
        let settings = super::Settings::local(&serde_json::to_vec(&config).unwrap()).unwrap();
        let service =
            std::sync::Arc::new(Service::open(settings, Default::default()).await.unwrap());
        if !restart {
            assert_eq!(
                service.route("POST", "/config/get", key).await.unwrap(),
                json!({"found":false,"value":null})
            );
            assert_eq!(
                service.route("POST", "/config/set", key).await,
                Err(Error::InvalidInput)
            );
            service
                .route(
                    "POST",
                    "/config/set",
                    br#"{"key":"kernel/settings","value":{"theme":"dark"}}"#,
                )
                .await
                .unwrap();
        } else {
            assert_eq!(
                service.route("POST", "/config/get", key).await.unwrap(),
                json!({"found":true, "value":{"theme":"dark"}})
            );
            service
                .route(
                    "POST",
                    "/config/set",
                    br#"{"key":"kernel/settings","value":null}"#,
                )
                .await
                .unwrap();
            assert_eq!(
                service.route("POST", "/config/get", key).await.unwrap(),
                json!({"found":true,"value":null})
            );
            service.route("POST", "/config/delete", key).await.unwrap();
            assert_eq!(
                service.route("POST", "/config/get", key).await.unwrap(),
                json!({"found":false,"value":null})
            );
        }
        std::sync::Arc::into_inner(service)
            .unwrap()
            .kernel
            .shutdown()
            .await
            .unwrap();
    }
}
