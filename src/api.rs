//! 本机 HTTP 路由。业务错误均通过 {code,msg,data} 返回。
use crate::{
    error::{TaskError, TaskResult, input},
    logging,
    service::{Service, response::ApiResponse},
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{
    panic::{AssertUnwindSafe, catch_unwind},
    path::PathBuf,
    time::Instant,
};

fn decode<T: DeserializeOwned>(body: &[u8]) -> TaskResult<T> {
    serde_json::from_slice(body).map_err(|e| {
        // serde 的错误消息会引用输入值，只记录出错的类型和位置。
        tracing::warn!(operation = "decode_request", category = ?e.classify(), line = e.line(), column = e.column(), "无法解析请求参数");
        input(format!("JSON 参数无效：{e}"))
    })
}

fn encode<T: Serialize>(operation: &str, response: ApiResponse<T>, started: Instant) -> Vec<u8> {
    // 只记录失败和主动操作。正常心跳、进度轮询和详情读取不逐条写日志。
    let elapsed_ms = started.elapsed().as_millis() as u64;
    if let Some(code) = response.error_code() {
        tracing::warn!(operation, code, elapsed_ms, "下载接口调用失败");
    } else if matches!(
        operation,
        "add_task" | "pause_task" | "resume_task" | "delete_task" | "parse_task" | "set_config"
    ) {
        tracing::info!(operation, code = 0_u8, elapsed_ms, "下载接口处理完成");
    }
    serde_json::to_vec(&response).unwrap_or_else(|_| {
        tracing::error!(operation, code = 1_u8, "无法将接口结果编码为 JSON");
        br#"{"code":1,"msg":"JSON encoding failed","data":null}"#.to_vec()
    })
}

fn run<T: Serialize>(operation: &str, call: impl FnOnce() -> TaskResult<T>) -> Vec<u8> {
    let started = Instant::now();
    encode(operation, call().into(), started)
}

#[derive(Deserialize)]
struct Query {
    /// 上一次已处理的游标，只返回之后发生变化的任务。
    after: u64,
}

#[derive(Deserialize)]
struct Directory {
    directory: PathBuf,
}

#[derive(Serialize)]
struct Heartbeat<'a> {
    /// 当前服务中的最新变更序号，服务重启后会重新计数。
    index: u64,
    /// 当前引擎所属客户端，用来识别客户端连接到了哪个任务库。
    app_id: &'a str,
}

pub(crate) fn route(
    service: &Service,
    app_id: &str,
    method: &str,
    target: &str,
    body: &[u8],
) -> Vec<u8> {
    let (path, query) = target
        .split_once('?')
        .map_or((target, None), |(p, q)| (p, Some(q)));
    logging::with_logging(|| {
        catch_unwind(AssertUnwindSafe(|| match (method, path) {
            ("GET", "/heartbeat") => run("heartbeat", || {
                let after = query
                    .map(|q| {
                        q.strip_prefix("after=")
                            .and_then(|n| n.parse().ok())
                            .ok_or_else(|| input("无效的事件索引"))
                    })
                    .transpose()?;
                Ok(Heartbeat {
                    index: service.heartbeat(after),
                    app_id,
                })
            }),
            ("GET", "/tasks") => run("list_tasks", || service.list_tasks()),
            ("POST", "/tasks/query") => run("query_tasks", || {
                service.changes(decode::<Query>(body)?.after)
            }),
            ("POST", "/tasks/detail") => run("get_task", || service.get_task(decode(body)?)),
            ("POST", "/tasks/add") => run("add_task", || service.add_task(decode(body)?)),
            ("POST", "/tasks/pause") => run("pause_task", || service.pause_task(decode(body)?)),
            ("POST", "/tasks/resume") => run("resume_task", || service.resume_task(decode(body)?)),
            ("POST", "/tasks/delete") => run("delete_task", || service.delete_task(decode(body)?)),
            ("POST", "/tasks/parse") => {
                let started = Instant::now();
                match decode(body).and_then(|params| service.prepare_parse(params)) {
                    Ok(parse) => encode("parse_task", parse(), started),
                    Err(error) => encode::<()>("parse_task", Err(error).into(), started),
                }
            }
            ("POST", "/tasks/files") => run("get_files", || {
                service.get_files(&decode::<Directory>(body)?.directory)
            }),
            ("POST", "/config") => run("set_config", || service.configure(decode(body)?)),
            _ => run::<()>("request", || Err(input("不支持的请求方法或路径"))),
        }))
        .unwrap_or_else(|_| {
            tracing::error!(operation = "request", "处理下载请求时发生内部异常");
            run::<()>("request", || {
                Err(TaskError::Service("下载器内部异常".into()))
            })
        })
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    #[test]
    fn diagnostics_keep_task_correlation_without_copying_private_values() {
        let documents = tempfile::tempdir().unwrap();
        let config = json!({"client_id":"app", "document_path":documents.path(), "dl_rate_limit":0,
            "max_concurrent_downloads":1,"max_retries":0,"network_type":2,"allow_mobile_data":false});
        let mut manager =
            crate::manager::Manager::new(serde_json::from_value(config.clone()).unwrap()).unwrap();
        let file = tempfile::NamedTempFile::new().unwrap();
        let output = file.reopen().unwrap();
        let subscriber = tracing_subscriber::fmt()
            .json()
            .flatten_event(true)
            .with_writer(move || output.try_clone().unwrap())
            .finish();
        let url = "https://example.invalid/file?signature=secret";
        tracing::subscriber::with_default(subscriber, || {
            // 正常的高频查询不产生日志，失败时才需要操作名、错误码和耗时。
            run("heartbeat", || Ok(()));
            let body = run::<()>("add_task", || Err(input(url)));
            assert_eq!(serde_json::from_slice::<Value>(&body).unwrap()["msg"], url);
            let task = crate::task::TaskParams {
                app_id: "app".into(),
                task_id: Some(url.into()),
                save_path: Some(documents.path().join("private-downloads")),
                ..Default::default()
            };
            manager.add_task(task.clone()).unwrap();
            manager.pause_task(task).unwrap();
            let mut updated = config;
            updated["proxy"] = json!({"type":"http","host":"secret.invalid","port":3128,
                "username":"secret-user","password":"secret-password"});
            updated["trackers"] = json!(["https://tracker.invalid/announce?key=secret"]);
            manager
                .configure(serde_json::from_value(updated).unwrap())
                .unwrap();
        });
        let lines = std::fs::read_to_string(file.path()).unwrap();
        assert!(!lines.contains("secret"));
        assert!(!lines.contains("private-downloads"));
        let rows: Vec<Value> = lines
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert!(rows.iter().all(|row| row["operation"] != "heartbeat"));
        let updated = rows
            .iter()
            .find(|row| row["operation"] == "apply_config")
            .unwrap();
        assert_eq!(updated["tracker_count"], 1);
        assert_eq!(updated["proxy_changed"], true);
        assert_eq!(rows[0]["operation"], "add_task");
        assert_eq!(rows[0]["code"], 3);
        assert!(rows[0]["elapsed_ms"].is_u64());
        let added = rows
            .iter()
            .find(|row| row["operation"] == "add_task" && row["task"].is_string())
            .unwrap();
        let paused = rows
            .iter()
            .find(|row| row["operation"] == "save_status")
            .unwrap();
        assert_eq!(added["task"], "11acc3e609a1449d");
        assert_eq!(added["task"], paused["task"]);
    }

    #[test]
    fn routes_read_latest_state_and_only_publish_successful_deletions() {
        let tmp = tempfile::tempdir().unwrap();
        let config = json!({"client_id":"app","document_path":tmp.path(),"dl_rate_limit":0,
            "max_concurrent_downloads":5,"max_retries":2,"network_type":2,"allow_mobile_data":false});
        let service = Service::start(serde_json::from_value(config.clone()).unwrap()).unwrap();
        let request = |method, path, body: &Value| -> Value {
            serde_json::from_slice(&route(
                &service,
                "app",
                method,
                path,
                &serde_json::to_vec(body).unwrap(),
            ))
            .unwrap()
        };
        let params = json!({"app_id":"app","task_id":"https://example.invalid/file","protocol":"http","save_path":tmp.path()});
        let get = |path| request("GET", path, &Value::Null);
        let post = |path| request("POST", path, &params);
        assert_eq!(get("/heartbeat")["data"], json!({"index":0,"app_id":"app"}));
        assert_eq!(request("POST", "/config", &config)["code"], 0);
        assert_eq!(request("POST", "/tasks/add", &json!({}))["code"], 3);
        assert_eq!(get("/tasks/add")["code"], 3);
        assert_eq!(post("/tasks/add")["code"], 0);
        // 全量前取索引，列表读出时可以包含后续更新。
        let cursor = get("/heartbeat")["data"]["index"].as_u64().unwrap();
        assert_eq!(post("/tasks/pause")["code"], 0);
        assert_eq!(get("/tasks")["data"][0]["status"], 1);
        assert_eq!(post("/tasks/resume")["code"], 0);
        let target = format!("/heartbeat?after={cursor}");
        let index = get(&target)["data"]["index"].as_u64().unwrap();
        assert!(index > cursor);
        let changes = request("POST", "/tasks/query", &json!({"after":cursor}));
        let rows = changes["data"]["tasks"].as_array().unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["status"], 4);
        assert!(rows[0].get("files").is_none());
        assert!(rows[0].get("download_rate_history").is_none());
        assert_eq!(post("/tasks/detail")["data"]["task_id"], params["task_id"]);
        assert_eq!(
            request("POST", "/tasks/query", &json!({"after":cursor}))["data"]["tasks"],
            json!([])
        );
        assert_eq!(post("/tasks/delete")["code"], 0);
        let deleted = request("POST", "/tasks/query", &json!({"after":index}));
        assert_eq!(
            deleted["data"]["tasks"],
            json!([{"app_id":"app","task_id":params["task_id"],"protocol":"http","deleted":true}])
        );
        assert_ne!(post("/tasks/delete")["code"], 0);
        assert_ne!(post("/tasks/detail")["code"], 0);
        assert_eq!(get("/tasks")["data"], json!([]));
        assert_eq!(get("/heartbeat")["data"]["index"], deleted["data"]["index"]);
    }
}
