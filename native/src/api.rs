//! 管理接口只接收用户命令。添加、恢复及文件绑定都经过对应协议的授权入口。
mod changes;
mod commands;
mod config;
mod status;
mod tasks;
use crate::{config::Settings, sources::Sources};
use download_kernel::{
    Direction, Error, Scope, TaskId,
    controller::{Command, OperationId, Receipt, Target},
    runtime::{BtTask, Runtime},
    storage::StorageLog,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};
use tokio::sync::Mutex;

type FileSpecs = Arc<[(usize, u64)]>;
type LayoutJobs = HashMap<TaskId, tokio::task::JoinHandle<Result<(), Error>>>;

#[derive(Default, Clone)]
pub struct Logs {
    pub storage: StorageLog,
    pub transfers: download_kernel::diagnostics::TransferLog,
}

pub struct Service {
    pub events: tokio::sync::watch::Receiver<()>,
    changes: Arc<Mutex<changes::Changes>>,
    file_specs: Mutex<HashMap<TaskId, FileSpecs>>,
    tracker_updates: Mutex<HashMap<TaskId, Value>>,
    unavailable: Arc<Mutex<HashSet<TaskId>>>,
    /// 同一服务上查询丢失的添加回执前，等待在途添加退出。
    adding: Arc<Mutex<()>>,
    pub settings: Settings,
    pub kernel: Runtime,
    sources: Sources,
    logs: Logs,
    inbound: Value,
    /// 系统网络事件可变化，只有显式设置才能解除用户禁网。
    network_policy: Mutex<NetworkPolicy>,
    magnets: Arc<Mutex<HashMap<TaskId, BtTask>>>,
    // 每个待解析的实例最多有一个本地布局等待者。它不占用连接、下载或文件句柄。
    layouts: Mutex<LayoutJobs>,
}

#[derive(Default)]
struct NetworkPolicy {
    disabled: bool,
    mobile_restricted: bool,
}

fn decode<T: serde::de::DeserializeOwned>(body: &[u8]) -> Result<T, Error> {
    serde_json::from_slice(body).map_err(|_| Error::InvalidInput)
}

fn value(data: impl Serialize) -> Result<Value, Error> {
    serde_json::to_value(data).map_err(|_| Error::InvalidInput)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Task {
    task_id: TaskId,
}

fn receipt(r: Receipt) -> Result<Value, Error> {
    value(json!({"operation_id":r.id(),"phase":r.phase()}))
}

impl Service {
    pub async fn open(settings: Settings, logs: Logs) -> Result<Self, i32> {
        let sources = Sources::new(&settings)?;
        let mut kernel = Runtime::open_trial(settings.runtime()?, &settings.document_path)
            .await
            .map_err(|_| -5)?;
        if settings.start_offline {
            kernel.set_online(false).await.map_err(|_| -5)?;
        }
        let inbound = sources.listen(&settings, &mut kernel).await;
        let changes = changes::Changes::new(kernel.task_events())?;
        let service = Self {
            events: changes.subscribe(kernel.io_events()),
            changes: Arc::new(Mutex::new(changes)),
            file_specs: Mutex::default(),
            tracker_updates: Mutex::default(),
            unavailable: Arc::default(),
            adding: Arc::default(),
            inbound,
            network_policy: Mutex::default(),
            logs,
            settings,
            kernel,
            sources,
            magnets: Arc::default(),
            layouts: Mutex::default(),
        };
        Ok(service)
    }

    pub async fn execute(
        &self,
        method: &str,
        path: &str,
        body: &[u8],
        torrent: Vec<u8>,
        remote: bool,
    ) -> Value {
        if remote && path == "/bt/peers" {
            return json!({"code":4,"msg":"local only","data":null});
        }
        let mut response = match self.dispatch(method, path, body, torrent).await {
            Ok(data) => json!({"code":0,"msg":"","data":data}),
            Err(error) => json!({"code":match error{Error::InvalidInput=>3,Error::Closed=>1,_=>5},
                "msg":error.to_string(),"error":error,"data":null}),
        };
        // 异步写盘故障也随下一次已鉴权的请求送到宿主。诊断不影响业务结果。
        if remote {
            return response;
        }
        // 仅为本机统计补充站点地址，远程接口仍只返回编号。Hybrid 两行共用编号。
        if path == "/bt/trackers"
            && let Some(rows) = response["data"].as_array_mut()
            && !rows.is_empty()
            && let Ok(task) = decode::<Task>(body)
            && let Ok(endpoints) = self.kernel.bt_tracker_endpoints(task.task_id).await
        {
            for row in rows {
                if let Some(index) = row["index"].as_u64().and_then(|n| n.checked_sub(1))
                    && let Some(endpoint) = endpoints.get(index as usize)
                {
                    row["endpoint"] = json!(endpoint);
                }
            }
        }
        let events = self.logs.storage.drain();
        if !events.is_empty() {
            response["storage_events"] = json!(events);
        }
        for event in self.logs.transfers.drain() {
            use download_kernel::Protocol;
            let key = match event.protocol {
                Protocol::Ed2k => "ed2k_events",
                Protocol::Bt => "bt_events",
                Protocol::Http => "http_events",
            };
            if response.get(key).is_none() {
                response[key] = json!([]);
            }
            if let Some(events) = response[key].as_array_mut() {
                events.push(json!(event));
            }
        }
        response
    }

    #[cfg(test)]
    async fn route(&self, method: &str, path: &str, body: &[u8]) -> Result<Value, Error> {
        self.dispatch(method, path, body, vec![]).await
    }
    async fn dispatch(
        &self,
        method: &str,
        path: &str,
        body: &[u8],
        bytes: Vec<u8>,
    ) -> Result<Value, Error> {
        let torrent = if bytes.is_empty() {
            None
        } else {
            if !matches!(path, "/tasks/add" | "/bt/preview") || bytes.len() > 16 * 1024 * 1024 {
                return Err(Error::InvalidInput);
            }
            Some(
                tokio::task::spawn_blocking(move || download_kernel::bt::Torrent::preview(&bytes))
                    .await
                    .map_err(|_| Error::Closed)?
                    .map_err(|_| Error::InvalidInput)?,
            )
        };
        let m = self.kernel.management();
        match (method, path) {
            ("GET", "/session") => {
                let policy = self.network_policy.lock().await;
                let view = m.session().await?;
                let utp = if !self.settings.bt_inbound {
                    "disabled"
                } else if !view.online
                    || view.global_paused
                    || view
                        .paused_protocols
                        .contains(&download_kernel::Protocol::Bt)
                {
                    "waiting"
                } else if self.kernel.bt_utp_addr().await.is_some() {
                    "listening"
                } else {
                    "unavailable"
                };
                let online = view.online;
                let mut session = value(view)?;
                // 只发布 CI 提供的提交标识。本机构建缺少标识时明确返回 null。
                let build = option_env!("GITHUB_SHA").filter(|sha| {
                    matches!(sha.len(), 40 | 64) && sha.bytes().all(|b| b.is_ascii_hexdigit())
                });
                session["kernel"] = json!({
                    "version": env!("CARGO_PKG_VERSION"),
                    "api_version": crate::API_VERSION,
                    "task_states": true,
                    "build": build,
                });
                session["network_disabled"] = json!(policy.disabled);
                session["offline_reason"] = json!(if online {
                    None
                } else if policy.disabled {
                    Some("user_disabled")
                } else if policy.mobile_restricted {
                    Some("mobile_data_restricted")
                } else {
                    Some("no_network")
                });
                session["inbound"] = self.inbound.clone();
                for (key, protocol) in [
                    ("bt", download_kernel::Protocol::Bt),
                    ("ed2k", download_kernel::Protocol::Ed2k),
                ] {
                    if let Some(bound) = self.kernel.tcp_listening(protocol) {
                        session["inbound"][key] = json!(if !online {
                            "waiting"
                        } else if bound {
                            "listening"
                        } else {
                            "unavailable"
                        });
                    }
                }
                session["inbound"]["bt_utp"] = json!(utp);
                Ok(session)
            }
            ("GET", "/tasks") => self
                .kernel
                .task_list()
                .await?
                .into_iter()
                .map(status::summary)
                .collect::<Result<Vec<_>, _>>()
                .map(Value::Array),
            ("POST", "/tasks/owned") => {
                #[derive(Deserialize)]
                #[serde(deny_unknown_fields)]
                struct Request {
                    paths: Vec<std::path::PathBuf>,
                }
                let paths = decode::<Request>(body)?.paths;
                if paths.is_empty() || paths.len() > 256 || paths.iter().any(|p| !p.is_absolute()) {
                    return Err(Error::InvalidInput);
                }
                let _guard = self.adding.lock().await;
                let paths = tokio::task::spawn_blocking(move || {
                    paths
                        .into_iter()
                        .map(|path| {
                            // 与输出登记一致，禁止在未知归属或无法规范化时继续删除。
                            path.canonicalize().map_err(|_| Error::FileChanged)
                        })
                        .collect::<Result<Vec<_>, _>>()
                })
                .await
                .map_err(|_| Error::Closed)??;
                value(m.owned_paths(paths).await?)
            }
            ("POST", "/tasks/add") => {
                let _guard = self.adding.lock().await;
                self.add(body, torrent).await
            }
            ("POST", "/tasks/lookup") => {
                let _guard = self.adding.lock().await;
                self.lookup(body).await
            }
            ("POST", "/tasks/changes") => self.changes(body).await,
            ("POST", "/tasks/list") => self.list_display().await,
            ("POST", "/tasks/inspect") => self.inspect(decode::<Task>(body)?.task_id, true).await,
            ("POST", "/tasks/detail") => self.inspect(decode::<Task>(body)?.task_id, false).await,
            ("POST", "/tasks/retry-http") => {
                let task = decode::<Task>(body)?;
                self.kernel
                    .retry_http(task.task_id)
                    .await
                    .map_err(tasks::http_error)?;
                Ok(Value::Null)
            }
            ("POST", "/bt/layout") => {
                let _guard = self.adding.lock().await;
                self.layout(body).await
            }
            ("POST", "/bt/preview") => Self::describe(torrent.ok_or(Error::InvalidInput)?),
            ("POST", "/bt/selection") => self.selection(decode::<Task>(body)?.task_id).await,
            ("POST", "/bt/selection/update") => self.change_selection(body).await,
            ("POST", "/bt/trackers/update") => {
                #[derive(Deserialize)]
                #[serde(deny_unknown_fields)]
                struct Update {
                    task_id: TaskId,
                    #[serde(default)]
                    urls: Vec<String>,
                    announce_after_complete: Option<bool>,
                }
                let req: Update = decode(body)?;
                self.update_trackers(req.task_id, req.urls, req.announce_after_complete)
                    .await
            }
            ("POST", "/bt/peers") => {
                value(self.kernel.bt_peers(decode::<Task>(body)?.task_id).await?)
            }
            ("POST", "/bt/trackers") => value(
                self.kernel
                    .bt_trackers(decode::<Task>(body)?.task_id)
                    .await?,
            ),
            ("POST", "/bt/outputs") => value(m.bt_outputs(decode::<Task>(body)?.task_id).await?),
            ("POST", "/config/get") => self.config_get(body).await,
            ("POST", "/config/set") => self.config_set(body).await,
            ("POST", "/config/delete") => self.config_delete(body).await,
            ("POST", "/commands") => self.command(body).await,
            ("POST", "/operations") => {
                #[derive(Deserialize)]
                struct Lookup {
                    operation_id: OperationId,
                }
                receipt(m.operation(decode::<Lookup>(body)?.operation_id).await?)
            }
            ("POST", "/limits") => {
                #[derive(Deserialize)]
                struct Query {
                    scope: Scope,
                }
                value(m.limit(decode::<Query>(body)?.scope).await?)
            }
            ("POST", "/traffic") => {
                #[derive(Deserialize)]
                struct Query {
                    task_id: TaskId,
                    direction: Direction,
                }
                let q: Query = decode(body)?;
                value(m.traffic(q.task_id, q.direction, None).await?)
            }
            ("POST", "/online") => {
                #[derive(Deserialize)]
                struct Request {
                    online: bool,
                    network_disabled: Option<bool>,
                    #[serde(default)]
                    mobile_restricted: bool,
                }
                let request = decode::<Request>(body)?;
                let mut policy = self.network_policy.lock().await;
                if let Some(disabled) = request.network_disabled {
                    policy.disabled = disabled;
                }
                policy.mobile_restricted = request.mobile_restricted;
                let online = request.online && !policy.disabled && !policy.mobile_restricted;
                if online && !m.session().await?.online {
                    self.schedule_sources().await?;
                }
                self.kernel.set_online(online).await?;
                Ok(Value::Null)
            }
            ("POST", "/network-changed") => {
                value(self.kernel.network_changed().map_err(|_| Error::Busy)?)
            }
            _ => Err(Error::Unsupported),
        }
    }
}

impl Service {
    pub async fn media_row(&self, id: TaskId) -> Option<Value> {
        self.inspect(id, true).await.ok()
    }
}
