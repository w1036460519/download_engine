//! 管理接口只接收用户命令。添加、恢复及文件绑定都经过对应协议的授权入口。
mod tasks;
use crate::{config::Settings, sources::Sources};
use download_kernel::{
    Direction, Error, Scope, TaskId,
    controller::{Command, OperationId, Receipt},
    runtime::{BtTask, Runtime},
    storage::StorageLog,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::HashMap;
use tokio::sync::Mutex;

pub struct Service {
    pub settings: Settings,
    pub kernel: Runtime,
    sources: Sources,
    storage_log: StorageLog,
    inbound: Value,
    /// 系统网络事件可变化，只有显式设置才能解除用户禁网。
    network_policy: Mutex<NetworkPolicy>,
    magnets: Mutex<HashMap<TaskId, BtTask>>,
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

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Action {
    command: Command,
    operation_id: Option<OperationId>,
}

fn receipt(r: Receipt) -> Result<Value, Error> {
    value(json!({"operation_id":r.id(),"phase":r.phase()}))
}

impl Service {
    pub async fn open(settings: Settings, storage_log: StorageLog) -> Result<Self, i32> {
        let sources = Sources::new(&settings)?;
        let mut kernel = Runtime::open_trial(settings.runtime()?, &settings.document_path)
            .await
            .map_err(|_| -5)?;
        if settings.start_offline {
            kernel.set_online(false).await.map_err(|_| -5)?;
        }
        let inbound = sources.listen(&settings, &mut kernel).await;
        Ok(Self {
            inbound,
            network_policy: Mutex::default(),
            storage_log,
            settings,
            kernel,
            sources,
            magnets: Mutex::default(),
        })
    }

    pub async fn handle(&self, method: &str, path: &str, body: &[u8]) -> Vec<u8> {
        let mut response = match self.route(method, path, body).await {
            Ok(data) => json!({"code":0,"msg":"","data":data}),
            Err(error) => json!({"code":match error{Error::InvalidInput=>3,Error::Closed=>1,_=>5},
                "msg":error.to_string(),"error":error,"data":null}),
        };
        // 异步写盘故障也随下一次已鉴权的轮询送到宿主。诊断不影响业务结果。
        let events = self.storage_log.drain();
        if !events.is_empty() {
            response["storage_events"] = json!(events);
        }
        response.to_string().into_bytes()
    }

    async fn route(&self, method: &str, path: &str, body: &[u8]) -> Result<Value, Error> {
        let m = self.kernel.management();
        match (method, path) {
            ("GET", "/v1/session") => {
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
            ("GET", "/v1/tasks") => {
                let list = m.list().await?;
                let failed = self.kernel.failed_p2p_tasks().await?;
                let mut items = Vec::with_capacity(list.len());
                for (id, view) in list {
                    let mut item = json!({"task_id":id,"view":value(view)?});
                    if failed.contains(&id) {
                        item["state"] = json!("Failed");
                    }
                    items.push(item);
                }
                Ok(Value::Array(items))
            }
            ("POST", "/v1/tasks/add") => self.add(body).await,
            ("POST", "/v1/tasks/restore") => self.restore(body).await,
            ("POST", "/v1/tasks/detail") => self.detail(decode::<Task>(body)?.task_id).await,
            ("POST", "/v1/tasks/retry-http") => {
                let task = decode::<Task>(body)?;
                self.kernel
                    .retry_http(task.task_id)
                    .await
                    .map_err(tasks::http_error)?;
                Ok(Value::Null)
            }
            ("POST", "/v1/bt/files") => self.files(body).await,
            ("POST", "/v1/bt/trackers/update") => {
                #[derive(Deserialize)]
                #[serde(deny_unknown_fields)]
                struct Update {
                    task_id: TaskId,
                    #[serde(default)]
                    urls: Vec<String>,
                    announce_after_complete: Option<bool>,
                }
                let req: Update = decode(body)?;
                value(
                    self.kernel
                        .update_bt_trackers(req.task_id, req.urls, req.announce_after_complete)
                        .await?,
                )
            }
            ("POST", "/v1/bt/trackers") => value(
                self.kernel
                    .bt_trackers(decode::<Task>(body)?.task_id)
                    .await?,
            ),
            ("POST", "/v1/bt/bind") => self.bind(body).await,
            ("POST", "/v1/commands") => {
                let a: Action = decode(body)?;
                if !matches!(
                    a.command,
                    Command::Pause(_)
                        | Command::SelectBt { .. }
                        | Command::Resume(_)
                        | Command::Remove(_)
                        | Command::Purge(_)
                        | Command::Sharing(..)
                        | Command::Policy(..)
                        | Command::Priority(..)
                        | Command::SetLimit { .. }
                        | Command::SetSlots(_)
                ) {
                    return Err(Error::Unsupported);
                }
                receipt(match a.operation_id {
                    Some(id) => m.retry(id, a.command).await?,
                    None => m.submit(a.command).await?,
                })
            }
            ("POST", "/v1/operations") => {
                #[derive(Deserialize)]
                struct Lookup {
                    operation_id: OperationId,
                }
                receipt(m.operation(decode::<Lookup>(body)?.operation_id).await?)
            }
            ("POST", "/v1/limits") => {
                #[derive(Deserialize)]
                struct Query {
                    scope: Scope,
                }
                value(m.limit(decode::<Query>(body)?.scope).await?)
            }
            ("POST", "/v1/traffic") => {
                #[derive(Deserialize)]
                struct Query {
                    task_id: TaskId,
                    direction: Direction,
                }
                let q: Query = decode(body)?;
                value(m.traffic(q.task_id, q.direction, None).await?)
            }
            ("POST", "/v1/online") => {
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
                self.kernel
                    .set_online(request.online && !policy.disabled && !policy.mobile_restricted)
                    .await?;
                Ok(Value::Null)
            }
            ("POST", "/v1/network-changed") => {
                value(self.kernel.network_changed().map_err(|_| Error::Busy)?)
            }
            _ => Err(Error::Unsupported),
        }
    }
}
