//! 管理接口只接收用户命令。添加、恢复及文件绑定都经过对应协议的授权入口。
mod tasks;
use crate::{config::Settings, sources::Sources};
use download_kernel::{
    Direction, Error, Scope, TaskId,
    controller::{Command, OperationId, Receipt},
    runtime::{BtTask, Runtime},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::HashMap;
use tokio::sync::Mutex;

pub struct Service {
    pub settings: Settings,
    pub kernel: Runtime,
    sources: Sources,
    magnets: Mutex<HashMap<TaskId, BtTask>>,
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
    pub async fn open(settings: Settings) -> Result<Self, i32> {
        let sources = Sources::new(&settings)?;
        let kernel = Runtime::open_trial(settings.runtime()?, &settings.document_path)
            .await
            .map_err(|_| -5)?;
        Ok(Self {
            settings,
            kernel,
            sources,
            magnets: Mutex::default(),
        })
    }

    pub async fn handle(&self, method: &str, path: &str, body: &[u8]) -> Vec<u8> {
        let response = match self.route(method, path, body).await {
            Ok(data) => json!({"code":0,"msg":"","data":data}),
            Err(error) => json!({"code":match error{Error::InvalidInput=>3,Error::Closed=>1,_=>5},
                "msg":error.to_string(),"error":error,"data":null}),
        };
        response.to_string().into_bytes()
    }

    async fn route(&self, method: &str, path: &str, body: &[u8]) -> Result<Value, Error> {
        let m = self.kernel.management();
        match (method, path) {
            ("GET", "/v1/session") => value(m.session().await?),
            ("GET", "/v1/tasks") => {
                let list = m.list().await?;
                let mut items = Vec::with_capacity(list.len());
                for (id, view) in list {
                    items.push(json!({"task_id":id,"view":value(view)?}));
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
            ("POST", "/v1/bt/bind") => self.bind(body).await,
            ("POST", "/v1/commands") => {
                let a: Action = decode(body)?;
                if !matches!(
                    a.command,
                    Command::Pause(_)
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
                }
                self.kernel
                    .set_online(decode::<Request>(body)?.online)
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
