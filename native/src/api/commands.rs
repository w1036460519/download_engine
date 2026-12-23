//! 宿主提交一次命令，等内核完成排空及持久化后才返回。传输本身仍由调度器推进。
use super::{Command, Error, OperationId, Service, Target, TaskId, decode, receipt};
use serde::Deserialize;
use serde_json::Value;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Action {
    command: Command,
    operation_id: Option<OperationId>,
}

enum Effect {
    Remove(TaskId),
    Schedule(Target, bool),
    Changed(Target),
    Settings,
}

impl Effect {
    fn of(command: &Command) -> Result<Self, Error> {
        Ok(match *command {
            Command::Remove(id) | Command::Purge(id) => Self::Remove(id),
            Command::Resume(target) => Self::Schedule(target, true),
            Command::Policy(id, _) | Command::Sharing(id, true) => {
                Self::Schedule(Target::Task(id), false)
            }
            Command::GlobalSharing(true) => Self::Schedule(Target::All, false),
            Command::GlobalSharing(false) => Self::Changed(Target::All),
            Command::Pause(target) => Self::Changed(target),
            Command::SelectBt { expected: None, .. } => return Err(Error::InvalidInput),
            Command::Sharing(id, false)
            | Command::Priority(id, _)
            | Command::SelectBt { task: id, .. } => Self::Changed(Target::Task(id)),
            Command::SetLimit { .. } | Command::SetSlots(_) => Self::Settings,
            _ => return Err(Error::Unsupported),
        })
    }
}

impl Service {
    pub(super) async fn command(&self, body: &[u8]) -> Result<Value, Error> {
        let action: Action = decode(body)?;
        let effect = Effect::of(&action.command)?;
        let m = self.kernel.management();
        // 同一操作号只读取原结果，不再次清理路径、恢复驱动或发送事件。
        if let Some(id) = action.operation_id {
            let operation = m.retry(id, action.command).await?;
            operation.wait().await?;
            return receipt(operation);
        }
        // 路径分配、改选与清理互斥，旧实例释放缓存之前不可复用同一目录。
        let _guard = self.adding.lock().await;
        let operation = m.submit(action.command).await?;
        operation.wait().await?;
        match effect {
            Effect::Remove(id) => self.forget_task(id).await,
            Effect::Schedule(target, retry) => {
                // 继续的完成条件是入队，不能等待远端、元数据或正文。只注册缺少的驱动。
                if let Target::Task(id) = target {
                    self.schedule_task(id, retry).await?;
                } else if m.session().await?.online {
                    self.schedule_ready().await?;
                }
                self.notify_target(target).await?;
            }
            Effect::Changed(target) => self.notify_target(target).await?,
            Effect::Settings => {}
        }
        receipt(operation)
    }

    /// 内核已排空旧实例后再解除宿主订阅。调用方持有 adding 锁。
    pub(super) async fn forget_task(&self, id: TaskId) {
        self.magnets.lock().await.remove(&id);
        let layout = self.layouts.lock().await.remove(&id);
        if let Some(layout) = layout {
            layout.abort();
            let _ = layout.await;
        }
        self.file_specs.lock().await.remove(&id);
        self.tracker_updates.lock().await.remove(&id);
        self.unavailable.lock().await.remove(&id);
        self.changes.lock().await.removed(id);
    }

    async fn notify_target(&self, target: Target) -> Result<(), Error> {
        if let Target::Task(id) = target {
            self.changes.lock().await.notify(id);
        } else {
            let rows = self.kernel.management().list().await?;
            let mut feed = self.changes.lock().await;
            for (id, view) in rows {
                if matches!(target,Target::Protocol(protocol) if protocol != view.task.protocol) {
                    continue;
                }
                feed.notify(id);
            }
        }
        Ok(())
    }
}
