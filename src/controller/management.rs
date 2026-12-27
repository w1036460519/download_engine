//! 只公开控制命令、回执和只读快照。管理端没有传输许可、数据库连接或协议登记表。
use super::{
    Command, LimitView, Message, OperationId, Receipt, Reply, SessionView, Slots, TaskView,
    TrafficView,
};
use crate::{
    Direction, Error, Scope, TaskId,
    network::{ConnectionId, ConnectionView},
};
use tokio::sync::{mpsc, oneshot, watch};

pub(super) enum Observation<T> {
    Current(T),                 // 已稳定的状态
    Retry(watch::Receiver<()>), // 事务退出时发送端释放，查询方自行重读
}

pub(super) enum Query {
    Metrics(TaskId, Reply<Observation<Option<super::TaskMetrics>>>),
    Lookup(OperationId, Option<Box<Command>>, Reply<Receipt>), // 只核对已有操作，不重复提交
    Ids(Reply<Observation<Vec<TaskId>>>),                      // 全部任务编号
    Read(TaskId, Reply<Observation<TaskView>>),                // 单个任务状态
    Usage(Reply<Slots>),                                       // 活动工作数量
    List(Reply<Observation<Vec<(TaskId, TaskView)>>>),
    Session(Reply<Observation<SessionView>>),
    Connections(TaskId, Reply<Observation<Vec<ConnectionView>>>),
    Limit(Scope, Reply<Observation<LimitView>>),
    Traffic(
        TaskId,
        Direction,
        Option<ConnectionId>,
        Reply<Observation<TrafficView>>,
    ),
}

/// 同一引擎的管理入口，克隆只共享已有队列。最后一个管理或驱动句柄释放后控制器会退出。
/// 读请求和变更命令分别受 queue_capacity 限制。跨队列不保证先后，依赖变更结果时先等待对应回执。
#[derive(Clone)]
pub struct Management {
    pub(super) sender: mpsc::Sender<Message>, // 与驱动共用命令串行化顺序
    pub(super) queries: mpsc::Sender<Query>,  // 不占用命令队列
}

async fn request<M, T>(
    sender: &mpsc::Sender<M>,
    build: impl FnOnce(Reply<T>) -> M,
) -> Result<T, Error> {
    let (reply, rx) = oneshot::channel();
    sender.send(build(reply)).await.map_err(|_| Error::Closed)?;
    rx.await.map_err(|_| Error::Closed)?
}

impl Management {
    pub(super) async fn call<T>(
        &self,
        message: impl FnOnce(Reply<T>) -> Message,
    ) -> Result<T, Error> {
        request(&self.sender, message).await
    }

    // 对同一笔事务的等待者共享一个唤醒信号，控制器不保留查询副本，取消等待无需清理队列。
    async fn observe<T>(&self, query: impl Fn(Reply<Observation<T>>) -> Query) -> Result<T, Error> {
        loop {
            match request(&self.queries, &query).await? {
                Observation::Current(value) => return Ok(value),
                Observation::Retry(mut barrier) => {
                    let _ = barrier.changed().await;
                }
            }
        }
    }

    /// 返回恢复快照及最新已提交进度。查询本身不取样，也不写数据库。
    pub async fn task_metrics(&self, id: TaskId) -> Result<super::TaskMetrics, Error> {
        match self.observe(|tx| Query::Metrics(id, tx)).await? {
            Some(metrics) => Ok(metrics),
            None => self.call(|tx| Message::StoredMetrics(id, tx)).await,
        }
    }

    /// 仅在调度已决定启动该任务后调用。首次检查存在性，后续请求复用当前运行期账本。
    pub async fn prepare_task(&self, id: TaskId) -> Result<(), Error> {
        self.call(|tx| Message::PrepareTask(id, tx)).await
    }

    /// 按规范化后的绝对路径检查输出及其父目录。走命令队列，避免越过在途建档。
    pub async fn owned_paths(&self, paths: Vec<std::path::PathBuf>) -> Result<Vec<bool>, Error> {
        if paths.is_empty() || paths.len() > 256 || paths.iter().any(|path| !path.is_absolute()) {
            return Err(Error::InvalidInput);
        }
        self.call(|reply| Message::OwnedPaths(paths, reply)).await
    }

    /// 受理命令后返回可重复等待的回执。队列饱和返回 Busy，关闭时返回 Closed。
    pub async fn submit(&self, command: Command) -> Result<Receipt, Error> {
        self.submit_with_input(command, None, None).await
    }

    pub(crate) async fn submit_with_input(
        &self,
        command: Command,
        import: Option<Box<crate::bt::catalog::Import>>,
        input: Option<super::TaskInput>,
    ) -> Result<Receipt, Error> {
        self.call(|tx| Message::Submit(command, import, input, tx))
            .await
    }

    /// 按键读取当前数据库中的应用配置。缺少该键时返回 None。
    pub async fn get_config(&self, key: &str) -> Result<Option<Vec<u8>>, Error> {
        self.call(|tx| Message::GetConfig(key.to_owned(), tx)).await
    }

    /// 传入 Some 写入字节串，传入 None 删除。应用配置与内核配置分开寻址。
    pub async fn set_config(&self, key: &str, value: Option<Vec<u8>>) -> Result<(), Error> {
        self.call(|tx| Message::SetConfig(key.to_owned(), value, tx))
            .await
    }

    pub async fn list_inputs(
        &self,
        ids: Option<Vec<TaskId>>,
    ) -> Result<Vec<super::ListInput>, Error> {
        self.call(|tx| Message::ListInputs(ids, tx)).await
    }

    /// 仅供可信 Manager 读取已提交的原始来源，禁止直接拼进管理接口的公开响应。
    pub async fn task_inputs(&self) -> Result<Vec<(TaskId, Vec<u8>)>, Error> {
        self.call(|tx| Message::TaskInputs(None, tx)).await
    }

    /// 读取单个实例的来源，避免详情或删除操作全量加载来源。
    pub async fn task_input(&self, id: TaskId) -> Result<Option<Vec<u8>>, Error> {
        let mut rows = self.call(|tx| Message::TaskInputs(Some(id), tx)).await?;
        Ok(rows.pop().map(|(_, data)| data))
    }

    /// 重查本次运行中的操作。
    /// 记录已过期则返回 UnknownOperation。
    pub async fn operation(&self, id: OperationId) -> Result<Receipt, Error> {
        request(&self.queries, |tx| Query::Lookup(id, None, tx)).await
    }

    /// 重试只复用同一编号、相同参数的操作。参数不同返回 Conflict，过期不重放。
    pub async fn retry(&self, id: OperationId, command: Command) -> Result<Receipt, Error> {
        request(&self.queries, |tx| {
            Query::Lookup(id, Some(Box::new(command)), tx)
        })
        .await
    }

    /// 列出任务实例号，按创建顺序返回。恢复后无需重新添加任务。
    pub async fn task_ids(&self) -> Result<Vec<TaskId>, Error> {
        self.observe(Query::Ids).await
    }

    /// 查询任务与上层暂停开关，任务已经删除时返回 Missing。
    pub async fn snapshot(&self, id: TaskId) -> Result<TaskView, Error> {
        self.observe(|tx| Query::Read(id, tx)).await
    }

    /// 查询当前被占用的名额，不计入等待者。
    pub async fn active(&self) -> Result<Slots, Error> {
        request(&self.queries, Query::Usage).await
    }

    /// 一次查询按创建顺序返回全部任务。列表不展开连接、路径、凭据或原始链接。
    pub async fn list(&self) -> Result<Vec<(TaskId, TaskView)>, Error> {
        self.observe(Query::List).await
    }

    /// 包含没有任务时仍生效的暂停开关、并发上限、网络与窗口使用量。
    pub async fn session(&self) -> Result<SessionView, Error> {
        self.observe(Query::Session).await
    }

    /// 只列出所选任务的已连接通道。同一物理连接双向合并。
    pub async fn connections(&self, task: TaskId) -> Result<Vec<ConnectionView>, Error> {
        self.observe(|reply| Query::Connections(task, reply)).await
    }

    /// 查询可持久化的正文作用域。Peer 由 traffic 按当前连接解析。
    pub async fn limit(&self, scope: Scope) -> Result<LimitView, Error> {
        self.observe(|reply| Query::Limit(scope, reply)).await
    }

    /// 查询本次运行中一个方向的全部约束。连接已离开该任务时返回 Stale。
    pub async fn traffic(
        &self,
        task: TaskId,
        direction: Direction,
        connection: Option<ConnectionId>,
    ) -> Result<TrafficView, Error> {
        self.observe(|reply| Query::Traffic(task, direction, connection, reply))
            .await
    }
}
