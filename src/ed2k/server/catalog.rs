//! 文件级查源和发布合并，任务身份、授权与断点互相独立。控制器撤权与每次写入共用短临界区。
use super::{PeerCrypt, Publication, Session, tracking::Source};
use crate::{
    Error, TaskId,
    controller::PublicationIndex,
    ed2k::{Hash, Task},
};
use std::{
    collections::{BTreeMap, HashMap},
    num::NonZeroU16,
    sync::{Arc, Mutex},
};
use tokio::{sync::watch, time::Instant};

const MAX_TASKS: usize = 4096;

pub(crate) struct Catalog {
    pub(super) peer_crypt: PeerCrypt,
    pub(super) user: Hash,       // 同一次启动的本机用户标识
    pub(super) port: NonZeroU16, // Peer 和 Server 必须声明同一监听端口
    pub(super) index: Mutex<Index>,
    pub(super) changed: watch::Sender<()>, // 只在调度依据变化时唤醒，不为每个连接状态积压事件
}

#[derive(Default)]
pub(super) struct Index {
    pub session: Option<Session>,
    pub callbacks: super::callback::Requests,
    pub invitations: super::invitation::Invitations,
    pub files: BTreeMap<Hash, Group>, // 哈希排序用于等待时间相同的情况
    pub pending: HashMap<Hash, Pending>, // 回复没有请求编号，撤权后仍需识别迟到回复
    pub activity: Option<Instant>,    // 收发控制流量都会推迟空闲保活
    by_task: HashMap<TaskId, Hash>,   // 提交校验片时只刷新所属文件
    pub last: Option<Command>,        // 协议拒绝仅能关联最近一条命令
}

pub(super) enum Command {
    Query(Hash),
    Offer(Vec<Hash>),
}

pub(super) struct Pending {
    pub sent: Instant,  // 早于请求的入站半帧不作为应答
    pub grant: Arc<()>, // 发出查询时的文件级授权
    pub until: Instant, // 静默服务器不应无限阻塞再次查询
}

#[derive(Clone, Eq, PartialEq)]
pub(super) struct Offer {
    pub name: Arc<str>, // 只允许链接内已验证的文件名
    pub kind: Publication,
}

pub(super) struct Group {
    pub size: u64, // 同哈希异大小不能区分回复，拒绝并存
    pub members: Vec<Member>,
    pub grant: Option<Arc<()>>, // 最后一个查询授权撤销后作废
    pub due: Instant,
    pub answer: Option<(Instant, Vec<Source>)>,
    pub offer: Option<Offer>, // 优先选择已完成且获准分享的实例
    pub published: bool,      // 只表示当前会话已写完对应报文
}

pub(super) struct Member {
    pub id: TaskId,
    pub query: Option<Arc<()>>, // 暂停后旧候选不可用，即使文件仍有其他活跃任务
    pub share: Option<Publication>,
    pub share_grant: Option<Arc<()>>, // 停止后重新分享不能复用旧的回连邀请
    name: Arc<str>,
}

impl Group {
    fn new(size: u64) -> Self {
        Self {
            size,
            members: Vec::new(),
            grant: None,
            due: Instant::now(),
            answer: None,
            offer: None,
            published: false,
        }
    }

    fn refresh(&mut self) {
        let enabled = self.members.iter().any(|m| m.query.is_some());
        if enabled != self.grant.is_some() {
            self.grant = enabled.then(|| Arc::new(()));
            self.due = Instant::now();
            self.answer = None;
        }
        let offer = self
            .members
            .iter()
            .filter_map(|m| {
                Some(Offer {
                    kind: m.share?,
                    name: m.name.clone(),
                })
            })
            .max_by_key(|o| o.kind == Publication::Complete);
        if self.offer != offer {
            self.offer = offer;
            self.published = false;
        }
    }

    fn update(&mut self, access: &dyn Fn(TaskId, u64) -> (bool, Option<Publication>)) -> bool {
        let mut dirty = false;
        for m in &mut self.members {
            let (query, share) = access(m.id, self.size);
            if query != m.query.is_some() {
                m.query = query.then(|| Arc::new(()));
                dirty = true;
            }
            if share != m.share {
                if share.is_some() != m.share.is_some() {
                    m.share_grant = share.map(|_| Arc::new(()));
                }
                m.share = share;
                dirty = true;
            }
        }

        if dirty {
            self.refresh();
        }
        dirty
    }

    pub fn accepts(&self, pending: &Pending) -> bool {
        self.grant
            .as_ref()
            .is_some_and(|g| Arc::ptr_eq(g, &pending.grant))
    }
}

impl PublicationIndex for Catalog {
    // 沿用传输通道的权限判断。只在持久化验证单元后才能发布，末片提交后等待完成策略决议。
    fn reconcile(
        &self,
        task: Option<TaskId>,
        access: &dyn Fn(TaskId, u64) -> (bool, Option<Publication>),
    ) {
        let mut index = self.index.lock().unwrap();
        let mut changed = false;
        if let Some(task) = task {
            if let Some(hash) = index.by_task.get(&task).copied()
                && let Some(group) = index.files.get_mut(&hash)
            {
                changed = group.update(access);
            }
        } else {
            for group in index.files.values_mut() {
                changed |= group.update(access);
            }
        }
        if changed {
            self.changed.send_replace(());
        }
    }
}

impl Catalog {
    pub(super) fn new(user: Hash, port: NonZeroU16, peer_crypt: PeerCrypt) -> Self {
        Self {
            user,
            peer_crypt,
            port,
            index: Mutex::default(),
            changed: watch::channel(()).0,
        }
    }

    pub(super) fn add(&self, task: &Task) -> Result<(), Error> {
        let mut index = self.index.lock().unwrap();
        if index.by_task.len() >= MAX_TASKS {
            return Err(Error::Busy);
        }
        let group = index
            .files
            .entry(task.file.hash)
            .or_insert_with(|| Group::new(task.file.size));
        if task.file.size != group.size || group.members.iter().any(|m| m.id == task.id) {
            return Err(Error::Conflict);
        }
        // 只有控制器检查过任务后才允许发送，登记本身没有权限。
        group.members.push(Member {
            id: task.id,
            name: task.name().into(),
            query: None,
            share: None,
            share_grant: None,
        });
        index.by_task.insert(task.id, task.file.hash);
        Ok(())
    }

    pub(super) fn remove(&self, task: &Task) {
        let mut index = self.index.lock().unwrap();
        if let Some(group) = index.files.get_mut(&task.file.hash) {
            group.members.retain(|m| m.id != task.id);
            if group.members.is_empty() {
                index.files.remove(&task.file.hash);
            } else {
                group.refresh();
            }
            index.by_task.remove(&task.id);
            self.changed.send_replace(());
        }
    }

    pub(super) fn session(&self, session: Option<Session>) {
        let mut index = self.index.lock().unwrap();
        index.reset_callbacks();
        index.session = session;
        index.activity = Some(Instant::now());
        index.pending.clear();
        index.last = None;
        for group in index.files.values_mut() {
            group.due = Instant::now();
            group.answer = None;
            group.published = false;
        }
        self.changed.send_replace(());
    }
}

impl Index {
    pub(super) fn reset_callbacks(&mut self) {
        self.callbacks.reset();
        self.invitations = Default::default();
    }
}
