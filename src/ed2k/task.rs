//! 每个任务单独持有可信哈希集、整片所有权和来源提示。相同内容的不同链接互不授权。
use super::{
    Hash, IdentState, Link, PART_SIZE, Result,
    link::{File, MAX_SOURCES},
};
use crate::{
    EngineHandle, Error, Protocol, TaskId, TaskKey,
    controller::{Command, Outcome},
    network::Source,
    storage::{Entry, Evidence, Layout},
    task::registry::{Registered, TaskRegistry},
};
use std::{
    collections::{HashMap, HashSet},
    net::SocketAddr,
    path::PathBuf,
    sync::{Arc, Mutex},
};
use tokio::sync::watch;

/// 当前连接的远端下载阶段。排队期间只保留控制连接，不占下载名额。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PeerState {
    Negotiating,         // 查询文件、可用片或哈希集
    Queued(Option<u32>), // 对端队列中的名次，尚未通知时为 None
    Transferring(u16),   // 当前领取的实际数据片号
    Serving,             // 仅服务上传
}

#[derive(Clone, Default)]
pub(crate) struct Registry {
    tasks: TaskRegistry<Shared>,
    pub(super) ident: super::ident::Registry,
    pub(super) pacing: super::sx::Pacing, // 同一对端跨文件限频
    pub(super) waiting: super::upload::Waiting,
}

impl Registry {
    // 与当前任务句柄共享弱索引。只有已绑定实例需要更新，不注册新任务或发起连接。
    pub(crate) fn recheck(&self, id: TaskId, size: u64, ranges: &[std::ops::Range<u64>]) {
        let Some(shared) = self.tasks.get(id) else {
            return;
        };
        let mut book = shared.book.lock().unwrap();
        book.revision = book.revision.wrapping_add(1);
        book.done.fill(false);
        // 文件缺失导致布局重新准备时，旧文件里的半片也不能再接力。
        book.prefixes.clear();
        for range in ranges {
            if range.start.is_multiple_of(PART_SIZE)
                && range.end == range.start.saturating_add(PART_SIZE).min(size)
                && let Some(done) = book.done.get_mut((range.start / PART_SIZE) as usize)
            {
                *done = true;
            }
        }
        drop(book);
        shared.changed.send_replace(());
    }
}

#[cfg(test)]
impl Registry {
    pub(crate) fn registered_tasks(&self) -> usize {
        self.tasks.len()
    }
}

struct Shared {
    queue: super::queue::Book, // 远端排位不随 TCP 套接字释放
    exchange: super::sx::Book, // 文件实例独立的来源交换授权和限频
    name: String,
    book: Mutex<Book>,
    changed: watch::Sender<()>,
}

struct Book {
    revision: u64, // 恢复时修正了进度，旧连接的提交回执不能重新置位。
    sources: Vec<SocketAddr>,
    parts: Option<Arc<[Hash]>>,
    done: Vec<bool>,
    busy: HashSet<usize>,
    prefixes: HashMap<usize, u64>, // 未完成片中已写完的连续 Block 末尾，仅在本次运行中交接
    peers: HashMap<Source, (PeerState, IdentState)>,
}

/// 由链接和明确授权的目标路径创建。克隆后可同时用于不同的 TCP 来源及入站上传。
#[derive(Clone)]
pub struct Task {
    pub(super) h: EngineHandle,
    pub(super) id: TaskId,
    pub(super) file: File,
    shared: Arc<Registered<Shared>>,
}

impl Link {
    /// 在持久化引擎内创建或恢复任务。输出路径须为绝对路径，父目录已存在。
    /// 只有同一原始链接和请求路径才复用任务，保留控制器中的暂停状态和分享策略。
    pub async fn add(self, h: &EngineHandle, output: PathBuf, paused: bool) -> Result<Task> {
        self.attach(h, output, paused, None, None).await
    }

    pub(crate) fn creation_layout(
        &self,
        output: PathBuf,
    ) -> std::result::Result<(TaskKey, Layout), Error> {
        let file = self.file;
        let key = TaskKey {
            protocol: Protocol::Ed2k,
            fingerprint: format!("ed2k2:{}", hex::encode(self.source_digest)),
            destination: output.to_str().ok_or(Error::InvalidInput)?.to_owned(),
        };
        let layout = Layout::Files(vec![Entry::Selected {
            path: output,
            length: file.size,
            share: true,
        }]);
        Ok((key, layout))
    }

    pub(crate) async fn attach(
        self,
        h: &EngineHandle,
        output: PathBuf,
        paused: bool,
        existing: Option<TaskId>,
        input: Option<crate::controller::TaskInput>,
    ) -> Result<Task> {
        let file = self.file;
        let (key, layout) = self.creation_layout(output)?;
        let id = if let Some(id) = existing {
            // 即使文件大小和内容哈希一致，显式恢复也必须匹配完整输入链接和登记布局。
            h.check_p2p_source(id, key, Some(layout)).await?;
            id
        } else {
            let Outcome::Added(id) = h
                .management()
                .submit_with_input(
                    Command::AddLayout {
                        key,
                        layout,
                        paused,
                    },
                    None,
                    input,
                )
                .await?
                .wait()
                .await?
            else {
                return Err(Error::InvalidStore.into());
            };
            id
        };
        let parts = if file.count() == 0 {
            Some(vec![file.hash])
        } else {
            let raw = self.parts.map(|v| v.into_flattened());
            h.ed2k_hashes(id, raw)
                .await?
                .map(|v| file.validate(&v))
                .transpose()?
        };
        let shared = h.ed2k.tasks.get_or_insert_with(id, || Shared {
            queue: Default::default(),
            exchange: Default::default(),
            name: self.name,
            changed: watch::channel(()).0,
            book: Mutex::new(Book {
                revision: 0,
                sources: Vec::new(),
                parts: None,
                done: vec![false; file.parts()],
                busy: HashSet::new(),
                prefixes: HashMap::new(),
                peers: HashMap::new(),
            }),
        });
        // 恢复引起代次变化时，不能让较早的断点快照覆盖最新位图。
        let revision = shared.book.lock().unwrap().revision;
        let units = h.units(id).await?;
        let mut recovered = Vec::new();
        for unit in units {
            let index = (unit.range.start / PART_SIZE) as usize;
            let expected = parts
                .as_ref()
                .and_then(|v| v.get(index))
                .ok_or(Error::InvalidStore)?;
            if index >= file.parts()
                || unit.range != file.span(index)
                || unit.evidence != (Evidence::Ed2k { part: *expected })
            {
                return Err(Error::InvalidStore.into());
            }
            recovered.push(index);
        }
        {
            let mut book = shared.book.lock().unwrap();
            if let Some(v) = parts {
                book.parts = Some(v.into());
            }
            if book.revision == revision {
                for i in recovered {
                    book.done[i] = true;
                }
            }
            for address in self.sources {
                if book.sources.len() == MAX_SOURCES {
                    break;
                }
                if !book.sources.contains(&address) {
                    book.sources.push(address);
                }
            }
        }
        shared.changed.send_replace(());
        Ok(Task {
            h: h.clone(),
            id,
            file,
            shared,
        })
    }
}

impl Task {
    pub(super) fn queue(&self) -> &super::queue::Book {
        &self.shared.queue
    }
    pub(super) fn exchange(&self) -> &super::sx::Book {
        &self.shared.exchange
    }
    pub(super) fn same(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.shared, &other.shared)
    }

    /// 管理命令与状态查询使用的实例号。
    pub fn id(&self) -> TaskId {
        self.id
    }
    /// 返回当前任务的来源提示。调用方仍须审核地址。
    pub fn sources(&self) -> Vec<SocketAddr> {
        self.shared.book.lock().unwrap().sources.clone()
    }
    /// 返回当前连接和对应的远端排队状态，连接退出时自动移除。
    pub fn peers(&self) -> Vec<(Source, PeerState)> {
        self.shared
            .book
            .lock()
            .unwrap()
            .peers
            .iter()
            .map(|(&s, &(p, _))| (s, p))
            .collect()
    }

    /// 只查询当前文件的活动连接。连接释放后返回 None，不能凭旧地址恢复信用。
    pub fn identification(&self, source: Source) -> Option<IdentState> {
        self.shared
            .book
            .lock()
            .unwrap()
            .peers
            .get(&source)
            .map(|&(_, ident)| ident)
    }
    /// 本地分片均已提交时完成任务，包含空文件和崩溃后未完成最后事务的情况。
    pub async fn finish_if_ready(&self) -> Result<bool> {
        if !self.complete() {
            return Ok(false);
        }
        if self.h.snapshot(self.id).await?.task.download != crate::Download::Completed {
            self.h
                .complete(&self.h.download_ready(self.id).await?)
                .await?;
        }
        Ok(true)
    }
    pub(super) fn name(&self) -> &str {
        &self.shared.name
    }
    pub(super) fn sources_changed(&self) {
        self.shared.changed.send_replace(());
    }
    pub(crate) fn changes(&self) -> watch::Receiver<()> {
        self.shared.changed.subscribe()
    }
    pub(super) fn hashes(&self) -> Option<Arc<[Hash]>> {
        self.shared.book.lock().unwrap().parts.clone()
    }
    pub(super) async fn install(&self, raw: &[u8]) -> Result<()> {
        let set = self.file.validate(raw)?;
        self.h.ed2k_hashes(self.id, Some(raw.to_vec())).await?;
        self.shared.book.lock().unwrap().parts = Some(set.into());
        Ok(())
    }
    pub(super) fn status(&self, sharing: bool) -> Vec<u8> {
        let b = self.shared.book.lock().unwrap();
        if sharing && b.done.iter().all(|v| *v) {
            return vec![0, 0];
        }
        let n = self.file.status_count();
        let mut data = (n as u16).to_le_bytes().to_vec();
        data.resize(2 + n.div_ceil(8), 0);
        // 协议里的零片数代表完整文件。禁止分享时仍需写出真实片数和全零位图。
        if !sharing {
            return data;
        }
        for (i, &yes) in b.done.iter().enumerate() {
            if yes {
                data[2 + i / 8] |= 1 << (i % 8);
            }
        }
        data
    }
    pub(super) fn complete(&self) -> bool {
        self.shared.book.lock().unwrap().done.iter().all(|v| *v)
    }
    pub(super) fn anchor(&self) -> Option<u64> {
        self.shared
            .book
            .lock()
            .unwrap()
            .done
            .iter()
            .position(|v| *v)
            .map(|i| i as u64 * PART_SIZE)
    }
    pub(super) fn needed(&self, remote: &[bool]) -> bool {
        let b = self.shared.book.lock().unwrap();
        remote
            .iter()
            .zip(&b.done)
            .any(|(there, here)| *there && !*here)
    }
    pub(super) fn available(&self, index: usize) -> bool {
        self.shared
            .book
            .lock()
            .unwrap()
            .done
            .get(index)
            .copied()
            .unwrap_or(false)
    }
    pub(super) fn claim(&self, remote: &[bool]) -> Option<Part> {
        let mut b = self.shared.book.lock().unwrap();
        let i = remote
            .iter()
            .enumerate()
            .find_map(|(i, yes)| (*yes && !b.done[i] && !b.busy.contains(&i)).then_some(i))?;
        let expected = *b.parts.as_ref()?.get(i)?;
        b.busy.insert(i);
        Some(Part {
            revision: b.revision,
            shared: self.shared.clone(),
            index: i,
            offset: b.prefixes.remove(&i).unwrap_or(self.file.span(i).start),
            expected,
        })
    }
    pub(super) fn peer(
        &self,
        source: Source,
        state: PeerState,
        address: SocketAddr,
        epoch: u64,
        sx: Option<super::sx::Session>,
    ) -> Result<Peer> {
        let mut b = self.shared.book.lock().unwrap();
        if b.peers.contains_key(&source) {
            return Err(Error::Busy.into());
        }
        b.peers.insert(source, (state, IdentState::Unavailable));
        Ok(Peer {
            source,
            address,
            epoch,
            sx,
            shared: self.shared.clone(),
        })
    }
}

pub(super) struct Peer {
    pub source: Source,
    pub address: SocketAddr,            // TCP 的实际对端
    pub epoch: u64,                     // 拨号前的网络代次
    pub sx: Option<super::sx::Session>, // 仅当前握手协商的交换权限
    shared: Arc<Registered<Shared>>,
}
impl Peer {
    pub fn set(&self, state: PeerState) {
        if let Some(p) = self.shared.book.lock().unwrap().peers.get_mut(&self.source) {
            p.0 = state;
        }
    }

    pub fn identify(&self, state: IdentState) {
        if let Some(p) = self.shared.book.lock().unwrap().peers.get_mut(&self.source) {
            p.1 = state;
        }
    }
}
impl Drop for Peer {
    fn drop(&mut self) {
        self.shared.queue.disconnect(self.address, self.source);
        if let Some(sx) = &self.sx {
            sx.withdraw(self.source);
        }
        self.shared.book.lock().unwrap().peers.remove(&self.source);
    }
}

pub(super) struct Part {
    revision: u64,
    pub index: usize,
    pub offset: u64,
    pub expected: Hash,
    shared: Arc<Registered<Shared>>,
}
impl Part {
    /// 网络中断时先交还完整 Block 的位置。最后一个磁盘作业释放本片后才允许重新领取。
    pub fn remember(&self, end: u64) {
        if end <= self.index as u64 * PART_SIZE {
            return;
        }
        let mut b = self.shared.book.lock().unwrap();
        if self.revision == b.revision && !b.done[self.index] {
            b.prefixes.insert(self.index, end);
        }
    }

    pub fn verified(&self) -> bool {
        let mut b = self.shared.book.lock().unwrap();
        if b.revision != self.revision {
            return false;
        }
        b.done[self.index] = true;
        b.done.iter().all(|v| *v)
    }
}
impl Drop for Part {
    fn drop(&mut self) {
        self.shared.book.lock().unwrap().busy.remove(&self.index);
        self.shared.changed.send_replace(());
    }
}
