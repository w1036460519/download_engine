//! 每个任务单独持有可信哈希集、Block 领取记录和来源提示。相同内容的不同链接互不授权。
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
    collections::HashMap,
    net::SocketAddr,
    ops::Range,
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
        let mut state = shared.state.lock().unwrap();
        state.revision = state.revision.wrapping_add(1);
        state.done.fill(false);
        // 文件缺失导致布局重新准备时，旧文件里的半片也不能再接力。
        state.pieces.clear();
        for range in ranges {
            if range.start.is_multiple_of(PART_SIZE)
                && range.end == range.start.saturating_add(PART_SIZE).min(size)
                && let Some(done) = state.done.get_mut((range.start / PART_SIZE) as usize)
            {
                *done = true;
            }
        }
        drop(state);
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
    state: Mutex<FileState>,
    changed: watch::Sender<()>,
}

struct FileState {
    revision: u64, // 恢复时修正了进度，旧连接的提交回执不能重新置位。
    sources: Vec<SocketAddr>,
    parts: Option<Arc<[Hash]>>,
    done: Vec<bool>,
    // 只登记领过且未验完的片。Peer 离开后，下一位可继续填补空缺。
    pieces: HashMap<usize, Piece>,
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
            state: Mutex::new(FileState {
                revision: 0,
                sources: Vec::new(),
                parts: None,
                done: vec![false; file.parts()],
                pieces: HashMap::new(),
                peers: HashMap::new(),
            }),
        });
        // 恢复引起代次变化时，不能让较早的断点快照覆盖最新位图。
        let revision = shared.state.lock().unwrap().revision;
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
            let mut state = shared.state.lock().unwrap();
            if let Some(v) = parts {
                state.parts = Some(v.into());
            }
            if state.revision == revision {
                for i in recovered {
                    state.done[i] = true;
                }
            }
            for address in self.sources {
                if state.sources.len() == MAX_SOURCES {
                    break;
                }
                if !state.sources.contains(&address) {
                    state.sources.push(address);
                }
            }
        }
        shared.changed.send_replace(());
        Ok(Task {
            h: h.for_task(id),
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
        self.shared.state.lock().unwrap().sources.clone()
    }
    /// 返回当前连接和对应的远端排队状态，连接退出时自动移除。
    pub fn peers(&self) -> Vec<(Source, PeerState)> {
        self.shared
            .state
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
            .state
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
        self.shared.state.lock().unwrap().parts.clone()
    }
    pub(super) async fn install(&self, raw: &[u8]) -> Result<()> {
        let set = self.file.validate(raw)?;
        self.h.ed2k_hashes(self.id, Some(raw.to_vec())).await?;
        self.shared.state.lock().unwrap().parts = Some(set.into());
        Ok(())
    }
    pub(super) fn status(&self, sharing: bool) -> Vec<u8> {
        let b = self.shared.state.lock().unwrap();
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
        self.shared.state.lock().unwrap().done.iter().all(|v| *v)
    }
    pub(super) fn anchor(&self) -> Option<u64> {
        self.shared
            .state
            .lock()
            .unwrap()
            .done
            .iter()
            .position(|v| *v)
            .map(|i| i as u64 * PART_SIZE)
    }
    pub(super) fn needed(&self, remote: &[bool]) -> bool {
        let b = self.shared.state.lock().unwrap();
        remote
            .iter()
            .zip(&b.done)
            .any(|(there, here)| *there && !*here)
    }
    pub(super) fn available(&self, index: usize) -> bool {
        self.shared
            .state
            .lock()
            .unwrap()
            .done
            .get(index)
            .copied()
            .unwrap_or(false)
    }
    pub(super) fn claim(
        &self,
        remote: &[bool],
        cursor: &mut usize,
        source: Source,
        limit: u64,
    ) -> Option<(Part, Range<u64>)> {
        let mut b = self.shared.state.lock().unwrap();
        let count = b.done.len().min(remote.len());
        for step in 0..count {
            let i = (*cursor + step) % count;
            if !remote[i] || b.done[i] {
                continue;
            }
            let expected = *b.parts.as_ref()?.get(i)?;
            let span = self.file.span(i);
            let piece = b
                .pieces
                .entry(i)
                .or_insert_with(|| Piece::new(span.clone()));
            let Some(block) = piece.reserve(source, limit, span.end) else {
                continue;
            };
            *cursor = (i + 1) % count;
            return Some((
                Part {
                    revision: b.revision,
                    shared: self.shared.clone(),
                    index: i,
                    expected,
                    source,
                },
                block,
            ));
        }
        None
    }
    pub(super) fn peer(
        &self,
        source: Source,
        state: PeerState,
        address: SocketAddr,
        epoch: u64,
        sx: Option<super::sx::Session>,
    ) -> Result<Peer> {
        let mut b = self.shared.state.lock().unwrap();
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
        if let Some(p) = self
            .shared
            .state
            .lock()
            .unwrap()
            .peers
            .get_mut(&self.source)
        {
            p.0 = state;
        }
    }

    pub fn identify(&self, state: IdentState) {
        if let Some(p) = self
            .shared
            .state
            .lock()
            .unwrap()
            .peers
            .get_mut(&self.source)
        {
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
        self.shared.state.lock().unwrap().peers.remove(&self.source);
    }
}

/// 缺口按文件绝对偏移排列。只有完整写盘的区间才能从这里移除。
pub(super) struct Piece {
    missing: Vec<Range<u64>>,
    // 排序的在途区间。空区间只在校验期间独占整片。
    held: Vec<(Source, Range<u64>)>,
    repairing: bool,
}

impl Piece {
    fn new(span: Range<u64>) -> Self {
        Self {
            missing: std::iter::once(span).collect(),
            held: Vec::new(),
            repairing: false,
        }
    }

    fn reserve(&mut self, source: Source, limit: u64, end: u64) -> Option<Range<u64>> {
        if self.full() {
            if !self.held.is_empty() {
                return None;
            }
            self.held.push((source, end..end));
            return Some(end..end);
        }
        for gap in &self.missing {
            let mut start = gap.start;
            for (_, busy) in &self.held {
                if busy.end <= start {
                    continue;
                }
                if busy.start > start {
                    break;
                }
                start = busy.end;
            }
            if start >= gap.end {
                continue;
            }
            let pos = self.held.partition_point(|(_, r)| r.start < start);
            let mut stop = gap.end.min(start.saturating_add(limit));
            if let Some((_, next)) = self.held.get(pos) {
                stop = stop.min(next.start);
            }
            self.held.insert(pos, (source, start..stop));
            return Some(start..stop);
        }
        None
    }
    pub fn written(&mut self, range: Range<u64>) -> Result<()> {
        let i = self.missing.partition_point(|gap| gap.end <= range.start);
        let gap = self.missing.get(i).ok_or(super::Ed2kError::Wire)?.clone();
        if range.start < gap.start || range.end > gap.end || range.is_empty() {
            return Err(super::Ed2kError::Wire);
        }
        self.missing.splice(
            i..=i,
            [gap.start..range.start, range.end..gap.end]
                .into_iter()
                .filter(|r| !r.is_empty()),
        );
        Ok(())
    }

    pub fn full(&self) -> bool {
        self.missing.is_empty()
    }

    // 校验失败时只补领之前写入的部分。若再次失败，交还整片。
    pub fn inherited(&self, span: Range<u64>) -> Vec<Range<u64>> {
        let mut start = span.start;
        let mut ranges = Vec::new();
        for gap in &self.missing {
            if start < gap.start {
                ranges.push(start..gap.start);
            }
            start = gap.end;
        }
        if start < span.end {
            ranges.push(start..span.end);
        }
        ranges
    }
}

// 凭证随窗口进入磁盘作业。会话退出时，仍在写入的区间要等作业退出才会归还。
pub(super) struct Part {
    revision: u64,
    pub index: usize,
    pub expected: Hash,
    shared: Arc<Registered<Shared>>,
    source: Source,
}

impl Part {
    fn update<T>(&self, f: impl FnOnce(&mut Piece) -> Result<T>) -> Result<T> {
        let mut state = self.shared.state.lock().unwrap();
        if state.revision != self.revision {
            return Err(super::Ed2kError::Cancelled);
        }
        let piece = state
            .pieces
            .get_mut(&self.index)
            .ok_or(super::Ed2kError::Cancelled)?;
        f(piece)
    }

    pub fn inherited(&self, span: Range<u64>) -> Result<Vec<Range<u64>>> {
        self.update(|p| {
            Ok(if p.repairing {
                Vec::new()
            } else {
                p.inherited(span)
            })
        })
    }
    pub fn reserve(&self, limit: u64, end: u64) -> Result<Option<Range<u64>>> {
        self.update(|p| Ok(p.reserve(self.source, limit, end)))
    }

    pub fn written(&self, range: Range<u64>) -> Result<bool> {
        self.update(|p| {
            let pos = p
                .held
                .iter()
                .position(|(who, r)| *who == self.source && *r == range)
                .ok_or(super::Ed2kError::Wire)?;
            p.written(range.clone())?;
            if p.full() {
                p.held[pos].1 = range.end..range.end;
                return Ok(true);
            }
            p.held.remove(pos);
            Ok(false)
        })
    }
    pub fn retry(&self, inherited: Vec<Range<u64>>, span: Range<u64>) -> Result<bool> {
        self.update(|p| {
            if !p.full() || p.held.len() != 1 || p.held[0].0 != self.source {
                return Err(super::Ed2kError::Cancelled);
            }
            if inherited.is_empty() || p.repairing {
                *p = Piece::new(span);
                return Ok(false);
            }
            p.held.clear();
            p.missing = inherited;
            p.repairing = true;
            Ok(true)
        })
    }

    pub fn verified(&self) -> bool {
        let mut b = self.shared.state.lock().unwrap();
        if b.revision != self.revision {
            return false;
        }
        b.done[self.index] = true;
        b.pieces.remove(&self.index);
        b.done.iter().all(|v| *v)
    }
}
impl Drop for Part {
    fn drop(&mut self) {
        let _ = self.update(|p| {
            p.held.retain(|(who, _)| *who != self.source);
            Ok(())
        });
        self.shared.changed.send_replace(());
    }
}
