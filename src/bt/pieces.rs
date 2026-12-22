//! 同一内核内的相同任务共用选片状态。一个对端独占整片，块请求仍逐次申请共享资源。
use super::{BtError, Result, Torrent, wire::Bits};
use crate::{
    Download, EngineHandle, Error, Protocol, TaskId, TaskKey,
    controller::{Command, Lease, Outcome},
    integrity::ProofKind,
    storage::{Entry, Layout, Unit},
    task::registry::{Registered, TaskRegistry},
};
use sha2::{Digest, Sha256};
use std::{
    ops::Range,
    sync::{Arc, Mutex},
};
use tokio::sync::watch;

#[derive(Clone, Default)]
pub(crate) struct Registry {
    pub(crate) quality: super::quality::Counters, // 当前引擎所有托管 BT 任务的累计快照
    pub(crate) trackers: super::tracker::Registry, // 同一实例只保留一套通告时序和来源授权
    pub(super) metadata: super::magnet::Budget,   // 每引擎并行解析数量，独立于正文名额
    tasks: TaskRegistry<Shared>,                  // 当前引擎内同一任务共用选片表
    pub(super) handshakes: super::mse::Counters,  // 按引擎统计握手结果，释放任务不会重复计算
}

#[cfg(test)]
impl Registry {
    pub(crate) fn registered_tasks(&self) -> usize {
        self.tasks.len()
    }
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum State {
    #[default]
    Skip,
    Missing,
    Busy,
    Verified,
}
#[derive(Default, Clone, Copy)]
struct Slot {
    state: State,
    denied: bool,
    bytes: u32, // 本片实际文件字节数，包含未选文件，排除虚拟填充
}

struct Book {
    generation: u64,
    slots: Vec<Slot>,
    published: Vec<u32>,
    remaining: usize,
    left: u64, // Tracker 所需的整份种子尚未验证的真实字节
    cursor: usize,
}

struct Shared {
    pex: super::pex::Slot,                 // 同一任务只允许一个公开交换范围
    received: std::sync::atomic::AtomicU8, // 当前任务会话中贡献过已验证片的握手类型
    meta: Torrent,
    proof_cache: tokio::sync::Mutex<Option<super::merkle::Layers>>, // 所有对端共用最近一片的已认证哈希
    book: Mutex<Book>,
    changes: watch::Sender<()>,
}

/// 持有任务及当前引擎的引用。每个 TCP 会话使用一个克隆，关闭引擎前释放所有会话。
#[derive(Clone)]
pub struct Task {
    pub(super) h: EngineHandle,
    pub(super) id: TaskId,
    shared: Arc<Registered<Shared>>,
}

pub(super) enum Install {
    Add(bool, Option<crate::controller::TaskInput>),
    Restore(TaskId),
    Magnet(TaskId, TaskKey),
}

impl Install {
    async fn apply(
        self,
        h: &EngineHandle,
        key: TaskKey,
        layout: Layout,
        import: Option<Box<super::catalog::Import>>,
    ) -> Result<TaskId> {
        let (command, input) = match self {
            Self::Restore(id) => {
                h.check_p2p_source(id, key, Some(layout)).await?;
                return Ok(id);
            }
            Self::Magnet(task, source) => (
                Command::BindMagnet {
                    task,
                    key: source,
                    fingerprint: key.fingerprint,
                    layout,
                },
                None,
            ),
            Self::Add(paused, input) => (
                Command::AddLayout {
                    key,
                    layout,
                    paused,
                },
                input,
            ),
        };
        let Outcome::Added(id) = h
            .management()
            .submit_with_input(command, import, input)
            .await?
            .wait()
            .await?
        else {
            return Err(Error::InvalidStore.into());
        };
        Ok(id)
    }
}

impl Torrent {
    /// 按种子文件顺序绑定已授权的存储条目，返回新建或恢复的任务。调用方显式指定每个绝对路径。
    /// 纯 v2 和混合种子仅映射真实文件，空隙由内核自动补入。混合种子的 v1 哈希包含声明的填充。
    /// 未选文件用 Skip 保留逻辑位置，跨文件整片由存储层统一管理。长度、填充类型或重复添加时的授权不一致都会拒绝。
    pub async fn add(self, h: &EngineHandle, entries: Vec<Entry>, paused: bool) -> Result<Task> {
        self.add_with_input(h, entries, paused, None).await
    }

    pub(crate) async fn add_with_input(
        self,
        h: &EngineHandle,
        entries: Vec<Entry>,
        paused: bool,
        input: Option<crate::controller::TaskInput>,
    ) -> Result<Task> {
        self.install(h, entries, Install::Add(paused, input)).await
    }

    pub(crate) async fn restore(
        self,
        h: &EngineHandle,
        id: TaskId,
        entries: Vec<Entry>,
    ) -> Result<Task> {
        self.install(h, entries, Install::Restore(id)).await
    }

    pub(crate) fn fingerprint(&self) -> String {
        let version = match &self.hashes {
            super::meta::Hashes::V1(_) => ProofKind::V1_KEY,
            super::meta::Hashes::V2(_) => ProofKind::V2_KEY,
            super::meta::Hashes::Hybrid { .. } => ProofKind::HYBRID_KEY,
        };
        format!("{version}:{}", hex::encode(self.swarm))
    }

    pub(crate) fn creation_layout(&self, entries: Vec<Entry>) -> Result<(TaskKey, Layout)> {
        self.prepare_layout(entries)
            .map(|(key, layout, _)| (key, layout))
    }

    fn prepare_layout(&self, entries: Vec<Entry>) -> Result<(TaskKey, Layout, Vec<Slot>)> {
        if entries.len() != self.files.len() {
            return Err(BtError::Layout);
        }
        let mut destination = None;
        let mut slots = vec![Slot::default(); self.hashes.len()];
        for (f, entry) in self.files.iter().zip(&entries) {
            let (selected, share) = match entry {
                Entry::Padding(n) if f.padding && *n == f.length => continue,
                Entry::Selected {
                    length,
                    path,
                    share,
                } if !f.padding && *length == f.length => {
                    destination.get_or_insert(path.to_str().ok_or(BtError::Layout)?.to_owned());
                    (true, *share)
                }
                Entry::Skip(length) if !f.padding && *length == f.length => (false, false),
                _ => return Err(BtError::Layout),
            };
            include_file(&mut slots, self.size, &f.span, selected, share);
        }
        let mut layout = Vec::with_capacity(entries.len());
        let mut end = 0;
        for (file, entry) in self.files.iter().zip(entries) {
            if file.span.start > end {
                layout.push(Entry::Padding(file.span.start - end));
            }
            layout.push(entry);
            end = file.span.end;
        }
        let key = TaskKey {
            protocol: Protocol::Bt,
            fingerprint: self.fingerprint(),
            destination: destination.ok_or(BtError::Layout)?,
        };
        Ok((
            key,
            Layout::Torrent {
                piece_length: self.size,
                entries: layout,
            },
            slots,
        ))
    }

    pub(super) async fn install(
        mut self,
        h: &EngineHandle,
        entries: Vec<Entry>,
        target: Install,
    ) -> Result<Task> {
        let (key, layout, slots) = self.prepare_layout(entries)?;
        let id = target.apply(h, key, layout, self.import.take()).await?;
        if self.is_private() {
            h.network().protect_private(id)?;
        }

        let shared = h.bt.tasks.get_or_insert_with(id, || Shared {
            pex: Default::default(),
            received: Default::default(),
            meta: self,
            proof_cache: Default::default(),
            book: Mutex::new(Book::new(slots)),
            changes: watch::channel(()).0,
        });
        let task = Task {
            h: h.clone(),
            id,
            shared,
        };
        task.restore().await?;
        Ok(task)
    }
}

impl Task {
    pub(super) fn current(h: &EngineHandle, id: TaskId) -> Option<Self> {
        let shared = h.bt.tasks.get(id)?;
        (!shared.meta.is_private()).then(|| Self {
            h: h.clone(),
            id,
            shared,
        })
    }

    pub(super) fn pex(&self) -> &super::pex::Slot {
        &self.shared.pex
    }

    pub(super) fn record_verified(&self, mse: bool) {
        let previous = self.shared.received.fetch_or(
            if mse { 2 } else { 1 },
            std::sync::atomic::Ordering::Relaxed,
        );
        if previous == 0 {
            super::bt_log!("piece.first_verified task={} mse={mse}", self.id.1);
        }
    }

    /// 当前任务句柄存活期间是否仅有 MSE 连接贡献过新验证片。无新片和仅恢复断点均返回 false。
    pub fn received_only_via_mse(&self) -> bool {
        self.shared
            .received
            .load(std::sync::atomic::Ordering::Relaxed)
            == 2
    }

    /// 供控制器暂停、继续、删除和设置分享策略使用。删除后该编号永久失效。
    pub fn id(&self) -> TaskId {
        self.id
    }

    /// 返回该任务绑定的种子元数据。
    pub fn torrent(&self) -> &Torrent {
        &self.shared.meta
    }

    pub(super) async fn proof_cache(
        &self,
    ) -> tokio::sync::MutexGuard<'_, Option<super::merkle::Layers>> {
        self.shared.proof_cache.lock().await
    }

    async fn restore(&self) -> Result<()> {
        let meta = self.torrent();
        let generation = self.shared.book.lock().unwrap().generation;
        let units = self.h.units(self.id).await?;
        {
            let mut b = self.shared.book.lock().unwrap();
            if b.generation != generation {
                return Err(Error::Stale.into());
            }
            for unit in units {
                let index = u32::try_from(unit.range.start / u64::from(meta.size))
                    .map_err(|_| Error::InvalidStore)?;
                if meta.span(index).ok().as_ref() != Some(&unit.range)
                    || unit.evidence != meta.evidence(index)?
                    || b.slots[index as usize].state == State::Skip
                {
                    return Err(Error::InvalidStore.into());
                }
                b.mark(index);
            }
        }
        self.shared.changes.send_replace(());
        Ok(())
    }

    /// 仅按选中范围判断下载需求，未选文件可能仍有缺片。
    pub(super) fn needs_data(&self) -> bool {
        self.shared.book.lock().unwrap().remaining != 0
    }

    /// 零长选择或最后一个断点已提交但完成事务尚未落库时，可通过本方法原地完成。
    /// 缺片时返回 false，暂停及删除等状态由控制器拒绝。
    pub async fn finish_if_ready(&self) -> Result<bool> {
        if self.needs_data() {
            return Ok(false);
        }
        if self.h.snapshot(self.id).await?.task.download != Download::Completed {
            self.finish_download(None).await?;
        }
        Ok(true)
    }

    /// 最后一片发布后，已有会话和刚完成握手的会话都可能发起完成提交。
    /// 只在同一任务确已完成时接受过期回执，暂停、删除和写盘错误仍须向上传递。
    pub(super) async fn finish_download(&self, lease: Option<&Lease>) -> Result<()> {
        let result = match lease {
            Some(lease) => self.h.complete(lease).await,
            None => match self.h.download_ready(self.id).await {
                Ok(lease) => self.h.complete(&lease).await,
                Err(e) => Err(e),
            },
        };
        if matches!(result, Err(Error::Stale | Error::Completed))
            && self.h.snapshot(self.id).await?.task.download == Download::Completed
        {
            return Ok(());
        }
        Ok(result?)
    }

    pub(super) fn left(&self) -> u64 {
        self.shared.book.lock().unwrap().left
    }
    pub(super) fn changes(&self) -> watch::Receiver<()> {
        self.shared.changes.subscribe()
    }
    pub(super) fn publication_count(&self) -> usize {
        self.shared.book.lock().unwrap().published.len()
    }
    /// 同一会话内索引只追加。短暂持锁按区间复制，避免发送位图或 HAVE 时持有选片锁。
    pub(super) fn publications(&self, range: Range<usize>, batch: &mut Vec<u32>) -> Result<()> {
        let book = self.shared.book.lock().unwrap();
        batch.clear();
        batch.extend_from_slice(book.published.get(range).ok_or(Error::Stale)?);
        Ok(())
    }
    pub(super) fn shareable(&self, index: u32) -> bool {
        self.shared
            .book
            .lock()
            .unwrap()
            .slots
            .get(index as usize)
            .is_some_and(|s| !s.denied && s.state == State::Verified)
    }
    pub(super) fn interested(&self, remote: &Bits) -> bool {
        self.shared.book.lock().unwrap().next(remote).is_some()
    }
    /// 只按缺片状态与对端位图领取。失败后的冷却归 Peer 调度器，选片表不记录上次领取者。
    pub(super) fn claim(&self, remote: &Bits) -> Option<Piece> {
        let mut b = self.shared.book.lock().unwrap();
        let index = b.next(remote)?;
        b.slots[index].state = State::Busy;
        b.cursor = (index + 1) % b.slots.len();
        Some(Piece {
            generation: b.generation,
            shared: self.shared.clone(),
            index: index as u32,
            digest: Sha256::new(),
            offset: 0,
            proof: Default::default(),
        })
    }
}

fn include_file(slots: &mut [Slot], size: u32, span: &Range<u64>, selected: bool, share: bool) {
    if span.is_empty() {
        return;
    }
    let size = u64::from(size);
    let first = span.start / size;
    let end = span.end.div_ceil(size);
    for (delta, slot) in slots[first as usize..end as usize].iter_mut().enumerate() {
        let start = (first + delta as u64) * size;
        slot.bytes += (span.end.min(start + size) - span.start.max(start)) as u32;
        if selected {
            slot.state = State::Missing;
        }
        slot.denied |= !share;
    }
}

impl Registry {
    // 控制器已经排空旧连接。仍被 Runtime 持有的 Task 共享同一本选片账。
    pub(crate) fn reselect(
        &self,
        id: TaskId,
        manifest: &crate::storage::Manifest,
        ranges: &[Range<u64>],
    ) {
        let Some(shared) = self.tasks.get(id) else {
            return;
        };
        let size = shared.meta.size;
        let mut slots = vec![Slot::default(); shared.meta.hashes.len()];
        for part in &manifest.parts {
            if part.selected || part.skipped {
                include_file(&mut slots, size, &part.span, part.selected, part.share);
            }
        }
        let mut book = Book::new(slots);
        for range in ranges {
            book.mark((range.start / u64::from(size)) as u32);
        }
        let mut current = shared.book.lock().unwrap();
        book.generation = current.generation.wrapping_add(1);
        *current = book;
        drop(current);
        shared.changes.send_replace(());
    }
}

impl Book {
    fn new(slots: Vec<Slot>) -> Self {
        Self {
            generation: 0,
            left: slots.iter().map(|s| u64::from(s.bytes)).sum(),
            remaining: slots.iter().filter(|s| s.state == State::Missing).count(),
            slots,
            published: Vec::new(),
            cursor: 0,
        }
    }
    fn next(&self, remote: &Bits) -> Option<usize> {
        if self.remaining == 0 {
            return None;
        }
        (self.cursor..self.slots.len())
            .chain(0..self.cursor)
            .find(|&i| self.slots[i].state == State::Missing && remote.has(i as u32))
    }
    fn mark(&mut self, index: u32) {
        let slot = &mut self.slots[index as usize];
        if slot.state != State::Verified {
            slot.state = State::Verified;
            self.remaining -= 1;
            self.left -= u64::from(slot.bytes);
            if !slot.denied {
                self.published.push(index);
            }
        }
    }
}

pub(super) struct Piece {
    generation: u64,
    shared: Arc<Registered<Shared>>,
    pub index: u32,
    digest: Sha256,
    offset: u32,
    pub proof: super::proof::Check, // 只对当前片的已认证叶块提前检查
}
impl Piece {
    // 逻辑填充只参与哈希。真实请求绝不跨入填充区域。
    pub fn next(&mut self, limit: usize) -> Result<Option<Range<u64>>> {
        let meta = &self.shared.meta;
        let span = meta.span(self.index)?;
        let mut start = span.start + u64::from(self.offset);
        while start < span.end {
            let i = meta.files.partition_point(|f| f.span.end <= start);
            let f = meta.files.get(i).ok_or(BtError::Layout)?;
            let end = span.end.min(f.span.end);
            if !f.padding {
                let limit = if meta.v2().is_some() {
                    limit.min(super::BLOCK - self.offset as usize % super::BLOCK)
                } else {
                    limit
                };
                return Ok(Some(start..end.min(start + limit as u64)));
            }
            let end = end.min(start + super::BLOCK as u64);
            let n = (end - start) as usize;
            static ZERO: [u8; super::BLOCK] = [0; super::BLOCK];
            self.digest.update(&ZERO[..n]);
            self.offset += n as u32;
            start = end;
        }
        Ok(None)
    }
    pub fn received(&mut self, bytes: &[u8]) {
        self.digest.update(bytes);
        self.offset += bytes.len() as u32;
    }
    pub fn unit(&self) -> Result<Unit> {
        let meta = &self.shared.meta;
        Ok(Unit {
            range: meta.span(self.index)?,
            sha256: self.digest.clone().finalize().into(),
            evidence: meta.evidence(self.index)?,
        })
    }
    pub fn verified(self) -> bool {
        let mut b = self.shared.book.lock().unwrap();
        if self.generation != b.generation {
            return false;
        }
        b.mark(self.index);
        b.remaining == 0
    }
}
impl Drop for Piece {
    fn drop(&mut self) {
        let mut b = self.shared.book.lock().unwrap();
        if self.generation != b.generation {
            return;
        }
        let slot = &mut b.slots[self.index as usize];
        // 超时、断连或校验失败都在此归还。成功提交的片已转为 Verified，保持不可领取。
        if slot.state == State::Busy {
            slot.state = State::Missing;
        }
        drop(b);
        self.shared.changes.send_replace(());
    }
}

#[cfg(test)]
#[tokio::test]
async fn only_uncommitted_piece_returns_to_the_pool() {
    use crate::{
        controller::{Config, Slots},
        transfer::WindowConfig,
    };
    let dir = tempfile::tempdir().unwrap();
    let config = Config {
        slots: Slots {
            downloads: 1,
            uploads: 1,
        },
        windows: WindowConfig {
            requests: 2,
            task_requests: 1,
            bytes: 256,
            disk_jobs: 1,
            disk_high: 128,
            disk_low: 32,
        },
        queue_capacity: 1.try_into().unwrap(),
        completed_history: 8.try_into().unwrap(),
    };
    let (h, worker) = EngineHandle::open(config, dir.path().join("kernel.db"))
        .await
        .unwrap();
    let torrent = Torrent::parse(
        b"d4:infod6:lengthi8e4:name1:x12:piece lengthi4e6:pieces40:1234567890123456789012345678901234567890ee",
    )
    .unwrap();
    let output = Entry::Selected {
        path: dir.path().join("x"),
        length: 8,
        share: true,
    };
    let task = torrent.add(&h, vec![output], false).await.unwrap();
    let mut both = Bits::new(2);
    both.set(0);
    both.set(1);
    let first = task.claim(&both).unwrap();
    let second = task.claim(&both).unwrap();
    assert_eq!((first.index, second.index), (0, 1));
    assert!(task.claim(&both).is_none());
    assert!(!second.verified());
    assert!(task.claim(&both).is_none());

    let changes = task.changes();
    drop(first);
    assert!(changes.has_changed().unwrap());
    assert_eq!((task.left(), task.publication_count()), (4, 1));
    let retry = task.claim(&both).unwrap();
    assert_eq!(retry.index, 0);
    assert!(retry.verified());
    assert_eq!((task.left(), task.publication_count()), (0, 2));
    assert!(task.claim(&both).is_none());
    h.shutdown().await.unwrap();
    worker.await.unwrap();
}
