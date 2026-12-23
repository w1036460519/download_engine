//! 同一内核内的相同任务共用选片状态。一个对端独占整片，块请求仍逐次申请共享资源。
use super::{BtError, Result, Torrent, wire::Bits};
use crate::{
    Download, EngineHandle, Error, Protocol, TaskId, TaskKey,
    controller::{Command, Lease, Outcome},
    integrity::ProofKind,
    storage::{Entry, Layout, Unit},
    task::registry::{Registered, TaskRegistry},
};
mod bitmap;
use bitmap::{BlockMap, PieceMap};
#[cfg(test)]
mod tests;
use std::{
    collections::BTreeMap,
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

/// 文件权限跟随选择变化。片状态使用三个位图，只有需要接力的片额外记录已写块。
#[derive(Default, Clone, Copy)]
struct FileAccess {
    selected: bool,
    share: bool,
}

struct Book {
    generation: u64,
    map: PieceMap,
    // 仅保存同一代任务中断后留下的完整块。片被领取时取走，重启或改选后丢弃。
    partial: BTreeMap<u32, BlockMap>,
    files: Arc<[FileAccess]>,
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
        if entries.len() != self.files.len() {
            return Err(BtError::Layout);
        }
        let mut destination = None;
        for (file, entry) in self.files.iter().zip(&entries) {
            match entry {
                Entry::Padding(n) if file.padding && *n == file.length => (),
                Entry::Selected { length, path, .. } if !file.padding && *length == file.length => {
                    destination.get_or_insert(path.to_str().ok_or(BtError::Layout)?.to_owned());
                }
                Entry::Skip(n) if !file.padding && *n == file.length => (),
                _ => return Err(BtError::Layout),
            }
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
        ))
    }

    pub(super) async fn install(
        mut self,
        h: &EngineHandle,
        entries: Vec<Entry>,
        target: Install,
    ) -> Result<Task> {
        let (key, layout) = self.creation_layout(entries)?;
        let book = Book::new(&self, &layout);
        let id = target.apply(h, key, layout, self.import.take()).await?;
        if self.is_private() {
            h.network().protect_private(id)?;
        }

        let shared = h.bt.tasks.get_or_insert_with(id, || Shared {
            pex: Default::default(),
            received: Default::default(),
            meta: self,
            proof_cache: Default::default(),
            book: Mutex::new(book),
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
        let units = self.h.restored_units(self.id).await?;
        {
            let mut b = self.shared.book.lock().unwrap();
            if b.generation != generation {
                return Err(Error::Stale.into());
            }
            for unit in units {
                let unit = unit?;
                let index = u32::try_from(unit.range.start / u64::from(meta.size))
                    .map_err(|_| Error::InvalidStore)?;
                if meta.span(index).ok().as_ref() != Some(&unit.range)
                    || unit.evidence != meta.evidence(index)?
                    || !b.map.is_wanted(index as usize)
                {
                    return Err(Error::InvalidStore.into());
                }
                b.restore(meta, index)?;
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
        let b = self.shared.book.lock().unwrap();
        let meta = self.torrent();
        let Ok(span) = meta.span(index) else {
            return false;
        };
        b.map.is_verified(index as usize)
            && segments(meta, &b.files, span).all(|s| s.selected && b.files[s.file_index].share)
    }
    pub(super) fn interested(&self, remote: &Bits) -> bool {
        self.shared.book.lock().unwrap().next(remote).is_some()
    }
    /// 只在领取时展开真实文件区间。一个连接独占整片，断连后可重新领取。
    pub(super) fn claim(&self, remote: &Bits) -> Option<Piece> {
        let meta = self.torrent();
        let mut b = self.shared.book.lock().unwrap();
        let index = b.next(remote)?;
        let span = meta.span(index as u32).ok()?;
        b.map.claim(index);
        b.cursor = (index + 1) % b.map.len();
        let inherited = b.partial.remove(&(index as u32)).unwrap_or_default();
        let files = Arc::clone(&b.files);
        let reservation = Arc::new(Reservation {
            generation: b.generation,
            index,
            shared: self.shared.clone(),
        });
        drop(b);
        Some(Piece {
            reservation,
            index: index as u32,
            offset: span.start,
            length: (span.end - span.start) as u32,
            next_offset: 0,
            block_limit: super::BLOCK.min(self.h.max_request_bytes()),
            next_block: 0,
            inherited,
            completed: BlockMap::default(),
            current: 0,
            segments: segments(meta, &files, span).collect(),
            proof: Default::default(),
        })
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
        let mut book = Book::new(&shared.meta, &manifest.layout);
        for range in ranges {
            let index = (range.start / u64::from(size)) as u32;
            book.restore(&shared.meta, index)
                .expect("改选前已校验片范围");
        }
        let mut current = shared.book.lock().unwrap();
        book.generation = current.generation.wrapping_add(1);
        *current = book;
        drop(current);
        shared.changes.send_replace(());
    }
}

impl Book {
    fn new(meta: &Torrent, layout: &Layout) -> Self {
        let Layout::Torrent { entries, .. } = layout else {
            unreachable!()
        };
        // v2 的对齐空隙只存在于落盘布局，按真实文件顺序关联。
        let mut real = entries.iter().filter(|e| !matches!(e, Entry::Padding(_)));
        let mut map = PieceMap::new(meta.hashes.len());
        let size = u64::from(meta.size);
        let mut left = 0;
        let files = meta
            .files
            .iter()
            .map(|f| {
                if f.padding {
                    return FileAccess::default();
                }
                left += f.length;
                let Some(Entry::Selected { share, .. }) = real.next() else {
                    return FileAccess::default();
                };
                if f.length != 0 {
                    map.want((f.span.start / size) as usize..f.span.end.div_ceil(size) as usize);
                }
                FileAccess {
                    selected: true,
                    share: *share,
                }
            })
            .collect();
        Self {
            generation: 0,
            remaining: map.wanted_count(),
            map,
            partial: BTreeMap::new(),
            files,
            left,
            published: Vec::new(),
            cursor: 0,
        }
    }
    fn next(&self, remote: &Bits) -> Option<usize> {
        self.map.next(remote, self.cursor)
    }
    fn restore(&mut self, meta: &Torrent, index: u32) -> Result<()> {
        let files = self.files.clone();
        self.mark(index, segments(meta, &files, meta.span(index)?));
        Ok(())
    }
    fn mark(&mut self, index: u32, parts: impl Iterator<Item = PieceSegment>) {
        if !self.map.verify(index as usize) {
            return;
        }
        self.partial.remove(&index);
        self.remaining -= 1;
        let mut share = true;
        for part in parts {
            self.left -= u64::from(part.length);
            share &= part.selected && self.files[part.file_index].share;
        }
        if share {
            self.published.push(index);
        }
    }
}

/// 只为真实文件生成区间。未选文件的字节仍参与整片校验，填充由存储层补零。
#[derive(Clone, Copy, Debug)]
struct PieceSegment {
    file_index: usize,
    piece_offset: u32,
    file_offset: u64,
    length: u32,
    selected: bool,
}

fn segments<'a>(
    meta: &'a Torrent,
    files: &'a [FileAccess],
    span: Range<u64>,
) -> impl Iterator<Item = PieceSegment> + 'a {
    let first = meta.files.partition_point(|f| f.span.end <= span.start);
    let end = span.end;
    meta.files
        .iter()
        .enumerate()
        .skip(first)
        .take_while(move |(_, f)| f.span.start < end)
        .filter(|(_, f)| !f.padding && f.length != 0)
        .map(move |(file_index, f)| {
            let start = f.span.start.max(span.start);
            PieceSegment {
                file_index,
                piece_offset: (start - span.start) as u32,
                file_offset: start - f.span.start,
                length: (end.min(f.span.end) - start) as u32,
                selected: files[file_index].selected,
            }
        })
}

/// 阻塞写盘可能比连接活得更久。最后一个持有者退出后，才能把片交给下一条连接。
pub(super) struct Reservation {
    generation: u64,
    index: usize,
    shared: Arc<Registered<Shared>>,
}
impl Drop for Reservation {
    fn drop(&mut self) {
        let mut b = self.shared.book.lock().unwrap();
        if self.generation != b.generation {
            return;
        }
        b.map.release(self.index);
        drop(b);
        self.shared.changes.send_replace(());
    }
}

/// 领取到校验结束之间短暂存在，成功、失败和取消统一由 Rust 释放。
pub(super) struct Piece {
    pub(super) reservation: Arc<Reservation>,
    pub index: u32,
    offset: u64,
    length: u32,
    next_offset: u32,   // 下次查找请求的位置，跳过虚拟填充和完整写入的块。
    block_limit: usize, // 同一引擎内请求上限固定，重领时按相同规则重建 Block 边界。
    next_block: usize,
    inherited: BlockMap, // 领取前其他 Peer 已经完整写入的块
    completed: BlockMap, // 当前 Peer 完整写入的块，和继承块分开，失败时可只清除后者
    segments: Vec<PieceSegment>,
    current: usize,
    pub proof: super::proof::Check,
}

impl Piece {
    pub(super) fn is_cross_file(&self) -> bool {
        self.segments.len() > 1
    }

    /// 预览下一段请求。申请窗口可能被收到的消息打断，不能在这里消耗真实字节。
    pub fn next(&mut self) -> Option<Range<u64>> {
        while let Some(part) = self.segments.get(self.current) {
            if self.next_offset >= part.piece_offset + part.length {
                self.current += 1;
                continue;
            }
            self.next_offset = self.next_offset.max(part.piece_offset);
            let limit = if self.reservation.shared.meta.v2().is_some() {
                self.block_limit
                    .min(super::BLOCK - self.next_offset as usize % super::BLOCK)
            } else {
                self.block_limit
            };
            let start = self.offset + u64::from(self.next_offset);
            let file = &self.reservation.shared.meta.files[part.file_index];
            let end = file.span.start + part.file_offset + u64::from(part.length);
            let end = end.min(start.saturating_add(limit as u64));
            if !self.inherited.contains(self.next_block)
                && !self.completed.contains(self.next_block)
            {
                return Some(start..end);
            }
            self.advance((end - start) as u32);
        }
        None
    }

    /// 已发和已继承的块使用同一个游标。回包根据发送时的序号置位，允许乱序。
    pub fn advance(&mut self, length: u32) -> usize {
        let slot = self.next_block;
        self.next_block += 1;
        self.next_offset += length;
        slot
    }

    pub fn written(&mut self, slot: usize, plain: bool) {
        self.completed.insert(slot, plain);
    }

    pub fn has_plain(&self) -> bool {
        self.completed.has_plain || self.inherited.has_plain
    }

    /// 先作废整批旧块，补下载时再断开也不会把可疑数据传给下一位 Peer。
    pub fn retry_inherited(&mut self) -> bool {
        if self.inherited.is_empty() {
            return false;
        }
        self.inherited = BlockMap::default();
        self.current = 0;
        self.next_offset = 0;
        self.next_block = 0;
        true
    }

    pub fn discard_blocks(&mut self) {
        self.inherited = BlockMap::default();
        self.completed = BlockMap::default();
    }

    pub fn unit(&self) -> Result<Unit> {
        Ok(Unit {
            range: self.offset..self.offset + u64::from(self.length),
            evidence: self.reservation.shared.meta.evidence(self.index)?,
        })
    }
    pub fn verified(mut self) -> bool {
        self.discard_blocks();
        let mut b = self.reservation.shared.book.lock().unwrap();
        if self.reservation.generation != b.generation {
            return false;
        }
        b.mark(self.index, self.segments.iter().copied());
        b.remaining == 0
    }
}

impl Drop for Piece {
    fn drop(&mut self) {
        if self.completed.is_empty() && self.inherited.is_empty() {
            return;
        }
        self.completed.merge(std::mem::take(&mut self.inherited));
        let mut book = self.reservation.shared.book.lock().unwrap();
        // 先交还块信息，最后一份 Reservation 释放后才允许重新领取。
        if book.generation == self.reservation.generation
            && !book.map.is_verified(self.index as usize)
        {
            book.partial
                .insert(self.index, std::mem::take(&mut self.completed));
        }
    }
}

#[cfg(test)]
#[tokio::test]
async fn only_uncommitted_piece_returns_to_the_pool() {
    let dir = tempfile::tempdir().unwrap();
    let (h, worker) = tests::open(&dir).await;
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
