//! 同一内核内的相同任务共用选片状态。一个对端独占整片，块请求仍逐次申请共享资源。
use super::{
    BtError, Result, Torrent,
    wire::{Bits, Block},
};
use crate::{
    Download, EngineHandle, Error, Protocol, TaskId, TaskKey,
    controller::{Command, Lease, Outcome},
    integrity::ProofKind,
    storage::{Entry, Layout, Unit},
    task::registry::{Registered, TaskRegistry},
    transfer::RequestLease,
};
mod bitmap;
use bitmap::PieceMap;
#[cfg(test)]
mod tests;
use std::{
    collections::HashMap,
    ops::Range,
    sync::{Arc, Mutex},
};
use tokio::{
    sync::{Mutex as AsyncMutex, OwnedMutexGuard, watch},
    time::{Duration, Instant},
};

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

#[derive(Default, Clone, Copy)]
struct FileAccess {
    selected: bool,
    share: bool,
}

struct Shared {
    pex: super::pex::Slot,                 // 同一任务只允许一个公开交换范围
    received: std::sync::atomic::AtomicU8, // 当前任务会话中贡献过已验证片的握手类型
    meta: Torrent,
    proof_cache: tokio::sync::Mutex<Option<super::merkle::Layers>>, // 所有对端共用最近一片的已认证哈希
    // 改选和完成提交都按 map → pieces 的顺序加锁。片锁只尝试获取，不阻塞其他连接。
    map: Mutex<PieceMap>,
    pieces: Mutex<HashMap<u32, Arc<AsyncMutex<Piece>>>>,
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
        let map = PieceMap::for_layout(&self, &layout);
        let id = target.apply(h, key, layout, self.import.take()).await?;
        if self.is_private() {
            h.network().protect_private(id)?;
        }

        let shared = h.bt.tasks.get_or_insert_with(id, || Shared {
            pex: Default::default(),
            received: Default::default(),
            meta: self,
            proof_cache: Default::default(),
            map: Mutex::new(map),
            pieces: Default::default(),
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
            crate::diagnostics::bt(self.id, "first_verified", false, format_args!("mse={mse}"));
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
        let generation = self.shared.map.lock().unwrap().generation;
        let units = self.h.restored_units(self.id).await?;
        {
            let mut b = self.shared.map.lock().unwrap();
            if b.generation != generation {
                return Err(Error::Stale.into());
            }
            for unit in units {
                let unit = unit?;
                let index = u32::try_from(unit.range.start / u64::from(meta.size))
                    .map_err(|_| Error::InvalidStore)?;
                if meta.span(index).ok().as_ref() != Some(&unit.range)
                    || unit.evidence != meta.evidence(index)?
                    || !b.is_wanted(index as usize)
                {
                    return Err(Error::InvalidStore.into());
                }
                b.restore(meta, index)?;
                self.shared.pieces.lock().unwrap().remove(&index);
            }
        }
        self.shared.changes.send_replace(());
        Ok(())
    }

    /// 仅按选中范围判断下载需求，未选文件可能仍有缺片。
    pub(super) fn needs_data(&self) -> bool {
        self.shared.map.lock().unwrap().remaining != 0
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
        self.shared.map.lock().unwrap().left
    }
    pub(super) fn changes(&self) -> watch::Receiver<()> {
        self.shared.changes.subscribe()
    }
    pub(super) fn publication_count(&self) -> usize {
        self.shared.map.lock().unwrap().published.len()
    }
    /// 同一会话内索引只追加。短暂持锁按区间复制，避免发送位图或 HAVE 时持有选片锁。
    pub(super) fn publications(&self, range: Range<usize>, batch: &mut Vec<u32>) -> Result<()> {
        let map = self.shared.map.lock().unwrap();
        batch.clear();
        batch.extend_from_slice(map.published.get(range).ok_or(Error::Stale)?);
        Ok(())
    }
    pub(super) fn shareable(&self, index: u32) -> bool {
        let b = self.shared.map.lock().unwrap();
        let meta = self.torrent();
        let Ok(span) = meta.span(index) else {
            return false;
        };
        b.is_verified(index as usize)
            && segments(meta, &b.files, span).all(|s| s.selected && b.files[s.file_index].share)
    }
    pub(super) fn interested(&self, remote: &Bits, cursor: usize) -> bool {
        let map = self.shared.map.lock().unwrap();
        let pieces = self.shared.pieces.lock().unwrap();
        // 对端只有其他连接正在下载的片时，先告知不再感兴趣，释放通知会重新触发判断。
        map.find(remote, cursor, |i| {
            pieces.get(&(i as u32)).is_none_or(|p| p.try_lock().is_ok())
        })
        .is_some()
    }

    /// 同一时刻只有一个连接能拿到某片。跳过忙片，扫描到末尾后再从头找一次。
    pub(super) fn claim(&self, remote: &Bits, cursor: &mut usize) -> Option<Arc<Reservation>> {
        let map = self.shared.map.lock().unwrap();
        let mut pieces = self.shared.pieces.lock().unwrap();
        let mut locked = None;
        let index = map.find(remote, *cursor, |i| {
            let entry = pieces
                .entry(i as u32)
                .or_insert_with(|| Arc::new(AsyncMutex::new(Piece::new(i as u32, map.generation))));
            locked = entry.clone().try_lock_owned().ok();
            locked.is_some()
        })?;
        *cursor = (index + 1) % map.len();
        let mut piece = locked?;
        let files = piece.segments.is_empty().then(|| map.files.clone());
        drop(pieces);
        drop(map);
        if let Some(files) = files {
            let span = self.torrent().span(piece.index).ok()?;
            piece.offset = span.start;
            piece.length = (span.end - span.start) as u32;
            piece.segments = segments(self.torrent(), &files, span).collect();
            piece.reset();
        }
        piece.begin();
        if !piece.previous.is_empty() {
            let bytes: u64 = piece
                .previous
                .iter()
                .map(|r| u64::from(r.end - r.start))
                .sum();
            crate::diagnostics::bt(
                self.id,
                "resume",
                false,
                format_args!("piece={} inherited_bytes={bytes}", piece.index),
            );
        }
        Some(Arc::new(Reservation {
            piece: Some(piece),
            shared: self.shared.clone(),
        }))
    }
}

impl Registry {
    // 控制器已经排空旧连接。仍被 Runtime 持有的 Task 共享相同的文件选择和校验状态。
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
        let mut map = PieceMap::for_layout(&shared.meta, &manifest.layout);
        for range in ranges {
            let index = (range.start / u64::from(size)) as u32;
            map.restore(&shared.meta, index)
                .expect("改选前已校验片范围");
        }
        let mut current = shared.map.lock().unwrap();
        map.generation = current.generation.wrapping_add(1);
        shared.pieces.lock().unwrap().clear();
        *current = map;
        drop(current);
        shared.changes.send_replace(());
    }
}

impl PieceMap {
    fn for_layout(meta: &Torrent, layout: &Layout) -> Self {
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
        map.remaining = map.wanted_count();
        map.files = files;
        map.left = left;
        map
    }
    fn restore(&mut self, meta: &Torrent, index: u32) -> Result<()> {
        let files = self.files.clone();
        self.mark(index, segments(meta, &files, meta.span(index)?));
        Ok(())
    }
    fn mark(&mut self, index: u32, parts: impl Iterator<Item = PieceSegment>) {
        if !self.verify(index as usize) {
            return;
        }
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
                length: (end.min(f.span.end) - start) as u32,
                selected: files[file_index].selected,
            }
        })
}

/// 写盘和校验也持有同一把锁。即使连接被取消，最后一项磁盘作业结束前也不能重领。
pub(super) struct Reservation {
    piece: Option<OwnedMutexGuard<Piece>>,
    shared: Arc<Registered<Shared>>,
}

impl std::ops::Deref for Reservation {
    type Target = Piece;
    fn deref(&self) -> &Piece {
        self.piece.as_deref().unwrap()
    }
}

impl std::ops::DerefMut for Reservation {
    fn deref_mut(&mut self) -> &mut Piece {
        self.piece.as_deref_mut().unwrap()
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        let mut piece = self.piece.take().unwrap();
        // 请求窗口属于原连接，不能留在任务中占用限额。
        piece.pending = Vec::new();
        piece.previous = Vec::new();
        piece.proof = Default::default();
        drop(piece);
        self.shared.changes.send_replace(());
    }
}

impl Reservation {
    pub fn next(&self, limit: usize) -> Option<Range<u64>> {
        let range = self.next_range(
            limit.min(super::BLOCK) as u32,
            self.shared.meta.v2().is_some(),
        )?;
        Some(self.offset + u64::from(range.start)..self.offset + u64::from(range.end))
    }

    pub fn unit(&self) -> Result<Unit> {
        Ok(Unit {
            range: self.offset..self.offset + u64::from(self.length),
            evidence: self.shared.meta.evidence(self.index)?,
        })
    }

    pub fn verified(self: Arc<Self>) -> bool {
        let mut map = self.shared.map.lock().unwrap();
        if self.generation != map.generation {
            return false;
        }
        map.mark(self.index, self.segments.iter().copied());
        self.shared.pieces.lock().unwrap().remove(&self.index);
        map.remaining == 0
    }
}

/// 分片按需注册，任务保留缺失区间。所有区间都使用片内偏移，右端不包含在内。
pub(super) struct Piece {
    pub index: u32,
    generation: u64,
    offset: u64,
    length: u32,
    segments: Vec<PieceSegment>,
    // 每段只覆盖一个真实文件，填充和文件边界不会进入同一个请求。
    missing: Vec<Range<u32>>,
    // 仅校验失败时需要重下的旧数据。没有接力时为空。
    previous: Vec<Range<u32>>,
    previous_plain: bool,
    current_plain: bool,
    // 协议区间、发出时间及传输许可。开始读正文时取走许可，保留区间供取消。
    pending: Vec<(Block, Instant, Option<RequestLease>)>,
    pub started_at: Instant,
    last_progress: Instant,
    pub proof: super::proof::Check,
}

impl Piece {
    fn new(index: u32, generation: u64) -> Self {
        let now = Instant::now();
        Self {
            index,
            generation,
            offset: 0,
            length: 0,
            segments: Vec::new(),
            missing: Vec::new(),
            previous: Vec::new(),
            previous_plain: false,
            current_plain: false,
            pending: Vec::new(),
            started_at: now,
            last_progress: now,
            proof: Default::default(),
        }
    }

    pub fn is_cross_file(&self) -> bool {
        self.segments.len() > 1
    }

    pub fn reset(&mut self) {
        self.previous.clear();
        self.missing.clear();
        self.missing.extend(
            self.segments
                .iter()
                .map(|s| s.piece_offset..s.piece_offset + s.length),
        );
        self.previous_plain = false;
        self.current_plain = false;
    }

    fn begin(&mut self) {
        self.started_at = Instant::now();
        self.last_progress = self.started_at;
        self.previous_plain |= self.current_plain;
        self.current_plain = false;
        // 按文件遍历缺口的补集。只有跨 Peer 接力才会产生旧区间。
        let mut gaps = self.missing.iter().peekable();
        for segment in &self.segments {
            let mut at = segment.piece_offset;
            let end = at + segment.length;
            while let Some(gap) = gaps.next_if(|r| r.start < end) {
                if at < gap.start {
                    self.previous.push(at..gap.start);
                }
                at = gap.end;
            }
            if at < end {
                self.previous.push(at..end);
            }
        }
    }

    pub fn pending_count(&self) -> usize {
        self.pending.len()
    }

    pub fn requests(&self) -> impl Iterator<Item = Block> + '_ {
        self.pending.iter().map(|(block, ..)| *block)
    }

    pub fn sent(&mut self, block: Block, window: RequestLease) {
        self.record_request(block, Some(window));
    }

    fn record_request(&mut self, block: Block, window: Option<RequestLease>) {
        let now = Instant::now();
        // 等待本地资源不算对端停滞。只有空窗口发出首个请求时才重新开始计时。
        if self.pending.is_empty() {
            self.last_progress = now;
        }
        self.pending.push((block, now, window));
    }

    pub fn stall_deadline(&self, idle: Duration) -> Option<Instant> {
        (!self.pending.is_empty()).then(|| self.last_progress + idle.min(Duration::from_secs(30)))
    }

    pub fn response(&mut self, index: usize) -> Result<(Duration, RequestLease)> {
        let (_, sent, window) = self.pending.get_mut(index).ok_or(BtError::Wire)?;
        Ok((sent.elapsed(), window.take().ok_or(BtError::Wire)?))
    }

    pub fn remove_request(&mut self, index: usize) {
        // 必须保持其余请求的发送顺序，下一次请求从最后一个在途区间之后选取。
        self.pending.remove(index);
    }

    pub fn exclude_local_wait(&mut self, wait: Duration) {
        for (_, sent, _) in &mut self.pending {
            *sent += wait;
        }
    }

    /// 请求始终按偏移递增发出。已返回的区间已从 missing 扣除，其余跳过最后一个在途请求即可。
    fn next_range(&self, limit: u32, v2: bool) -> Option<Range<u32>> {
        let after = self.pending.last().map_or(0, |(b, ..)| b.begin + b.length);
        let gap = self
            .missing
            .get(self.missing.partition_point(|r| r.end <= after))?;
        let start = gap.start.max(after);
        let limit = if v2 {
            limit.min(super::BLOCK as u32 - start % super::BLOCK as u32)
        } else {
            limit
        };
        Some(start..gap.end.min(start.saturating_add(limit)))
    }

    /// 完整回包写盘后才扣除区间。乱序返回可能把一个缺口拆成左右两段。
    pub fn written(&mut self, range: Range<u32>, plain: bool) -> Result<()> {
        let i = self.missing.partition_point(|r| r.end <= range.start);
        let gap = self.missing.get(i).ok_or(BtError::Wire)?.clone();
        if range.start < gap.start || range.end > gap.end || range.is_empty() {
            return Err(BtError::Wire);
        }
        match (gap.start < range.start, range.end < gap.end) {
            (true, true) => {
                self.missing[i].end = range.start;
                self.missing.insert(i + 1, range.end..gap.end);
            }
            (true, false) => self.missing[i].end = range.start,
            (false, true) => self.missing[i].start = range.end,
            (false, false) => {
                self.missing.remove(i);
            }
        }
        self.current_plain |= plain;
        self.last_progress = Instant::now();
        Ok(())
    }

    pub fn has_plain(&self) -> bool {
        self.previous_plain || self.current_plain
    }

    pub fn retry_inherited(&mut self) -> bool {
        if self.previous.is_empty() {
            return false;
        }
        self.missing = std::mem::take(&mut self.previous);
        self.previous_plain = false;
        true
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
    let first = task.claim(&both, &mut 0).unwrap();
    let second = task.claim(&both, &mut 0).unwrap();
    assert_eq!((first.index, second.index), (0, 1));
    assert!(task.claim(&both, &mut 0).is_none());
    assert!(!second.verified());
    assert!(task.claim(&both, &mut 0).is_none());

    let changes = task.changes();
    drop(first);
    assert!(changes.has_changed().unwrap());
    assert_eq!((task.left(), task.publication_count()), (4, 1));
    let retry = task.claim(&both, &mut 0).unwrap();
    assert_eq!(retry.index, 0);
    assert!(retry.verified());
    assert_eq!((task.left(), task.publication_count()), (0, 2));
    assert!(task.claim(&both, &mut 0).is_none());
    h.shutdown().await.unwrap();
    worker.await.unwrap();
}
