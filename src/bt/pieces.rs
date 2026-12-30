//! 同一内核内的相同任务共用选片状态。按块领取，逐块写入，整片校验并同步后才允许分享。
use super::{
    BtError, Result, Torrent,
    resume::PeerId,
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
    sync::watch,
    time::{Duration, Instant},
};

#[derive(Clone, Default)]
pub(crate) struct Registry {
    pub(crate) trackers: super::tracker::Registry, // 同一实例只保留一套通告时序和来源授权
    pub(super) metadata: super::magnet::Budget,    // 解析内存预算，宿主按磁力任务分配
    tasks: TaskRegistry<Shared>,                   // 当前引擎内同一任务共用选片表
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
    pex: super::pex::Slot, // 同一任务只允许一个公开交换范围
    meta: Torrent,
    proof_cache: tokio::sync::Mutex<Option<super::merkle::Layers>>, // 所有对端共用最近一片的已认证哈希
    // 改选和完成提交都按 map → pieces 的顺序加锁。片锁只保护内存状态，禁止持锁等待 I/O。
    map: Mutex<PieceMap>,
    pieces: Mutex<HashMap<u32, Arc<Mutex<Piece>>>>,
    sources: Mutex<Sources>,
    changes: watch::Sender<Option<BtError>>,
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
    /// 文件列表保留显式填充，文件树的对齐空隙由内核自动补入。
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
        let prefix = match &self.hashes {
            super::meta::PieceIntegrity::Sha1(_) => ProofKind::SHA1_KEY,
            super::meta::PieceIntegrity::Merkle(_) => ProofKind::MERKLE_KEY,
        };
        format!("{prefix}:{}", hex::encode(self.content_digest))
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
            meta: self,
            proof_cache: Default::default(),
            map: Mutex::new(map),
            pieces: Default::default(),
            sources: Default::default(),
            changes: watch::channel(None).0,
        });
        let task = Task {
            h: h.for_task(id),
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
            h: h.for_task(id),
            id,
            shared,
        })
    }

    pub(super) fn pex(&self) -> &super::pex::Slot {
        &self.shared.pex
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
        self.shared.changes.send_modify(|_| {});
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
    pub(crate) fn changes(&self) -> watch::Receiver<Option<BtError>> {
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
            && segments(meta, span).all(|s| {
                let f = b.files[s.file_index as usize];
                f.selected && f.share
            })
    }
    // 入站连接或最后一个 Peer 退出时，后台写盘错误仍由任务驱动接收。
    pub(crate) async fn write_failure(&self) -> BtError {
        let mut rx = self.changes();
        loop {
            if let Some(e) = *rx.borrow_and_update() {
                return e;
            }
            if rx.changed().await.is_err() {
                return Error::Closed.into();
            }
        }
    }
    // App 暂停已排空会话后才能释放索引。保留连接的宿主仍需原来的编号。
    pub(crate) fn release_peer_sources(&self) {
        let pieces = self.shared.pieces.lock().unwrap();
        if pieces.is_empty() {
            self.shared.sources.lock().unwrap().clear();
        }
    }
    pub(crate) fn forget_peer(&self, id: PeerId) {
        self.shared.sources.lock().unwrap().retain(|p| p.id != id);
    }
    pub(super) fn source_id(
        &self,
        addr: std::net::SocketAddr,
        managed: Option<&Arc<super::resume::PeerRuntime>>,
    ) -> PeerId {
        let mut peers = self.shared.sources.lock().unwrap();
        if let Some(p) = managed {
            if !peers.iter().any(|old| old.id == p.id) {
                peers.push(p.clone());
            }
            return p.id;
        }
        if let Some(p) = peers.iter().find(|p| p.addr == addr) {
            return p.id;
        }
        let id = u32::MAX - peers.iter().filter(|p| p.id > i32::MAX as u32).count() as u32;
        peers.push(super::resume::PeerRuntime::new(id, addr));
        id
    }
    pub(super) fn source_addresses(&self, ids: &[PeerId]) -> Vec<std::net::SocketAddr> {
        let peers = self.shared.sources.lock().unwrap();
        ids.iter()
            .filter_map(|&id| peers.iter().find(|p| p.id == id).map(|p| p.addr))
            .collect()
    }
    pub(super) fn delayed_address(
        &self,
        addr: std::net::SocketAddr,
        invited: bool,
    ) -> Option<Instant> {
        self.shared
            .sources
            .lock()
            .unwrap()
            .iter()
            .find(|p| p.addr == addr)?
            .timing
            .lock()
            .unwrap()
            .next(invited)
            .filter(|at| *at > Instant::now())
    }
    pub(super) fn defer_peer(&self, id: PeerId, delay: Duration) {
        if let Some(p) = self
            .shared
            .sources
            .lock()
            .unwrap()
            .iter()
            .find(|p| p.id == id)
        {
            p.timing.lock().unwrap().defer(Instant::now() + delay);
        }
    }
    pub(super) fn delayed(&self, id: PeerId) -> Option<Instant> {
        self.shared
            .sources
            .lock()
            .unwrap()
            .iter()
            .find(|p| p.id == id)?
            .next()
            .filter(|at| *at > Instant::now())
    }
    pub(super) fn wanted_piece(&self, i: u32) -> bool {
        if i as usize >= self.torrent().hashes.len() {
            return false;
        }
        let map = self.shared.map.lock().unwrap();
        map.is_wanted(i as usize) && !map.is_verified(i as usize)
    }
    /// 返回是否通告了本地仍缺少的选中片。
    pub(super) fn announce(&self, remote: &Bits, peer: PeerId, only: Option<u32>) -> bool {
        let map = self.shared.map.lock().unwrap();
        let mut pieces = self.shared.pieces.lock().unwrap();
        let mut useful = false;
        let mut add = |index: u32| {
            useful = true;
            let entry = pieces.entry(index).or_insert_with(|| {
                let span = self.torrent().span(index).expect("validated index");
                Arc::new(Mutex::new(Piece::new(
                    segments(self.torrent(), span).collect(),
                )))
            });
            let mut p = entry.lock().unwrap();
            if !p.peers.contains(&peer) {
                p.peers.push(peer);
            }
        };
        if let Some(i) = only {
            if map.is_wanted(i as usize) && !map.is_verified(i as usize) {
                add(i);
            }
        } else {
            map.find(remote, |i| {
                add(i as u32);
                false
            });
        }
        useful
    }

    /// 只根据双方位图判断是否感兴趣。Block 状态由 claim 在领取时检查。
    pub(super) fn interested(&self, remote: &Bits, recheck: &mut Option<(Instant, u64)>) -> bool {
        let map = self.shared.map.lock().unwrap();
        if recheck
            .is_some_and(|(at, generation)| generation == map.generation && at > Instant::now())
        {
            return false;
        }
        *recheck = None;
        if map.find(remote, |_| true).is_some() {
            return true;
        }
        // 以分钟为周期错开同批连接，不发送探测帧，也不记为连接失败。
        let ms = 50_000 + getrandom::u32().unwrap_or(10_000) % 20_001;
        *recheck = Some((
            Instant::now() + Duration::from_millis(ms.into()),
            map.generation,
        ));
        false
    }
    #[cfg(test)]
    pub(super) fn claim(&self, remote: &Bits, peer: PeerId) -> Option<Arc<Reservation>> {
        self.claim_in(remote, peer, super::fast::Scope::All)
    }
    pub(super) fn claim_in(
        &self,
        remote: &Bits,
        peer: PeerId,
        scope: super::fast::Scope<'_>,
    ) -> Option<Arc<Reservation>> {
        if self.delayed(peer).is_some() {
            return None;
        }
        let map = self.shared.map.lock().unwrap();
        let mut pieces = self.shared.pieces.lock().unwrap();
        let mut result = None;
        let mut take = |i: usize| {
            let index = i as u32;
            let span = self.torrent().span(index).expect("validated index");
            let entry = pieces.entry(index).or_insert_with(|| {
                Arc::new(Mutex::new(Piece::new(
                    segments(self.torrent(), span.clone()).collect(),
                )))
            });
            let mut p = entry.lock().unwrap();
            if !p.available() {
                return false;
            }
            if !p.peers.contains(&peer) {
                p.peers.push(peer);
            }
            let limit = self.h.max_request_bytes().min(super::BLOCK) as u32;
            p.init(limit, self.torrent().file_tree().is_some(), |file| {
                (self.torrent().files[file.file_index as usize].span.start + file.offset
                    - span.start) as u32
            });
            let Some(block) = p.take(index, peer) else {
                return false;
            };
            let now = Instant::now();
            result = Some(Arc::new(Reservation {
                index,
                offset: span.start,
                length: (span.end - span.start) as u32,
                shared: self.shared.clone(),
                piece: entry.clone(),
                request: Some(BlockRequest::Claimed(block)),
                started_at: now,
            }));
            true
        };
        match scope {
            super::fast::Scope::All => {
                map.find(remote, take);
            }
            super::fast::Scope::Allowed(indices) => {
                for &index in indices {
                    let i = index as usize;
                    if remote.has(index) && map.is_wanted(i) && !map.is_verified(i) && take(i) {
                        break;
                    }
                }
            }
        }
        result
    }
}

impl Registry {
    pub(crate) fn drop_partial(&self, id: TaskId) {
        if let Some(shared) = self.tasks.get(id) {
            shared.pieces.lock().unwrap().clear();
            shared.changes.send_replace(None);
        }
    }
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
        shared.changes.send_replace(None);
    }
}

impl PieceMap {
    fn for_layout(meta: &Torrent, layout: &Layout) -> Self {
        let Layout::Torrent { entries, .. } = layout else {
            unreachable!()
        };
        // file_tree 的对齐空隙只存在于落盘布局，按真实文件顺序关联。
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
        self.mark(index, segments(meta, meta.span(index)?));
        Ok(())
    }
    fn mark(&mut self, index: u32, parts: impl Iterator<Item = FileRange>) {
        if !self.verify(index as usize) {
            return;
        }
        self.remaining -= 1;
        let mut share = true;
        for part in parts {
            self.left -= u64::from(part.length);
            let file = self.files[part.file_index as usize];
            share &= file.selected && file.share;
        }
        if share {
            self.published.push(index);
        }
    }
}

/// 只为真实文件生成区间。未选文件的字节仍参与整片校验，填充由存储层补零。
#[derive(Clone, Copy, Debug)]
struct FileRange {
    file_index: u32,
    offset: u64,
    length: u32,
}

fn segments<'a>(meta: &'a Torrent, span: Range<u64>) -> impl Iterator<Item = FileRange> + 'a {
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
            FileRange {
                file_index: file_index as u32,
                offset: start - f.span.start,
                length: (end.min(f.span.end) - start) as u32,
            }
        })
}

type Sources = Vec<Arc<super::resume::PeerRuntime>>;

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
enum State {
    Downloading,
    Verifying,
    VerifyFailed,
    WriteFailed,
    Completed,
}

// 下标即块号。保留实际片内偏移，跨文件及最后一块不一定等长。
enum Data {
    Free,
    Claimed,
    Complete,
}
struct Slot {
    begin: u32,
    length: u32,
    data: Data,
}
struct Piece {
    segments: Vec<FileRange>,
    peers: Vec<PeerId>,
    claimed_peers: Vec<PeerId>,
    state: State,
    blocks: Vec<Slot>,
    bitmap: Vec<u64>,
}
impl Piece {
    fn new(segments: Vec<FileRange>) -> Self {
        Self {
            segments,
            peers: vec![],
            claimed_peers: vec![],
            state: State::Downloading,
            blocks: vec![],
            bitmap: vec![],
        }
    }
    fn init(&mut self, limit: u32, file_tree: bool, begin_of: impl Fn(&FileRange) -> u32) {
        if !self.blocks.is_empty() {
            return;
        }
        for part in &self.segments {
            let mut begin = begin_of(part);
            let end = begin + part.length;
            while begin < end {
                let mut length = limit.min(end - begin);
                if file_tree {
                    length = length.min(super::BLOCK as u32 - begin % super::BLOCK as u32);
                }
                self.blocks.push(Slot {
                    begin,
                    length,
                    data: Data::Free,
                });
                begin += length;
            }
        }
        self.bitmap.resize(self.blocks.len().div_ceil(64), 0);
    }
    fn free(&self) -> Option<usize> {
        for (i, &done) in self.bitmap.iter().enumerate() {
            let mut bits = !done;
            while bits != 0 {
                let pos = i * 64 + bits.trailing_zeros() as usize;
                if matches!(self.blocks.get(pos)?.data, Data::Free) {
                    return Some(pos);
                }
                bits &= bits - 1;
            }
        }
        None
    }
    fn available(&self) -> bool {
        self.state == State::Downloading && (self.blocks.is_empty() || self.free().is_some())
    }
    fn take(&mut self, index: u32, peer: PeerId) -> Option<Block> {
        if self.state != State::Downloading {
            return None;
        }
        let pos = self.free()?;
        let slot = &mut self.blocks[pos];
        slot.data = Data::Claimed;
        if !self.claimed_peers.contains(&peer) {
            self.claimed_peers.push(peer);
        }
        Some(Block {
            index,
            begin: slot.begin,
            length: slot.length,
        })
    }
    fn locate(&self, b: Block) -> Option<usize> {
        let i = self
            .blocks
            .binary_search_by_key(&b.begin, |s| s.begin)
            .ok()?;
        let slot = &self.blocks[i];
        (slot.length == b.length && matches!(slot.data, Data::Claimed)).then_some(i)
    }
    fn accept(&mut self, b: Block) -> Result<bool> {
        if self.state != State::Downloading {
            return Err(BtError::Wire);
        }
        let i = self.locate(b).ok_or(BtError::Wire)?;
        self.blocks[i].data = Data::Complete;
        self.bitmap[i / 64] |= 1 << (i % 64);
        if self
            .bitmap
            .iter()
            .enumerate()
            .all(|(i, &v)| v == u64::MAX >> (64 - (self.blocks.len() - 64 * i).min(64)))
        {
            self.state = State::Verifying;
            return Ok(true);
        }
        Ok(false)
    }
}

// 每个连接只持有自己的预领块和在途请求。释放时不会撤销其他连接的领取。
pub(super) struct Reservation {
    pub index: u32,
    offset: u64,
    length: u32,
    shared: Arc<Registered<Shared>>,
    piece: Arc<Mutex<Piece>>,
    request: Option<BlockRequest>,
    pub started_at: Instant,
}
enum BlockRequest {
    Claimed(Block),
    Sent(Block, Instant, Option<RequestLease>),
}
impl Drop for Reservation {
    fn drop(&mut self) {
        if let Some(BlockRequest::Claimed(b) | BlockRequest::Sent(b, ..)) = self.request.take() {
            let mut p = self.piece.lock().unwrap();
            if let Some(i) = p.locate(b) {
                p.blocks[i].data = Data::Free;
            }
        }
        self.shared.changes.send_modify(|_| {});
    }
}
impl Reservation {
    pub fn planned(&self) -> Option<Block> {
        match self.request {
            Some(BlockRequest::Claimed(b)) => Some(b),
            _ => None,
        }
    }
    pub fn written(&mut self) -> Result<bool> {
        let Some(BlockRequest::Sent(b, ..)) = self.request else {
            return Err(BtError::Wire);
        };
        let last = self.piece.lock().unwrap().accept(b)?;
        self.request = None;
        Ok(last)
    }
    pub fn unit(&self) -> Result<Unit> {
        Ok(Unit {
            range: self.offset..self.offset + self.length as u64,
            evidence: self.shared.meta.evidence(self.index)?,
        })
    }
    pub fn is_cross_file(&self) -> bool {
        self.piece.lock().unwrap().segments.len() > 1
    }
    pub fn verified(&self) -> bool {
        let mut map = self.shared.map.lock().unwrap();
        let mut pieces = self.shared.pieces.lock().unwrap();
        if !pieces
            .get(&self.index)
            .is_some_and(|p| Arc::ptr_eq(p, &self.piece))
        {
            return false;
        }
        let mut p = self.piece.lock().unwrap();
        p.state = State::Completed;
        map.mark(self.index, p.segments.iter().copied());
        pieces.remove(&self.index);
        self.shared.changes.send_modify(|_| {});
        map.remaining == 0
    }
    fn failed_check(&self) {
        let mut p = self.piece.lock().unwrap();
        p.state = State::VerifyFailed;
        let sources = self.shared.sources.lock().unwrap();
        let now = Instant::now();
        for id in p.claimed_peers.drain(..) {
            if let Some(peer) = sources.iter().find(|p| p.id == id) {
                let secs = 60 + u64::from(getrandom::u32().unwrap_or(id) % 121);
                peer.timing
                    .lock()
                    .unwrap()
                    .defer(now + Duration::from_secs(secs));
            }
        }
        p.blocks.clear();
        p.bitmap.clear();
        p.state = State::Downloading;
        self.shared.changes.send_modify(|_| {});
    }
    pub async fn write_block(
        self: &Arc<Self>,
        task: &Task,
        window: RequestLease,
        data: Vec<u8>,
    ) -> Result<()> {
        let lease = window.owner().clone();
        let block = Arc::new((window, data));
        self.schedule_write(&lease, || {
            task.h.write_bt_block(&lease, block.clone(), self.clone())
        })
        .await
        .map_err(|e| match e {
            // 撤销单个请求只归还它自己的块，不丢弃其他 Peer 已写好的块。
            BtError::Kernel(
                Error::Stale | Error::Paused | Error::Deleting | Error::Draining | Error::Completed,
            ) => e,
            _ => self.write_error(e),
        })
    }

    async fn schedule_write<F: Future<Output = std::result::Result<(), Error>>>(
        &self,
        lease: &Lease,
        mut write: impl FnMut() -> F,
    ) -> Result<()> {
        loop {
            match write().await {
                Ok(()) => return Ok(()),
                Err(Error::Busy | Error::TimedOut) => {
                    tokio::select! {
                        _=lease.cancelled()=>return Err(Error::Stale.into()),
                        _=tokio::time::sleep(Duration::from_secs(1))=>{}
                    }
                }
                Err(e) => return Err(e.into()),
            }
        }
    }
    pub async fn commit(
        &self,
        task: &Task,
        lease: &Lease,
        unit: Unit,
        downloaded: bool,
    ) -> Result<bool> {
        let result = self
            .schedule_write(lease, || task.h.verify_holding(lease, unit.clone(), ()))
            .await;
        match result {
            Ok(()) => Ok(self.verified()),
            Err(BtError::Kernel(Error::NotVerified)) if downloaded => {
                self.failed_check();
                crate::diagnostics::bt(
                    task.id,
                    "verify_failed",
                    true,
                    format_args!("piece={}", self.index),
                );
                Err(BtError::Integrity(self.index))
            }
            Err(BtError::Kernel(Error::HashConflict)) => Err(BtError::HashConflict(self.index)),
            Err(e) => Err(self.write_error(e)),
        }
    }

    fn write_error(&self, e: BtError) -> BtError {
        let mut all = self.shared.pieces.lock().unwrap();
        if all
            .get(&self.index)
            .is_some_and(|v| Arc::ptr_eq(v, &self.piece))
        {
            if !matches!(
                e,
                BtError::Kernel(
                    Error::Stale
                        | Error::Paused
                        | Error::Deleting
                        | Error::Draining
                        | Error::Completed
                )
            ) {
                self.piece.lock().unwrap().state = State::WriteFailed;
                self.shared.changes.send_replace(Some(e));
            }
            all.remove(&self.index);
        }
        e
    }
    pub fn pending(&self) -> Option<Block> {
        match self.request {
            Some(BlockRequest::Sent(b, ..)) => Some(b),
            _ => None,
        }
    }
    pub fn sent(&mut self, block: Block, window: Option<RequestLease>) {
        debug_assert_eq!(self.planned(), Some(block));
        self.request = Some(BlockRequest::Sent(block, Instant::now(), window));
    }
    pub fn stall_deadline(&self, idle: Duration) -> Option<Instant> {
        match self.request {
            Some(BlockRequest::Sent(_, at, _)) => Some(at + idle),
            _ => None,
        }
    }
    pub fn response(&mut self) -> Result<(Duration, RequestLease)> {
        let Some(BlockRequest::Sent(_, at, ref mut lease)) = self.request else {
            return Err(BtError::Wire);
        };
        Ok((at.elapsed(), lease.take().ok_or(BtError::Wire)?))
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
    let first = task.claim(&both, 0).unwrap();
    let second = task.claim(&both, 0).unwrap();
    assert_eq!((first.index, second.index), (0, 1));
    assert!(task.claim(&both, 0).is_none());
    assert!(!second.verified());
    assert!(task.claim(&both, 0).is_none());

    let changes = task.changes();
    drop(first);
    assert!(changes.has_changed().unwrap());
    assert_eq!((task.left(), task.publication_count()), (4, 1));
    let retry = task.claim(&both, 0).unwrap();
    assert_eq!(retry.index, 0);
    assert!(retry.verified());
    assert_eq!((task.left(), task.publication_count()), (0, 2));
    assert!(task.claim(&both, 0).is_none());
    h.shutdown().await.unwrap();
    worker.await.unwrap();
}
