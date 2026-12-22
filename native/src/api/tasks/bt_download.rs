//! RustRover 手动下载入口。仅测试编译，普通 cargo test 不会访问公网。
mod samples;
use crate::{
    config::Settings,
    sources::{self, Sources},
};
use download_kernel::{
    bt::{Magnet, Torrent},
    runtime::{BtConfig, BtSource, BtState, BtTask, Runtime},
    storage::Entry,
};
use std::{
    fs,
    path::Path,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::time::{sleep, timeout};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "手动运行，使用公网并保留下载文件"]
async fn download_magnet() -> Result<()> {
    // 在这里粘贴完整磁力链接，点击方法旁的运行按钮。
    let link = r#""#;
    let root = Path::new("/Users/wanglianjiang/Downloads/download/bt-test");
    if link.trim().is_empty() {
        return Err("请先填写 link 再运行".into());
    }
    let magnet = Magnet::parse(link.trim())?;
    let hash = magnet
        .info_hash_v1()
        .map(|h| h.to_vec())
        .or_else(|| magnet.info_hash_v2().map(|h| h.to_vec()))
        .ok_or("缺少 infohash")?;
    let name: String = hash.iter().map(|byte| format!("{byte:02x}")).collect();
    let dir = root.join(name);
    fs::create_dir_all(&dir)?;
    println!(
        "目录={} Tracker={} 直连节点={}",
        dir.display(),
        magnet.trackers().len(),
        magnet.peers().len()
    );

    // 正式配置只接受数字地址。DNS 不可用时仍可以使用链接里的 Tracker 和直连节点。
    let nodes = bootstrap().await;
    println!("DHT 引导节点数={}", nodes.len());
    if nodes.is_empty() && magnet.trackers().is_empty() && magnet.peers().is_empty() {
        return Err("没有可用的节点发现来源，请检查 DNS 或使用带 Tracker 的磁力链接".into());
    }
    let config = serde_json::json!({
        "auth_token": "0".repeat(64), "client_id": "bt-manual", "document_path": dir,
        "bt_port": 51413, "bt_inbound": true, "bt_bootstrap": nodes
    });
    let (_, settings) =
        Settings::parse(&serde_json::to_vec(&config)?).map_err(|_| "测试配置无效")?;
    let sources = Sources::new(&settings).map_err(|_| "创建 BT 配置失败")?;
    let cfg = sources.public.clone().ok_or("BT 未启用")?;
    let mut app = Runtime::open_trial(settings.runtime().map_err(|_| "初始化失败")?, &dir).await?;
    println!("监听状态 {}", sources.listen(&settings, &mut app).await);
    let result = async {
        let task = attach(&app, &dir, &magnet, cfg).await?;
        observe(&app, &dir, &magnet, task).await
    }
    .await;
    app.shutdown().await?;
    result
}

// 每个 infohash 使用独立任务库。恢复时原始链接和文件映射必须与首次添加一致。
async fn attach(app: &Runtime, dir: &Path, magnet: &Magnet, cfg: Arc<BtConfig>) -> Result<BtTask> {
    let directory = dir.join("files");
    fs::create_dir_all(&directory)?;
    let tasks = app.management().list().await?;
    let pending = BtSource::PublicMagnet {
        magnet: magnet.clone(),
        directory: directory.clone(),
    };
    let Some((id, view)) = tasks.first() else {
        let task = app.add_bt(pending, cfg, false).await?;
        println!("添加成功 {:?}", task.id());
        return Ok(task);
    };
    println!("恢复任务 {id:?} 可恢复字节={}", view.task.recoverable);
    let source = if view.task.selected_size.is_some() {
        let bytes = app
            .management()
            .cached_metadata(magnet)
            .await?
            .ok_or("缺少已绑定元数据")?;
        let torrent = Torrent::parse(&bytes)?;
        let entries = layout(magnet, &torrent, &directory)?;
        BtSource::BoundMagnet {
            magnet: magnet.clone(),
            directory,
            torrent: Box::new(torrent),
            entries,
        }
    } else {
        pending
    };
    Ok(app.restore_bt(*id, source, cfg).await?)
}

// 文件名来自远端，仅展示。落盘使用固定编号，避免同名冲突及路径越界。
fn layout(magnet: &Magnet, torrent: &Torrent, directory: &Path) -> Result<Vec<Entry>> {
    let selected = magnet.selection(torrent)?;
    let mut outputs = Vec::new();
    for (i, file) in torrent
        .files()
        .iter()
        .enumerate()
        .filter(|(_, f)| !f.padding)
    {
        let output = selected[i].then(|| directory.join(format!("{i:05}.bin")));
        println!("{:?} {} 字节 -> {:?}", file.path, file.length, output);
        outputs.push(output);
    }
    Ok(sources::entries(torrent, outputs)?)
}

async fn observe(app: &Runtime, dir: &Path, magnet: &Magnet, task: BtTask) -> Result<()> {
    let id = task.id();
    let manager = app.management();
    let mut previous = manager.snapshot(id).await?.task;
    let mut time = Instant::now();
    let mut trackers = Vec::new();
    let mut bound = previous.selected_size.is_some();
    loop {
        let state = task.state();
        let current = manager.snapshot(id).await?.task;
        let seconds = time.elapsed().as_secs_f64().max(0.001);
        let speed = |bytes: u128| bytes as f64 / seconds / 1024.0;
        let progress = match current.selected_size {
            Some(total) if total > 0 => format!(
                "{:.2}% ({}/{total})",
                current.written as f64 * 100.0 / total as f64,
                current.written
            ),
            _ => format!("{} 字节", current.written),
        };
        println!(
            "{state:?} {progress} ↓{:.1} KiB/s ↑{:.1} KiB/s 连接={} 最近错误={:?}",
            speed(current.written.saturating_sub(previous.written).into()),
            speed(current.uploaded.saturating_sub(previous.uploaded)),
            manager.connections(id).await?.len(),
            task.last_error()
        );
        previous = current;
        time = Instant::now();
        if let Ok(stats) = app.bt_trackers(id).await {
            let summary: Vec<_> = stats
                .iter()
                .map(|s| (s.index, s.swarm, s.state, s.successes, s.failures, s.peers))
                .collect();
            if summary != trackers {
                println!("Tracker (编号, 版本, 状态, 成功, 失败, 节点) {summary:?}");
                trackers = summary;
            }
        }
        match state {
            BtState::AwaitingLayout if !bound => {
                let bytes = task.metainfo().ok_or("未获取到元数据")?;
                let torrent = Torrent::parse(&bytes)?;
                let entries = layout(magnet, &torrent, &dir.join("files"))?;
                task.bind_files(entries).await?;
                bound = true;
            }
            BtState::Seeding | BtState::Completed => return Ok(()),
            BtState::Failed(_) | BtState::Removed | BtState::Closed => {
                return Err(format!("任务终止 {state:?}").into());
            }
            _ => {}
        }
        sleep(Duration::from_secs(1)).await;
    }
}

// 无需公网。模拟尚未取得元数据时退出，第二次打开必须恢复原任务。
#[tokio::test]
async fn reopen_pending_magnet() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let dir = temp.path().canonicalize()?;
    let config = serde_json::json!({
        "auth_token": "0".repeat(64), "client_id": "bt-test", "document_path": dir,
        "bt_port": 51413, "loopback_only": true, "start_offline": true
    });
    let (_, settings) = Settings::parse(&serde_json::to_vec(&config)?).unwrap();
    let magnet = Magnet::parse("magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567")?;
    let mut first = None;
    for _ in 0..2 {
        let app = Runtime::open_trial(settings.runtime().unwrap(), &dir).await?;
        app.set_online(false).await?;
        let cfg = Sources::new(&settings).unwrap().public.unwrap();
        let task = attach(&app, &dir, &magnet, cfg).await?;
        assert_eq!(*first.get_or_insert(task.id()), task.id());
        assert_eq!(app.management().task_ids().await?, vec![task.id()]);
        app.shutdown().await?;
    }
    Ok(())
}

async fn bootstrap() -> Vec<std::net::SocketAddr> {
    let mut nodes = Vec::new();
    for host in [
        "router.bittorrent.com:6881",
        "router.utorrent.com:6881",
        "dht.transmissionbt.com:6881",
    ] {
        if let Ok(Ok(mut addresses)) =
            timeout(Duration::from_secs(3), tokio::net::lookup_host(host)).await
            && let Some(addr) = addresses.find(|a| a.is_ipv4() && crate::config::allowed(false, *a))
        {
            nodes.push(addr);
        }
    }
    nodes
}
