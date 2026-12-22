//! 手动验收公开资源。默认只在本机解析，显式选择网络模式才参与公开发现。
mod cycle;
use super::*;
use download_kernel::{
    Direction, Limit, Scope,
    controller::{Command, Target},
    runtime::BtUtp,
};
use serde_json::json;
use std::{env, net::SocketAddr};

enum Input {
    Link(Magnet),
    Seed(Vec<u8>),
}

struct Case {
    label: String,
    input: Input,
}

// 使用完整哈希在内存中关联样本，日志只输出首次出现的编号。输入仍各自冷启动。
fn inventory(dir: &Path) -> Result<Vec<Case>> {
    let mut seeds = Vec::new();
    let mut cases = Vec::new();
    for file in fs::read_dir(dir)? {
        let file = file?;
        if !file.file_type()?.is_file() {
            continue;
        }
        let path = file.path();
        if path.extension().is_some_and(|s| s == "torrent") {
            seeds.push(path);
        } else if file.file_name() == "magnet.txt" {
            if file.metadata()?.len() > 1024 * 1024 {
                return Err("磁链清单过大".into());
            }
            let text = fs::read_to_string(path)?;
            for (i, line) in text.trim_start_matches('\u{feff}').lines().enumerate() {
                if line.trim().is_empty() {
                    continue;
                }
                cases.push(Case {
                    label: format!("M{:02}", i + 1),
                    input: Input::Link(Magnet::parse(line.trim())?),
                });
            }
        }
    }
    seeds.sort();
    for (i, path) in seeds.iter().enumerate() {
        if path.metadata()?.len() > 16 * 1024 * 1024 {
            return Err("种子文件过大".into());
        }
        let torrent = fs::read(path)?;
        cases.push(Case {
            label: format!("T{:02}", i + 1),
            input: Input::Seed(torrent),
        });
    }
    let mut hashes = std::collections::HashMap::new();
    for case in &cases {
        let (v1, v2, trackers, piece) = match &case.input {
            Input::Link(m) => (m.info_hash_v1(), m.info_hash_v2(), m.trackers().len(), None),
            Input::Seed(raw) => {
                let t = Torrent::parse(raw)?;
                if t.is_private() {
                    return Err("不接受私有种子".into());
                }
                (
                    t.info_hash_v1(),
                    t.info_hash_v2(),
                    t.trackers().iter().flatten().count(),
                    Some(t.piece_length()),
                )
            }
        };
        let group = hashes.entry((v1, v2)).or_insert(&case.label);
        println!(
            "BT_INPUT {}",
            json!({"sample":case.label,"group":group,"v1":v1.is_some(),"v2":v2.is_some(),"trackers":trackers,"piece":piece})
        );
    }
    Ok(cases)
}

fn files(t: &Torrent, m: Option<&Magnet>, dir: &Path) -> Result<Vec<Entry>> {
    let selected = m.map(|m| m.selection(t)).transpose()?;
    // 只授权一个非空文件，忽略远端路径。选最大文件，避免只下载附带的说明文件。
    let index = t
        .files()
        .iter()
        .enumerate()
        .filter(|(i, f)| !f.padding && f.length > 0 && selected.as_ref().is_none_or(|s| s[*i]))
        .max_by_key(|(_, f)| f.length)
        .ok_or("没有可下载文件")?
        .0;
    Ok(t.files()
        .iter()
        .enumerate()
        .map(|(i, f)| {
            if i == index {
                Entry::Selected {
                    path: dir.join("sample.bin"),
                    length: f.length,
                    share: false,
                }
            } else if f.padding {
                Entry::Padding(f.length)
            } else {
                Entry::Skip(f.length)
            }
        })
        .collect())
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Phase {
    Sample,
    Live,
    Reopen,
}

async fn transfer(
    app: &Runtime,
    case: &Case,
    cfg: Arc<BtConfig>,
    dir: &Path,
    duration: Duration,
    phase: Phase,
) -> Result<()> {
    let manager = app.management();
    let directory = dir.join("files");
    fs::create_dir_all(&directory)?;
    let (source, pending, tracker) = case.source(&directory)?;
    app.set_online(false).await?;
    cycle::limit(app, Direction::Upload, Limit::Blocked).await?;
    cycle::rate(app, 128).await?;
    let task = if phase == Phase::Reopen {
        cycle::restore(app, source, cfg).await?
    } else {
        app.add_bt_with_announce(source, cfg, true, false).await?
    };
    let id = task.id();
    if phase == Phase::Live
        && let Some(url) = tracker
    {
        let update = app
            .update_bt_trackers(id, vec![url.clone(), url], None)
            .await?;
        println!(
            "BT_DUPLICATE {}",
            json!({"added":update.added,"duplicates":update.duplicated})
        );
        assert_eq!(update.added, 0);
    }
    manager
        .submit(Command::Resume(Target::Task(id)))
        .await?
        .wait()
        .await?;
    app.set_online(true).await?;
    observe(app, task, pending, &directory, &case.label, duration, phase).await
}

async fn observe(
    app: &Runtime,
    task: BtTask,
    mut pending: Option<Magnet>,
    directory: &Path,
    label: &str,
    duration: Duration,
    phase: Phase,
) -> Result<()> {
    let manager = app.management();
    let id = task.id();
    let mut controls = cycle::Controls::default();
    let initial = manager.snapshot(id).await?.task.recoverable;
    let budget = match phase {
        Phase::Sample => 12,
        Phase::Live => 8,
        Phase::Reopen => 4,
    };
    let start = Instant::now();
    let mut peak = 0;
    let mut first = None;
    let mut next = Duration::from_secs(20);
    loop {
        let state = task.state();
        if state == BtState::AwaitingLayout
            && let Some(m) = pending.take()
        {
            let data = task.metainfo().ok_or("缺少元数据")?;
            let t = Torrent::parse(&data)?;
            if t.is_private() {
                return Err("跳过私有元数据".into());
            }
            task.bind_files(files(&t, Some(&m), directory)?).await?;
            if phase == Phase::Live {
                fs::write(directory.join("metadata.torrent"), &data)?;
            }
        }
        let snapshot = manager.snapshot(id).await?.task;
        let session = manager.session().await?;
        let elapsed = start.elapsed();
        peak = peak.max(session.network.connected);
        if snapshot.verified > initial {
            first.get_or_insert(elapsed.as_millis());
        }
        let done = elapsed >= duration
            || session.bt_traffic.body.received >= budget * 1024 * 1024
            || matches!(
                state,
                BtState::Completed
                    | BtState::Seeding
                    | BtState::Failed(_)
                    | BtState::Removed
                    | BtState::Closed
            );
        controls.record(&session);
        if !done && phase == Phase::Live {
            controls
                .advance(app, &task, elapsed, duration, &snapshot)
                .await?;
        }
        if done || elapsed >= next {
            let trackers = app.bt_trackers(id).await?;
            let mut q = serde_json::to_value(&session.bt_quality)?;
            q.as_object_mut().unwrap().remove("run");
            println!(
                "BT_SAMPLE {}",
                json!({
                    "sample": label, "phase":format!("{phase:?}"), "final": done, "ms": elapsed.as_millis(),
                    "state": format!("{state:?}"),
                    "tracker": {
                        "known": trackers.len(),
                        "ok": trackers.iter().filter(|s| s.successes > 0).count(),
                        "failed": trackers.iter().filter(|s| s.failures > 0).count(),
                        "peers": trackers.iter().map(|s| s.peers_accepted).sum::<u64>()
                    },
                    "peak_connections": peak, "first_verified_ms": first,
                    "verified": snapshot.verified, "written": snapshot.written, "recoverable":snapshot.recoverable, "peak":controls.peaks,
                    "quality": q, "traffic": session.bt_traffic
                })
            );
            next += Duration::from_secs(20);
        }
        if done {
            break;
        }
        sleep(Duration::from_millis(250)).await;
    }
    if phase != Phase::Sample {
        cycle::finish(app, id, phase).await?;
    } else {
        app.set_online(false).await?;
    }
    let stopped = manager.session().await?;
    println!(
        "BT_STOP {}",
        json!({
            "sample": label, "occupied": stopped.network.occupied,
            "streams": stopped.network.streams, "traffic": stopped.bt_traffic,
            "requests": stopped.bt_quality.requests, "rates": stopped.bt_quality.rates
        })
    );
    assert_eq!((stopped.network.occupied, stopped.network.streams), (0, 0));
    assert_eq!(stopped.bt_traffic.body.sent, 0);
    Ok(())
}

async fn probe(case: Case, nodes: &[SocketAddr], utp: bool, duration: Duration) -> Result<()> {
    let temp = tempfile::tempdir()?;
    let dir = temp.path().canonicalize()?;
    let raw = json!({"auth_token":"0".repeat(64),"client_id":"bt-sample","document_path":dir,"bt_port":51413,
        "bt_inbound":false,"bt_bootstrap":nodes});
    let (_, settings) = Settings::parse(&serde_json::to_vec(&raw)?).map_err(|_| "配置无效")?;
    let cycle = env::var("KERNEL_BT_CYCLE").as_deref() == Ok("1");
    let phases = if cycle {
        &[Phase::Live, Phase::Reopen][..]
    } else {
        &[Phase::Sample][..]
    };
    for &phase in phases {
        let mut cfg = Sources::new(&settings)
            .map_err(|_| "配置失败")?
            .public
            .ok_or("BT 未启用")?;
        if utp {
            let cfg = Arc::get_mut(&mut cfg).ok_or("配置被共享")?;
            let allow = cfg.pex.as_ref().ok_or("缺少 PEX")?.peer.clone();
            cfg.utp = Some(Arc::new(BtUtp::new("0.0.0.0:0".parse()?, allow)));
        }
        let window = if phase == Phase::Reopen {
            Arc::get_mut(&mut cfg)
                .ok_or("配置被共享")?
                .connection
                .encryption
                .policy = download_kernel::bt::Policy::Required;
            (duration / 2).min(Duration::from_secs(90))
        } else {
            duration
        };
        println!("BT_PHASE {} {:?}", case.label, phase);
        let app = Runtime::open_trial(settings.runtime().map_err(|_| "初始化失败")?, &dir).await?;
        let result = transfer(&app, &case, cfg, &dir, window, phase).await;
        app.shutdown().await?;
        result?;
    }
    temp.close()?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "需指定公开 BT 样本目录，默认只解析"]
async fn public_samples() -> Result<()> {
    let root = env::var_os("KERNEL_BT_SAMPLES").ok_or("未指定样本目录")?;
    let cases = inventory(Path::new(&root))?;
    if cases.is_empty() {
        return Err("样本目录为空".into());
    }
    let utp = match env::var("KERNEL_BT_PUBLIC").as_deref() {
        Ok("default") => false,
        Ok("utp") => true,
        Err(_) => return Ok(()),
        _ => return Err("未知网络模式".into()),
    };
    // 慢热的 swarm 允许延长观察时间，正文停止阈值不变。
    let seconds = match env::var("KERNEL_BT_SECONDS") {
        Ok(value) => value.parse::<u64>()?,
        Err(_) => 100,
    };
    if !(1..=300).contains(&seconds) {
        return Err("采样时间须在 1 到 300 秒之间".into());
    }
    let duration = Duration::from_secs(seconds);

    let selected = env::var("KERNEL_BT_ONLY").ok();
    let mut cases = cases
        .into_iter()
        .filter(|c| {
            selected
                .as_ref()
                .is_none_or(|s| s.split(',').any(|n| n == c.label))
        })
        .peekable();
    if cases.peek().is_none() {
        return Err("编号无匹配".into());
    }
    let nodes = bootstrap().await;
    println!(
        "BT_MODE {}",
        json!({"utp_only":utp, "bootstrap":nodes.len(),"seconds":seconds})
    );
    while let Some(first) = cases.next() {
        if let Some(second) = cases.next() {
            let (a, b) = tokio::join!(
                probe(first, &nodes, utp, duration),
                probe(second, &nodes, utp, duration)
            );
            a?;
            b?;
        } else {
            probe(first, &nodes, utp, duration).await?;
        }
    }
    Ok(())
}
