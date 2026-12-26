//! Only the local host can bind an endpoint identity to a device and grant access.
//! Peers never forward calls, device management, or received change events.
use super::{
    api::Service,
    gateway::{Host, execute},
    media::Media,
};
use download_protocol::{
    Call, Event, Message, OpenRead, PeerRequest, ReadHeader, Reply, event::Kind,
    peer_request::Operation,
};
use iroh::{
    Endpoint, EndpointAddr,
    endpoint::{Connection, RecvStream, SendStream, presets},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::Duration,
};
use tokio::sync::{Mutex, RwLock, broadcast};
type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
const ALPN: &[u8] = b"download-engine";
const MAX: usize = 21 * 1024 * 1024;

#[derive(Deserialize, Serialize, Clone)]
#[serde(deny_unknown_fields)]
struct Grant {
    client_id: String,
    addr: EndpointAddr,
    allow: HashSet<String>,
}
struct Peer {
    grant: Grant,
    conn: Option<Connection>,
    cancel: tokio_util::sync::CancellationToken,
}
pub struct Peers {
    endpoint: Mutex<Option<Endpoint>>,
    peers: RwLock<HashMap<String, Peer>>,
    pub events: broadcast::Sender<Event>,
}
impl Default for Peers {
    fn default() -> Self {
        Self {
            endpoint: Mutex::new(None),
            peers: Default::default(),
            events: broadcast::channel(256).0,
        }
    }
}
fn allowed(allow: &HashSet<String>, route: &str, params: &Value) -> bool {
    let permission = match route {
        "tasks/list" | "tasks/changes" | "tasks/inspect" | "tasks/detail" | "bt/selection" => {
            "view"
        }
        "bt/preview" | "bt/selection/update" => "add",
        "tasks/add" => "add",
        "tasks/retry-http" => "resume",
        "commands" if params.get("operation_id").is_none() => {
            let Some(cmd) = params["command"].as_object().filter(|m| m.len() == 1) else {
                return false;
            };
            match cmd.keys().next().unwrap().as_str() {
                "Pause" if cmd["Pause"].get("Task").is_some() => "pause",
                "Resume" if cmd["Resume"].get("Task").is_some() => "resume",
                "Remove" | "Purge" => "delete",
                "SetLimit" | "SetSlots" => "config",
                _ => return false,
            }
        }
        _ => return false,
    };
    allow.contains(permission)
}
fn ok(data: Value) -> Reply {
    Reply {
        data: Some(data.into()),
        ..Default::default()
    }
}

// Reserved for the local host. Never return the serialized record in an API reply.
pub const STORE_KEY: &str = "internal/iroh";
#[derive(Serialize, Deserialize)]
struct Saved {
    owner: String,
    enabled: bool,
    secret: [u8; 32],
    port: u16,
    grants: Vec<Grant>,
}
impl Saved {
    async fn load(s: &Service) -> Result<Option<Self>> {
        let Some(raw) = s
            .kernel
            .management()
            .get_config(STORE_KEY)
            .await
            .map_err(|_| "read peer settings")?
        else {
            return Ok(None);
        };
        let state: Self = serde_json::from_slice(&raw)?;
        if state.owner != s.settings.client_id {
            return Err("identity mismatch".into());
        }
        Ok(Some(state))
    }
    async fn save(&self, s: &Service) -> Result<()> {
        s.kernel
            .management()
            .set_config(STORE_KEY, Some(serde_json::to_vec(self)?))
            .await
            .map_err(|_| "save peer settings".into())
    }
}
fn valid(g: &Grant, s: &Service, local: iroh::EndpointId) -> bool {
    let id = &g.client_id;
    !(s.settings.loopback_only
        && (g.addr.addrs.is_empty()
            || g.addr
                .addrs
                .iter()
                .any(|a| !matches!(a,iroh::TransportAddr::Ip(ip) if ip.ip().is_loopback()))))
        && id != &s.settings.client_id
        && !id.is_empty()
        && id.len() <= 256
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_".contains(&b))
        && g.addr.id != local
        && !g.allow.is_empty()
        && g.allow.iter().all(|v| {
            matches!(
                v.as_str(),
                "view" | "play" | "add" | "pause" | "resume" | "delete" | "config"
            )
        })
}
impl Peers {
    async fn discard(&self, id: &str) {
        if let Some(p) = self.peers.write().await.remove(id) {
            p.cancel.cancel();
            if let Some(c) = p.conn {
                c.close(0u32.into(), b"revoked");
            }
            let _ = self.events.send(Event {
                client_id: id.to_owned(),
                kind: Kind::Offline as i32,
            });
        }
    }
    async fn halt(&self, slot: &mut Option<Endpoint>) {
        let ids: Vec<_> = self.peers.read().await.keys().cloned().collect();
        for id in ids {
            self.discard(&id).await;
        }
        if let Some(ep) = slot.take() {
            ep.close().await
        }
    }
    pub async fn close(&self) {
        self.halt(&mut *self.endpoint.lock().await).await
    }
    async fn start(
        &self,
        h: Arc<Host>,
        s: &Service,
        slot: &mut Option<Endpoint>,
        state: &mut Saved,
    ) -> Result<()> {
        if slot.is_some() {
            return Ok(());
        }
        if h.stop.is_cancelled() {
            return Err("shutting down".into());
        }
        let builder = if s.settings.loopback_only {
            Endpoint::builder(presets::Minimal)
                .clear_ip_transports()
                .bind_addr(format!("127.0.0.1:{}", state.port))?
        } else {
            Endpoint::builder(presets::N0)
        };
        let ep = builder
            .secret_key(iroh::SecretKey::from_bytes(&state.secret))
            .alpns(vec![ALPN.to_vec()])
            .bind()
            .await?;
        if s.settings.loopback_only && state.port == 0 {
            state.port = ep.bound_sockets().first().ok_or("no port")?.port();
        }
        state.enabled = true;
        state.save(s).await?;
        for grant in state.grants.iter().filter(|g| valid(g, s, ep.id())) {
            self.register(h.clone(), &ep, grant.clone()).await;
        }
        *slot = Some(ep.clone());
        tokio::spawn(async move {
            while let Some(incoming) = ep.accept().await {
                let h = h.clone();
                tokio::spawn(async move {
                    if let Ok(c) = incoming.await {
                        serve(h, c).await
                    }
                });
            }
        });
        Ok(())
    }
    pub async fn sync(&self, h: Arc<Host>, s: &Service) {
        let mut slot = self.endpoint.lock().await;
        if !s
            .kernel
            .management()
            .session()
            .await
            .is_ok_and(|v| v.online)
            || h.stop.is_cancelled()
        {
            self.halt(&mut slot).await;
            return;
        }
        if slot.is_none()
            && let Ok(Some(mut state)) = Saved::load(s).await
            && state.enabled
            && self.start(h, s, &mut slot, &mut state).await.is_err()
        {
            tracing::warn!("device connection restore failed");
        }
    }
    pub async fn manage(
        &self,
        h: Arc<Host>,
        s: &Service,
        method: &str,
        path: &str,
        params: Value,
    ) -> Reply {
        let mut slot = self.endpoint.lock().await;
        let Ok(saved) = Saved::load(s).await else {
            return Reply::error(5, "device settings unavailable");
        };
        if (method, path) == ("GET", "devices") {
            let peers = self.peers.read().await;
            let list=saved.as_ref().into_iter().flat_map(|v|&v.grants).map(|g|json!({
                "client_id":g.client_id,"online":peers.get(&g.client_id).is_some_and(|p|p.conn.is_some()),"allow":g.allow
            })).collect::<Vec<_>>();
            return ok(
                json!({"client_id":s.settings.client_id,"enabled":saved.as_ref().is_some_and(|v|v.enabled),"addr":slot.as_ref().map(Endpoint::addr),"devices":list}),
            );
        }
        if method != "POST" {
            return Reply::error(3, "invalid request");
        }
        if path == "devices/start" {
            if !s
                .kernel
                .management()
                .session()
                .await
                .is_ok_and(|v| v.online)
            {
                return Reply::error(2, "offline");
            }
            let mut state = saved.unwrap_or_else(|| Saved {
                owner: s.settings.client_id.clone(),
                secret: iroh::SecretKey::generate().to_bytes(),
                port: 0,
                enabled: true,
                grants: vec![],
            });
            if self.start(h, s, &mut slot, &mut state).await.is_err() {
                return Reply::error(2, "endpoint unavailable");
            }
            return ok(
                json!({"client_id":s.settings.client_id,"addr":slot.as_ref().map(Endpoint::addr)}),
            );
        }
        let Some(mut state) = saved else {
            return Reply::error(1, "start endpoint first");
        };
        if path == "devices/stop" {
            state.enabled = false;
            if state.save(s).await.is_err() {
                return Reply::error(5, "save failed");
            }
            self.halt(&mut slot).await;
            return ok(Value::Null);
        }
        if path == "devices/revoke" {
            let Some(id) = params["client_id"].as_str() else {
                return Reply::error(3, "missing device");
            };
            state.grants.retain(|p| p.client_id != id);
            if state.save(s).await.is_err() {
                return Reply::error(5, "save failed");
            }
            self.discard(id).await;
            return ok(Value::Null);
        }
        let Some(ep) = slot.as_ref() else {
            return Reply::error(1, "start endpoint first");
        };
        if path != "devices/pair" {
            return Reply::error(3, "invalid route");
        }
        let Ok(grant) = serde_json::from_value::<Grant>(params) else {
            return Reply::error(3, "invalid grant");
        };
        if !valid(&grant, s, ep.id())
            || state.grants.len() >= 64
            || state
                .grants
                .iter()
                .any(|g| g.client_id == grant.client_id || g.addr.id == grant.addr.id)
        {
            return Reply::error(4, "conflicting identity or invalid grant");
        }
        state.grants.push(grant.clone());
        if state.save(s).await.is_err() {
            return Reply::error(5, "save failed");
        }
        self.register(h, ep, grant).await;
        ok(Value::Null)
    }
    async fn register(&self, h: Arc<Host>, ep: &Endpoint, grant: Grant) {
        let cancel = h.stop.child_token();
        let id = grant.client_id.clone();
        let addr = grant.addr.clone();
        self.peers.write().await.insert(
            id.clone(),
            Peer {
                grant,
                conn: None,
                cancel: cancel.clone(),
            },
        );
        // A single deterministic dialer avoids simultaneous replacement on reconnect.
        if ep.id() < addr.id {
            let ep = ep.clone();
            tokio::spawn(async move {
                let mut delay = 1;
                loop {
                    tokio::select! {
                        _=cancel.cancelled()=>return,
                        result=tokio::time::timeout(Duration::from_secs(12),ep.connect(addr.clone(),ALPN))=>{
                            if let Ok(Ok(conn))=result{serve(h.clone(),conn).await;}
                        }
                    }
                    tokio::select! {_=cancel.cancelled()=>return,_=tokio::time::sleep(Duration::from_secs(delay))=>{}}
                    delay = (delay * 2).min(10);
                }
            });
        }
    }
    async fn connection(&self, id: &str) -> Result<Connection> {
        self.peers
            .read()
            .await
            .get(id)
            .and_then(|p| p.conn.clone())
            .ok_or_else(|| "offline".into())
    }
    async fn request(&self, id: &str, op: Operation) -> Result<RecvStream> {
        let conn = self.connection(id).await?;
        let (mut tx, rx) = conn.open_bi().await?;
        tx.write_all(
            &PeerRequest {
                operation: Some(op),
            }
            .encode_to_vec(),
        )
        .await?;
        tx.finish()?;
        Ok(rx)
    }
    pub async fn call(&self, id: &str, call: Call) -> Reply {
        let result = tokio::time::timeout(Duration::from_secs(25), async {
            let mut rx = self.request(id, Operation::Call(call)).await?;
            let reply = Reply::decode(rx.read_to_end(MAX).await?.as_slice())?;
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(reply)
        })
        .await;
        result
            .ok()
            .and_then(|v| v.ok())
            .unwrap_or_else(|| Reply::error(2, "device offline or request failed"))
    }
    pub async fn read(&self, id: &str, req: OpenRead) -> Media {
        let result = tokio::time::timeout(Duration::from_secs(12), async {
            let head = req.head;
            let mut rx = self.request(id, Operation::Media(req)).await?;
            let mut size = [0; 4];
            rx.read_exact(&mut size).await?;
            let size = u32::from_be_bytes(size) as usize;
            if size > 1024 {
                return Err("invalid header".into());
            }
            let mut bytes = vec![0; size];
            rx.read_exact(&mut bytes).await?;
            let header = ReadHeader::decode(bytes.as_slice())?;
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(Media(
                header,
                if head { None } else { Some(Box::new(rx)) },
            ))
        })
        .await;
        result
            .ok()
            .and_then(|v| v.ok())
            .unwrap_or_else(|| Media::error(502))
    }
}
async fn serve(h: Arc<Host>, conn: Connection) {
    let id = {
        let mut map = h.peers.peers.write().await;
        let Some((id, p)) = map
            .iter_mut()
            .find(|(_, p)| p.grant.addr.id == conn.remote_id() && p.conn.is_none())
        else {
            conn.close(0u32.into(), b"not paired");
            return;
        };
        p.conn = Some(conn.clone());
        id.clone()
    };
    let _ = run(&h, &conn, &id).await;
    conn.close(0u32.into(), b"closed");
    let mut map = h.peers.peers.write().await;
    if let Some(p) = map
        .get_mut(&id)
        .filter(|p| p.conn.as_ref().map(Connection::stable_id) == Some(conn.stable_id()))
    {
        p.conn = None;
        let _ = h.peers.events.send(Event {
            client_id: id,
            kind: Kind::Offline as i32,
        });
    }
}
async fn run(h: &Arc<Host>, conn: &Connection, id: &str) -> Result<()> {
    let visible = h
        .peers
        .peers
        .read()
        .await
        .get(id)
        .is_some_and(|p| p.grant.allow.contains("view"));
    let mut changes = h
        .service
        .read()
        .await
        .as_ref()
        .ok_or("stopped")?
        .events
        .clone();
    changes.borrow_and_update();
    // Each side owns one ordered notification stream. Only local changes feed it.
    let mut tx = conn.open_uni().await?;
    tx.write_all(&[Kind::Ready as u8]).await?;
    let mut rx = tokio::time::timeout(Duration::from_secs(10), conn.accept_uni()).await??;
    let mut signal = [0];
    let mut jobs = tokio::task::JoinSet::new();
    loop {
        tokio::select! {
            _=h.stop.cancelled()=>return Ok(()),
            result=rx.read_exact(&mut signal)=>{
                result?;
                if !matches!(signal[0],1|2){return Err("invalid event".into())}
                let _=h.peers.events.send(Event{client_id:id.to_owned(),kind:signal[0] as i32});
            }
            result=changes.changed(),if visible=>{
                result?;
                tokio::time::timeout(Duration::from_secs(10),tx.write_all(&[Kind::Changed as u8])).await??;
            }
            pair=conn.accept_bi(),if jobs.len()<16=>{
                let (send,recv)=pair?;
                jobs.spawn(handle(h.clone(),id.to_owned(),conn.stable_id(),send,recv));
            }
            _=jobs.join_next(),if !jobs.is_empty()=>{}
        }
    }
}
async fn handle(
    h: Arc<Host>,
    id: String,
    connection: usize,
    mut tx: SendStream,
    mut rx: RecvStream,
) -> Result<()> {
    let data = tokio::time::timeout(Duration::from_secs(15), rx.read_to_end(MAX)).await??;
    let op = PeerRequest::decode(data.as_slice())?
        .operation
        .ok_or("missing operation")?;
    let allow = h
        .peers
        .peers
        .read()
        .await
        .get(&id)
        .filter(|p| p.conn.as_ref().map(Connection::stable_id) == Some(connection))
        .ok_or("revoked")?
        .grant
        .allow
        .clone();
    let guard = h.service.read().await;
    let service = guard.as_ref().ok_or("stopped")?;
    match op {
        Operation::Call(call) => {
            let mut req = call.request.ok_or("missing request")?;
            let mut params = req
                .params
                .take()
                .unwrap_or_default()
                .into_value()
                .map_err(|_| "invalid data")?;
            let reply = if call.method == "GET" && call.route == "devices/permissions" {
                ok(json!(allow))
            } else if call.method == "POST"
                && allowed(&allow, &call.route, &params)
                && req.torrent.len() <= 16 * 1024 * 1024
            {
                if call.route == "tasks/add" {
                    // A peer may choose content, never an arbitrary destination or file path.
                    let dir = service.settings.document_path.join("Downloads");
                    tokio::fs::create_dir_all(&dir).await?;
                    if tokio::fs::canonicalize(&dir).await? != dir {
                        return Err("unsafe directory".into());
                    }
                    if params.get("source").is_some() {
                        if params["source"]["kind"] != "imported_torrent" {
                            return Err("unsupported source".into());
                        }
                        params["source"]["directory"] = json!(dir);
                    } else {
                        params["directory"] = json!(dir)
                    }
                }
                execute(
                    service,
                    &call.method,
                    &call.route,
                    params,
                    req.torrent,
                    true,
                )
                .await
            } else {
                Reply::error(4, "permission denied")
            };
            tx.write_all(&reply.encode_to_vec()).await?;
        }
        Operation::Media(req) => {
            let Media(header, reader) = if allow.contains("play") {
                Media::open(service, &req).await
            } else {
                Media::error(403)
            };
            drop(guard);
            let bytes = header.encode_to_vec();
            tx.write_all(&(bytes.len() as u32).to_be_bytes()).await?;
            tx.write_all(&bytes).await?;
            if let Some(mut reader) = reader {
                let stopped = tx.stopped();
                tokio::select! {_=stopped=>return Ok(()),result=tokio::io::copy(&mut reader,&mut tx)=>{result?;}}
            }
        }
    }
    tx.finish()?;
    Ok(())
}
