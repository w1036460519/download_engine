use crate::{
    api::{Logs, Service},
    config::Settings,
};
use axum::{
    Router,
    body::Bytes,
    extract::{
        DefaultBodyLimit, Path, State, WebSocketUpgrade,
        ws::{Message as Frame, WebSocket},
    },
    http::{Method, StatusCode, header},
    response::{IntoResponse, Response},
    routing::get,
};
use download_protocol::{Event, Message, Record, Reply, Request, event::Kind};
use std::sync::Arc;
use tokio::sync::RwLock;
use tokio_util::sync::CancellationToken;

#[derive(Default)]
pub struct Host {
    #[cfg(feature = "peers")]
    pub peers: crate::peers::Peers,
    pub logs: Logs,
    pub stop: CancellationToken,
    pub service: RwLock<Option<Service>>,
}
impl Host {
    async fn init(self: &Arc<Self>, settings: Settings) -> Result<(), i32> {
        let mut guard = self.service.write().await;
        if self.stop.is_cancelled() {
            return Err(-1);
        }
        if let Some(s) = guard.as_ref() {
            return if settings == s.settings {
                Ok(())
            } else {
                Err(-3)
            };
        }
        let service = Service::open(settings, self.logs.clone()).await?;
        if !service.settings.start_offline && service.schedule_sources().await.is_err() {
            let _ = service.kernel.shutdown().await;
            return Err(-5);
        }
        *guard = Some(service);
        #[cfg(feature = "peers")]
        self.peers.sync(self.clone(), guard.as_ref().unwrap()).await;
        Ok(())
    }
    pub async fn shutdown(&self) {
        self.stop.cancel();
        #[cfg(feature = "peers")]
        self.peers.close().await;
        if let Some(s) = self.service.write().await.take() {
            let _ = s.kernel.shutdown().await;
        }
    }
}
fn response(reply: Reply) -> Response {
    (
        [
            (header::CONTENT_TYPE, "application/x-protobuf"),
            (header::CACHE_CONTROL, "no-store"),
        ],
        reply.encode_to_vec(),
    )
        .into_response()
}
pub fn router(host: Arc<Host>, authority: String, web: bool) -> Router {
    let mut app = Router::new()
        .route("/api/{id}/files/{file}/content", get(content))
        .route("/api/{id}/ws", get(events))
        .route("/api/{id}/{*route}", get(call).post(call));
    if web {
        app = app.route(
            "/api/host",
            get(|State(h): State<Arc<Host>>| async move {
                let guard = h.service.read().await;
                response(match guard.as_ref() {
                    Some(s) => Reply {
                        data: Some(serde_json::json!(s.settings.client_id).into()),
                        ..Default::default()
                    },
                    None => Reply::error(1, "not initialized"),
                })
            }),
        );
    }
    app.layer(DefaultBodyLimit::max(20 * 1024 * 1024))
        .layer(axum::middleware::from_fn(
            move |req: axum::extract::Request, next: axum::middleware::Next| {
                let valid = req
                    .headers()
                    .get(header::HOST)
                    .is_some_and(|v| v == authority.as_str())
                    && req.headers().get(header::ORIGIN).is_none_or(|origin| {
                        web && (origin == format!("http://{authority}").as_str()
                            || origin == format!("https://{authority}").as_str())
                    })
                    && (req.method() != Method::POST
                        || req
                            .headers()
                            .get(header::CONTENT_TYPE)
                            .is_some_and(|v| v == "application/x-protobuf"))
                    && !(web && req.uri().path().ends_with("/engine/init"));
                async move {
                    if valid {
                        next.run(req).await
                    } else {
                        StatusCode::FORBIDDEN.into_response()
                    }
                }
            },
        ))
        .with_state(host)
}
async fn call(
    State(h): State<Arc<Host>>,
    Path((id, path)): Path<(String, String)>,
    method: Method,
    bytes: Bytes,
) -> Response {
    let Ok(request) = Request::decode(bytes.clone()) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    if request.torrent.len() > 16 * 1024 * 1024
        || bytes.len() - request.torrent.len() > 4 * 1024 * 1024
    {
        return StatusCode::PAYLOAD_TOO_LARGE.into_response();
    }
    #[cfg(feature = "peers")]
    if path != "engine/init"
        && h.service
            .read()
            .await
            .as_ref()
            .is_some_and(|s| s.settings.client_id != id)
    {
        return response(
            h.peers
                .call(
                    &id,
                    download_protocol::Call {
                        method: method.to_string(),
                        route: path,
                        request: Some(request),
                    },
                )
                .await,
        );
    }
    let Ok(params) = request.params.unwrap_or_default().into_value() else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let body = params.to_string();
    if path == "engine/init" && method == Method::POST {
        let Ok(settings) = Settings::local(body.as_bytes()) else {
            return response(Reply::error(3, "invalid settings"));
        };
        if settings.client_id != id {
            return response(Reply::error(3, "invalid client"));
        }
        return response(match h.init(settings).await {
            Ok(()) => Reply {
                data: Some(serde_json::Value::Null.into()),
                ..Default::default()
            },
            Err(n) => Reply::error(-n, "initialization failed"),
        });
    }
    let guard = h.service.read().await;
    let Some(service) = guard.as_ref() else {
        return response(Reply::error(1, "not initialized"));
    };
    if id != service.settings.client_id {
        return response(Reply::error(4, "unknown client"));
    }
    #[cfg(feature = "peers")]
    if path == "devices" || path.starts_with("devices/") {
        return response(
            h.peers
                .manage(h.clone(), service, method.as_str(), &path, params)
                .await,
        );
    }
    let result = execute(
        service,
        method.as_str(),
        &path,
        params,
        request.torrent,
        false,
    )
    .await;
    #[cfg(feature = "peers")]
    if result.code == 0 && matches!(path.as_str(), "online" | "network-changed") {
        h.peers.sync(h.clone(), service).await;
    }
    response(result)
}
pub async fn execute(
    service: &Service,
    method: &str,
    path: &str,
    params: serde_json::Value,
    torrent: Vec<u8>,
    remote: bool,
) -> Reply {
    let mut result = service
        .execute(
            method,
            &format!("/{path}"),
            params.to_string().as_bytes(),
            torrent,
            remote,
        )
        .await;
    let map = result.as_object_mut().unwrap();
    Reply {
        code: map.remove("code").and_then(|v| v.as_i64()).unwrap_or(1) as i32,
        message: map
            .remove("msg")
            .unwrap_or_default()
            .as_str()
            .unwrap_or_default()
            .to_owned(),
        data: map.remove("data").map(Into::into),
        diagnostics: if remote {
            None
        } else {
            Some(Record::from(std::mem::take(map)))
        },
    }
}
async fn events(
    State(h): State<Arc<Host>>,
    Path(id): Path<String>,
    ws: WebSocketUpgrade,
) -> Response {
    let mut changes = {
        let guard = h.service.read().await;
        let Some(s) = guard.as_ref().filter(|s| s.settings.client_id == id) else {
            return StatusCode::NOT_FOUND.into_response();
        };
        s.events.clone()
    };
    changes.borrow_and_update();
    #[cfg(feature = "peers")]
    let mut remote = h.peers.events.subscribe();
    ws.max_message_size(1024).on_upgrade(move|mut socket:WebSocket|async move{
        let mut event=Event{client_id:id.clone(),kind:Kind::Ready as i32};
        loop{
            let data=event.encode_to_vec();
            tokio::select!{
                _=h.stop.cancelled()=>break,
                sent=socket.send(Frame::Binary(data.into()))=>if sent.is_err(){break},
            }
            loop{
                tokio::select!{
                    _=h.stop.cancelled()=>return,
                    result=async{
                        #[cfg(feature="peers")] {remote.recv().await.ok()}
                        #[cfg(not(feature="peers"))] {std::future::pending::<Option<Event>>().await}
                    }=>if let Some(e)=result{event=e;break}else{return},
                    result=changes.changed()=>if result.is_err(){return}else{event=Event{client_id:id.clone(),kind:Kind::Changed as i32};break},
                    msg=socket.recv()=>if !matches!(msg,Some(Ok(Frame::Ping(_)|Frame::Pong(_)))){return},
                }
            }

        }
    })
}
#[cfg(feature = "server")]
pub async fn run_server() -> Result<(), Box<dyn std::error::Error>> {
    let config = server_settings()?;
    let settings = Settings::local(&config).map_err(|_| "invalid settings")?;
    let port = std::env::var("UGAPP_PORT_HTTP")
        .unwrap_or_else(|_| "8080".into())
        .parse::<u16>()?;
    let addr = std::env::var("ENGINE_BIND").unwrap_or_else(|_| "127.0.0.1".into());
    let authority = std::env::var("ENGINE_HOST").unwrap_or_else(|_| format!("{addr}:{port}"));
    let socket = tokio::net::TcpListener::bind((addr.as_str(), port)).await?;
    let host = Arc::new(Host::default());
    host.init(settings).await.map_err(|_| "init failed")?;
    let dir = std::env::var("ENGINE_WEB").unwrap_or_else(|_| "web".into());
    let app = router(host.clone(), authority, true)
        .fallback_service(tower_http::services::ServeDir::new(dir));
    let cancel = host.stop.clone();
    let result = axum::serve(socket, app)
        .with_graceful_shutdown(async move {
            #[cfg(unix)]
            if let Ok(mut term) =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            {
                tokio::select! {_=term.recv()=>{},_=tokio::signal::ctrl_c()=>{}}
            } else {
                let _ = tokio::signal::ctrl_c().await;
            }
            #[cfg(not(unix))]
            let _ = tokio::signal::ctrl_c().await;
            cancel.cancel()
        })
        .await;
    host.shutdown().await;
    Ok(result?)
}

async fn content(
    State(h): State<Arc<Host>>,
    Path((id, file_id)): Path<(String, String)>,
    method: Method,
    headers: axum::http::HeaderMap,
) -> Response {
    let range = match headers.get(header::RANGE) {
        None => String::new(),
        Some(v) => v.to_str().unwrap_or("invalid").to_owned(),
    };
    let req = download_protocol::OpenRead {
        file_id,
        range,
        head: method == Method::HEAD,
    };
    let guard = h.service.read().await;
    let Some(service) = guard.as_ref() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    if id != service.settings.client_id {
        #[cfg(feature = "peers")]
        {
            drop(guard);
            return h.peers.read(&id, req).await.response();
        }
        #[cfg(not(feature = "peers"))]
        return StatusCode::NOT_FOUND.into_response();
    }
    crate::media::Media::open(service, &req).await.response()
}

#[cfg(feature = "server")]
fn server_settings() -> Result<Vec<u8>, Box<dyn std::error::Error>> {
    use std::{env, fs, io::Write, path::PathBuf};
    if let Some(path) = env::var_os("ENGINE_SETTINGS") {
        return Ok(fs::read(path)?);
    }
    let root =
        PathBuf::from(env::var_os("ENGINE_DATA").ok_or("set ENGINE_DATA or ENGINE_SETTINGS")?);
    if !root.is_absolute() {
        return Err("ENGINE_DATA must be absolute".into());
    }
    fs::create_dir_all(&root)?;
    let identity = root.join("client-id");
    if !identity.exists() {
        let id = format!("{:016x}{:016x}", getrandom::u64()?, getrandom::u64()?);
        let mut file = fs::File::create_new(&identity)?;
        file.write_all(id.as_bytes())?;
        file.sync_all()?;
    }
    let id = fs::read_to_string(identity)?;
    if id.len() != 32 || !id.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err("invalid client-id".into());
    }
    Ok(serde_json::to_vec(
        &serde_json::json!({"client_id":id,"document_path":root,"bt_port":54666,"ed2k_port":54662}),
    )?)
}
