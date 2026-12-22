//! 仅监听本机的 HTTP/1.1 管理接口。认证通过后才分配请求体、执行同步业务或订阅事件。
#![forbid(unsafe_code)]

mod events;

use events::Events;
use std::{io, net::Ipv4Addr, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader},
    net::TcpListener,
    runtime::{Builder, Runtime},
    sync::{Semaphore, watch},
    time::{sleep, timeout},
};

use tracing::instrument::WithSubscriber;

const MAX_HEAD: usize = 16 * 1024;
const MAX_BODY: usize = 4 * 1024 * 1024;
const IO_TIMEOUT: Duration = Duration::from_secs(10);
type Handler = dyn Fn(&str, &str, &[u8]) -> Vec<u8> + Send + Sync;

struct Endpoint {
    /// 系统实际分配的回环地址和端口。只接受 Host 与它完全一致的请求。
    authority: String,
    /// 包括 Bearer 前缀。请求头可能含凭证，拒绝请求时也不能整段记录。
    authorization: String,
    handler: Arc<Handler>,
    events: Option<Events>,
}

/// 持有本机监听器。销毁时停止接收新请求，等待已开始的同步处理结束。
pub struct Listener {
    /// 启动时返回给宿主。热重启会创建新监听器，宿主需要更新连接地址。
    port: u16,
    // 按声明顺序析构。运行时先取消 accept 和连接，等待所有进行中的阻塞调用，
    // 最后由调用线程释放 handler 所持的服务，避免在异步线程销毁下载引擎。
    _runtime: Runtime,
    _endpoint: Arc<Endpoint>,
}

impl Listener {
    /// 绑定随机回环端口。处理函数接收方法、请求目标和原始请求体，返回 JSON 字节。
    pub fn start(
        token: String,
        handler: impl Fn(&str, &str, &[u8]) -> Vec<u8> + Send + Sync + 'static,
    ) -> io::Result<Self> {
        Self::bind(token, Arc::new(handler), None)
    }

    /// 除普通管理请求外，经相同鉴权的 GET /v1/tasks/events 可订阅任务变更。
    /// 订阅仅在本监听器存活期间有效，热重启后宿主须向新端口重新订阅。
    pub fn start_with_events(
        token: String,
        handler: impl Fn(&str, &str, &[u8]) -> Vec<u8> + Send + Sync + 'static,
        events: watch::Receiver<()>,
    ) -> io::Result<Self> {
        Self::bind(token, Arc::new(handler), Some(Events::new(events)))
    }

    fn bind(token: String, handler: Arc<Handler>, events: Option<Events>) -> io::Result<Self> {
        if token.is_empty() || !token.bytes().all(|c| c.is_ascii_graphic()) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "无效的访问令牌",
            ));
        }
        let socket = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
        socket.set_nonblocking(true)?;
        let address = socket.local_addr()?;
        let endpoint = Arc::new(Endpoint {
            authority: address.to_string(),
            authorization: format!("Bearer {token}"),
            handler,
            events,
        });
        let runtime = Builder::new_multi_thread()
            .worker_threads(1)
            .max_blocking_threads(8)
            .thread_name("download-api")
            .enable_all()
            .build()?;
        let listener = {
            let _guard = runtime.enter();
            TcpListener::from_std(socket)?
        };
        // 回环线程沿用调用方的日志订阅器，不修改进程的全局日志设置。
        runtime.spawn(accept(listener, endpoint.clone()).with_current_subscriber());
        Ok(Self {
            port: address.port(),
            _runtime: runtime,
            _endpoint: endpoint,
        })
    }

    /// 本次启动绑定的端口。
    pub fn port(&self) -> u16 {
        self.port
    }
}

async fn accept(listener: TcpListener, endpoint: Arc<Endpoint>) {
    // 一个名额覆盖整条连接，包括等待读取和写回。同步业务另由阻塞线程池执行。
    let slots = Arc::new(Semaphore::new(32));
    let mut accept_failed = false;
    while let Ok(slot) = slots.clone().acquire_owned().await {
        let (stream, _) = match listener.accept().await {
            Ok(connection) => connection,
            Err(error) => {
                // 例如进程耗尽文件描述符时，重试可能持续很久，只记故障起止。
                if !accept_failed {
                    tracing::error!(
                        operation = "accept_connection",
                        io_kind = ?error.kind(),
                        os_code = error.raw_os_error(),
                        "系统调用失败"
                    );
                    accept_failed = true;
                }
                sleep(Duration::from_millis(100)).await;
                continue;
            }
        };
        if accept_failed {
            tracing::info!(operation = "accept_connection", "本机服务已恢复接收连接");
            accept_failed = false;
        }
        let _ = stream.set_nodelay(true);
        let endpoint = endpoint.clone();
        tokio::spawn(
            async move {
                let _slot = slot;
                let _ = serve(stream, &endpoint).await;
            }
            .with_current_subscriber(),
        );
    }
}

struct Request {
    method: String,
    path: String,
    body: Vec<u8>,
    close: bool,
}

const BAD: &str = "400 Bad Request";
const UNAUTHORIZED: &str = "401 Unauthorized";

fn parse_head(bytes: &[u8], endpoint: &Endpoint) -> Result<Request, &'static str> {
    let mut headers = [httparse::EMPTY_HEADER; 64];
    let mut request = httparse::Request::new(&mut headers);
    if request.parse(bytes) != Ok(httparse::Status::Complete(bytes.len()))
        || request.version != Some(1)
    {
        return Err(BAD);
    }
    let method = request.method.ok_or(BAD)?;
    let path = request.path.filter(|s| s.starts_with('/')).ok_or(BAD)?;
    let mut length = None;
    let mut host = None;
    let mut auth = None;
    let mut close = false;
    for header in request.headers {
        let name = header.name;
        let value = header.value;
        if name.eq_ignore_ascii_case("Host") {
            if host.replace(value).is_some() {
                return Err(BAD);
            }
        } else if name.eq_ignore_ascii_case("Authorization") {
            if auth.replace(value).is_some() {
                return Err(BAD);
            }
        } else if name.eq_ignore_ascii_case("Transfer-Encoding")
            || name.eq_ignore_ascii_case("Expect")
        {
            return Err(BAD);
        } else if name.eq_ignore_ascii_case("Content-Length") {
            if length.is_some() || !value.iter().all(u8::is_ascii_digit) {
                return Err(BAD);
            }
            length = Some(
                std::str::from_utf8(value)
                    .map_err(|_| BAD)?
                    .parse::<usize>()
                    .map_err(|_| BAD)?,
            );
        } else if name.eq_ignore_ascii_case("Connection") {
            close |= value
                .split(|b| *b == b',')
                .any(|s| s.trim_ascii().eq_ignore_ascii_case(b"close"));
        }
    }
    if host != Some(endpoint.authority.as_bytes()) {
        return Err(BAD);
    }
    if auth != Some(endpoint.authorization.as_bytes()) {
        return Err(UNAUTHORIZED);
    }
    let length = match (method, length) {
        ("GET", None | Some(0)) => 0,
        ("POST", Some(n)) if n <= MAX_BODY => n,
        ("POST", Some(_)) => return Err("413 Content Too Large"),
        _ => return Err(BAD),
    };
    Ok(Request {
        method: method.into(),
        path: path.into(),
        body: vec![0; length],
        close,
    })
}

async fn read_request<S: AsyncRead + Unpin>(
    stream: &mut BufReader<S>,
    endpoint: &Endpoint,
) -> Result<Option<Request>, &'static str> {
    // 限制整段头的字节数，换行缺失时也不会无限增长。BufReader 保留下一次请求的字节。
    let mut head = Vec::new();
    let mut limited = (&mut *stream).take(MAX_HEAD as u64);
    loop {
        let count = limited
            .read_until(b'\n', &mut head)
            .await
            .map_err(|_| BAD)?;
        if count == 0 && head.is_empty() {
            return Ok(None);
        }
        if count < 2 || !head.ends_with(b"\r\n") {
            return Err(BAD);
        }
        if count == 2 {
            break;
        }
    }
    let mut request = parse_head(&head, endpoint)?;
    stream
        .read_exact(&mut request.body)
        .await
        .map_err(|_| BAD)?;
    Ok(Some(request))
}

async fn serve<S: AsyncRead + AsyncWrite + Unpin>(
    stream: S,
    endpoint: &Endpoint,
) -> io::Result<()> {
    let mut stream = BufReader::new(stream);
    const MAX_REQUESTS: usize = 256;
    for i in 1..=MAX_REQUESTS {
        let (status, body, close) =
            match timeout(IO_TIMEOUT, read_request(&mut stream, endpoint)).await {
                Err(_) | Ok(Ok(None)) => break,
                Ok(Err(status)) => (status, Vec::new(), true),
                Ok(Ok(Some(request))) => {
                    if request.method == "GET"
                        && request.path == "/v1/tasks/events"
                        && let Some(events) = &endpoint.events
                    {
                        // 长连接独占当前 HTTP 流，不占用同步业务线程。
                        return events.serve(&mut stream).await;
                    }
                    let handler = endpoint.handler.clone();
                    // 解析种子和等待下载暂停都可能耗时，不能让这些请求堵住其他连接的心跳。
                    let response = tokio::task::spawn_blocking(move || {
                        handler(&request.method, &request.path, &request.body)
                    })
                    .await;
                    match response {
                        Ok(body) => ("200 OK", body, request.close || i == MAX_REQUESTS),
                        Err(error) => {
                            tracing::error!(
                                operation = "dispatch_request",
                                panicked = error.is_panic(),
                                "本机请求处理线程异常退出"
                            );
                            ("500 Internal Server Error", Vec::new(), true)
                        }
                    }
                }
            };
        let connection = if close { "close" } else { "keep-alive" };
        let challenge = if status == UNAUTHORIZED {
            "WWW-Authenticate: Bearer\r\n"
        } else {
            ""
        };
        let head = format!(
            "HTTP/1.1 {status}\r\nContent-Type: application/json; charset=utf-8\r\n\
             Cache-Control: no-store\r\nContent-Length: {}\r\nConnection: {connection}\r\n{challenge}\r\n",
            body.len()
        );
        timeout(IO_TIMEOUT, async {
            let stream = stream.get_mut();
            stream.write_all(head.as_bytes()).await?;
            stream.write_all(&body).await
        })
        .await??;
        if close {
            break;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const HEAD: &str = "Host: 127.0.0.1:1234\r\nAuthorization: Bearer secret\r\n";

    async fn exchange(request: &str) -> String {
        let (mut client, server) = tokio::io::duplex(256);
        let endpoint = Endpoint {
            authority: "127.0.0.1:1234".into(),
            authorization: "Bearer secret".into(),
            events: None,
            handler: Arc::new(|method, path, body| {
                format!("{method} {path} {}", String::from_utf8_lossy(body)).into_bytes()
            }),
        };
        let (result, response) = tokio::join!(serve(server, &endpoint), async {
            client.write_all(request.as_bytes()).await.unwrap();
            client.shutdown().await.unwrap();
            let mut response = String::new();
            client.read_to_string(&mut response).await.unwrap();
            response
        });
        result.unwrap();
        response
    }

    #[tokio::test]
    async fn reuses_connection_and_preserves_body_and_query() {
        let request = format!(
            "GET /heartbeat?after=1 HTTP/1.1\r\n{HEAD}\r\n\
             POST /tasks/query HTTP/1.1\r\n{HEAD}Content-Length: 5\r\nConnection: close\r\n\r\n\"文\""
        );
        let result = exchange(&request).await;
        assert_eq!(result.matches("HTTP/1.1 200 OK").count(), 2);
        assert!(result.contains("GET /heartbeat?after=1 "));
        assert!(result.ends_with("POST /tasks/query \"文\""));
        assert!(!result.contains("Access-Control-Allow-Origin"));
    }

    #[tokio::test]
    async fn rejects_unauthenticated_and_ambiguous_requests() {
        for (headers, code) in [
            ("Host: 127.0.0.1:1234\r\n", 401),
            (
                "Host: 127.0.0.1:1234\r\nAuthorization: Bearer wrong\r\n",
                401,
            ),
            (
                "Host: invalid.example\r\nAuthorization: Bearer secret\r\n",
                400,
            ),
        ] {
            let result = exchange(&format!("GET / HTTP/1.1\r\n{headers}\r\n")).await;
            assert!(result.starts_with(&format!("HTTP/1.1 {code}")));
        }
        for extra in [
            "Transfer-Encoding: chunked",
            "content-length: 0",
            "Host: 127.0.0.1:1234",
            "Authorization: Bearer secret",
        ] {
            let request =
                format!("POST / HTTP/1.1\r\n{HEAD}Content-Length: 2\r\n{extra}\r\n\r\n{{}}");
            assert!(exchange(&request).await.starts_with("HTTP/1.1 400"));
        }
        let request = format!(
            "POST / HTTP/1.1\r\n{HEAD}Content-Length: {}\r\n\r\n",
            MAX_BODY + 1
        );
        assert!(exchange(&request).await.starts_with("HTTP/1.1 413"));
    }

    #[tokio::test]
    async fn rejects_truncated_body_and_unbounded_header() {
        let partial = format!("POST / HTTP/1.1\r\n{HEAD}Content-Length: 8\r\n\r\n{{}}");
        assert!(exchange(&partial).await.starts_with("HTTP/1.1 400"));
        let mut head = format!("GET / HTTP/1.1\r\n{HEAD}X-Padding: ");
        head.push_str(&"x".repeat(MAX_HEAD - head.len()));
        assert!(exchange(&head).await.starts_with("HTTP/1.1 400"));
    }
}
