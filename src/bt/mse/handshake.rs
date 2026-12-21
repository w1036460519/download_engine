//! 异步 MSE 握手。每次只读取当前字段，后续字节交给同一连接的 Peer Wire 处理。
use super::{
    Encryption, Mode, Payload, Policy, Workers,
    crypto::{self, Hash, Key, Secret},
};
use crate::{
    Bandwidth,
    Direction::{Download, Upload},
    bt::{BtError, Result, Swarm},
    network::direct::{
        Encoder,
        cipher::{Decoder, Input, Output},
    },
};
use rc4::{Rc4, StreamCipher};
use tokio_util::sync::CancellationToken;

const MAX_PAD: usize = 512;
const CLEAR: u32 = 1;
const RC4: u32 = 2;
const PROTOCOL: &[u8; 20] = b"\x13BitTorrent protocol";
pub(in crate::bt) type Hello = [u8; 68];

impl Payload {
    fn offer(self) -> u32 {
        if self == Self::Rc4Only {
            RC4
        } else {
            CLEAR | RC4
        }
    }

    fn choose(self, available: u32) -> Result<u32> {
        let common = self.offer() & available;
        if common == CLEAR || common == RC4 {
            Ok(common)
        } else if common == 0 {
            Err(BtError::Encryption)
        } else {
            Ok(if self == Self::PreferPlaintext {
                CLEAR
            } else {
                RC4
            })
        }
    }

    fn validate(self, selected: u32) -> Result<()> {
        if matches!(selected, CLEAR | RC4) && self.offer() & selected != 0 {
            Ok(())
        } else {
            Err(BtError::Encryption)
        }
    }
}

#[derive(Default)]
struct State {
    read: Decoder,           // 读取方向可能还有初始载荷需要解密
    write: Option<Box<Rc4>>, // 只在持续 RC4 模式下保留
    bound: Option<Hash>,     // MSE 选定的寻址哈希，必须与发起方的 BT 握手相同
}

pub(in crate::bt) struct Negotiated {
    pub(in crate::bt) peer_id: [u8; 20], // 已完成握手的对端标识，仅用于本连接及去重
    pub(in crate::bt) incoming: bool,    // TCP 连接方向，和传输方向独立
    pub(in crate::bt) extended: bool,    // 对端在 BT 握手中开启 BEP 10
    pub(in crate::bt) swarm: Swarm,      // 当前连接使用的 Peer Wire 版本
    pub(in crate::bt) mode: Mode,        // 仅供本次会话计量
    state: State,                        // 完成握手时的两个方向的流状态
}

impl Negotiated {
    pub(in crate::bt) fn split(
        self,
        input: crate::network::direct::ReadHalf,
    ) -> (Input, Option<Box<dyn Encoder>>) {
        let output = self
            .state
            .write
            .map(|rc4| Box::new(Output::new(rc4)) as Box<dyn Encoder>);
        (Input::new(input, self.state.read), output)
    }
}

pub(in crate::bt) struct Channel<'a> {
    pub(in crate::bt) waiting: bool, // 仅等待对端首个应答时允许尝试另一种握手
    socket: &'a mut crate::network::direct::Stream, // 通道已完成网络准入
    budget: &'a Bandwidth,           // 握手字节使用控制预算
    workers: &'a Workers,            // 引擎内共享的模幂并发许可
    token: CancellationToken,        // 取消由外层网络许可驱动
    state: State,                    // 本次尝试私有
}

impl<'a> Channel<'a> {
    pub(in crate::bt) fn new(
        socket: &'a mut crate::network::direct::Stream,
        budget: &'a Bandwidth,
        workers: &'a Workers,
    ) -> Self {
        Self {
            waiting: false,
            socket,
            budget,
            workers,
            token: CancellationToken::new(),
            state: State::default(),
        }
    }

    async fn send(&mut self, bytes: &[u8]) -> Result<()> {
        self.budget
            .control_message(Upload, bytes.len(), &self.token, || Ok(()))
            .await?;
        self.socket.write_all(bytes).await?;
        Ok(())
    }

    async fn read(&mut self, bytes: &mut [u8]) -> Result<()> {
        self.socket.read_exact(bytes).await?;
        self.waiting = false;
        self.account(bytes.len()).await
    }

    async fn account(&self, n: usize) -> Result<()> {
        self.budget
            .control_message(Download, n, &self.token, || Ok(()))
            .await?;
        Ok(())
    }

    // PadA/B 没有长度字段。只补齐仍可能构成标记的最短前缀，不能吞掉后续报文。
    async fn sync<const N: usize>(&mut self, marker: [u8; N]) -> Result<()> {
        let mut buf = [0; N];
        let mut kept = 0;
        let mut skipped = 0;
        loop {
            self.socket.read_exact(&mut buf[kept..]).await?;
            if buf == marker {
                self.waiting = false;
                return self.account(skipped + N).await;
            }
            kept = (1..N)
                .rev()
                .find(|&n| buf[N - n..] == marker[..n])
                .unwrap_or(0);
            skipped += N - kept;
            if skipped > MAX_PAD {
                self.waiting = false;
                self.account(skipped + kept).await?;
                return Err(BtError::Encryption);
            }
            buf.copy_within(N - kept.., 0);
        }
    }

    async fn secret(&mut self, prefix: Option<&Hash>) -> Result<Secret> {
        let mut remote: Key = [0; 96];
        if let Some(head) = prefix {
            remote[..20].copy_from_slice(head);
            self.read(&mut remote[20..]).await?;
        }
        // 入站先收完并检查公钥，再占用模幂作业和发送预算。
        let peer = prefix.map(|_| crypto::public_key(&remote)).transpose()?;
        let (private, public) = self.workers.generate().await?;
        let mut msg = Vec::from(public);
        msg.extend(padding()?);
        self.send(&msg).await?;
        let key = match peer {
            Some(key) => key,
            None => {
                self.waiting = true;
                self.read(&mut remote).await?;
                crypto::public_key(&remote)?
            }
        };
        self.workers.agree(private, key).await
    }

    async fn field<const N: usize>(&mut self, cipher: &mut Rc4) -> Result<[u8; N]> {
        let mut bytes = [0; N];
        self.read(&mut bytes).await?;
        cipher.apply_keystream(&mut bytes);
        Ok(bytes)
    }

    async fn selection(&mut self, cipher: &mut Rc4) -> Result<u32> {
        let mode = u32::from_be_bytes(self.field(cipher).await?);
        let n = usize::from(u16::from_be_bytes(self.field(cipher).await?));
        if n > MAX_PAD {
            return Err(BtError::Encryption);
        }
        if n > 0 {
            let mut pad = [0; MAX_PAD];
            self.read(&mut pad[..n]).await?;
            cipher.apply_keystream(&mut pad[..n]);
        }
        Ok(mode)
    }

    async fn initiate(&mut self, local: &Hello, payload: Payload) -> Result<()> {
        let hash: Hash = local[28..48].try_into().map_err(|_| BtError::Handshake)?;
        let secret = self.secret(None).await?;
        let (mut rx, mut tx) = secret.ciphers(&hash, false)?;
        let mut msg = Vec::from(secret.sync());
        msg.extend(secret.masked(&hash));
        msg.extend(fields(payload.offer())?);
        msg.extend((local.len() as u16).to_be_bytes());
        msg.extend(local);
        tx.apply_keystream(&mut msg[40..]);
        self.send(&msg).await?;
        let mut vc = [0; 8];
        rx.apply_keystream(&mut vc);
        self.waiting = true;
        self.sync(vc).await?;
        let selected = self.selection(&mut rx).await?;
        payload.validate(selected)?;
        self.state.bound = Some(hash);
        if selected == RC4 {
            self.state.read = Decoder::new(rx, None);
            self.state.write = Some(tx);
        }
        Ok(())
    }

    async fn respond(
        &mut self,
        prefix: &Hash,
        hashes: impl IntoIterator<Item = Option<Hash>> + Send,
        payload: Payload,
    ) -> Result<()> {
        let secret = self.secret(Some(prefix)).await?;
        self.sync(secret.sync()).await?;
        let mut masked = [0; 20];
        self.read(&mut masked).await?;
        let hash = hashes
            .into_iter()
            .flatten()
            .find(|h| secret.masked(h) == masked)
            .ok_or(BtError::Encryption)?;
        let (mut rx, mut tx) = secret.ciphers(&hash, true)?;
        if self.field::<8>(&mut rx).await? != [0; 8] {
            return Err(BtError::Encryption);
        }
        let selected = payload.choose(self.selection(&mut rx).await?)?;
        let initial = usize::from(u16::from_be_bytes(self.field(&mut rx).await?));
        let mut reply = fields(selected)?;
        tx.apply_keystream(&mut reply);
        self.send(&reply).await?;
        // IA 可以为空、只含一部分握手，或包含后续帧。不按对端给出的长度分配缓存。
        self.state.read = Decoder::new(rx, (selected == CLEAR).then_some(initial));
        self.state.write = (selected == RC4).then_some(tx);
        self.state.bound = Some(hash);
        Ok(())
    }

    pub(in crate::bt) async fn exchange(
        &mut self,
        local: &Hello,
        incoming: bool,
        hashes: impl IntoIterator<Item = Option<Hash>> + Send,
        config: Encryption,
    ) -> Result<Hello> {
        let mut remote = [0; 68];
        if incoming {
            let mut first = [0; 20];
            self.socket.read_exact(&mut first).await?;
            if &first == PROTOCOL && config.policy != Policy::Required {
                // 协议探测不拆分普通握手的控制消息计数。
                remote[..20].copy_from_slice(&first);
                self.socket.read_exact(&mut remote[20..]).await?;
                self.account(remote.len()).await?;
                return Ok(remote);
            }
            self.account(first.len()).await?;
            if &first == PROTOCOL || config.policy == Policy::Disabled {
                return Err(BtError::Encryption);
            }
            self.respond(&first, hashes, config.payload).await?;
        } else if config.policy == Policy::Required
            || (config.policy == Policy::Allowed && config.prefer_mse)
        {
            self.initiate(local, config.payload).await?;
        } else {
            self.send(local).await?;
            self.waiting = true;
        }
        self.read(&mut remote).await?;
        self.state.read.apply(&mut remote);
        if incoming && self.state.bound.is_some_and(|hash| hash != remote[28..48]) {
            return Err(BtError::Handshake);
        }
        Ok(remote)
    }

    pub(in crate::bt) async fn reply(&mut self, local: &mut Hello) -> Result<()> {
        if let Some(cipher) = self.state.write.as_mut() {
            cipher.apply_keystream(local);
        }
        self.send(local).await
    }

    pub(in crate::bt) fn finish(self, swarm: Swarm) -> Negotiated {
        let mode = if self.state.write.is_some() {
            Mode::Rc4
        } else if self.state.bound.is_some() {
            Mode::Header
        } else {
            Mode::Plain
        };
        Negotiated {
            peer_id: [0; 20],
            incoming: false,
            extended: false,
            swarm,
            mode,
            state: self.state,
        }
    }
}

fn padding() -> Result<Vec<u8>> {
    let mut n = [0; 2];
    crypto::random(&mut n)?;
    let mut bytes = vec![0; usize::from(u16::from_be_bytes(n)) % (MAX_PAD + 1)];
    crypto::random(&mut bytes)?;
    Ok(bytes)
}

fn fields(mode: u32) -> Result<Vec<u8>> {
    let mut buf = vec![0; 8];
    buf.extend(mode.to_be_bytes());
    let pad = padding()?;
    buf.extend((pad.len() as u16).to_be_bytes());
    buf.extend(pad);
    Ok(buf)
}

#[cfg(test)]
mod tests;
