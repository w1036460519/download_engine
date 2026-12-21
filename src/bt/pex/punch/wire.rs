//! BEP 55 使用 BEP 10 扩展帧，端点和错误码均按网络字节序编码。
use crate::bt::{BtError::Wire, Result, wire::frame};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::bt) enum Message {
    Rendezvous(SocketAddr), // A 请求 B 介绍 C
    Connect(SocketAddr),    // B 分别通知 A 和 C 连接对方
    Error(SocketAddr, u32), // B 逐字回显请求中的端点，保留未知错误码用于诊断
}

impl Message {
    /// 输入已剥离两层消息编号。地址的可达性及授权交给会话检查，
    /// 保留无效目标的原始地址和端口，以便会合方回复错误。
    pub(in crate::bt) fn parse(body: &[u8]) -> Result<Self> {
        let ([kind, family], bytes) = body.split_first_chunk::<2>().ok_or(Wire)?;
        let (ip, rest) = match family {
            0 => {
                let (octets, rest) = bytes.split_first_chunk::<4>().ok_or(Wire)?;
                (IpAddr::V4(Ipv4Addr::from(*octets)), rest)
            }
            1 => {
                let (octets, rest) = bytes.split_first_chunk::<16>().ok_or(Wire)?;
                let ip = Ipv6Addr::from(*octets);
                if ip.to_ipv4_mapped().is_some() {
                    return Err(Wire);
                }
                (IpAddr::V6(ip), rest)
            }
            _ => return Err(Wire),
        };
        let (port, tail) = rest.split_first_chunk::<2>().ok_or(Wire)?;
        let addr = SocketAddr::new(ip, u16::from_be_bytes(*port));
        // libtorrent 2.1 非错误消息省略末尾四个零字节。只兼容完整的短帧。
        match (kind, tail) {
            (0, [] | [0, 0, 0, 0]) => Ok(Self::Rendezvous(addr)),
            (1, [] | [0, 0, 0, 0]) => Ok(Self::Connect(addr)),
            (2, [a, b, c, d]) if tail != [0; 4] => {
                Ok(Self::Error(addr, u32::from_be_bytes([*a, *b, *c, *d])))
            }
            _ => Err(Wire),
        }
    }

    /// 发送使用对方声明的扩展编号。标准帧中的非错误消息也带四字节零码。
    pub(in crate::bt) fn frame(self, id: u8) -> Vec<u8> {
        let (kind, addr, error) = match self {
            Self::Rendezvous(addr) => (0, addr, 0),
            Self::Connect(addr) => (1, addr, 0),
            Self::Error(addr, error) => (2, addr, error),
        };
        let mut payload = [0; 3 + 16 + 2 + 4];
        payload[..3].copy_from_slice(&[id, kind, u8::from(addr.is_ipv6())]);
        let end = match addr.ip() {
            IpAddr::V4(ip) => {
                payload[3..7].copy_from_slice(&ip.octets());
                7
            }
            IpAddr::V6(ip) => {
                payload[3..19].copy_from_slice(&ip.octets());
                19
            }
        };
        payload[end..end + 2].copy_from_slice(&addr.port().to_be_bytes());
        payload[end + 2..end + 6].copy_from_slice(&error.to_be_bytes());
        frame(20, &payload[..end + 6])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn standard_frames_use_the_remote_extension_and_network_byte_order() {
        let v4 = SocketAddr::from(([192, 0, 2, 7], 6881));
        let v6: SocketAddr = "[2001:db8::9]:4662".parse().unwrap();
        let request = [0, 0, 0, 14, 20, 19, 0, 0, 192, 0, 2, 7, 26, 225, 0, 0, 0, 0];
        let connect = [
            0, 0, 0, 26, 20, 19, 1, 1, 32, 1, 13, 184, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 9, 18, 54,
            0, 0, 0, 0,
        ];
        assert_eq!(Message::Rendezvous(v4).frame(19), request);
        assert_eq!(Message::Connect(v6).frame(19), connect);
        for addr in [v4, v6] {
            for msg in [Message::Rendezvous(addr), Message::Connect(addr)] {
                let packet = msg.frame(255);
                assert_eq!(Message::parse(&packet[6..]), Ok(msg));
                // libtorrent 的短帧同样保留端口，只有末尾的零码被省略。
                assert_eq!(Message::parse(&packet[6..packet.len() - 4]), Ok(msg));
            }
        }
    }

    #[test]
    fn errors_echo_the_endpoint_and_require_a_full_nonzero_code() {
        for addr in ["192.0.2.7:0", "[2001:db8::9]:65535"] {
            let addr = addr.parse().unwrap();
            let original = Message::Rendezvous(addr).frame(7);
            for code in [1, 2, 3, 4, 0x01020304] {
                let msg = Message::Error(addr, code);
                let packet = msg.frame(7);
                let end = packet.len() - 4;
                assert_eq!(packet[6], 2);
                assert_eq!(packet[7..end], original[7..end]);
                assert_eq!(packet[end..], code.to_be_bytes());
                assert_eq!(Message::parse(&packet[6..]), Ok(msg));
                for len in 6..packet.len() {
                    assert_eq!(Message::parse(&packet[6..len]), Err(Wire));
                }
            }
            assert_eq!(
                Message::parse(&Message::Error(addr, 0).frame(7)[6..]),
                Err(Wire)
            );
        }
    }

    #[test]
    fn invalid_type_family_lengths_and_mapped_addresses_are_rejected() {
        let valid = Message::Connect("[2001:db8::1]:80".parse().unwrap()).frame(3);
        let mut body = valid[6..].to_vec();
        for len in 0..body.len() {
            if len != body.len() - 4 {
                assert_eq!(Message::parse(&body[..len]), Err(Wire));
            }
        }
        for offset in [0, 1, body.len() - 1] {
            let mut invalid = body.clone();
            invalid[offset] = 255;
            assert_eq!(Message::parse(&invalid), Err(Wire));
        }
        body.push(0);
        assert_eq!(Message::parse(&body), Err(Wire));
        let mapped = Message::Connect("[::ffff:192.0.2.7]:80".parse().unwrap()).frame(3);
        assert_eq!(Message::parse(&mapped[6..]), Err(Wire));
    }
}
