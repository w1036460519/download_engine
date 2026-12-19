//! 固定测试证书和私钥仅供本地临时回环服务器使用。
use std::sync::Arc;
use tokio_rustls::{
    TlsAcceptor,
    rustls::{
        self,
        pki_types::{PrivateKeyDer, pem::PemObject},
    },
};
pub(crate) const CERT: &[u8] = include_bytes!("../http/fixtures/loopback.der");
pub(crate) fn tls_server(protocols: Vec<Vec<u8>>) -> TlsAcceptor {
    // 此密钥仅对应固定的回环自签名测试证书，客户端默认信任集不包含它。
    let key =
        PrivateKeyDer::from_pem_slice(include_bytes!("../http/fixtures/loopback-test-only.pem"))
            .unwrap();
    let mut server = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_no_client_auth()
    .with_single_cert(vec![CERT.to_vec().into()], key)
    .unwrap();
    server.alpn_protocols = protocols;
    TlsAcceptor::from(Arc::new(server))
}
