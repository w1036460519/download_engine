//! 只使用 MSE 规定的群和字节序。私钥每次握手重新生成，推导出的流状态不跨连接共享。
use crate::bt::{BtError, Result};
use crate::network::direct::{CryptoWorkers, dh};
use crypto_bigint::{U768, const_monty_params};
use rc4::{KeyInit, Rc4, StreamCipher};
use sha1::{Digest, Sha1};
use zeroize::Zeroizing;

const_monty_params!(
    Prime,
    U768,
    "FFFFFFFFFFFFFFFFC90FDAA22168C234C4C6628B80DC1CD129024E088A67CC74020BBEA63B139B22514A08798E3404DDEF9519B3CD3A431B302B0A6DF25F14374FE1356D6D51C245E485B576625E7EC6F44C42E9A63A36210000000000090563"
);
#[cfg(test)]
type Field = crypto_bigint::modular::ConstMontyForm<Prime, { U768::LIMBS }>;
pub(super) type Hash = [u8; 20];
pub(super) use dh::Key;

pub(super) fn random(data: &mut [u8]) -> Result<()> {
    getrandom::fill(data).map_err(|_| BtError::Encryption)
}

fn failure(error: dh::Failure) -> BtError {
    match error {
        dh::Failure::Cancelled => BtError::Cancelled,
        dh::Failure::Invalid => BtError::Encryption,
    }
}

#[derive(Clone, Default)]
pub(crate) struct Workers(pub(crate) CryptoWorkers);

impl Workers {
    pub(super) async fn generate(&self) -> Result<(dh::Private<Prime>, Key)> {
        self.0.generate().await.map_err(failure)
    }

    pub(super) async fn agree(
        &self,
        private: dh::Private<Prime>,
        peer: dh::Public<Prime>,
    ) -> Result<Secret> {
        self.0
            .agree(private, peer)
            .await
            .map(Secret)
            .map_err(failure)
    }
}

pub(super) fn public_key(peer: &Key) -> Result<dh::Public<Prime>> {
    dh::public_key(peer).map_err(failure)
}

pub(super) struct Secret(Zeroizing<Key>);
impl Secret {
    fn hash(&self, label: &[u8], suffix: &[u8]) -> Hash {
        Sha1::new()
            .chain_update(label)
            .chain_update(self.0.as_slice())
            .chain_update(suffix)
            .finalize()
            .into()
    }

    pub(super) fn sync(&self) -> Hash {
        self.hash(b"req1", &[])
    }

    pub(super) fn masked(&self, hash: &Hash) -> Hash {
        let mut mask = self.hash(b"req3", &[]);
        let key = Sha1::new()
            .chain_update(b"req2")
            .chain_update(hash)
            .finalize();
        for (byte, other) in mask.iter_mut().zip(key) {
            *byte ^= other;
        }
        mask
    }

    pub(super) fn ciphers(&self, hash: &Hash, incoming: bool) -> Result<(Box<Rc4>, Box<Rc4>)> {
        let init = |label: &[u8]| -> Result<Box<Rc4>> {
            let key = Zeroizing::new(self.hash(label, hash));
            let mut cipher = Box::new(Rc4::new_from_slice(&*key).map_err(|_| BtError::Encryption)?);
            cipher.apply_keystream(&mut [0; 1024]);
            Ok(cipher)
        };
        let a = init(b"keyA")?;
        let b = init(b"keyB")?;
        // 按接收、发送返回。发起方使用 A 发送，应答方使用 B 发送。
        Ok(if incoming { (a, b) } else { (b, a) })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn remote_public_key_excludes_both_trivial_endpoints() {
        let prime = Field::MODULUS.get();
        for n in [
            U768::ZERO,
            U768::ONE,
            prime.wrapping_sub(&U768::ONE),
            prime,
            U768::MAX,
        ] {
            assert!(matches!(
                public_key(&n.to_be_bytes().into()),
                Err(BtError::Encryption)
            ));
        }
        assert!(public_key(&U768::from(2u8).to_be_bytes().into()).is_ok());
    }
}
