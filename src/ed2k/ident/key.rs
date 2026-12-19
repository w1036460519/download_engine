//! SecureIdent v1 的专用旧格式。只能签署已解析的对端公钥和本轮挑战，不能签任意载荷。
use super::{CreditId, Hash};
use crate::{
    Error,
    ed2k::{Ed2kError, Result},
};
use rsa::{
    BoxedUint, PrivateKey, PublicKey,
    pkcs1::{DecodeRsaPrivateKey, EncodeRsaPrivateKey, RsaPublicKeyRef},
    pkcs8::{EncodePublicKey, SubjectPublicKeyInfoRef, der::Decode},
    traits::PublicKeyParts,
};
use sha1::Sha1;
use sha2::{Digest, Sha256};
use std::{
    fs::OpenOptions,
    io::{self, Read, Write},
    path::{Path, PathBuf},
};
use zeroize::Zeroizing;

const BITS: usize = 384;
const MAGIC: &[u8] = b"DK-ED2K-SUI\x01";
const MAX_FILE: u64 = 512;

pub(super) struct Local {
    pub path: PathBuf,
    pub user: Hash,
    pub public: Vec<u8>,
    private: PrivateKey,
}

pub(super) struct Remote {
    public: PublicKey,
    der: Vec<u8>,
}

fn message(der: &[u8], challenge: u32) -> Vec<u8> {
    let mut input = der.to_vec();
    input.extend(challenge.to_le_bytes());
    input
}

impl Remote {
    pub fn parse(der: &[u8]) -> Option<Self> {
        if !(1..=80).contains(&der.len()) {
            return None;
        }
        let spki = SubjectPublicKeyInfoRef::from_der(der).ok()?;
        let key = RsaPublicKeyRef::from_der(spki.subject_public_key.as_bytes()?).ok()?;
        let n = BoxedUint::from_be_slice_vartime(key.modulus.as_bytes());
        let e = BoxedUint::from_be_slice_vartime(key.public_exponent.as_bytes());
        let public = PublicKey::new_with_size_limits(n, e, BITS..=BITS).ok()?;
        // 仅接受规范 RSA SPKI，核对算法、参数和完整编码。签名覆盖原始 DER。
        if public.to_public_key_der().ok()?.as_bytes() != der {
            return None;
        }
        Some(Self {
            public,
            der: der.to_vec(),
        })
    }

    pub fn verify(
        &self,
        local: &[u8],
        user: Hash,
        challenge: u32,
        signature: &[u8],
    ) -> Option<CreditId> {
        if signature.len() != BITS / 8 || self.der == local {
            return None;
        }
        self.public
            .pkcs1v15_verify::<Sha1>(&message(local, challenge), signature)
            .ok()?;
        // 同一用户换钥或同一密钥改报其他用户时，均不能取用之前的信用。
        Some(CreditId(
            Sha256::new()
                .chain_update(b"ed2k-sui-v1")
                .chain_update(local)
                .chain_update(user)
                .chain_update(&self.der)
                .finalize()
                .into(),
        ))
    }
}

impl Local {
    pub fn sign(&self, remote: &Remote, challenge: u32) -> Result<Vec<u8>> {
        if self.public == remote.der || challenge == 0 {
            return Err(Ed2kError::Handshake);
        }
        self.private
            .pkcs1v15_sign::<Sha1>(&message(&remote.der, challenge))
            .map_err(|_| Ed2kError::Handshake)
    }

    pub fn open(path: PathBuf) -> Result<Self> {
        let private = match read_key(&path)? {
            Some(key) => key,
            None => create(&path)?,
        };
        if private.n().bit_width_vartime() as usize != BITS {
            return Err(Error::InvalidStore.into());
        }
        let public = private
            .as_public_key()
            .to_public_key_der()
            .map_err(|_| Error::InvalidStore)?
            .as_bytes()
            .to_vec();
        if Remote::parse(&public).is_none() {
            return Err(Error::InvalidStore.into());
        }
        let mut user = [0; 16];
        user.copy_from_slice(&Sha256::digest(&public)[..16]);
        user[5] = 14;
        user[14] = 111;
        Ok(Self {
            path,
            user,
            public,
            private,
        })
    }
}

fn read_key(path: &Path) -> Result<Option<PrivateKey>> {
    let mut opts = OpenOptions::new();
    opts.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        opts.custom_flags(0x00200000); // FILE_FLAG_OPEN_REPARSE_POINT
    }
    let file = match opts.open(path) {
        Ok(file) => file,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    let meta = file.metadata()?;
    if !meta.is_file() || meta.len() > MAX_FILE {
        return Err(Error::InvalidStore.into());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if meta.mode() & 0o077 != 0 {
            return Err(Error::InvalidStore.into());
        }
    }
    let mut bytes = Zeroizing::new(Vec::with_capacity(MAX_FILE as usize + 1));
    file.take(MAX_FILE + 1).read_to_end(&mut bytes)?;
    let der = bytes.strip_prefix(MAGIC).ok_or(Error::InvalidStore)?;
    let key = PrivateKey::from_pkcs1_der(der).map_err(|_| Error::InvalidStore)?;
    if bytes.len() as u64 != meta.len()
        || key
            .to_pkcs1_der()
            .map_err(|_| Error::InvalidStore)?
            .as_bytes()
            != der
    {
        return Err(Error::InvalidStore.into());
    }
    Ok(Some(key))
}

fn create(path: &Path) -> Result<PrivateKey> {
    let parent = path.parent().ok_or(Error::InvalidInput)?;
    let mut temp = tempfile::NamedTempFile::new_in(parent)?;
    // 旧协议的固定宽度只适用于新建的 ED2K 专用密钥，绝不导入账号或 TLS 密钥。
    let key =
        PrivateKey::new_unchecked(&mut getrandom::SysRng, BITS).map_err(|_| Error::Storage)?;
    let der = key.to_pkcs1_der().map_err(|_| Error::Storage)?;
    temp.write_all(MAGIC)?;
    temp.write_all(der.as_bytes())?;
    temp.as_file().sync_all()?;
    match temp.persist_noclobber(path) {
        Ok(_) => {
            #[cfg(unix)]
            std::fs::File::open(parent)?.sync_all()?;
            Ok(key)
        }
        Err(e) if e.error.kind() == io::ErrorKind::AlreadyExists => {
            read_key(path)?.ok_or(Error::Storage.into())
        }
        Err(e) => Err(e.error.into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn libressl_v1_vector_covers_recipient_der_and_little_endian_challenge() {
        // 两份测试用 SPKI 及 LibreSSL 3.3.6 生成的签名。未保留私钥。
        let local = hex::decode("304c300d06092a864886f70d0101010500033b003038023100cebbac50d7c55ab68ebf3e5f466464081435112874dfabc6938d449ebe0ccd7a4026485b584bf2ffac11775b0b4aeb190203010001").unwrap();
        let signer = hex::decode("304a300d06092a864886f70d01010105000339003036023100bdcb6a46dec42589d45c74224987332f06ae5eb07741f176a806801255f8bcc0610d1c4921e4f6c1fd50ba801dfb143b020103").unwrap();
        let signature = hex::decode("80728116b29a4c8d11863b715b78b88a26460f564c9ad3417544bc6947223b523d251c6749aec81cf3e3053ef7eaa6dc").unwrap();
        let peer = Remote::parse(&signer).unwrap();
        let proof = peer
            .verify(&local, [2; 16], 0x12345678, &signature)
            .unwrap();
        assert_ne!(
            peer.verify(&local, [3; 16], 0x12345678, &signature)
                .unwrap(),
            proof
        );
        assert_eq!(peer.verify(&local, [2; 16], 0x78563412, &signature), None);
        assert!(Remote::parse(&signer[..signer.len() - 1]).is_none());
        let mut wrong_algorithm = signer;
        wrong_algorithm[14] ^= 1;
        assert!(Remote::parse(&wrong_algorithm).is_none());
    }
}
