//! 两种旧协议的固定宽度 DH 运算。参数由协议指定，不接受网络提供的模数。
use super::CryptoWorkers;
use crypto_bigint::{
    U256, U768,
    modular::{ConstMontyForm, ConstMontyParams},
};
use std::marker::PhantomData;
use zeroize::Zeroizing;

pub(crate) type Key = [u8; 96];
type Field<P> = ConstMontyForm<P, { U768::LIMBS }>;

pub(crate) enum Failure {
    Invalid,
    Cancelled,
}

impl CryptoWorkers {
    pub(crate) async fn generate<P: ConstMontyParams<{ U768::LIMBS }>>(
        &self,
    ) -> Result<(Private<P>, Key), Failure> {
        self.run(|| {
            let mut bytes = Zeroizing::new([0u8; 32]);
            getrandom::fill(&mut *bytes).map_err(|_| Failure::Invalid)?;
            let private = Private(Zeroizing::new(U256::from_be_slice(&*bytes)), PhantomData);
            if *private.0 <= U256::ONE {
                return Err(Failure::Invalid);
            }
            let public = private.power(&U768::from(2u8));
            Ok((private, *public))
        })
        .await
        .ok_or(Failure::Cancelled)?
    }

    pub(crate) async fn agree<P: ConstMontyParams<{ U768::LIMBS }>>(
        &self,
        private: Private<P>,
        peer: Public<P>,
    ) -> Result<Zeroizing<Key>, Failure> {
        self.run(move || private.power(&peer.0))
            .await
            .ok_or(Failure::Cancelled)
    }
}

pub(crate) struct Public<P>(U768, PhantomData<P>);
pub(crate) fn public_key<P: ConstMontyParams<{ U768::LIMBS }>>(
    peer: &Key,
) -> Result<Public<P>, Failure> {
    let key = U768::from_be_slice(peer);
    if key <= U768::ONE || key >= Field::<P>::MODULUS.get().wrapping_sub(&U768::ONE) {
        return Err(Failure::Invalid);
    }
    Ok(Public(key, PhantomData))
}

pub(crate) struct Private<P>(Zeroizing<U256>, PhantomData<P>);
impl<P: ConstMontyParams<{ U768::LIMBS }>> Private<P> {
    fn power(&self, base: &U768) -> Zeroizing<Key> {
        let n = Zeroizing::new(Field::<P>::new(base).pow(&*self.0).retrieve());
        Zeroizing::new(n.to_be_bytes().into())
    }
}
