//! Authenticated records for temporary transaction storage and durable quarantine.
//! Callers bind the record to its intended use and sequence through associated data.
use crate::{ReplicatorError, Result};
use ring::{
    aead::{Aad, LessSafeKey, Nonce, UnboundKey, AES_256_GCM, NONCE_LEN},
    rand::{SecureRandom, SystemRandom},
};

pub struct RecordKey(LessSafeKey);

fn failure() -> ReplicatorError {
    ReplicatorError::fatal("protected record encryption or authentication failed")
}

impl RecordKey {
    pub fn ephemeral() -> Result<Self> {
        let mut bytes = [0; 32];
        SystemRandom::new()
            .fill(&mut bytes)
            .map_err(|_| failure())?;
        Self::new(&bytes)
    }

    pub fn new(bytes: &[u8]) -> Result<Self> {
        Ok(Self(LessSafeKey::new(
            UnboundKey::new(&AES_256_GCM, bytes).map_err(|_| failure())?,
        )))
    }

    pub fn seal(&self, associated: &[u8], mut data: Vec<u8>) -> Result<Vec<u8>> {
        let mut nonce = [0; NONCE_LEN];
        SystemRandom::new()
            .fill(&mut nonce)
            .map_err(|_| failure())?;
        self.0
            .seal_in_place_append_tag(
                Nonce::assume_unique_for_key(nonce),
                Aad::from(associated),
                &mut data,
            )
            .map_err(|_| failure())?;
        data.extend_from_slice(&nonce);
        Ok(data)
    }

    pub fn open<'a>(&self, associated: &[u8], data: &'a mut [u8]) -> Result<&'a [u8]> {
        let n = data.len().checked_sub(NONCE_LEN).ok_or_else(failure)?;
        let (ciphertext, nonce) = data.split_at_mut(n);
        self.0
            .open_in_place(
                Nonce::try_assume_unique_for_key(nonce).map_err(|_| failure())?,
                Aad::from(associated),
                ciphertext,
            )
            .map(|value| &*value)
            .map_err(|_| failure())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn protects_context_and_detects_corruption() {
        let key = RecordKey::ephemeral().unwrap();
        let record = key.seal(b"chunk-1", b"private".to_vec()).unwrap();
        assert_eq!(
            key.open(b"chunk-1", &mut record.clone()).unwrap(),
            b"private"
        );
        assert!(key.open(b"chunk-2", &mut record.clone()).is_err());
        assert!(key.open(b"chunk-1", &mut []).is_err());
        let mut damaged = record;
        damaged[0] ^= 1;
        assert!(key.open(b"chunk-1", &mut damaged).is_err());
    }
}
