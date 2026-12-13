//! Native WebCrypto primitives (`env::dd_crypto_op`) backed by `aws-lc-rs`.

use aws_lc_rs::{aead, digest, hkdf, hmac, pbkdf2};
use std::num::NonZeroU32;

fn read_u32(buf: &[u8], off: &mut usize) -> Result<u32, ()> {
    if *off + 4 > buf.len() {
        return Err(());
    }
    let v = u32::from_le_bytes(buf[*off..*off + 4].try_into().unwrap());
    *off += 4;
    Ok(v)
}

fn read_slice<'a>(buf: &'a [u8], off: &mut usize) -> Result<&'a [u8], ()> {
    let len = read_u32(buf, off)? as usize;
    if *off + len > buf.len() {
        return Err(());
    }
    let s = &buf[*off..*off + len];
    *off += len;
    Ok(s)
}

struct HkdfLen(usize);

impl hkdf::KeyType for HkdfLen {
    fn len(&self) -> usize {
        self.0
    }
}

pub fn run_crypto_op(op: i64, payload: &[u8]) -> Result<Vec<u8>, ()> {
    match op {
        1 => Ok(digest::digest(&digest::SHA1_FOR_LEGACY_USE_ONLY, payload)
            .as_ref()
            .to_vec()),
        2 => Ok(digest::digest(&digest::SHA256, payload).as_ref().to_vec()),
        3 => Ok(digest::digest(&digest::SHA384, payload).as_ref().to_vec()),
        4 => Ok(digest::digest(&digest::SHA512, payload).as_ref().to_vec()),
        5 => {
            // HMAC: u32 alg_id (1=SHA1, 2=SHA256, 3=SHA384, 4=SHA512) + slice key + rest data
            let mut off = 0;
            let alg_id = read_u32(payload, &mut off)?;
            let key_bytes = read_slice(payload, &mut off)?;
            let data = &payload[off..];
            let alg = match alg_id {
                1 => hmac::HMAC_SHA1_FOR_LEGACY_USE_ONLY,
                2 => hmac::HMAC_SHA256,
                3 => hmac::HMAC_SHA384,
                4 => hmac::HMAC_SHA512,
                _ => return Err(()),
            };
            let key = hmac::Key::new(alg, key_bytes);
            Ok(hmac::sign(&key, data).as_ref().to_vec())
        }
        6 | 7 => {
            // AES-GCM encrypt (6) / decrypt (7): slice key + slice iv + slice aad + rest data
            let mut off = 0;
            let key_bytes = read_slice(payload, &mut off)?;
            let iv_bytes = read_slice(payload, &mut off)?;
            let aad_bytes = read_slice(payload, &mut off)?;
            let mut data = payload[off..].to_vec();
            let alg = match key_bytes.len() {
                16 => &aead::AES_128_GCM,
                32 => &aead::AES_256_GCM,
                _ => return Err(()),
            };
            let unbound = aead::UnboundKey::new(alg, key_bytes).map_err(|_| ())?;
            let key = aead::LessSafeKey::new(unbound);
            let nonce = aead::Nonce::try_assume_unique_for_key(iv_bytes).map_err(|_| ())?;
            let aad = aead::Aad::from(aad_bytes);
            if op == 6 {
                key.seal_in_place_append_tag(nonce, aad, &mut data)
                    .map_err(|_| ())?;
                Ok(data)
            } else {
                let plain = key.open_in_place(nonce, aad, &mut data).map_err(|_| ())?;
                Ok(plain.to_vec())
            }
        }
        8 => {
            // PBKDF2: u32 alg_id + u32 iters + u32 out_len + slice pass + rest salt
            let mut off = 0;
            let alg_id = read_u32(payload, &mut off)?;
            let iters = NonZeroU32::new(read_u32(payload, &mut off)?).ok_or(())?;
            let out_len = read_u32(payload, &mut off)? as usize;
            if out_len > 1024 * 1024 {
                return Err(());
            }
            let pass = read_slice(payload, &mut off)?;
            let salt = &payload[off..];
            let alg = match alg_id {
                1 => pbkdf2::PBKDF2_HMAC_SHA1,
                2 => pbkdf2::PBKDF2_HMAC_SHA256,
                3 => pbkdf2::PBKDF2_HMAC_SHA384,
                4 => pbkdf2::PBKDF2_HMAC_SHA512,
                _ => return Err(()),
            };
            let mut out = vec![0u8; out_len];
            pbkdf2::derive(alg, iters, salt, pass, &mut out);
            Ok(out)
        }
        9 => {
            // HKDF: u32 alg_id + u32 out_len + slice ikm + slice salt + rest info
            let mut off = 0;
            let alg_id = read_u32(payload, &mut off)?;
            let out_len = read_u32(payload, &mut off)? as usize;
            if out_len > 1024 * 1024 {
                return Err(());
            }
            let ikm = read_slice(payload, &mut off)?;
            let salt_bytes = read_slice(payload, &mut off)?;
            let info = &payload[off..];
            let alg = match alg_id {
                2 => hkdf::HKDF_SHA256,
                3 => hkdf::HKDF_SHA384,
                4 => hkdf::HKDF_SHA512,
                _ => return Err(()),
            };
            let salt = hkdf::Salt::new(alg, salt_bytes);
            let prk = salt.extract(ikm);
            let infos = [info];
            let okm = prk.expand(&infos, HkdfLen(out_len)).map_err(|_| ())?;
            let mut out = vec![0u8; out_len];
            okm.fill(&mut out).map_err(|_| ())?;
            Ok(out)
        }
        _ => Err(()),
    }
}
