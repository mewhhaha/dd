// Copyright 2018-2026 the Deno authors. MIT license.

use dd_v8::ToJsBuffer;
use dd_v8::{JsBuffer, OpState};
use ed448_goldilocks::EdwardsScalar;
use ed448_goldilocks::MontgomeryPoint;
use ed448_goldilocks::subtle::ConstantTimeEq;
use rand::Rng;

use super::shared::os_rng;

/// `[privateKey, publicKey]`.
pub fn op_crypto_generate_x448_keypair(_state: &mut OpState) -> (ToJsBuffer, ToJsBuffer) {
    let mut pkey = [0u8; 56];
    os_rng().fill_bytes(&mut pkey);

    (pkey.to_vec().into(), public_key(&pkey).to_vec().into())
}

pub(super) fn public_key(pkey: &[u8; 56]) -> [u8; 56] {
    let mut scalar_bytes = [0u8; 57];
    scalar_bytes[..56].copy_from_slice(pkey);
    let scalar = EdwardsScalar::from_bytes_mod_order(&scalar_bytes.into());
    (&MontgomeryPoint::GENERATOR * &scalar).0
}

static MONTGOMERY_IDENTITY: MontgomeryPoint = MontgomeryPoint([0; 56]);

/// The shared secret, or `null` when it is the identity point (or a key has
/// the wrong length).
pub fn op_crypto_derive_bits_x448(
    _state: &mut OpState,
    k: JsBuffer,
    u: JsBuffer,
) -> Option<ToJsBuffer> {
    let k: [u8; 56] = (*k).try_into().ok()?;
    let u: [u8; 56] = (*u).try_into().ok()?;

    // x448(k, u)
    let mut scalar_bytes = [0u8; 57];
    scalar_bytes[..56].copy_from_slice(&k);
    let scalar = EdwardsScalar::from_bytes_mod_order(&scalar_bytes.into());
    let point = &MontgomeryPoint(u) * &scalar;
    if point.ct_eq(&MONTGOMERY_IDENTITY).unwrap_u8() == 1 {
        return None;
    }
    Some(point.0.to_vec().into())
}

// id-X448 OBJECT IDENTIFIER ::= { 1 3 101 111 }
pub(super) const X448_OID: const_oid::ObjectIdentifier =
    const_oid::ObjectIdentifier::new_unwrap("1.3.101.111");
