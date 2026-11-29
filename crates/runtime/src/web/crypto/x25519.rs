// Copyright 2018-2026 the Deno authors. MIT license.

use curve25519_dalek::montgomery::MontgomeryPoint;
use dd_v8::ToJsBuffer;
use dd_v8::{JsBuffer, OpState};
use elliptic_curve::subtle::ConstantTimeEq;
use rand::Rng;
use x25519_dalek::X25519_BASEPOINT_BYTES;

use super::shared::os_rng;

/// `[privateKey, publicKey]`.
pub fn op_crypto_generate_x25519_keypair(_state: &mut OpState) -> (ToJsBuffer, ToJsBuffer) {
    let mut pkey = [0u8; 32];
    os_rng().fill_bytes(&mut pkey);
    // https://www.rfc-editor.org/rfc/rfc7748#section-6.1
    // pubkey = x25519(a, 9) which is constant-time Montgomery ladder.
    //   https://eprint.iacr.org/2014/140.pdf page 4
    //   https://eprint.iacr.org/2017/212.pdf algorithm 8
    // pubkey is in LE order.
    let pubkey = x25519_dalek::x25519(pkey, X25519_BASEPOINT_BYTES);
    (pkey.to_vec().into(), pubkey.to_vec().into())
}

const MONTGOMERY_IDENTITY: MontgomeryPoint = MontgomeryPoint([0; 32]);

/// The shared secret, or `null` when it is all zeroes (or a key has the
/// wrong length).
pub fn op_crypto_derive_bits_x25519(
    _state: &mut OpState,
    k: JsBuffer,
    u: JsBuffer,
) -> Option<ToJsBuffer> {
    let k: [u8; 32] = (*k).try_into().ok()?;
    let u: [u8; 32] = (*u).try_into().ok()?;
    let sh_sec = x25519_dalek::x25519(k, u);
    let point = MontgomeryPoint(sh_sec);
    if point.ct_eq(&MONTGOMERY_IDENTITY).unwrap_u8() == 1 {
        return None;
    }
    Some(sh_sec.to_vec().into())
}

// id-X25519 OBJECT IDENTIFIER ::= { 1 3 101 110 }
pub const X25519_OID: const_oid::ObjectIdentifier =
    const_oid::ObjectIdentifier::new_unwrap("1.3.101.110");
