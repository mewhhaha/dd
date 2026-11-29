// Copyright 2018-2026 the Deno authors. MIT license.

use aws_lc_rs::signature::Ed25519KeyPair;
use aws_lc_rs::signature::KeyPair;
use dd_v8::ToJsBuffer;
use dd_v8::{JsBuffer, OpState};
use rand::Rng;

use super::shared::os_rng;

/// `[privateKey, publicKey]`, or `null` if no key pair could be made.
pub fn op_crypto_generate_ed25519_keypair(
    _state: &mut OpState,
) -> Option<(ToJsBuffer, ToJsBuffer)> {
    let mut pkey = vec![0; 32];
    os_rng().fill_bytes(&mut pkey);
    let pair = Ed25519KeyPair::from_seed_unchecked(&pkey).ok()?;
    let pubkey = pair.public_key().as_ref().to_vec();
    Some((pkey.into(), pubkey.into()))
}

/// The signature, or `null` if `key` is no valid private key.
pub fn op_crypto_sign_ed25519(
    _state: &mut OpState,
    key: JsBuffer,
    data: JsBuffer,
) -> Option<ToJsBuffer> {
    let pair = Ed25519KeyPair::from_seed_unchecked(&key).ok()?;
    Some(pair.sign(&data).as_ref().to_vec().into())
}

pub fn op_crypto_verify_ed25519(
    _state: &mut OpState,
    pubkey: JsBuffer,
    data: JsBuffer,
    signature: JsBuffer,
) -> bool {
    aws_lc_rs::signature::UnparsedPublicKey::new(&aws_lc_rs::signature::ED25519, &*pubkey)
        .verify(&data, &signature)
        .is_ok()
}

// id-Ed25519 OBJECT IDENTIFIER ::= { 1 3 101 112 }
pub const ED25519_OID: const_oid::ObjectIdentifier =
    const_oid::ObjectIdentifier::new_unwrap("1.3.101.112");
