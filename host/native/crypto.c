#include "bytes.h"
#include <limits.h>
#include <openssl/evp.h>
#include <openssl/hmac.h>
#include <openssl/kdf.h>

static const EVP_MD *hash(int64_t id) {
    switch (id) {
    case 1: return EVP_sha1();
    case 2: return EVP_sha256();
    case 3: return EVP_sha384();
    case 4: return EVP_sha512();
    default: return NULL;
    }
}

uint8_t evp_digest(int64_t id, Bytes data, Bytes out) {
    const EVP_MD *md = hash(id);
    return md && out.len == (size_t)EVP_MD_get_size(md) &&
        EVP_Digest(data.ptr, data.len, out.ptr, NULL, md, NULL) == 1;
}

uint8_t evp_hmac(int64_t id, Bytes key, Bytes data, Bytes out) {
    const EVP_MD *md = hash(id);
    return md && key.len <= INT_MAX && out.len == (size_t)EVP_MD_get_size(md) &&
        HMAC(md, key.ptr, key.len, data.ptr, data.len, out.ptr, NULL) != NULL;
}

uint8_t evp_pbkdf2(int64_t id, int64_t rounds, Bytes key, Bytes salt, Bytes out) {
    const EVP_MD *md = hash(id);
    return md && rounds > 0 && rounds <= INT_MAX && key.len <= INT_MAX &&
        salt.len <= INT_MAX && out.len <= INT_MAX &&
        PKCS5_PBKDF2_HMAC((const char *)key.ptr, key.len, salt.ptr, salt.len,
                          rounds, md, out.len, out.ptr) == 1;
}

uint8_t evp_hkdf(int64_t id, Bytes key, Bytes salt, Bytes info, Bytes out) {
    const EVP_MD *md = hash(id);
    if (!md || key.len > INT_MAX || salt.len > INT_MAX || info.len > INT_MAX) return 0;
    EVP_PKEY_CTX *ctx = EVP_PKEY_CTX_new_id(EVP_PKEY_HKDF, NULL);
    size_t n = out.len;
    int ok = ctx && EVP_PKEY_derive_init(ctx) > 0 &&
        EVP_PKEY_CTX_set_hkdf_md(ctx, md) > 0 &&
        EVP_PKEY_CTX_set1_hkdf_key(ctx, key.ptr, key.len) > 0 &&
        EVP_PKEY_CTX_set1_hkdf_salt(ctx, salt.ptr, salt.len) > 0 &&
        EVP_PKEY_CTX_add1_hkdf_info(ctx, info.ptr, info.len) > 0 &&
        EVP_PKEY_derive(ctx, out.ptr, &n) > 0 && n == out.len;
    EVP_PKEY_CTX_free(ctx);
    return ok;
}

uint8_t evp_gcm(int64_t encrypt, int64_t tag_bytes, Bytes key, Bytes iv, Bytes aad, Bytes data, Bytes out) {
    if (tag_bytes < 4 || tag_bytes > 16 || iv.len != 12 || aad.len > INT_MAX || data.len > INT_MAX ||
        (encrypt ? out.len != data.len + tag_bytes : data.len != out.len + tag_bytes)) return 0;
    const EVP_CIPHER *cipher = key.len == 16 ? EVP_aes_128_gcm() :
                               key.len == 32 ? EVP_aes_256_gcm() : NULL;
    if (!cipher) return 0;
    int len = encrypt ? data.len : out.len;
    int n;
    uint8_t tail[EVP_MAX_BLOCK_LENGTH];
    EVP_CIPHER_CTX *ctx = EVP_CIPHER_CTX_new();
    int ok = ctx &&
        EVP_CipherInit_ex(ctx, cipher, NULL, key.ptr, iv.ptr, encrypt != 0) == 1 &&
        EVP_CipherUpdate(ctx, NULL, &n, aad.ptr, aad.len) == 1 &&
        EVP_CipherUpdate(ctx, out.ptr, &n, data.ptr, len) == 1 && n == len &&
        (encrypt || EVP_CIPHER_CTX_ctrl(ctx, EVP_CTRL_GCM_SET_TAG, (int)tag_bytes, data.ptr + len) == 1) &&
        EVP_CipherFinal_ex(ctx, tail, &n) == 1 && n == 0 &&
        (!encrypt || EVP_CIPHER_CTX_ctrl(ctx, EVP_CTRL_GCM_GET_TAG, (int)tag_bytes, out.ptr + len) == 1);
    EVP_CIPHER_CTX_free(ctx);
    if (!ok) OPENSSL_cleanse(out.ptr, out.len);
    return ok;
}
