// The Goose scheduler transfers exclusive ownership of an encoder with
// each work item. No pointer into a caller's slice survives a call.
#include "bytes.h"
#include <brotli/encode.h>
#include <stdlib.h>
#include <zlib.h>
#include <zstd.h>

enum { BR = 1, ZSTD_CODEC, GZIP, DEFLATE };
typedef struct {
    int kind;
    union {
        BrotliEncoderState *br;
        ZSTD_CCtx *zs;
        z_stream z;
    };
} Encoder;

void dd_encoder_drop(int64_t handle) {
    Encoder *e = (Encoder *)handle;
    if (!e) return;
    if (e->kind == BR) BrotliEncoderDestroyInstance(e->br);
    else if (e->kind == ZSTD_CODEC) ZSTD_freeCCtx(e->zs);
    else deflateEnd(&e->z);
    free(e);
}

int64_t dd_encoder_new(int64_t kind) {
    Encoder *e = calloc(1, sizeof *e);
    if (!e) return 0;
    e->kind = kind;
    if (kind == BR) {
        e->br = BrotliEncoderCreateInstance(NULL, NULL, NULL);
        if (!e->br || !BrotliEncoderSetParameter(e->br, BROTLI_PARAM_QUALITY, 3) ||
            !BrotliEncoderSetParameter(e->br, BROTLI_PARAM_LGWIN, 20)) goto fail;
    } else if (kind == ZSTD_CODEC) {
        e->zs = ZSTD_createCCtx();
        if (!e->zs || ZSTD_isError(ZSTD_CCtx_setParameter(e->zs, ZSTD_c_compressionLevel, 2))) goto fail;
    } else if (kind == GZIP || kind == DEFLATE) {
        if (deflateInit2(&e->z, 2, Z_DEFLATED, kind == GZIP ? 31 : 15, 8, Z_DEFAULT_STRATEGY) != Z_OK) {
            free(e);
            return 0;
        }
    } else {
        free(e);
        return 0;
    }
    return (int64_t)e;
fail:
    dd_encoder_drop((int64_t)e);
    return 0;
}

// Flush every application chunk, including all pending output. A short
// destination is an error, never a successful partial representation.
int64_t dd_encoder_write(int64_t handle, Bytes input, Bytes output, int64_t finish) {
    Encoder *e = (Encoder *)handle;
    if (!e || input.len > UINT32_MAX || output.len > UINT32_MAX) return -1;
    if (e->kind == BR) {
        const uint8_t *src = input.ptr;
        uint8_t *dst = output.ptr;
        size_t in = input.len, out = output.len;
        BrotliEncoderOperation op = finish ? BROTLI_OPERATION_FINISH : BROTLI_OPERATION_FLUSH;
        do {
            if (!out || !BrotliEncoderCompressStream(e->br, op, &in, &src, &out, &dst, NULL)) return -1;
        } while (in || BrotliEncoderHasMoreOutput(e->br) || (finish && !BrotliEncoderIsFinished(e->br)));
        return output.len - out;
    }
    if (e->kind == ZSTD_CODEC) {
        ZSTD_inBuffer in = {input.ptr, input.len, 0};
        ZSTD_outBuffer out = {output.ptr, output.len, 0};
        size_t left;
        do {
            if (out.pos == out.size) return -1;
            left = ZSTD_compressStream2(e->zs, &out, &in, finish ? ZSTD_e_end : ZSTD_e_flush);
            if (ZSTD_isError(left)) return -1;
        } while (left || in.pos < in.size);
        return out.pos;
    }
    e->z.next_in = input.ptr;
    e->z.avail_in = input.len;
    e->z.next_out = output.ptr;
    e->z.avail_out = output.len;
    int rc = deflate(&e->z, finish ? Z_FINISH : Z_SYNC_FLUSH);
    e->z.next_in = NULL;
    e->z.next_out = NULL;
    if (e->z.avail_in || !e->z.avail_out || rc != (finish ? Z_STREAM_END : Z_OK)) return -1;
    return output.len - e->z.avail_out;
}
