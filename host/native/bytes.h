#pragma once
#include <stdint.h>
#include <stddef.h>

// Borrowed Wasm memory. The linker checks every range before the call.
// A native function must never retain a pointer after returning.
typedef struct {
    uint8_t *ptr;
    size_t len;
} Bytes;
