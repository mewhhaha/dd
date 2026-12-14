#pragma once
#include <stdint.h>
#include <stddef.h>

// Goose native foreign slice. Lengths count elements of the declared type.
// A native function must never retain a pointer after returning.
typedef struct {
    uint8_t *ptr;
    size_t len;
} Bytes;
