#pragma once

#include <stdint.h>
#include <liburing.h>

#define UD_BITS_TYPE 8
#define UD_BITS_GEN 32

inline uint64_t ud_new(uint8_t op, uint32_t idx, uint32_t gen) {
  return 
    ((uint64_t)gen << UD_BITS_GEN) | 
    ((uint64_t)idx << UD_BITS_TYPE) | 
    op;
}

inline uint8_t ud_get_type(uint64_t ud) {
  return ud & 0xFF; // 8 bits, bits 0-8
}

inline uint32_t ud_get_idx(uint64_t ud) {
  return (ud >> UD_BITS_TYPE) & 0XFFFFFF; // 24 bits, bits 8-32
}

inline uint32_t ud_get_gen(uint64_t ud) {
  return ud >> UD_BITS_GEN; // 32 bits, bits 32-64
}

struct io_uring_sqe* sqe_get(struct io_uring* ring);
