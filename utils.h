#ifndef KVSS_UTILS_H
#define KVSS_UTILS_H

#include <stdint.h>

#include "conn.h"

#define UD_BITS_TYPE 8
#define UD_BITS_GEN 32

inline uint64_t ud_from_conn_type(const struct conn* c, uint8_t op) {
  return 
    ((uint64_t)c->gen << UD_BITS_GEN) | 
    ((uint64_t)c->conn_idx << UD_BITS_TYPE) | 
    op;
}

inline uint8_t ud_get_type(uint64_t ud) {
  return ud & 0xFF; // 8 bits, bits 0-8
}

inline uint32_t ud_get_conn_idx(uint64_t ud) {
  return (ud >> UD_BITS_TYPE) & 0XFFFFFF; // 24 bits, bits 8-32
}

inline uint32_t ud_get_gen(uint64_t ud) {
  return ud >> UD_BITS_GEN; // 32 bits, bits 32-64
}

struct io_uring_sqe* sqe_get(struct io_uring* ring);

#endif
