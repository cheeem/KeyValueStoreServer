#include <liburing.h>

#include "utils.h"

extern inline uint64_t ud_new(uint8_t op, uint32_t idx, uint32_t gen);
extern inline uint8_t ud_get_type(uint64_t ud);
extern inline uint32_t ud_get_idx(uint64_t ud);
extern inline uint32_t ud_get_gen(uint64_t ud);

struct io_uring_sqe* sqe_get(struct io_uring* ring) {
  struct io_uring_sqe* sqe = io_uring_get_sqe(ring);
  int sqe_full = sqe == NULL;
  if(sqe_full) {
    io_uring_submit(ring);        // flush
    sqe = io_uring_get_sqe(ring); // retry
  }
  return sqe;
}

