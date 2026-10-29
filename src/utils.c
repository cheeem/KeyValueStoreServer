#include <stdint.h>
#include <liburing.h>

#include "utils.h"

extern uint64_t ud_from_conn_type(const struct conn* c, uint8_t op);
extern uint8_t ud_get_type(uint64_t ud);
extern uint32_t ud_get_conn_idx(uint64_t ud);
extern uint32_t ud_get_gen(uint64_t ud);

struct io_uring_sqe* sqe_get(struct io_uring* ring) {
  struct io_uring_sqe* sqe = io_uring_get_sqe(ring);
  int sqe_full = sqe == NULL;
  if(sqe_full) {
    io_uring_submit(ring);        // flush
    sqe = io_uring_get_sqe(ring); // retry
  }
  return sqe;
}

