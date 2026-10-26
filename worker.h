#ifndef KVSS_WORKER_H
#define KVSS_WORKER_H

#include <stdint.h>
#include <liburing.h>

#include "store.h"
struct conn;

struct worker {
  struct io_uring ring;
  struct shard shard;
  struct conn *conns;
  struct io_uring_buf_ring *br;
  uint8_t* bufs;
  uint32_t conns_len;
  uint32_t idx;
  uint32_t status;
  int socket_fd;
};

enum worker_status_mask {
  WKR_FATAL             = 1,
  WKR_CLOSING           = (1 << 1),
  WKR_ACCEPT_ARMED      = (1 << 2),
  WKR_ACCEPT_PAUSED     = (1 << 3),
  WKR_TIMER_ARMED       = (1 << 4),
  WKR_CLOSE_REMAINING   = (1 << 5)
};

enum cqe_op_type {
  CQE_NONE,
  CQE_ACCEPT,
  CQE_RECV,
  CQE_SEND,
  CQE_CANCEL,
  CQE_CLOSE,
  CQE_TIMER,
  CQE_MSG
};

void* worker_main(void* arg);

#endif
