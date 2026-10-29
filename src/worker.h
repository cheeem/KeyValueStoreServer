#ifndef KVSS_WORKER_H
#define KVSS_WORKER_H

#include <stdint.h>
#include <sys/signalfd.h>
#include <linux/time_types.h>
#include <liburing.h>

#include "store.h"
#include "wal.h"
#include "log.h"

#define RECV_BUF_GROUP 0
#define RECV_BUF_POOL_CAP 1024
#define RECV_BUF_CAP 4096

#define LOG_WRITE_TICKS 20
#define WAL_WRITE_TICKS 1
#define WAL_FSYNC_TICKS 20
#define TICK_NS (5 * 1000 * 1000)

struct worker {
  struct io_uring ring;
  struct shard shard;
  struct wal wal;
  struct log log;
  struct __kernel_timespec tick_ts;
  struct signalfd_siginfo sig_info;
  struct conn *conns;
  struct io_uring_buf_ring *br;
  uint8_t* bufs;
  uint32_t conns_len;
  uint32_t idx;
  uint32_t status;
  int socket_fd;
  int signal_fd;
  uint16_t log_write_ticks;
  uint16_t wal_write_ticks;
  uint16_t wal_flush_ticks;
};

struct conn;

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
  CQE_LOG_WRITE,
  CQE_WAL_WRITE,
  CQE_WAL_FSYNC,
  CQE_SIGNAL
};

void* worker_main(void* arg);

#endif
