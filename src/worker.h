#pragma once

#include <stdint.h>
#include <sys/signalfd.h>
#include <linux/time_types.h>
#include <arpa/inet.h>
#include <liburing.h>

#define CONNS_CAP 1024 // must be <= 2^24 to fit in ud bits
#define SHARDS_CAP 100
#define SOCKETS_CAP 3

#define RECV_BUF_GROUP 0
#define RECV_BUF_POOL_CAP 1024
#define RECV_BUF_CAP 4096

#define LOG_WRITE_TICKS 32
#define WAL_WRITE_TICKS 2
#define WAL_FSYNC_TICKS 32
#define TICK_NS (5 * 1000 * 1000)

#include "store.h"
#include "wal.h"
#include "log.h"

struct conn;

struct shard {
  struct store store;
  struct wal wal;
  struct sockaddr_in follow_addr;
  uint64_t rebuild_offset;
  uint32_t status;
  uint16_t dial_wait;
  int16_t conn_idx;
  uint8_t idx;
};

struct config {
  struct sockaddr_in client_ip;
  struct sockaddr_in admin_ip;
  struct sockaddr_in node_ip;
  uint8_t role[SHARDS_CAP];
  uint8_t wipe[SHARDS_CAP];
  struct sockaddr_in follow[SHARDS_CAP];
};

struct worker {
  struct io_uring ring;
  struct log log;
  struct __kernel_timespec tick_ts;
  struct signalfd_siginfo sig_info;
  struct conn *conns;
  struct io_uring_buf_ring *br;
  uint8_t* bufs;
  uint32_t map_gen;
  uint32_t conns_len;
  uint32_t status;
  int socket_fds[SOCKETS_CAP];
  int signal_fd;
  uint16_t log_ticks;
  uint16_t shard_ticks;
  struct shard* shards[SHARDS_CAP];
};

#define WKR_ACCEPT_ARMED(i) (1 << (i))
#define WKR_ACCEPT_PAUSED(i) (1 << (SOCKETS_CAP+(i)))

enum worker_status_mask {
  WKR_ACCEPT_ARMED_ALL    = ((1 << SOCKETS_CAP)-1),
  WKR_ACCEPT_PAUSED_ALL   = (((1 << SOCKETS_CAP)-1) << SOCKETS_CAP),
  WKR_FATAL               = (1 << (SOCKETS_CAP * 2)),
  WKR_CLOSING             = (1 << (SOCKETS_CAP * 2 + 1)),
  WKR_TIMER_ARMED         = (1 << (SOCKETS_CAP * 2 + 2)),
  WKR_CLOSE_REMAINING     = (1 << (SOCKETS_CAP * 2 + 3))
};

enum shard_status_mask {
  SHARD_REPLICA   = 1,
  SHARD_PAUSED    = (1 << 1),
  SHARD_FOLLOWING = (1 << 2),
  SHARD_DIALING   = (1 << 3), 
  SHARD_REBUILD   = (1 << 4),
  SHARD_DROP      = (1 << 5)
};

enum shard_role {
  SHARD_ROLE_NONE = 0,
  SHARD_ROLE_PRIMARY = 1,
  SHARD_ROLE_REPLICA = 2 
};

enum peer { // listeners, connections
  PEER_CLIENT  = 0,
  PEER_ADMIN   = 1,
  PEER_NODE    = 2,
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
  CQE_REPL_SOCKET,
  CQE_REPL_CONNECT,
  CQE_REPL_READ,
  CQE_SIGNAL
};

struct shard* worker_shard_open(struct worker* w, uint32_t idx);
void worker_shard_unlink(uint32_t idx);
void worker_state_save(const struct worker* w);
void* worker_main(void* arg);
