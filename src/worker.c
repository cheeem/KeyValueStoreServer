#include <stdlib.h>
#include <stdio.h>
#include <string.h>
#include <unistd.h>
#include <errno.h>
#include <assert.h>
#include <sys/signalfd.h>
#include <liburing.h>

#include "worker.h"
#include "conn.h"
#include "utils.h"
#include "store.h"
#include "repl.h"
#include "wal.h"
#include "log.h"
#include "listener.h"

#define CLIENT_PORT 9000
#define ADMIN_PORT 10000
#define NODE_PORT 11000

#define CONNS_CAP 1024 // must be <= 2^24 to fit in ud bits
#define PATH_CAP 20
#define IO_URING_SQE_QUEUE_CAP 256
#define IO_URING_CQE_QUEUE_CAP (CONNS_CAP* 4)

static void worker_start_close(struct worker* w) {
  if(w->status & WKR_CLOSING) return;
  w->status |= WKR_CLOSING;

  for(int i = 0; i < SOCKETS_CAP; i++) {
    if((w->status & WKR_ACCEPT_ARMED(i)) == 0) continue;
    struct io_uring_sqe* sqe = sqe_get(&w->ring);
    if(sqe == NULL) continue;
    io_uring_prep_cancel64(sqe, ud_new(CQE_ACCEPT, i, 0), 0);
    io_uring_sqe_set_data64(sqe, CQE_NONE);
  }

  for(uint32_t i = 0; i < CONNS_CAP; i++) {
    struct conn* c = &w->conns[i];
    if((c->status & CONN_IN_USE) == 0) continue;

    if((c->status & CONN_WRITING) == 0) 
      conn_start_close(w, c);
    else 
      c->status &= ~CONN_KEEP_ALIVE; 
  }

  for(int i = 0; i < SHARDS_CAP; i++) {
    struct shard* s = w->shards[i];
    if(s == NULL) continue;
    s->wal.status |= WAL_WRITE_WANTED | WAL_FSYNC_WANTED;
    wal_pump(w, &s->wal, s->idx);
  }
  w->log.status |= LOG_WRITE_WANTED;
  log_pump(w);
}

static void worker_recycle_buf(struct worker* w, size_t recv_buf_idx) {
  uint8_t* recv_buf_ptr = w->bufs + recv_buf_idx* RECV_BUF_CAP;
  int mask = io_uring_buf_ring_mask(RECV_BUF_POOL_CAP);
  int offset = 0;
  io_uring_buf_ring_add(w->br, recv_buf_ptr, RECV_BUF_CAP, recv_buf_idx, mask, offset);
  io_uring_buf_ring_advance(w->br, 1);
}

static struct conn* worker_get_conn(struct worker* w, uint32_t conn_idx, uint32_t gen) {
  if(conn_idx >= CONNS_CAP) {
    return NULL;
  }
  struct conn* c = &w->conns[conn_idx];
  if((c->status & CONN_IN_USE) && (c->gen == gen)) {
    return c;
  }
  return NULL;
}

static void worker_on_accept(struct worker* w, int socket_idx, int res, uint32_t flags) {
  if((flags & IORING_CQE_F_MORE) == 0) {
    w->status &= ~WKR_ACCEPT_ARMED(socket_idx);
  }

  if(res >= CONNS_CAP) {
    w->status |= WKR_FATAL;
    return;
  }

  if(res >= 0) {
    w->conns_len++;
    struct conn* c = conn_init(w, res, socket_idx);
    if(w->status & WKR_CLOSING) {
      conn_start_close(w, c);
      return;
    }
    int result = conn_arm_recv(w, c);
    if(result < 0) conn_start_close(w, c);
    return;
  }

  switch(res) {
    case -ENFILE:
    case -EMFILE:
      w->status |= WKR_ACCEPT_PAUSED_ALL;
      break;
    case -EINTR:
    case -ECONNABORTED:
    case -ECANCELED:
      break;
    case -ENOMEM:
    case -ENOBUFS:
      // log warn accept
      break;
    default:
      // log error fatal accept
      w->status |= WKR_FATAL;
  }
}

static void worker_on_recv(struct worker* w, struct conn* c, int res, uint32_t flags) {
  int conn_not_stale = c != NULL;
  int multishot_terminated = (flags & IORING_CQE_F_MORE) == 0;
  if(conn_not_stale && multishot_terminated) {
    c->status &= ~CONN_RECV_ARMED;
    c->sqe_len--;
  }

  int buffer_consumed = flags & IORING_CQE_F_BUFFER;
  if(buffer_consumed) {
    size_t recv_buf_idx = (size_t)(flags >> IORING_CQE_BUFFER_SHIFT);
    if(conn_not_stale && res > 0 && ((c->status & CONN_CLOSING) == 0)) {
      uint8_t* recv_buf = w->bufs + recv_buf_idx* RECV_BUF_CAP;
      uint32_t peer = c->status & CONN_PEER;
      switch(peer) {
        case(PEER_CLIENT): conn_req(w, c, recv_buf, res);   break;
        case(PEER_NODE): repl_on_recv(w, c, recv_buf, res); break;
      }
    }
    worker_recycle_buf(w, recv_buf_idx);
  }
  
  if(c == NULL) return;
  
  // TODO: check if this should be done first
  if(c->status & CONN_CLOSING) {
    conn_advance_close(w, c);
    return;
  }

  // TODO: check if this should be checked first
  int eof = res == 0;
  int error = res < 0 && res != -ENOBUFS && res != -EINTR;
  if(eof && c->status & CONN_WRITING) {
    c->status &= ~CONN_KEEP_ALIVE;
    return;
  }
  if(eof || error) {
    conn_start_close(w, c);
    return;
  }

  // TODO: check if this should only exist in the main loop
  if((c->status & CONN_RECV_ARMED) == 0) {
    int result = conn_arm_recv(w, c);
    if(result < 0) conn_start_close(w, c);
  }

  // TODO: check if necessary
  conn_advance_close(w, c);

  // TODO: if applicable: goto label, worker_recycle_buf
}

static void worker_on_send(struct worker* w, struct conn* c, int res) {
  if(c == NULL) return;

  c->sqe_len--;

  if(c->status & CONN_CLOSING) {
    conn_advance_close(w, c);
    return;
  }

  int error = res < 0 && res != -EINTR;
  if(error) {
    conn_start_close(w, c);
    return;
  }

  if(res > 0) {
    c->resp_sent += res;
  }

  assert(c->resp_sent <= c->resp_len);
  int resp_not_fully_sent = c->resp_sent < c->resp_len;
  if(resp_not_fully_sent) {
    int result = conn_start_send(w, c);
    if(result < 0) conn_start_close(w, c);
    return;
  }

  int peer = c->status & CONN_PEER;
  // TODO: check if i should call if(peer == PEER_CLIENT) c->req_len = 0;
  c->resp_len = 0;
  c->resp_sent = 0;
  c->status &= ~CONN_WRITING;

  if(peer == PEER_NODE) repl_on_sent(w, c);

  if((c->status & CONN_KEEP_ALIVE) == 0) {
    conn_start_close(w, c);
  }
}

static void worker_on_cancel(struct worker* w, struct conn* c) {
  if(c != NULL) {
    c->sqe_len--;
    conn_advance_close(w, c);
  }
}

static void worker_on_close(struct worker* w, struct conn* c, int res) {
  if(c == NULL) return;
  if(res < 0) {
    // log warning "close_direct"
  }
  int peer = c->status & CONN_PEER;

  c->status &= ~CONN_IN_USE;
  c->gen++;
  w->conns_len--;
  w->status &= ~WKR_ACCEPT_PAUSED_ALL;

  if(peer == PEER_NODE) repl_on_conn_close(w, c);
} 

static void worker_on_timer(struct worker* w) {
  log_clock_update(&w->log);
  w->status &= ~WKR_TIMER_ARMED;

  w->log_ticks++;
  int log_write = w->log_ticks >= LOG_WRITE_TICKS;
  if(log_write) {
    w->log_ticks = 0;
    w->log.status |= LOG_WRITE_WANTED;
  }

  w->shard_ticks++;
  for(int i = 0; i < SHARDS_CAP; i++) {
    struct shard* s = w->shards[i];
    if(s == NULL) continue;
    struct wal* wal = &s->wal;
    int shard_write = ((w->shard_ticks+i) & (WAL_WRITE_TICKS-1)) == 0;
    int shard_flush = ((w->shard_ticks+i) & (WAL_FSYNC_TICKS-1)) == 0;
    if(shard_write) {
      wal->status |= WAL_WRITE_WANTED;
    }
    if(shard_flush) {
      wal->status |= WAL_FSYNC_WANTED;
    }
    wal_pump(w, wal, s->idx);
  }

  log_pump(w);
}

void worker_on_log_write(struct worker* w, int res) {
  struct log* log = &w->log;
  uint8_t flush_idx = (log->status & LOG_ACTIVE_IDX) ^ 1;

  if(res == -EINTR || res == -EAGAIN) {
    log_submit_write(w);
    return;
  }

  if(res <= 0) {
    log_error(&w->log);
    return;
  }

  log->flush_written += (uint32_t)res;
  int short_write = log->flush_written < log->lens[flush_idx];
  if(short_write) {
    log_submit_write(w);
    return;
  }

  log->lens[flush_idx] = 0;
  log->flush_written = 0;
  log->status &= ~LOG_WRITING;
}

static void worker_on_wal_write(struct worker* w, uint8_t shard_idx, int res) {
  if(shard_idx >= SHARDS_CAP) return;
  struct shard* s = w->shards[shard_idx];
  if(s == NULL) return;
  struct wal* wal = &s->wal;
  
  if(wal->status & WAL_FATAL) return;

  if(res == -EINTR || res == -EAGAIN) {
    wal_submit_write(w, wal, shard_idx);
    return;
  }

  if(res < 0) {
    wal_fatal(w, wal, res);
    return;
  }

  uint8_t flush_idx = (wal->status & WAL_ACTIVE_IDX) ^ 1;  
  wal->flush_written += (uint32_t)res;
  int short_write = wal->flush_written < wal->lens[flush_idx];
  if(short_write) {
    wal_submit_write(w, wal, shard_idx);
    return;
  }

  wal->file_offset += wal->lens[flush_idx];
  wal->lens[flush_idx] = 0;
  wal->status &= ~WAL_WRITING;
  wal->status |= WAL_UNSYNCED;
  wal_pump(w, wal, shard_idx);
}

static void worker_on_wal_fsync(struct worker* w, uint8_t shard_idx, int res) {
  if(shard_idx >= SHARDS_CAP) return;
  struct shard* s = w->shards[shard_idx];
  if(s == NULL) return;
  struct wal* wal = &s->wal;

  if(res < 0) {
    wal_fatal(w, wal, res);
    return;
  }

  wal->status &= ~(WAL_SYNCING | WAL_UNSYNCED);
  wal->durable_offset = wal->file_offset;

  repl_on_durable(w, s);
  wal_pump(w, wal, shard_idx);
}

static void worker_on_signal(struct worker* w, int res) {
  int invalid_siginfo = res != (int)sizeof(struct signalfd_siginfo);
  if(invalid_siginfo) { 
    w->status |= WKR_FATAL; 
    return; 
  }

  sigset_t set;
  sigemptyset(&set);
  sigaddset(&set, SIGINT);
  sigaddset(&set, SIGTERM);
  sigprocmask(SIG_UNBLOCK, &set, NULL);

  worker_start_close(w);
}

static void worker_cqe_handle(struct worker* w, uint64_t ud, int res, uint32_t flags) {
  uint8_t type = ud_get_type(ud);
  switch(type) {
    case CQE_TIMER:     worker_on_timer(w);                   return;
    case CQE_SIGNAL:    worker_on_signal(w, res);             return;
    case CQE_LOG_WRITE: worker_on_log_write(w, res);          return;
    case CQE_NONE:                                            return;
  }
  uint32_t idx = ud_get_idx(ud);
  uint32_t gen = ud_get_gen(ud);
  switch(type) {
    case CQE_ACCEPT:    worker_on_accept(w, idx, res, flags); return;
    case CQE_WAL_WRITE: worker_on_wal_write(w, idx, res);     return;
    case CQE_WAL_FSYNC: worker_on_wal_fsync(w, idx, res);     return;
  }
  struct conn* c = worker_get_conn(w, idx, gen);
  switch(type) {
    case CQE_RECV:      worker_on_recv(w, c, res, flags);     return;
    case CQE_SEND:      worker_on_send(w, c, res);            return;
    case CQE_CANCEL:    worker_on_cancel(w, c);               return;
    case CQE_CLOSE:     worker_on_close(w, c, res);           return;
    // case CQE_REPL_WRITE: 
    case CQE_REPL_READ:     repl_on_read(w, c, res);          return;
    case CQE_REPL_CONNECT:  repl_on_connect(w, c);            return;
    // case CQE_META_WRITE:
  }
}

static void worker_arm_accept(struct worker* w, int socket_idx) {
  struct io_uring_sqe* sqe = sqe_get(&w->ring);
  if(sqe == NULL) return; // retry
  int fd = w->socket_fds[socket_idx];
  io_uring_prep_multishot_accept_direct(sqe, fd, NULL, NULL, 0);
  io_uring_sqe_set_data64(sqe, ud_new(CQE_ACCEPT, socket_idx, 0));
  w->status |= WKR_ACCEPT_ARMED(socket_idx);
}

static void worker_arm_timer(struct worker* w) {
  struct io_uring_sqe* sqe = sqe_get(&w->ring);
  if(sqe == NULL) return;

  io_uring_prep_timeout(sqe, &w->tick_ts, 0, 0);
  io_uring_sqe_set_data64(sqe, CQE_TIMER);
  w->status |= WKR_TIMER_ARMED;
}

static void worker_arm_signal(struct worker* w) {
  struct io_uring_sqe* sqe = sqe_get(&w->ring);
  if(sqe == NULL) { 
    w->status |= WKR_FATAL; 
    return; 
  }
  io_uring_prep_read(sqe, w->signal_fd, &w->sig_info, sizeof w->sig_info, 0);
  io_uring_sqe_set_data64(sqe, CQE_SIGNAL);
}

void* worker_main(void* arg) {
  (void)arg; // temp

  int result, error;
  struct worker w;
  struct io_uring_params p;

  memset(&w, 0, sizeof(struct worker));
  crc32c_init();
  // TODO: arg should be hosted array, memset here

  // TODO: create a helper for this
  sigset_t set;
  sigemptyset(&set);
  sigaddset(&set, SIGINT);
  sigaddset(&set, SIGTERM);
  result = sigprocmask(SIG_BLOCK, &set, NULL);
  if(result < 0) return NULL;
  w.signal_fd = signalfd(-1, &set, SFD_NONBLOCK | SFD_CLOEXEC);
  if(w.signal_fd < 0) return NULL;

  // TODO: create a helper for this
  memset(&p, 0, sizeof(struct io_uring_params));
  p.cq_entries = IO_URING_CQE_QUEUE_CAP;
  p.flags = 
    IORING_SETUP_SINGLE_ISSUER | 
    IORING_SETUP_DEFER_TASKRUN | 
    IORING_SETUP_CQSIZE;

  result = io_uring_queue_init_params(IO_URING_SQE_QUEUE_CAP, &w.ring, &p);
  if(result < 0) goto error_signal;

  result = io_uring_register_files_sparse(&w.ring, CONNS_CAP);
  if(result < 0) goto error_uring;

  w.conns = calloc(CONNS_CAP, sizeof(struct conn));
  if(w.conns == NULL) goto error_uring;

  w.bufs = aligned_alloc(4096, (size_t)RECV_BUF_POOL_CAP* RECV_BUF_CAP);
  if(w.bufs == NULL) goto error_conns;

  w.br = io_uring_setup_buf_ring(&w.ring, RECV_BUF_POOL_CAP, RECV_BUF_GROUP, 0, &error);
  if(w.br == NULL) goto error_bufs;

  int mask = io_uring_buf_ring_mask(RECV_BUF_POOL_CAP);
  for(size_t i = 0; i < RECV_BUF_POOL_CAP; i++) {
    uint8_t* buf = w.bufs + i* RECV_BUF_CAP;
    io_uring_buf_ring_add(w.br, buf, RECV_BUF_CAP, i, mask, i);
  }
  io_uring_buf_ring_advance(w.br, RECV_BUF_POOL_CAP);
  
  // TODO: replace with hosted loop
  // TODO: store shards directly in worker struct??
  struct shard* shards = calloc(SHARDS_CAP, sizeof(struct shard));
  if(shards == NULL) goto error_br;

  char path[PATH_CAP];
  uint8_t shard_idx = 0;
  for(; shard_idx < SHARDS_CAP; shard_idx++) { // temp loop
    struct shard* s = shards + shard_idx;
    result = store_init(&s->store);
    if(result < 0) goto error_shard;
    snprintf(path, PATH_CAP, "shard%u.wal", shard_idx);
    result = wal_init(&s->wal, &s->store, path, ".");
    if(result < 0) {
      store_free(&s->store);
      goto error_shard;
    }
    s->idx = shard_idx;
    s->conn_idx = -1;
    s->status = 0;
    w.shards[shard_idx] = s;
  }

  result = log_init(&w.log, ".log");
  if(result < 0) goto error_shard;

  memset(w.socket_fds, -1, sizeof(int) * SOCKETS_CAP);
  w.socket_fds[PEER_CLIENT] = listener_init(CLIENT_PORT, SOMAXCONN);
  if(w.socket_fds[PEER_CLIENT] == -1) goto error_log;

  w.tick_ts.tv_sec = 0;
  w.tick_ts.tv_nsec = TICK_NS;
  worker_arm_signal(&w);

  while(1) {
    if(w.status & WKR_FATAL) break;

    // TODO: create helper function
    if((w.status & WKR_CLOSING) && (w.conns_len == 0) && log_drained(&w.log)) {
      int wals_drained = 1;
      for(int i = 0; i < SHARDS_CAP; i++) {
        struct shard* s = w.shards[i];
        if(s == NULL) continue;
        wals_drained &= wal_drained(&s->wal);
      }
      if(wals_drained) break;
    }

    if((w.status & WKR_TIMER_ARMED) == 0) {
      worker_arm_timer(&w);
    }

    // TODO: throw into own function?
    // TODO: hold an incrementing list to avoid iterating over every conn
    if(w.status & WKR_CLOSE_REMAINING) {
      w.status &= ~WKR_CLOSE_REMAINING;
      for(uint32_t i = 0; i < CONNS_CAP; i++) {
        if(w.conns[i].status & CONN_IN_USE) {
          conn_advance_close(&w, &w.conns[i]);
        }
      }
    }

    for(int i = 0; i < SOCKETS_CAP; i++) {
      int open = w.socket_fds[i] >= 0;
      int mask = WKR_ACCEPT_ARMED(i) | WKR_ACCEPT_PAUSED(i) | WKR_CLOSING;
      if(open && (w.status & mask) == 0) {
        worker_arm_accept(&w, i);
      }
    }

    result = io_uring_submit_and_wait(&w.ring, 1);
    if(result == -EINTR) continue;
    if(result < 0 && result != -EAGAIN && result != -EBUSY) {
      // log error submit and wait
      break;
    }

    uint32_t head; 
    uint32_t cqe_len = 0;
    struct io_uring_cqe* cqe;
    io_uring_for_each_cqe(&w.ring, head, cqe) {
      worker_cqe_handle(&w, cqe->user_data, cqe->res, cqe->flags);
      cqe_len++;
    }
    io_uring_cq_advance(&w.ring, cqe_len);
  }

  for(int i = 0; i < SOCKETS_CAP; i++) {
    if(w.socket_fds[i] >= 0) {
      close(w.socket_fds[i]);
    }
  }
error_log:
  log_close(&w.log);
error_shard:
  for(uint8_t i = 0; i < shard_idx; i++) {
    struct shard* s = w.shards[i];
    if(s == NULL) continue;
    wal_close(&s->wal);
    store_free(&s->store);
  }
  free(shards);
error_br:
  io_uring_free_buf_ring(&w.ring, w.br, RECV_BUF_POOL_CAP, RECV_BUF_GROUP);
error_bufs:
  free(w.bufs);
error_conns:
  free(w.conns);
error_uring:
  io_uring_queue_exit(&w.ring);
error_signal:
  close(w.signal_fd);
  return NULL;
}

