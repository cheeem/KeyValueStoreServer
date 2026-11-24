#include <stdint.h>
#include <string.h>
#include <errno.h>
#include <arpa/inet.h>
#include <liburing.h>

#include "worker.h"
#include "conn.h"
#include "utils.h"
#include "wal.h"
#include "repl.h"

int addr_make(struct sockaddr_in* addr, const char* ip, uint32_t port) {
  memset(addr, 0, sizeof(*addr));
  addr->sin_family = AF_INET;
  addr->sin_port = htons((uint16_t)port);
  return 
    inet_pton(AF_INET, ip, &addr->sin_addr) == 1 && 
    port > 0 && 
    port < 65536 ? 0 : -1;
}

void repl_drop_link(struct worker* w, struct shard* s) {
  if(s->conn_idx < 0) return;
  conn_start_close(w, &w->conns[s->conn_idx]);
}

void repl_on_conn_close(struct worker* w, struct conn* c) {
  uint8_t shard_idx;
  if(shard_idx >= SHARDS_CAP) goto end;
  struct shard* s = w->shards[shard_idx];
  if(s == NULL) goto end;
  if(s->conn_idx != c->conn_idx) goto end;
  s->conn_idx = -1;
  int redial = (c->status & CONN_REPL_REPLICA) && (s->status & SHARD_FOLLOWING);
  if(redial) s->dial_wait = REPL_DIAL_WAIT_TICKS;
end:
  c->req_len = 0;
}

void repl_dial(struct worker* w, struct shard* s) {
  struct io_uring_sqe* sqe = sqe_get(&w->ring);
  if(sqe == NULL) return;

  io_uring_prep_socket_direct_alloc(sqe, AF_INET, SOCK_STREAM, 0, 0);
  io_uring_sqe_set_data64(sqe, ud_new(CQE_REPL_SOCKET, s->idx, 0));
  s->status |= SHARD_DIALING;
}

void repl_on_socket(struct worker* w, uint32_t shard_idx, int res) {
  if(shard_idx >= SHARDS_CAP) return;
  struct shard* s = w->shards[shard_idx];
  if(s == NULL) return;
  s->status &= ~SHARD_DIALING;

  int failed = res < 0 || res >= CONNS_CAP;
  if(failed) {
    s->dial_wait = REPL_DIAL_WAIT_TICKS;
    return;
  }

  w->conns_len++;
  struct conn* c = conn_init(w, (uint32_t)res, PEER_NODE);
  c->status |= CONN_REPL_REPLICA;
  c->shard_idx = s->idx;
  s->conn_idx = (int16_t)res;

  int stop = (w->status & WKR_CLOSING) || (s->status & SHARD_FOLLOWING) == 0;
  if(stop) {
    conn_start_close(w, c);
    return;
  }

  struct io_uring_sqe* sqe = sqe_get(&w->ring);
  if(sqe == NULL) {
    conn_start_close(w, c);
    return;
  }

  io_uring_prep_connect(sqe, res, (struct sockaddr*)&s->follow_addr, sizeof(s->follow_addr));
  sqe->flags |= IOSQE_FIXED_FILE;
  io_uring_sqe_set_data64(sqe, ud_new(CQE_REPL_CONNECT, c->conn_idx, c->gen));
  c->sqe_len++;
}

void repl_on_connect(struct worker* w, struct conn* c, int res) {
  int result;

  if(c == NULL) return;
  c->sqe_len--;

  if(c->status & CONN_CLOSING) {
    conn_advance_close(w, c);
    return;
  }

  if(c->shard_idx >= SHARDS_CAP) goto close;
  struct shard* s = w->shards[shard_idx];
  if(res < 0 || s == NULL) goto close;

  int result = conn_arm_recv(w, c); 
  if(result < 0) goto close;

  // hello
  uint16_t shard_id = s->idx;
  uint64_t offset = wal_end_offset(&s->wal);
  memcpy(c->resp_buf, &shard_id, sizeof(shard_id));
  memcpy(c->resp_buf + sizeof(shard_id), &offset, sizeof(offset));

  c->req_len = 0;
  c->repl_acked = s->wal.durable_offset;
  c->resp_ptr = c->resp_buf;
  c->resp_len = REPL_HELLO_LEN;
  c->resp_sent = 0;
  int result = conn_start_send(w, c);
  if(result < 0) goto close;

  return;
close:
  conn_start_close(w, c);
}

static void replica_ack(struct worker* w, struct conn* c, struct shard* s) {
  uint64_t durable = s->wal.durable_offset;
  if(durable <= c->repl_acked) {
    c->status &= ~CONN_ACK_PENDING;
    return;
  }

  if(c->status & CONN_WRITING) {
    c->status |= CONN_ACK_PENDING; 
    return;
  }

  c->status &= ~CONN_ACK_PENDING;
  c->repl_acked = durable;
  memcpy(c->resp_buf, &durable, sizeof(durable));
  c->resp_ptr = c->resp_buf;
  c->resp_len = REPL_ACK_LEN;
  c->resp_sent = 0;
  int result = conn_start_send(w, c);
  if(result < 0) conn_start_close(w, c);
}

static int replica_take_record(struct shard* s, const uint8_t* rec, size_t rec_len) {
  int result = wal_replay(&s->store, rec, rec_len);
  if(result != REPLAY_MORE) return -1;
  return wal_append_buf(&s->wal, rec, (uint32_t)rec_len); // wal_append()?
}

static void replica_on_recv(struct worker* w, struct conn* c, const uint8_t* data, uint32_t len) {
  uint8_t shard_idx = c->shard_idx;
  if(shard_idx >= SHARDS_CAP) goto close;
  struct shard* s = w->shard[shard_idx];
  int not_replica = s == NULL || (s->status & SHARD_REPLICA) == 0;
  if(not_replica) goto close;

  // handshake [status][offset]
  if((c->status & CONN_REPL_STREAMING) == 0) {
    uint32_t take = REPL_REPLY_LEN - c->req_len;
    if(take > len) take = len;
    memcpy(c->req_buf + c->req_len, data, take);
    c->req_len += take;
    data += take;
    len -= take;
    if(c->req_len < REPL_REPLY_LEN) return;
    c->req_len = 0;

    uint8_t status;
    uint64_t offset;
    memcpy(&status, c->req_buf, sizeof(status));
    memcpy(&offset, c->req_buf + sizeof(status), sizeof(offset));

    if(status == REPL_DIVERGED) {
      s->status |= SHARD_REBUILD;
      s->rebuild_offset = offset;
      goto close;
    }
    int refused = status != REPL_OK || offset != wal_end_offset(&s->wal);
    if(refused) goto close;
    c->status |= CONN_REPL_STREAMING;
    if(len == 0) return;
  }

  if((uint64_t)len + c->req_len > wal_room(&s->wal)) {
    wal_pump(w, &s->wal, s->idx);
    goto close;
  }

  size_t pos = 0;

  // finish and replay leftover partial record in req buf
  while(c->req_len > 0 && pos < len) {
    int rec_len = wal_record_len(c->req_buf, c->req_len);
    if(rec_len < 0) goto close;

    size_t want = rec_len == 0 ? WAL_HEADER_LEN : (size_t)rec_len;
    size_t take = want - c->req_len;
    if(take > len - pos) take = len - pos;
    memcpy(c->req_buf + c->req_len, data + pos, take);
    c->req_len += (uint32_t)take;
    pos += take;

    int record_complete = rec_len > 0 && c->req_len == (uint32_t)rec_len;
    if(record_complete) {
      int result = replica_take_record(s, c->req_buf, (size_t)rec_len);
      if(result < 0) goto close;
      c->req_len = 0;
    }
  }

  // replay records, direct from recv buf
  if(c->req_len == 0 && pos < len) {
    size_t consumed = 0;
    int result = wal_replay_buf(&s->store, data + pos, len - pos, &consumed);
    int append_failed =
      consumed > 0 &&
      wal_append_buf(&s->wal, data + pos, (uint32_t)consumed) < 0;
    if(result != REPLAY_MORE || append_failed) goto close;
    pos += consumed;

    // move remaining partial records to req buf
    size_t tail = len - pos;
    memcpy(c->req_buf, data + pos, tail);
    c->req_len = (uint32_t)tail;
  }

  s->wal.status |= WAL_WRITE_WANTED | WAL_FSYNC_WANTED;
  wal_pump(w, &s->wal, s->idx);
  return;
close:
  conn_start_close(w, c);
}

static void primary_reply(struct worker* w, struct conn* c, uint8_t status, uint64_t offset) {
  memcpy(c->resp_buf, &status, sizeof(status));
  memcpy(c->resp_buf + sizeof(status), &offset, sizeof(offset));
  c->resp_ptr = c->resp_buf;
  c->resp_len = REPL_REPLY_LEN;
  c->resp_sent = 0;
  if(status != REPL_OK) c->status &= ~CONN_KEEP_ALIVE;
  int result = conn_start_send(w, c);
  if(result < 0) conn_start_close(w, c);
}

static void primary_pump(struct worker* w, struct conn* c) {
  int ready =
    (c->status & CONN_REPL_STREAMING) &&
    ((c->status & (CONN_WRITING | CONN_REPL_READING | CONN_CLOSING)) == 0);
  if(ready == 0) return;

  uint8_t shard_idx = c->shard_idx;
  if(shard_idx >= SHARDS_CAP) return;
  struct shard* s = w->shards[shard_idx];
  if(s == NULL) return;

  uint64_t limit = s->wal.durable_offset;
  int caught_up = c->repl_offset >= limit;
  int window_full = c->repl_offset - c->repl_acked >= REPL_WINDOW;
  if(caught_up || window_full) return;

  uint64_t remaining = limit - c->repl_offset;
  uint32_t len = remaining < RESP_BUF_CAP ? (uint32_t)remaining : RESP_BUF_CAP;

  struct io_uring_sqe* sqe = sqe_get(&w->ring);
  if(sqe == NULL) return;

  io_uring_prep_read(sqe, s->wal.fd, c->resp_buf, len, c->repl_offset);
  io_uring_sqe_set_data64(sqe, ud_new(CQE_REPL_READ, c->conn_idx, c->gen));
  c->status |= CONN_REPL_READING;
  c->sqe_len++;
}

void repl_on_read(struct worker* w, struct conn* c, int res) {
  if(c == NULL) return;
  c->sqe_len--;
  c->status &= ~CONN_REPL_READING;

  if(c->status & CONN_CLOSING) {
    conn_advance_close(w, c);
    return;
  }

  if(res == -EINTR || res == -EAGAIN) {
    primary_pump(w, c);
    return;
  }

  if(res <= 0) {
    conn_start_close(w, c);
    return;
  }

  c->resp_ptr = c->resp_buf;
  c->resp_len = (uint32_t)res;
  c->resp_sent = 0;
  c->repl_offset += (uint64_t)res;
  int result = conn_start_send(w, c);
  if(result < 0) conn_start_close(w, c);
}

static void primary_on_recv(struct worker* w, struct conn* c, const uint8_t* data, uint32_t len) {
  if((c->status & CONN_KEEP_ALIVE) == 0) return;

  int overflow = len > REQ_BUF_CAP - c->req_len;
  if(overflow) {
    conn_start_close(w, c);
    return;
  }
  memcpy(c->req_buf + c->req_len, data, len);
  c->req_len += len;

  uint32_t pos = 0;

  if((c->status & CONN_REPL_STREAMING) == 0) {
    int hello_incomplete = c->req_len < REPL_HELLO_LEN;
    if(hello_incomplete) return;

    uint16_t shard_id;
    uint64_t offset;
    memcpy(&shard_id, c->req_buf, sizeof(shard_id));
    memcpy(&offset, c->req_buf + sizeof(shard_id), sizeof(offset));
    pos = REPL_HELLO_LEN;

    struct shard* s = shard_id < SHARDS_CAP ? w->shards[shard_id] : NULL;
    uint8_t status = REPL_OK;
    uint64_t start = offset;
    if(s == NULL || (s->status & SHARD_REPLICA)) {
      status = REPL_REFUSED;
    } else if(offset > s->wal.durable_offset) {
      status = REPL_DIVERGED;
      start = s->wal.durable_offset;
    }

    if(status != REPL_OK) {
      c->req_len = 0;
      primary_reply(w, c, status, start);
      return;
    }

    // newest hello wins: a half-dead old conn must not block a reconnecting replica
    int has_old = s->conn_idx >= 0 && s->conn_idx != (int16_t)c->conn_idx;
    if(has_old) conn_start_close(w, &w->conns[s->conn_idx]);

    c->shard_idx = (uint8_t)shard_id;
    c->repl_offset = start;
    c->repl_acked = start;
    c->status |= CONN_REPL_STREAMING;
    s->conn_idx = (int16_t)c->conn_idx;
    primary_reply(w, c, REPL_OK, start);
  }

  while(c->req_len - pos >= REPL_ACK_LEN) {
    uint64_t acked;
    memcpy(&acked, c->req_buf + pos, sizeof(acked));
    pos += REPL_ACK_LEN;

    int invalid_ack = acked < c->repl_acked || acked > c->repl_offset;
    if(invalid_ack) {
      conn_start_close(w, c);
      return;
    }
    c->repl_acked = acked;
  }

  memmove(c->req_buf, c->req_buf + pos, c->req_len - pos);
  c->req_len -= pos;
  primary_pump(w, c);
}

void repl_on_recv(struct worker* w, struct conn* c, const uint8_t* data, uint32_t len) {
  if(c->status & CONN_REPL_REPLICA)
    replica_on_recv(w, c, data, len);
  else 
    primary_on_recv(w, c, data, len);
}

void repl_on_sent(struct worker* w, struct conn* c) {
  if(c->status & CONN_REPL_REPLICA) {
    uint8_t shard_idx = c->shard_idx;
    if(shard_idx >= SHARDS_CAP) return;
    struct shard* s = w->shards[shard_idx];
    if(s != NULL) replica_ack(w, c, s);
    return;
  }
  primary_pump(w, c);
}

void repl_on_durable(struct worker* w, struct shard* s) {
  if(s->conn_idx < 0) return;
  struct conn* c = &w->conns[s->conn_idx];
  int unusable = ((c->status & CONN_IN_USE) == 0) || (c->status & CONN_CLOSING);
  if(unusable) return;
  if(c->status & CONN_REPL_REPLICA) replica_ack(w, c, s);
  else primary_pump(w, c);
}

