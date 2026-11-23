#include <stdint.h>
#include <string.h>

#include "worker.h"
#include "conn.h"
#include "utils.h"
#include "wal.h"
#include "repl.h"

#define REPL_HELLO_LEN (sizeof(uint16_t) + sizeof(uint64_t))
#define REPL_ACK_LEN sizeof(uint64_t)
#define REPL_WINDOW (1024u * 1024)

static struct shard* repl_shard(struct worker* w, struct conn* c) {
  return c->shard_idx < SHARDS_CAP ? w->shards[c->shard_idx] : NULL;
}

void repl_on_conn_close(struct worker* w, struct conn* c) {
  struct shard* s = repl_shard(w, c);
  if(s != NULL && s->conn_idx == (int32_t)c->conn_idx) {
    s->conn_idx = -1;
  }
  c->req_len = 0;
}

void repl_on_connect(struct worker* w, struct conn* c) {
  uint8_t shard_idx = c->shard_idx;
  struct shard* s = w->shards[shard_idx];
  uint64_t offset = wal_end_offset(&s->wal);
  memcpy(c->resp_buf, &shard_idx, sizeof(shard_idx));
  memcpy(c->resp_buf + sizeof(shard_idx), &offset, sizeof(offset));

  c->status |= CONN_REPL_RECEIVER;
  c->shard_idx = shard_idx;
  c->req_len = 0;
  c->repl_acked = s->wal.durable_offset;
  s->conn_idx = (int32_t)c->conn_idx;

  c->resp_ptr = c->resp_buf;
  c->resp_len = (uint32_t)REPL_HELLO_LEN;
  c->resp_sent = 0;
  int result = conn_start_send(w, c);
  if(result < 0) conn_start_close(w, c);
}

static void receiver_ack(struct worker* w, struct conn* c, struct shard* s) {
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
  c->resp_len = (uint32_t)REPL_ACK_LEN;
  c->resp_sent = 0;
  int result = conn_start_send(w, c);
  if(result < 0) conn_start_close(w, c);
}

static int receiver_take_record(struct shard* s, const uint8_t* rec, size_t rec_len) {
  int result = wal_replay(&s->store, rec, rec_len);
  if(result != REPLAY_MORE) return -1;
  return wal_append_buf(&s->wal, rec, (uint32_t)rec_len);
}

static void receiver_on_recv(struct worker* w, struct conn* c, const uint8_t* data, uint32_t len) {
  struct shard* s = repl_shard(w, c);
  if(s == NULL || ((s->status & SHARD_REPLICA) == 0)) {
    conn_start_close(w, c);
    return;
  }

  if(len + c->req_len > wal_room(&s->wal)) {
    wal_pump(w, &s->wal, s->idx);
    conn_start_close(w, c);
    return;
  }

  size_t pos = 0;

  while(c->req_len > 0 && pos < len) {
    int rec_len = wal_record_len(c->req_buf, c->req_len);
    if(rec_len < 0) {
      conn_start_close(w, c);
      return;
    }

    size_t want = rec_len == 0 ? WAL_HEADER_LEN : (size_t)rec_len;
    size_t take = want - c->req_len;
    if(take > len - pos) take = len - pos;
    memcpy(c->req_buf + c->req_len, data + pos, take);
    c->req_len += (uint32_t)take;
    pos += take;

    int record_complete = rec_len > 0 && c->req_len == (uint32_t)rec_len;
    if(record_complete) {
      if(receiver_take_record(s, c->req_buf, (size_t)rec_len) < 0) {
        conn_start_close(w, c);
        return;
      }
      c->req_len = 0;
    }
  }

  if(c->req_len == 0 && pos < len) {
    size_t consumed = 0;
    int result = wal_replay_buf(&s->store, data + pos, len - pos, &consumed);
    int append_failed = 
      consumed > 0 && 
      wal_append_buf(&s->wal, data + pos, (uint32_t)consumed) < 0;
    if(result != REPLAY_MORE || append_failed) {
      conn_start_close(w, c);
      return;
    }
    pos += consumed;

    size_t tail = len - pos;
    memcpy(c->req_buf, data + pos, tail);
    c->req_len = (uint32_t)tail;
  }

  s->wal.status |= WAL_WRITE_WANTED | WAL_FSYNC_WANTED;
  wal_pump(w, &s->wal, s->idx);
}

static void sender_pump(struct worker* w, struct conn* c) {
  int ready = 
    (c->status & CONN_REPL_STREAMING) &&
    ((c->status & (CONN_WRITING | CONN_REPL_READING | CONN_CLOSING)) == 0);
  if(ready == 0) return;

  struct shard* s = repl_shard(w, c);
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
    sender_pump(w, c);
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
  if(conn_start_send(w, c) < 0) conn_start_close(w, c);
}

static void sender_on_recv(struct worker* w, struct conn* c, const uint8_t* data, uint32_t len) {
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

    uint16_t shard_idx;
    uint64_t offset;
    memcpy(&shard_idx, c->req_buf, sizeof(shard_idx));
    memcpy(&offset, c->req_buf + sizeof(shard_idx), sizeof(offset));
    pos = (uint32_t)REPL_HELLO_LEN;

    struct shard* s = shard_idx < SHARDS_CAP ? w->shards[shard_idx] : NULL;
    int refuse = 
      s == NULL ||
      (s->status & SHARD_REPLICA) ||
      s->conn_idx != -1 ||
      offset > s->wal.durable_offset;
    if(refuse) {
      conn_start_close(w, c);
      return;
    }

    c->shard_idx = (uint8_t)shard_idx;
    c->repl_offset = offset;
    c->repl_acked = offset;
    c->status |= CONN_REPL_STREAMING;
    s->conn_idx = (int32_t)c->conn_idx;
  }

  while(c->req_len - pos >= REPL_ACK_LEN) {
    uint64_t acked;
    memcpy(&acked, c->req_buf + pos, sizeof(acked));
    pos += (uint32_t)REPL_ACK_LEN;

    int invalid_ack = acked < c->repl_acked || acked > c->repl_offset;
    if(invalid_ack) {
      conn_start_close(w, c);
      return;
    }
    c->repl_acked = acked;
  }

  memmove(c->req_buf, c->req_buf + pos, c->req_len - pos);
  c->req_len -= pos;
  sender_pump(w, c);
}

void repl_on_recv(struct worker* w, struct conn* c, const uint8_t* data, uint32_t len) {
  if(c->status & CONN_REPL_RECEIVER) receiver_on_recv(w, c, data, len);
  else sender_on_recv(w, c, data, len);
}

void repl_on_sent(struct worker* w, struct conn* c) {
  if(c->status & CONN_REPL_RECEIVER) {
    struct shard* s = repl_shard(w, c);
    if(s != NULL) receiver_ack(w, c, s);
    return;
  }
  sender_pump(w, c);
}

void repl_on_durable(struct worker* w, struct shard* s) {
  if(s->conn_idx < 0) return;
  struct conn* c = &w->conns[s->conn_idx];
  if(((c->status & CONN_IN_USE) == 0) || (c->status & CONN_CLOSING)) return;
  if(c->status & CONN_REPL_RECEIVER) receiver_ack(w, c, s);
  else sender_pump(w, c);
}
