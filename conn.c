#include <stdint.h>
#include <stdio.h>
#include <stddef.h>
#include <string.h>
#include <assert.h>
#include <liburing.h>

#include "worker.h"
#include "conn.h"
#include "utils.h"
#include "store.h"
#include "parse.h"
#include "wal.h"

static const uint8_t RESP_BUF_200_KEEP_ALIVE[] = "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n";
static const uint8_t RESP_BUF_200_CLOSE[] = "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
static const uint8_t RESP_BUF_404_KEEP_ALIVE[] = "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n";
static const uint8_t RESP_BUF_404_CLOSE[] = "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
static const uint8_t RESP_BUF_400_CLOSE[] = "HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
static const uint8_t RESP_BUF_413_CLOSE[] = "HTTP/1.1 413 Content Too Large\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
static const uint8_t RESP_BUF_503_CLOSE[] = "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";

#define RESP_GET_JSON_BOILERPLATE_LEN 12

struct conn* conn_init(struct worker* w, int conn_idx) {
  struct conn* c = w->conns + conn_idx;
  assert((c->status & CONN_IN_USE) == 0);
  uint32_t gen = c->gen;
  memset(c, 0, offsetof(struct conn, req_buf));
  c->gen = gen;
  c->conn_idx = conn_idx;
  c->status |= CONN_IN_USE | CONN_KEEP_ALIVE; 
  return c;
}

int conn_arm_recv(struct worker* w, struct conn* c) {
  struct io_uring_sqe* sqe = sqe_get(&w->ring);
  if(sqe == NULL) return -1;
  io_uring_prep_recv_multishot(sqe, c->conn_idx, NULL, 0, 0);
  sqe->flags |= IOSQE_FIXED_FILE | IOSQE_BUFFER_SELECT;
  sqe->buf_group = RECV_BUF_GROUP;
  io_uring_sqe_set_data64(sqe, ud_from_conn_type(c, CQE_RECV));
  c->status |= CONN_RECV_ARMED;
  c->sqe_len++;
  return 0;
}

int conn_start_send(struct worker* w, struct conn* c) {
  struct io_uring_sqe* sqe = sqe_get(&w->ring);
  if(sqe == NULL) return -1;
  const uint8_t* resp_ptr = c->resp_ptr + c->resp_sent;
  uint32_t resp_len = c->resp_len - c->resp_sent;
  io_uring_prep_send(sqe, c->conn_idx, resp_ptr, resp_len, MSG_NOSIGNAL);
  sqe->flags |= IOSQE_FIXED_FILE;
  io_uring_sqe_set_data64(sqe, ud_from_conn_type(c, CQE_SEND));
  c->status |= CONN_WRITING;
  c->sqe_len++;
  return 0;
}

void conn_advance_close(struct worker* w, struct conn* c) {
  if(((c->status & CONN_CLOSING) == 0) || (c->status & CONN_CLOSE_SUBMITTED)) return;

  if(c->sqe_len > 0) {
    if(c->status & CONN_CANCEL_SUBMITTED) return;
    struct io_uring_sqe* sqe = sqe_get(&w->ring);
    if(sqe == NULL) {
      w->status |= WKR_CLOSE_REMAINING;
      return;
    }
    uint32_t flags = IORING_ASYNC_CANCEL_FD_FIXED | IORING_ASYNC_CANCEL_ALL;
    io_uring_prep_cancel_fd(sqe, c->conn_idx, flags);
    io_uring_sqe_set_data64(sqe, ud_from_conn_type(c, CQE_CANCEL));
    c->status |= CONN_CANCEL_SUBMITTED;
    c->sqe_len++;
    return;
  }

  struct io_uring_sqe* sqe = sqe_get(&w->ring);
  if(sqe == NULL) {
    w->status |= WKR_CLOSE_REMAINING;
    return;
  }
  io_uring_prep_close_direct(sqe, c->conn_idx);
  io_uring_sqe_set_data64(sqe, ud_from_conn_type(c, CQE_CLOSE));
  c->status |= CONN_CLOSE_SUBMITTED;
}

void conn_start_close(struct worker* w, struct conn* c) {
  if(c->status & CONN_CLOSING) return;
  c->status |= CONN_CLOSING;
  conn_advance_close(w, c);
}

static void conn_resp(struct worker* w, struct conn* c, const uint8_t* resp_ptr, uint32_t resp_len) {
  c->resp_ptr = resp_ptr;
  c->resp_len = resp_len;
  c->resp_sent = 0;

  int result = conn_start_send(w, c);
  if(result < 0) conn_start_close(w, c);
}

static uint32_t conn_fmt_get(struct conn* c, const uint8_t* val, uint32_t val_len) {
  const char* header_conn_close = (c->status & CONN_KEEP_ALIVE) ? "" : "Connection: close\r\n";

  int headers_len = snprintf(
    (char *)c->resp_buf,
    RESP_BUF_CAP,
    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n%s"
    "Content-Length: %u\r\n\r\n{\"value\":\"",
    header_conn_close,
    val_len + RESP_GET_JSON_BOILERPLATE_LEN
  );
  assert(headers_len > 0);

  size_t total_len = (size_t)headers_len + val_len + 2;
  assert(total_len <= RESP_BUF_CAP);

  memcpy(c->resp_buf + headers_len, val, val_len);
  memcpy(c->resp_buf + headers_len + val_len, "\"}", 2);
  return (uint32_t)total_len;
}

static void conn_resp_post(struct worker* w, struct conn* c, const struct store_op* op) {
  // if(log_full(&w->log)) {
  //   c->status &= ~CONN_KEEP_ALIVE;
  //   conn_resp(w, c, RESP_BUF_503_CLOSE, sizeof(RESP_BUF_503_CLOSE)-1);
  //   return;
  // }

  if(wal_has_room(&w->wal, op) == 0) {
    c->status &= ~CONN_KEEP_ALIVE;
    conn_resp(w, c, RESP_BUF_503_CLOSE, sizeof(RESP_BUF_503_CLOSE)-1);
    return;
  }

  int store_full = store_put(&w->shard, op->key, op->key_len, op->val, op->val_len) < 0;
  if(store_full) {
    c->status &= ~CONN_KEEP_ALIVE;
    conn_resp(w, c, RESP_BUF_503_CLOSE, sizeof(RESP_BUF_503_CLOSE)-1);
    return;
  }
  
  int result;
  //result = log_store_op(&w->log, op);
  //assert(result == 0);
  result = wal_append(&w->wal, op);
  assert(result == 0);

  if(c->status & CONN_KEEP_ALIVE) 
    conn_resp(w, c, RESP_BUF_200_KEEP_ALIVE, sizeof(RESP_BUF_200_KEEP_ALIVE)-1);
  else 
    conn_resp(w, c, RESP_BUF_200_CLOSE, sizeof(RESP_BUF_200_CLOSE)-1);

}

static void conn_resp_get(struct worker* w, struct conn* c, const struct store_op* op) {
  // if(log_full(&w->log)) {
  //   c->status &= ~CONN_KEEP_ALIVE;
  //   conn_resp(w, c, RESP_BUF_503_CLOSE, sizeof(RESP_BUF_503_CLOSE)-1);
  //   return;
  // }

  const uint8_t* val;
  uint32_t val_len;

  int key_missing = store_get(&w->shard, op->key, op->key_len, &val, &val_len) < 0;
  if(key_missing) {
    if(c->status & CONN_KEEP_ALIVE)
      conn_resp(w, c, RESP_BUF_404_KEEP_ALIVE, sizeof(RESP_BUF_404_KEEP_ALIVE)-1);
    else
      conn_resp(w, c, RESP_BUF_404_CLOSE, sizeof(RESP_BUF_404_CLOSE)-1);
    return;
  }

  uint32_t resp_len = conn_fmt_get(c, val, val_len);
  conn_resp(w, c, c->resp_buf, resp_len);

  // int result = log_store_op(&w->log, op);
  // assert(result == 0);
}

void conn_req(struct worker* w, struct conn* c, const uint8_t* data, uint32_t len) {
  if(c->status & CONN_WRITING) {
    int response_will_not_close = (c->status & CONN_KEEP_ALIVE) != 0;
    if(response_will_not_close) conn_start_close(w, c);
    return;
  }

  int request_would_overflow = len > REQ_BUF_CAP - c->req_len;
  if(request_would_overflow) {
    c->status &= ~CONN_KEEP_ALIVE;
    conn_resp(w, c, RESP_BUF_413_CLOSE, sizeof(RESP_BUF_413_CLOSE)-1);
    return;
  }

  memcpy(c->req_buf + c->req_len, data, len);
  c->req_len += len;

  struct store_op op;
  int keep_alive;
  enum parse_result result = parse_request(c->req_buf, c->req_len, &op, &keep_alive);
  switch(result) {
    case(PR_OK): 
      break;
    case(PR_INCOMPLETE): 
      return;
    case(PR_TOO_BIG): 
      c->status &= ~CONN_KEEP_ALIVE;
      conn_resp(w, c, RESP_BUF_413_CLOSE, sizeof(RESP_BUF_413_CLOSE)-1);
      return;
    case(PR_BAD):
      c->status &= ~CONN_KEEP_ALIVE;
      conn_resp(w, c, RESP_BUF_400_CLOSE, sizeof(RESP_BUF_400_CLOSE)-1);
      return;
  }
  if(keep_alive == 0) c->status &= ~CONN_KEEP_ALIVE;
  
  switch(op.type) {
    case(STORE_PUT): conn_resp_post(w, c, &op); break;
    case(STORE_GET): conn_resp_get(w, c, &op); break;
    case(STORE_DEL):
    default:
      c->status &= ~CONN_KEEP_ALIVE;
      conn_resp(w, c, RESP_BUF_400_CLOSE, sizeof(RESP_BUF_400_CLOSE)-1);
  }
}
