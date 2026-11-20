#include <stdint.h>
#include <stdio.h>
#include <stddef.h>
#include <string.h>
#include <strings.h>
#include <assert.h>
#include <liburing.h>

#include "../lib/picohttpparser.h"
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

#define VAL_JSON_BOILERPLATE_LEN 12

#define PHR_INCOMPLETE -2
#define PHR_BAD_REQUEST -1

#define HEADERS_LEN 20
#define HEADER_NAME_CONNECTION "Connection"
#define HEADER_NAME_TRANSFER_ENCODING "Transfer-Encoding"
#define HEADER_NAME_CONTENT_LENGTH "Content-Length"
#define HEADER_VALUE_CLOSE "close"

#define METHOD_GET "GET"
#define METHOD_POST "POST"
#define METHOD_PUT "PUT"
#define METHOD_DELETE "DELETE"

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
    val_len + VAL_JSON_BOILERPLATE_LEN
  );
  assert(headers_len > 0);

  size_t total_len = (size_t)headers_len + val_len + 2;
  assert(total_len <= RESP_BUF_CAP);

  memcpy(c->resp_buf + headers_len, val, val_len);
  memcpy(c->resp_buf + headers_len + val_len, "\"}", 2);
  return (uint32_t)total_len;
}

static void conn_resp_post(struct worker* w, struct conn* c, const uint8_t* key, uint8_t key_len, const uint8_t* val, uint32_t val_len) {
  if(wal_has_room(&w->wal, key_len, val_len) == 0) {
    c->status &= ~CONN_KEEP_ALIVE;
    conn_resp(w, c, RESP_BUF_503_CLOSE, sizeof(RESP_BUF_503_CLOSE)-1);
    return;
  }

  int store_full = store_put(&w->shard, key, key_len, val, val_len) < 0;
  if(store_full) {
    c->status &= ~CONN_KEEP_ALIVE;
    conn_resp(w, c, RESP_BUF_503_CLOSE, sizeof(RESP_BUF_503_CLOSE)-1);
    return;
  }
  
  log_append_store_op(&w->log, STORE_PUT, key, key_len, val_len);
  int result = wal_append(&w->wal, STORE_PUT, key, key_len, val, val_len);
  assert(result == 0);

  if(c->status & CONN_KEEP_ALIVE) 
    conn_resp(w, c, RESP_BUF_200_KEEP_ALIVE, sizeof(RESP_BUF_200_KEEP_ALIVE)-1);
  else 
    conn_resp(w, c, RESP_BUF_200_CLOSE, sizeof(RESP_BUF_200_CLOSE)-1);

}

static void conn_resp_get(struct worker* w, struct conn* c, const uint8_t* key, uint8_t key_len) {
  const uint8_t* val;
  uint32_t val_len;

  int key_missing = store_get(&w->shard, key, key_len, &val, &val_len) < 0;
  if(key_missing) {
    if(c->status & CONN_KEEP_ALIVE)
      conn_resp(w, c, RESP_BUF_404_KEEP_ALIVE, sizeof(RESP_BUF_404_KEEP_ALIVE)-1);
    else
      conn_resp(w, c, RESP_BUF_404_CLOSE, sizeof(RESP_BUF_404_CLOSE)-1);
    return;
  }

  uint32_t resp_len = conn_fmt_get(c, val, val_len);
  conn_resp(w, c, c->resp_buf, resp_len);

  log_append_store_op(&w->log, STORE_GET, key, key_len, val_len);
}

void conn_req(struct worker* w, struct conn* c, const uint8_t* data, uint32_t len) {
  if(c->status & CONN_WRITING) {
    int response_wont_close = (c->status & CONN_KEEP_ALIVE) != 0;
    if(response_wont_close) conn_start_close(w, c);
    return;
  }

  int overflow = len > REQ_BUF_CAP - c->req_len;
  if(overflow) {
    c->status &= ~CONN_KEEP_ALIVE;
    conn_resp(w, c, RESP_BUF_413_CLOSE, sizeof(RESP_BUF_413_CLOSE)-1);
    return;
  }

  memcpy(c->req_buf + c->req_len, data, len);
  c->req_len += len;

  size_t headers_len = HEADERS_LEN;
  struct phr_header headers[HEADERS_LEN];
  const char* method;
  size_t method_len;
  const char* path;
  size_t path_len;
  int version;

  int body_idx = phr_parse_request((char*)c->req_buf, c->req_len, &method, &method_len, &path, &path_len, &version, headers, &headers_len, 0);

  switch(body_idx) {
    case(PHR_INCOMPLETE): // -2
      if(c->req_len == REQ_BUF_CAP) {
        c->status &= ~CONN_KEEP_ALIVE;
        conn_resp(w, c, RESP_BUF_413_CLOSE, sizeof(RESP_BUF_413_CLOSE)-1);
        return;
      }
      return;
    case(PHR_BAD_REQUEST): // -1
      c->status &= ~CONN_KEEP_ALIVE;
      conn_resp(w, c, RESP_BUF_400_CLOSE, sizeof(RESP_BUF_400_CLOSE)-1);
      return;
  }

  int has_leading_slash = path_len > 0 && path[0] == '/';
  if(has_leading_slash) {
    path++;
    path_len--;
  }

  // int has_trailing_slash = path_len > 0 && path[path_len-1] == '/';
  // if(has_trailing_slash) {
  //   path_len--;
  // }

  if(path_len == 0 || path_len > KEY_CAP) {
    c->status &= ~CONN_KEEP_ALIVE;
    conn_resp(w, c, RESP_BUF_400_CLOSE, sizeof(RESP_BUF_400_CLOSE)-1);
    return;
  }

  // TODO: check path if it's a special type of request, handle and return early
  // REQ_MIGRATE_LEN == path_len && memcmp(path, REQ_MIGRATE, REQ_MIGRATE_LEN)
  // probably call a separate function and return

  // kv operation:

  int http_1_0 = version == 0;
  if(http_1_0) {
    c->status &= ~CONN_KEEP_ALIVE;
  } 

  int content_len = -1;
  for(size_t i = 0; i < headers_len; i++) {
    struct phr_header* h = headers + i;
    int connection_close = 
      h->name_len == sizeof(HEADER_NAME_CONNECTION)-1 && 
      strncasecmp(h->name, HEADER_NAME_CONNECTION, sizeof(HEADER_NAME_CONNECTION)-1) == 0 &&
      h->value_len == sizeof(HEADER_VALUE_CLOSE)-1 && 
      strncasecmp(h->value, HEADER_VALUE_CLOSE, sizeof(HEADER_VALUE_CLOSE)-1) == 0;
    if(connection_close) {
      c->status &= ~CONN_KEEP_ALIVE;
    }
    int transfer_encoding_chunked = 
      h->name_len == sizeof(HEADER_NAME_TRANSFER_ENCODING)-1 &&
      strncasecmp(h->name, HEADER_NAME_TRANSFER_ENCODING, sizeof(HEADER_NAME_TRANSFER_ENCODING)-1) == 0;
    if(transfer_encoding_chunked) {
      c->status &= ~CONN_KEEP_ALIVE;
      conn_resp(w, c, RESP_BUF_400_CLOSE, sizeof(RESP_BUF_400_CLOSE)-1);
      return;
    }
    int content_length = 
      h->name_len == sizeof(HEADER_NAME_CONTENT_LENGTH)-1 &&
      strncasecmp(h->name, HEADER_NAME_CONTENT_LENGTH, sizeof(HEADER_NAME_CONTENT_LENGTH)-1) == 0;
    if(content_length) {
      parse_int((uint8_t*)h->value, h->value_len, &content_len);
    }
  }

  const uint8_t* key = (uint8_t*)path;
  uint8_t key_len = path_len;

  const uint8_t* body_buf = c->req_buf + body_idx;
  size_t body_len = c->req_len - body_idx;

  int method_get = 
      method_len == sizeof(METHOD_GET)-1 && 
      memcmp(method, METHOD_GET, sizeof(METHOD_GET)-1) == 0;
  int method_put = 
      method_len == sizeof(METHOD_PUT)-1 && 
      memcmp(method, METHOD_PUT, sizeof(METHOD_PUT)-1) == 0;
  int method_post = 
      method_len == sizeof(METHOD_POST)-1 && 
      memcmp(method, METHOD_POST, sizeof(METHOD_POST)-1) == 0;

  if(method_get) {
    if(content_len > 0 || body_len != 0) {
      c->status &= ~CONN_KEEP_ALIVE;
      conn_resp(w, c, RESP_BUF_400_CLOSE, sizeof(RESP_BUF_400_CLOSE)-1);
      return;
    }
    conn_resp_get(w, c, key, key_len);
    return;
  }

  if((method_put || method_post) == 0) {
    c->status &= ~CONN_KEEP_ALIVE;
    conn_resp(w, c, RESP_BUF_400_CLOSE, sizeof(RESP_BUF_400_CLOSE)-1);
    return;
  }

  if(content_len < 0) {
    c->status &= ~CONN_KEEP_ALIVE;
    conn_resp(w, c, RESP_BUF_400_CLOSE, sizeof(RESP_BUF_400_CLOSE)-1);
    return;
  }

  if(content_len > VAL_CAP - VAL_JSON_BOILERPLATE_LEN) {
    c->status &= ~CONN_KEEP_ALIVE;
    conn_resp(w, c, RESP_BUF_413_CLOSE, sizeof(RESP_BUF_413_CLOSE)-1);
    return;
  }

  int body_incomplete = content_len > (int)body_len;
  if(body_incomplete) {
    return;
  }

  int pipelined = content_len < (int)body_len;
  if(pipelined) {
    c->status &= ~CONN_KEEP_ALIVE;
    conn_resp(w, c, RESP_BUF_400_CLOSE, sizeof(RESP_BUF_400_CLOSE)-1);
    return;
  }

  const uint8_t* val;
  uint32_t val_len;
  int result = parse_val_json(body_buf, body_len, &val, &val_len);
  if(result < 0) {
    c->status &= ~CONN_KEEP_ALIVE;
    conn_resp(w, c, RESP_BUF_400_CLOSE, sizeof(RESP_BUF_400_CLOSE)-1);
    return;
  }

  if(val_len > VAL_CAP) {
    c->status &= ~CONN_KEEP_ALIVE;
    conn_resp(w, c, RESP_BUF_413_CLOSE, sizeof(RESP_BUF_413_CLOSE)-1);
    return;
  }

  conn_resp_post(w, c, key, key_len, val, val_len);
}
