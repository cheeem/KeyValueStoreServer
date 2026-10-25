#define _GNU_SOURCE
#include <stdio.h> 
#include <stdlib.h>
#include <stdint.h>
#include <stddef.h>
#include <errno.h>
#include <string.h>
#include <strings.h>
#include <unistd.h>
#include <assert.h>
#include <fcntl.h>
#include <signal.h>
#include <pthread.h>
#include <sys/socket.h>
#include <liburing.h>

#include "listener.h"
#include "queue.h"
#include "store.h"

static const uint8_t RESP_BUF_200[] = "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n";
static const uint8_t RESP_BUF_404[] = "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n";
static const uint8_t RESP_BUF_400[] = "HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
static const uint8_t RESP_BUF_413[] = "HTTP/1.1 413 Content Too Large\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
static const uint8_t RESP_BUF_503[] = "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";

#define PORT 8080
#define THREADS_LEN 1
#define CONNS_CAP 1024 // must be <= 2^24 to fit in ud bits
#define IO_URING_SQE_QUEUE_CAP 256
#define IO_URING_CQE_QUEUE_CAP (CONNS_CAP * 4)

#define REQ_BUF_CAP 2048
#define RESP_BUF_CAP 2048

#define RECV_BUF_GROUP 0
#define RECV_BUF_POOL_CAP 1024
#define RECV_BUF_CAP 4096

#define UD_BITS_OP 8
#define UD_BITS_SLOT 24
#define UD_BITS_GEN 32

#define RESP_GET_HEADERS_CAP 128
#define KEY_CAP 128
#define VAL_CAP (RESP_BUF_CAP - RESP_GET_HEADERS_CAP)
#define RESP_GET_JSON_KEY "\"value\""
#define RESP_GET_JSON_KEY_LEN (sizeof(RESP_GET_JSON_KEY) - 1)
#define RESP_GET_JSON_BOILERPLATE_LEN 12

enum worker_status_mask {
  WKR_FATAL             = 1,
  WKR_CLOSING           = (1 << 1),
  WKR_ACCEPT_ARMED      = (1 << 2),
  WKR_ACCEPT_PAUSED     = (1 << 3),
  WKR_TIMER_ARMED       = (1 << 4),
  WKR_CLOSE_REMAINING     = (1 << 5)
};

// enum wal_status_mask {
//   WAL_BUF_1_ACTIVE      = 1
//   WAL_FLUSH             = 1 << 1
//   WAL_RETRY             = 1 << 2
// };

enum conn_status_mask { 
  CONN_IN_USE           = 1,
  CONN_KEEP_ALIVE       = (1 << 1),
  CONN_CLOSING          = (1 << 2),
  CONN_RECV_ARMED       = (1 << 3),
  CONN_CANCEL_SUBMITTED = (1 << 4),
  CONN_CLOSE_SUBMITTED  = (1 << 5)
};

enum conn_state { // TODO: merge this into status mask
  CONN_READING,
  CONN_WAITING, // forwarded, awaiting fsync
  CONN_WRITING
};

enum cqe_ops {
  OP_NONE,
  OP_ACCEPT,
  OP_RECV,
  OP_SEND,
  OP_CANCEL,
  OP_CLOSE,
  OP_TIMER,
  OP_MSG
};

enum parse_result { 
  PR_OK, 
  PR_INCOMPLETE, 
  PR_BAD, 
  PR_TOO_BIG 
};

enum req_method { 
  REQ_GET, 
  REQ_POST 
};

struct conn {
  const uint8_t* resp_ptr;
  uint32_t req_len;
  uint32_t resp_len;
  uint32_t sent;
  uint32_t gen;
  uint32_t sqe_len;
  int conn_idx;
  uint16_t status;
  enum conn_state state;
  uint8_t req_buf[REQ_BUF_CAP];
  uint8_t resp_buf[RESP_BUF_CAP];
};

struct worker {
  struct io_uring ring;
  struct shard shard;
  struct conn *conns;
  struct io_uring_buf_ring *br;
  uint8_t* bufs;
  uint32_t conns_len;
  int socket_fd;
  uint16_t idx;
  uint16_t status;
};

struct req_view {
  const uint8_t *key;
  const uint8_t *val;
  uint32_t val_len;
  uint32_t key_len; // TODO: 32 -> 8 bit
  enum req_method method;
  int keep_alive; // TODO: bool -> status flag (uint8_t?), enum masks
};

static inline uint64_t ud_from_conn_op(const struct conn* c, uint8_t op) {
  return 
    ((uint64_t)c->gen << UD_BITS_GEN) | 
    ((uint64_t)c->conn_idx << UD_BITS_OP) | 
    op;
}

static inline uint8_t ud_get_op(uint64_t ud) {
  return ud & 0xFF; // 8 bits, bits 0-8
}

static inline uint32_t ud_get_conn_idx(uint64_t ud) {
  return (ud >> UD_BITS_OP) & 0XFFFFFF; // 24 bits, bits 8-32
}

static inline uint32_t ud_get_gen(uint64_t ud) {
  return ud >> UD_BITS_GEN; // 32 bits, bits 32-64
}

static struct io_uring_sqe* sqe_get(struct io_uring* ring) {
  struct io_uring_sqe* sqe = io_uring_get_sqe(ring);
  int sqe_full = sqe == NULL;
  if(sqe_full) {
    io_uring_submit(ring);        // flush
    sqe = io_uring_get_sqe(ring); // retry
  }
  return sqe;
}

static struct conn* conn_init(struct worker* w, int conn_idx) {
  struct conn* c = w->conns + conn_idx;
  assert((c->status & CONN_IN_USE) == 0);
  uint32_t gen = c->gen;
  memset(c, 0, offsetof(struct conn, req_buf));
  c->gen = gen;
  c->conn_idx = conn_idx;
  c->status |= CONN_IN_USE | CONN_KEEP_ALIVE; 
  return c;
}

static int conn_arm_recv(struct worker* w, struct conn* c) {
  struct io_uring_sqe* sqe = sqe_get(&w->ring);
  if(sqe == NULL) return -1;
  io_uring_prep_recv_multishot(sqe, c->conn_idx, NULL, 0, 0);
  sqe->flags |= IOSQE_FIXED_FILE | IOSQE_BUFFER_SELECT;
  sqe->buf_group = RECV_BUF_GROUP;
  io_uring_sqe_set_data64(sqe, ud_from_conn_op(c, OP_RECV));
  c->status |= CONN_RECV_ARMED;
  c->sqe_len++;
  return 0;
}

static int conn_start_send(struct worker* w, struct conn* c) {
  struct io_uring_sqe* sqe = sqe_get(&w->ring);
  if(sqe == NULL) return -1;
  const uint8_t* resp_ptr = c->resp_ptr + c->sent;
  uint32_t resp_len = c->resp_len - c->sent;
  io_uring_prep_send(sqe, c->conn_idx, resp_ptr, resp_len, MSG_NOSIGNAL);
  sqe->flags |= IOSQE_FIXED_FILE;
  io_uring_sqe_set_data64(sqe, ud_from_conn_op(c, OP_SEND));
  c->state = CONN_WRITING;
  c->sqe_len++;
  return 0;
}

static void conn_advance_close(struct worker* w, struct conn* c) {
  if(((c->status & CONN_CLOSING) == 0) || (c->status & CONN_CLOSE_SUBMITTED)) return;

  if(c->sqe_len > 0) {
    if(c->status & CONN_CANCEL_SUBMITTED) return;
    struct io_uring_sqe *sqe = sqe_get(&w->ring);
    if(sqe == NULL) {
      w->status |= WKR_CLOSE_REMAINING;
      return;
    }
    uint32_t flags = IORING_ASYNC_CANCEL_FD_FIXED | IORING_ASYNC_CANCEL_ALL;
    io_uring_prep_cancel_fd(sqe, c->conn_idx, flags);
    io_uring_sqe_set_data64(sqe, ud_from_conn_op(c, OP_CANCEL));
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
  io_uring_sqe_set_data64(sqe, ud_from_conn_op(c, OP_CLOSE));
  c->status |= CONN_CLOSE_SUBMITTED;
}

static void conn_start_close(struct worker* w, struct conn* c) {
  if(c->status & CONN_CLOSING) return;
  c->status |= CONN_CLOSING;
  conn_advance_close(w, c);
}

static int name_is(const uint8_t *name, size_t name_len, const char *lit) {
  size_t lit_len = strlen(lit);
  int lengths_differ = lit_len != name_len;
  if(lengths_differ) return 0;

  return strncasecmp((const char *)name, lit, name_len) == 0;
}

static int has_token(const uint8_t *p, const uint8_t *end, const char *token) {
  size_t token_len = strlen(token);

  while((size_t)(end - p) >= token_len) {
    int token_found = strncasecmp((const char *)p, token, token_len) == 0;
    if(token_found) return 1;
    p++;
  }

  return 0;
}

static int is_json_whitspace(uint8_t ch) {
  return ch == ' ' || ch == '\t' || ch == '\r' || ch == '\n';
}

// TODO: refactor parsing to use token based logic with buffers for strings
// TODO: move parsing logic into its own .c file with header
// TODO: keep this logic, place new token-based logic in its own .c + .h file
// TODO; swap #include and compare

// consumes one expected byte at b[*i], advancing *i on success
static int json_expect_byte(const uint8_t *b, uint32_t *i, uint32_t len, uint8_t want) {
  int out_of_bytes = *i >= len;
  if(out_of_bytes) return -1;

  int wrong_byte = b[*i] != want;
  if(wrong_byte) return -1;

  (*i)++;
  return 0;
}

// accepts exactly {"value": "<string>"} with optional whitespace.
// the value stays JSON-escaped; *val points into b.
static int parse_json_value(const uint8_t *b, uint32_t len, const uint8_t **val, uint32_t *val_len) {
  uint32_t i = 0;
  while(i < len && is_json_whitspace(b[i])) i++;
  if(json_expect_byte(b, &i, len, '{') < 0) return -1;

  while(i < len && is_json_whitspace(b[i])) i++;
  int key_cannot_fit = len - i < RESP_GET_JSON_KEY_LEN;
  if(key_cannot_fit) return -1;

  int key_is_not_value = memcmp(b + i, RESP_GET_JSON_KEY, RESP_GET_JSON_KEY_LEN) != 0;
  if(key_is_not_value) return -1;
  i += RESP_GET_JSON_KEY_LEN;

  while(i < len && is_json_whitspace(b[i])) i++;
  if(json_expect_byte(b, &i, len, ':') < 0) return -1;

  while(i < len && is_json_whitspace(b[i])) i++;
  if(json_expect_byte(b, &i, len, '"') < 0) return -1;

  uint32_t start = i;
  while(i < len && b[i] != '"') {
    int is_escape = b[i] == '\\';
    i += is_escape ? 2 : 1;       // an escape consumes the next byte too
  }

  int string_unterminated = i >= len;
  if(string_unterminated) return -1;

  *val = b + start;
  *val_len = i - start;

  i++;
  while(i < len && is_json_whitspace(b[i])) i++;
  if(json_expect_byte(b, &i, len, '}') < 0) return -1;

  while(i < len && is_json_whitspace(b[i])) i++;
  int trailing_garbage = i != len;
  if(trailing_garbage) return -1;

  return 0;
}

// "GET /key HTTP/1.1" or "POST /key HTTP/1.0"; fills method, key, and keep_alive default
static enum parse_result parse_request_line(const uint8_t *p, const uint8_t *end, struct req_view *v) {
  size_t line_len = (size_t)(end - p);
  int is_get = line_len >= 5 && memcmp(p, "GET /", 5) == 0;
  int is_post = line_len >= 6 && memcmp(p, "POST /", 6) == 0;

  if(is_get) {
    v->method = REQ_GET;
    p += 5;
  } else if(is_post) {
    v->method = REQ_POST;
    p += 6;
  } else {
    return PR_BAD;
  }

  const uint8_t *key = p;
  while(p < end && *p != ' ') {
    int control_char = *p < 0x20 || *p == 0x7f;
    if(control_char) return PR_BAD;
    p++;
  }

  uint32_t key_len = (uint32_t)(p - key);
  int key_empty_or_too_long = key_len == 0 || key_len > KEY_CAP;
  int missing_version = p >= end;
  if(key_empty_or_too_long || missing_version) return PR_BAD;

  v->key = key;
  v->key_len = key_len;

  p++; // skip the space before the version
  int version_wrong_length = (size_t)(end - p) != 8;
  if(version_wrong_length) return PR_BAD;

  int not_http_1_x = memcmp(p, "HTTP/1.", 7) != 0;
  if(not_http_1_x) return PR_BAD;

  int is_http_1_1 = p[7] == '1';
  int is_http_1_0 = p[7] == '0';
  if(!is_http_1_1 && !is_http_1_0) return PR_BAD;

  v->keep_alive = is_http_1_1; // HTTP/1.1 defaults to keep-alive, 1.0 to close
  return PR_OK;
}

static enum parse_result parse_content_length(const uint8_t *p, const uint8_t *end, uint32_t *content_len) {
  int empty = p == end;
  if(empty) return PR_BAD;

  uint32_t len = 0;
  for(; p < end; p++) {
    int not_digit = *p < '0' || *p > '9';
    if(not_digit) return PR_BAD;
    len = len * 10 + (*p - '0');
  }

  int too_big = len > REQ_BUF_CAP;
  if(too_big) return PR_TOO_BIG;

  *content_len = len;
  return PR_OK;
}

static int is_header_whitspace(uint8_t ch) {
  return ch == ' ' || ch == '\t';
}

// walks header lines in [p, hend); only Content-Length, Connection, Transfer-Encoding matter
static enum parse_result parse_headers(
  const uint8_t *p,
  const uint8_t *hend,
  struct req_view *v,
  uint32_t *content_len,
  int *have_content_len
) {
  while(p < hend) {
    const uint8_t *line_end = memmem(p, hend - p, "\r\n", 2);
    if(line_end == NULL) line_end = hend; // last header line

    const uint8_t *colon = memchr(p, ':', line_end - p);
    int malformed_line = colon == NULL || colon == p;
    if(malformed_line) return PR_BAD;

    const uint8_t *val_start = colon + 1;
    const uint8_t *val_end = line_end;
    while(val_start < val_end && is_header_whitspace(*val_start)) val_start++;
    while(val_end > val_start && is_header_whitspace(val_end[-1])) val_end--;

    size_t name_len = (size_t)(colon - p);
    int is_content_length = name_is(p, name_len, "content-length");
    int is_connection = name_is(p, name_len, "connection");
    int is_transfer_encoding = name_is(p, name_len, "transfer-encoding");

    if(is_transfer_encoding) return PR_BAD; // chunked bodies are unsupported

    if(is_content_length) {
      int duplicate = *have_content_len;
      if(duplicate) return PR_BAD;

      enum parse_result r = parse_content_length(val_start, val_end, content_len);
      if(r != PR_OK) return r;
      *have_content_len = 1;
    }

    if(is_connection) {
      int wants_close = has_token(val_start, val_end, "close");
      int wants_keep_alive = has_token(val_start, val_end, "keep-alive");
      if(wants_close) v->keep_alive = 0;
      else if(wants_keep_alive) v->keep_alive = 1;
    }

    p = line_end + 2;
  }

  return PR_OK;
}

static enum parse_result parse_body(
  const uint8_t *buf,
  uint32_t len,
  uint32_t body_off,
  uint32_t content_len,
  int have_content_len,
  struct req_view *v
) {
  uint32_t body_have = len - body_off;

  if(v->method == REQ_GET) {
    int get_has_body = have_content_len && content_len != 0;
    int pipelined_after_get = body_have != 0;
    if(get_has_body || pipelined_after_get) return PR_BAD;
    return PR_OK;
  }

  if(!have_content_len) return PR_BAD;

  int body_can_never_fit = content_len > REQ_BUF_CAP - body_off;
  if(body_can_never_fit) return PR_TOO_BIG;

  int body_still_arriving = body_have < content_len; // headers and body came in separate segments
  if(body_still_arriving) return PR_INCOMPLETE;

  int pipelined_after_post = body_have > content_len;
  if(pipelined_after_post) return PR_BAD;

  const uint8_t *val;
  uint32_t val_len;
  int body_not_expected_json = parse_json_value(buf + body_off, content_len, &val, &val_len) < 0;
  if(body_not_expected_json) return PR_BAD;

  int value_too_big = val_len > VAL_CAP;
  if(value_too_big) return PR_TOO_BIG;

  v->val = val;
  v->val_len = val_len;
  return PR_OK;
}

// key and val in *v point into buf, so buf must stay untouched while v is in use
static enum parse_result parse_request(const uint8_t *buf, uint32_t len, struct req_view *v) {
  memset(v, 0, sizeof *v);

  const uint8_t *hend = memmem(buf, len, "\r\n\r\n", 4);
  int headers_incomplete = hend == NULL;
  if(headers_incomplete) {
    int buffer_full = len >= REQ_BUF_CAP;
    return buffer_full ? PR_TOO_BIG : PR_INCOMPLETE;
  }

  const uint8_t *line_end = memmem(buf, hend - buf, "\r\n", 2);
  int no_headers = line_end == NULL; // request line runs right up to the blank line
  const uint8_t *headers_start = no_headers ? hend : line_end + 2;
  if(no_headers) line_end = hend;

  enum parse_result r = parse_request_line(buf, line_end, v);
  if(r != PR_OK) return r;

  uint32_t content_len = 0;
  int have_content_len = 0;
  r = parse_headers(headers_start, hend, v, &content_len, &have_content_len);
  if(r != PR_OK) return r;

  uint32_t body_off = (uint32_t)(hend - buf) + 4;
  return parse_body(buf, len, body_off, content_len, have_content_len, v);
}

static void conn_resp(struct worker *w, struct conn *c, const uint8_t *resp_ptr, uint32_t resp_len) {
  c->resp_ptr = resp_ptr;
  c->resp_len = resp_len;
  c->sent = 0;

  int send_not_queued = conn_start_send(w, c) < 0;
  if(send_not_queued) conn_start_close(w, c);
}

// error response that also closes the connection once it has been sent
static void conn_reject(struct worker *w, struct conn *c, const uint8_t *resp_ptr, uint32_t resp_len) {
  c->status &= ~CONN_KEEP_ALIVE;
  conn_resp(w, c, resp_ptr, resp_len);
}

// formats the GET response into c->resp_buf and returns its length; does not send
static uint32_t conn_fmt_get(struct conn *c, const uint8_t *val, uint32_t val_len) {
  int header_len = snprintf(
    (char *)c->resp_buf,
    RESP_BUF_CAP,
    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"
    "Content-Length: %u\r\n\r\n{\"value\":\"",
    val_len + RESP_GET_JSON_BOILERPLATE_LEN
  );
  assert(header_len > 0);

  size_t total_len = (size_t)header_len + val_len + 2;
  assert(total_len <= RESP_BUF_CAP); // VAL_CAP is what guarantees this

  memcpy(c->resp_buf + header_len, val, val_len);
  memcpy(c->resp_buf + header_len + val_len, "\"}", 2);
  return (uint32_t)total_len;
}

static void conn_exec_post(struct worker *w, struct conn *c, const struct req_view *v) {
  int store_full = store_put(&w->shard, v->key, v->key_len, v->val, v->val_len) < 0;
  if(store_full) {
    conn_reject(w, c, RESP_BUF_503, sizeof(RESP_BUF_503)-1);
    return;
  }

  conn_resp(w, c, RESP_BUF_200, sizeof(RESP_BUF_200)-1);
}

static void conn_exec_get(struct worker *w, struct conn *c, const struct req_view *v) {
  const uint8_t *val;
  uint32_t val_len;

  int key_missing = store_get(&w->shard, v->key, v->key_len, &val, &val_len) < 0;
  if(key_missing) {
    conn_resp(w, c, RESP_BUF_404, sizeof(RESP_BUF_404)-1);
    return;
  }

  // val points into the store and is only valid until the next store_put,
  // so it is copied into resp_buf before anything else can run
  uint32_t resp_len = conn_fmt_get(c, val, val_len);
  conn_resp(w, c, c->resp_buf, resp_len);
}

static void conn_exec_method(struct worker *w, struct conn *c, const struct req_view *v) {
  // TODO later:
  // if(owner_of(v->key, v->key_len, THREADS_LEN) != w->idx) {
  //    c->state = CONN_WAITING;
  //    forward(...);
  //    return;
  // }
  if(v->method == REQ_POST) {
    conn_exec_post(w, c, v);
    return;
  }

  conn_exec_get(w, c, v);
}

static void conn_req(struct worker *w, struct conn *c, const uint8_t *data, uint32_t len) {
  int request_already_in_flight = c->state != CONN_READING;
  if(request_already_in_flight) {
    // client sent more bytes before we answered: it is pipelining, which we don't support.
    // if keep-alive is already cleared, a close-after response is being sent, so ignore them.
    int response_will_not_close = (c->status & CONN_KEEP_ALIVE) != 0;
    if(response_will_not_close) conn_start_close(w, c);
    return;
  }

  int request_would_overflow = len > REQ_BUF_CAP - c->req_len;
  if(request_would_overflow) {
    conn_reject(w, c, RESP_BUF_413, sizeof(RESP_BUF_413)-1);
    return;
  }

  memcpy(c->req_buf + c->req_len, data, len);
  c->req_len += len;

  struct req_view v;
  enum parse_result result = parse_request(c->req_buf, c->req_len, &v);

  if(result == PR_INCOMPLETE) return; // wait for the next recv

  if(result == PR_TOO_BIG) {
    conn_reject(w, c, RESP_BUF_413, sizeof(RESP_BUF_413)-1);
    return;
  }

  if(result == PR_BAD) {
    conn_reject(w, c, RESP_BUF_400, sizeof(RESP_BUF_400)-1);
    return;
  }

  int client_wants_close = !v.keep_alive;
  if(client_wants_close) c->status &= ~CONN_KEEP_ALIVE;

  conn_exec_method(w, c, &v);
}

static void worker_recycle_buf(struct worker* w, size_t recv_buf_idx) {
  uint8_t* recv_buf_ptr = w->bufs + recv_buf_idx * RECV_BUF_CAP;
  int mask = io_uring_buf_ring_mask(RECV_BUF_POOL_CAP);
  int offset = 0;
  io_uring_buf_ring_add(w->br, recv_buf_ptr, RECV_BUF_CAP, recv_buf_idx, mask, offset);
  io_uring_buf_ring_advance(w->br, 1);
}

static struct conn* worker_get_conn(struct worker* w, int conn_idx, uint32_t gen) {
  assert(conn_idx < CONNS_CAP);
  struct conn* c = &w->conns[conn_idx];
  if((c->status & CONN_IN_USE) && (c->gen == gen)) {
    return c;
  }
  return NULL;
}

static void worker_on_accept(struct worker* w, int res, uint32_t flags) {
  if((flags & IORING_CQE_F_MORE) == 0) {
    w->status &= ~WKR_ACCEPT_ARMED;
  }

  if(res >= CONNS_CAP) {
    w->status |= WKR_FATAL;
    return;
  }

  if(res >= 0) {
    w->conns_len++;
    struct conn* c = conn_init(w, res);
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
      w->status |= WKR_ACCEPT_PAUSED;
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

static void worker_on_msg(struct worker* w) {
  // drain inbound queues
  // execute
  // reply?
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
      uint8_t* recv_buf = w->bufs + recv_buf_idx * RECV_BUF_CAP;
      conn_req(w, c, recv_buf, res);
    }
    worker_recycle_buf(w, recv_buf_idx);
  }
  
  if(c == NULL) return;
  
  if(c->status & CONN_CLOSING) {
    conn_advance_close(w, c);
    return;
  }

  int eof = res == 0;
  int error = res < 0 && res != -ENOBUFS && res != -EINTR;
  if(eof && c->state != CONN_READING) {
    c->status &= ~CONN_KEEP_ALIVE;
    return;
  }
  if(eof || error) {
    conn_start_close(w, c);
    return;
  }

  if((c->status & CONN_RECV_ARMED) == 0) {
    int result = conn_arm_recv(w, c);
    if(result < 0) conn_start_close(w, c);
  }

  conn_advance_close(w, c);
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
    c->sent += res;
  }

  assert(c->sent <= c->resp_len);
  int response_not_fully_sent = c->sent < c->resp_len;
  if(response_not_fully_sent) {
    int result = conn_start_send(w, c);
    if(result < 0) conn_start_close(w, c);
    return;
  }

  c->req_len = 0;
  c->resp_len = 0;
  c->sent = 0;
  c->state = CONN_READING;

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
  c->status &= ~CONN_IN_USE;
  c->gen++;
  w->conns_len--;
  w->status &= ~WKR_ACCEPT_PAUSED;
}

static void cqe_handle(struct worker* w, uint64_t ud, int res, uint32_t flags) {
  uint8_t op = ud_get_op(ud);
  switch(op) {
    case OP_ACCEPT:     worker_on_accept(w, res, flags);  return;
    case OP_TIMER:      /*worker_on_timer(w);*/           return;
    case OP_MSG:        worker_on_msg(w);                 return;
    case OP_NONE:                                         return;
  }
  int conn_idx = ud_get_conn_idx(ud);
  uint32_t gen = ud_get_gen(ud);
  struct conn* c = worker_get_conn(w, conn_idx, gen);
  switch(op) {
    case OP_RECV:       worker_on_recv(w, c, res, flags); return;
    case OP_SEND:       worker_on_send(w, c, res);        return;
    case OP_CANCEL:     worker_on_cancel(w, c);           return;
    case OP_CLOSE:      worker_on_close(w, c, res);       return;
  }
}

static void worker_arm_accept(struct worker* w) {
  struct io_uring_sqe* sqe = sqe_get(&w->ring);
  if(sqe == NULL) return; // retry
  io_uring_prep_multishot_accept_direct(sqe, w->socket_fd, NULL, NULL, 0);
  io_uring_sqe_set_data64(sqe, OP_ACCEPT);
  w->status |= WKR_ACCEPT_ARMED;
}

static void* worker_main(void *arg) {
  int result, error;

  struct worker w;
  memset(&w, 0, sizeof(struct worker));
  w.idx = (uint16_t)(uintptr_t)arg;

  struct io_uring_params p;
  memset(&p, 0, sizeof(struct io_uring_params));
  p.cq_entries = IO_URING_CQE_QUEUE_CAP;
  p.flags = 
    IORING_SETUP_SINGLE_ISSUER | 
    IORING_SETUP_DEFER_TASKRUN | 
    IORING_SETUP_CQSIZE;

  result = io_uring_queue_init_params(IO_URING_SQE_QUEUE_CAP, &w.ring, &p);
  if(result < 0) return NULL;

  result = io_uring_register_files_sparse(&w.ring, CONNS_CAP);
  if(result < 0) {
    // TODO: formal logging
    // maybe a macro I could wrap around a conditional statement like:
    // if(LOG_IF(result < 0)) { ... }
    // and you attach values to print, so:
    // if(LOG_IF(result < 0, "result", result)) { ... }
    fprintf(stderr, "register_files_sparse() failed with\nCONNS_CAP: %d\nerror: %s\n", CONNS_CAP, strerror(-result));
    goto error_uring;
  }

  w.conns = calloc(CONNS_CAP, sizeof(struct conn));
  if(w.conns == NULL) goto error_uring;

  w.bufs = aligned_alloc(4096, RECV_BUF_POOL_CAP * RECV_BUF_CAP);
  if(w.bufs == NULL) goto error_conns;

  w.br = io_uring_setup_buf_ring(&w.ring, RECV_BUF_POOL_CAP, RECV_BUF_GROUP, 0, &error);
  if(w.br == NULL) goto error_bufs;

  int mask = io_uring_buf_ring_mask(RECV_BUF_POOL_CAP);
  for(size_t i = 0; i < RECV_BUF_POOL_CAP; i++) {
    uint8_t* buf = w.bufs + i * RECV_BUF_CAP;
    io_uring_buf_ring_add(w.br, buf, RECV_BUF_CAP, i, mask, i);
  }
  io_uring_buf_ring_advance(w.br, RECV_BUF_POOL_CAP);
  
  result = store_init(&w.shard);
  if(result < 0) goto error_br;

  w.socket_fd = listener_init(PORT, SOMAXCONN);
  if(w.socket_fd == -1) goto error_store;

  while(1) {
    int finished_shutting_down = (w.status & WKR_CLOSING) && (w.conns_len == 0);
    if(finished_shutting_down || (w.status & WKR_FATAL)) break;

    // TODO: throw into own function?
    if(w.status & WKR_CLOSE_REMAINING) {
      w.status &= ~WKR_CLOSE_REMAINING;
      for(int i = 0; i < CONNS_CAP; i++) {
        if(w.conns[i].status & CONN_IN_USE) {
          conn_advance_close(&w, &w.conns[i]);
        }
      }
    }

    if((w.status & (WKR_ACCEPT_ARMED | WKR_ACCEPT_PAUSED | WKR_CLOSING)) == 0) {
      worker_arm_accept(&w);
    }

    result = io_uring_submit_and_wait(&w.ring, 1);
    if(result == -EINTR) continue;
    if(result < 0 && result != -EAGAIN && result != -EBUSY) {
      // log error submit and wait
      break;
    }

    unsigned head; 
    unsigned cqe_len = 0;
    struct io_uring_cqe *cqe;
    io_uring_for_each_cqe(&w.ring, head, cqe) {
      cqe_handle(&w, cqe->user_data, cqe->res, cqe->flags);
      cqe_len++;
    }
    io_uring_cq_advance(&w.ring, cqe_len);
  }

  close(w.socket_fd);
error_store:
  store_free(&w.shard);
error_br:
  io_uring_free_buf_ring(&w.ring, w.br, RECV_BUF_POOL_CAP, RECV_BUF_GROUP);
error_bufs:
  free(w.bufs);
error_conns:
  free(w.conns);
error_uring:
  io_uring_queue_exit(&w.ring);
  return NULL;
}

int main() {
  // int result;
  // pthread_t threads[THREADS_LEN-1];

  // TODO: signal handling

  // for(int i = 0; i < THREADS_LEN-1; i++) {
  //   result = pthread_create(threads + i, NULL, worker_main, (void*)(uintptr_t)i);
  //   // temp solution, in the future send a signal or something to set FATAL
  //   for(int j = i-1; result < 0 && j >= 0; j--) {
  //     pthread_join(threads[j], NULL);
  //   }
  // }

  worker_main((void*)(uintptr_t)0);

  // for(int i = 0; i < THREADS_LEN-1; i++) {
  //   pthread_join(threads[i], NULL);
  // }


  return 0;
}
