#include <stdio.h>
#include <string.h>
#include <assert.h>
#include <arpa/inet.h>

#include <unistd.h>

#include "../lib/picohttpparser.h"
#include "worker.h"
#include "conn.h"
#include "wal.h"
#include "repl.h"
#include "admin.h"
#include "parse.h"

static const uint8_t RESP_200_CLOSE[] = "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
static const uint8_t RESP_400_CLOSE[] = "HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
static const uint8_t RESP_404_CLOSE[] = "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
static const uint8_t RESP_409_CLOSE[] = "HTTP/1.1 409 Conflict\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
static const uint8_t RESP_413_CLOSE[] = "HTTP/1.1 413 Content Too Large\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
static const uint8_t RESP_503_CLOSE[] = "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nRetry-After: 1\r\nConnection: close\r\n\r\n";

static inline void admin_resp(struct worker* w, struct conn* c, const uint8_t* buf, uint32_t len) {
  c->status &= ~CONN_KEEP_ALIVE;
  conn_resp(w, c, buf, len);
}

static int admin_primary(struct worker* w, uint8_t shard_idx) {
  if(shard_idx >= SHARDS_CAP) return -400;
  struct shard* s = w->shards[shard_idx];
  if(s == NULL) {
    s = worker_shard_open(w, shard_idx);
    if(s == NULL) return -503;
    return 0;
  } 

  if((s->status & (SHARD_REPLICA | SHARD_DROP)) != 0) {
    s->status &= ~(SHARD_REPLICA | SHARD_FOLLOWING | SHARD_REBUILD | SHARD_DROP | SHARD_PAUSED);
    repl_drop_link(w, s);
  }

  return 0;
}

static int admin_replica(struct worker* w, uint8_t shard_idx, struct sockaddr_in ip) {
  if(shard_idx >= SHARDS_CAP) return -400;
  struct shard* s = w->shards[shard_idx];
  if(s == NULL) {
    worker_shard_unlink(shard_idx);
    s = worker_shard_open(w, shard_idx);
    if(s == NULL) return -503;
    s->status |= SHARD_REPLICA | SHARD_FOLLOWING;
    s->follow_addr = ip;
    return 0;
  }

  int same_source = 
    (s->status & SHARD_REPLICA) &&
    ((s->status & SHARD_DROP) == 0) &&
    s->follow_addr.sin_addr.s_addr == ip.sin_addr.s_addr &&
    s->follow_addr.sin_port == ip.sin_port;
  if(same_source) return 0;

  s->status |= SHARD_REPLICA | SHARD_FOLLOWING | SHARD_REBUILD;
  s->status &= ~(SHARD_PAUSED | SHARD_DROP);
  s->follow_addr = ip;
  s->rebuild_offset = 0;
  s->dial_wait = 0;
  repl_drop_link(w, s);
  return 0;
}

static void admin_drop(struct worker* w, struct shard* s) {
  s->status |= SHARD_REPLICA | SHARD_DROP;
  s->status &= ~(SHARD_FOLLOWING | SHARD_REBUILD | SHARD_PAUSED);
  repl_drop_link(w, s);
}

static int admin_map(struct worker* w, const uint8_t* buf, size_t len) {
  const size_t header_len = sizeof(uint32_t) + sizeof(uint16_t) + sizeof(uint16_t); 
  if(len < header_len) return -400;

  uint32_t gen;
  uint16_t p_len;
  uint16_t r_len;
  memcpy(&gen, buf, sizeof(gen));
  memcpy(&p_len, buf + sizeof(gen), sizeof(p_len));
  memcpy(&r_len, buf + sizeof(gen) + sizeof(p_len), sizeof(r_len));
  if(gen < w->map_gen) return -409;

  uint8_t role[SHARDS_CAP];
  struct sockaddr_in follow[SHARDS_CAP];
  memset(role, SHARD_ROLE_NONE, sizeof(role));
  memset(follow, 0, sizeof(follow));

  const uint8_t* ptr = buf + header_len;
  const uint8_t* end = buf + len;

  for(int i = 0; i < p_len; i++) {
    uint16_t shard_idx;
    if((size_t)(end - ptr) < sizeof(shard_idx)) return -400;
    memcpy(&shard_idx, ptr, sizeof(shard_idx));
    ptr += sizeof(shard_idx);
    if(shard_idx >= SHARDS_CAP) return -400;
    if(role[shard_idx] != SHARD_ROLE_NONE) return -400;
    role[shard_idx] = SHARD_ROLE_PRIMARY;
  }

  for(int i = 0; i < r_len; i++) {
    uint16_t shard_idx;
    uint16_t port;
    uint8_t addr_len;
    if((size_t)(end - ptr) < 5) return -400;
    memcpy(&shard_idx, ptr, sizeof(shard_idx));
    memcpy(&port, ptr + sizeof(shard_idx), sizeof(port));
    addr_len = ptr[sizeof(shard_idx) + sizeof(port)];
    ptr += sizeof(shard_idx) + sizeof(port) + sizeof(addr_len);
    if(addr_len != 4 || (size_t)(end - ptr) < 4) return -400;
    if(shard_idx >= SHARDS_CAP) return -400;
    if(role[shard_idx] != SHARD_ROLE_NONE) return -400;
    role[shard_idx] = SHARD_ROLE_REPLICA;
    follow[shard_idx].sin_family = AF_INET;
    follow[shard_idx].sin_port = htons(port);
    memcpy(&follow[shard_idx].sin_addr, ptr, 4);
    ptr += 4;
  }

  if(ptr != end) return -400;

  int rt = 0;
  for(uint8_t idx = 0; idx < SHARDS_CAP; idx++) {
    struct shard* s = w->shards[idx];
    int result = 0;
    switch(role[idx]) {
      case SHARD_ROLE_PRIMARY: 
        result = admin_primary(w, idx); break;
      case SHARD_ROLE_REPLICA: 
        result = admin_replica(w, idx, follow[idx]); break;
      default: 
        if(s != NULL) admin_drop(w, s);
    }
    if(result < 0) rt = result;
  }

  if(rt == 0) w->map_gen = gen;
  return rt;
}

// TODO:
static void admin_status(struct worker* w, struct conn* c) {
  const size_t hdr = 160;
  char* out = (char*)c->resp_buf;
  char* body = out + hdr;
  size_t cap = RESP_BUF_CAP - hdr;
  size_t n = (size_t)snprintf(body, cap, "gen=%u\n", w->map_gen);

  for(int i = 0; i < SHARDS_CAP; i++) {
    const struct shard* s = w->shards[i];
    if(s == NULL || (s->status & (SHARD_REPLICA | SHARD_DROP))) continue;

    long long lag = -1;
    if(s->conn_idx >= 0) {
      const struct conn* pc = &w->conns[s->conn_idx];
      int streaming = (pc->status & CONN_REPL_STREAMING) && !(pc->status & CONN_REPL_REPLICA);
      if(streaming) lag = (long long)(s->wal.durable_offset - pc->repl_acked);
    }

    int m = snprintf(body + n, cap - n, "%d %lld\n", i, lag);
    if(m < 0 || (size_t)m >= cap - n) break;
    n += (size_t)m;
  }

  int h = snprintf(out, hdr,
    "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: %zu\r\nConnection: close\r\n\r\n", n);
  memmove(out + h, body, n);
  c->status &= ~CONN_KEEP_ALIVE;
  conn_resp(w, c, c->resp_buf, (uint32_t)(h + n));
}

static inline void admin_resp_result(struct worker* w, struct conn* c, int result) {
  switch(result) {
    case(-400): admin_resp(w, c, RESP_400_CLOSE, sizeof(RESP_400_CLOSE)-1); break;
    case(-409): admin_resp(w, c, RESP_409_CLOSE, sizeof(RESP_409_CLOSE)-1); break;
    case(-413): admin_resp(w, c, RESP_413_CLOSE, sizeof(RESP_413_CLOSE)-1); break;
    case(-503): admin_resp(w, c, RESP_503_CLOSE, sizeof(RESP_503_CLOSE)-1); break;
    case(0):    admin_resp(w, c, RESP_200_CLOSE, sizeof(RESP_200_CLOSE)-1); break;
    default:    assert(0);
  }
}

void admin_on_recv(struct worker* w, struct conn* c, const uint8_t* buf, uint32_t len) {
  if(c->status & CONN_WRITING) return;

  int overflow = len > REQ_BUF_CAP - c->req_len;
  if(overflow) {
    admin_resp(w, c, RESP_413_CLOSE, sizeof(RESP_413_CLOSE)-1);
    return;
  }
  memcpy(c->req_buf + c->req_len, buf, len);
  c->req_len += len;

  size_t headers_len = HEADERS_LEN;
  struct phr_header headers[HEADERS_LEN];
  const char* method;
  const char* path;
  size_t method_len;
  size_t path_len;
  int version;
  
  int body_idx = phr_parse_request((char*)c->req_buf, c->req_len, &method, &method_len, &path, &path_len, &version, headers, &headers_len, 0);

  switch(body_idx) {
    case(PHR_INCOMPLETE): // -2
      if(c->req_len == REQ_BUF_CAP) {
        admin_resp(w, c, RESP_413_CLOSE, sizeof(RESP_413_CLOSE)-1);
      }
      return;
    case(PHR_BAD_REQUEST): // -1
      admin_resp(w, c, RESP_400_CLOSE, sizeof(RESP_400_CLOSE)-1);
      return;
  }

  int content_len = -1;
  for(size_t i = 0; i < headers_len; i++) {
    struct phr_header* h = headers + i;
    if(MATCH_NO_CASE(h->name, h->name_len, HEADER_NAME_CONTENT_LENGTH)) {
      parse_int((uint8_t*)h->value, h->value_len, &content_len);
    }
  }

  const uint8_t* body_buf = c->req_buf + body_idx;
  size_t body_len = c->req_len - body_idx;

  int method_get = MATCH_CASE(method, method_len, METHOD_GET);
  int method_post = MATCH_CASE(method, method_len, METHOD_POST);

  int result;
  size_t idx;
  const char* str;
  size_t str_len;
  int shard_idx;
  struct shard* s;
  // uint16_t port;
  // uint8_t addr_len;
  // struct sockaddr_in ip;

  if(method_get) goto get;
  if(method_post) goto post;

  // method != GET, POST
  admin_resp(w, c, RESP_400_CLOSE, sizeof(RESP_400_CLOSE)-1);
  return;

  // TODO: make each goto and label into its own function
get: 
  if(MATCH_CASE(path, path_len, "/__admin/health")) {
    admin_resp(w, c, RESP_200_CLOSE, sizeof(RESP_200_CLOSE)-1);
    return;
  }

  if(MATCH_CASE(path, path_len, "/__admin/status")) {
    admin_status(w, c);
    return;
  }

  admin_resp(w, c, RESP_404_CLOSE, sizeof(RESP_404_CLOSE)-1);
  return;
post:
  if(content_len < 0) {
    admin_resp(w, c, RESP_400_CLOSE, sizeof(RESP_400_CLOSE)-1);
    return;
  }

  int body_incomplete = (size_t)content_len > body_len;
  if(body_incomplete) {
    return;
  }

  int pipelined = (size_t)content_len < body_len;
  if(pipelined) {
    admin_resp(w, c, RESP_400_CLOSE, sizeof(RESP_400_CLOSE)-1);
    return;
  }

  if(MATCH_CASE(path, path_len, "/__admin/map")) {
    result = admin_map(w, body_buf, body_len);
    worker_state_save(w);
    admin_resp_result(w, c, result);
    return;
  }

  idx = parse_find_r((uint8_t*)path, path_len, '/');
  str = path + idx + 1;
  str_len = path_len - idx - 1;
  result = parse_int((uint8_t*)str, str_len, &shard_idx);
  if(result < 0) {
      admin_resp(w, c, RESP_400_CLOSE, sizeof(RESP_400_CLOSE)-1);
      return;
  }
  path_len = idx;

  // if(MATCH_CASE(path, path_len, "/__admin/shard/primary")) {
  //   result = admin_primary(w, shard_idx);
  //   worker_state_save(w);
  //   admin_resp_result(w, c, result);
  //   return;
  // }
  //
  // if(MATCH_CASE(path, path_len, "/__admin/shard/replica")) {
  //   // TODO: move into own function? reuse?
  //   memcpy(&port, body_buf, sizeof(port));
  //   memcpy(&addr_len, body_buf + sizeof(port), 1);
  //   memcpy(&ip.sin_addr, body_buf + sizeof(port) + 1, 4);
  //   memset(&ip.sin_zero, 0, sizeof(ip.sin_zero));
  //   ip.sin_family = AF_INET;
  //   ip.sin_port = htons(port);
  //   result = admin_replica(w, shard_idx, ip);
  //   worker_state_save(w);
  //   admin_resp_result(w, c, result);
  //   return;
  // }

  if(shard_idx >= SHARDS_CAP) {
    admin_resp(w, c, RESP_400_CLOSE, sizeof(RESP_400_CLOSE)-1);
    return;
  }

  s = w->shards[shard_idx];
  if(s == NULL) {
    admin_resp(w, c, RESP_404_CLOSE, sizeof(RESP_404_CLOSE)-1);
    return;
  }

  if(MATCH_CASE(path, path_len, "/__admin/shard/pause")) {
    s->status |= SHARD_PAUSED;
    admin_resp(w, c, RESP_200_CLOSE, sizeof(RESP_200_CLOSE)-1);
    return;
  }

  if(MATCH_CASE(path, path_len, "/__admin/shard/resume")) {
    s->status &= ~SHARD_PAUSED;
    admin_resp(w, c, RESP_200_CLOSE, sizeof(RESP_200_CLOSE)-1);
    return;
  }

  admin_resp(w, c, RESP_404_CLOSE, sizeof(RESP_404_CLOSE)-1);
}

