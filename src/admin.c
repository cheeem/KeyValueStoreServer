#include <stdio.h>
#include <string.h>
#include <arpa/inet.h>

#include "../lib/picohttpparser.h"
#include "worker.h"
#include "conn.h"
#include "wal.h"
#include "repl.h"
#include "admin.h"
#include "parse.h"

#include <unistd.h>

static const uint8_t RESP_200_CLOSE[] = "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
static const uint8_t RESP_400_CLOSE[] = "HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
static const uint8_t RESP_404_CLOSE[] = "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
static const uint8_t RESP_409_CLOSE[] = "HTTP/1.1 404 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
static const uint8_t RESP_413_CLOSE[] = "HTTP/1.1 413 Content Too Large\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
static const uint8_t RESP_503_CLOSE[] = "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nRetry-After: 1\r\nConnection: close\r\n\r\n";

static inline void admin_resp(struct worker* w, struct conn* c, const uint8_t* buf, uint32_t len) {
  c->status &= ~CONN_KEEP_ALIVE;
  conn_resp(w, c, buf, len);
}

static uint32_t admin_fmt_roles(struct worker* w, struct conn* c) {
  // TODO:
  return 0;
}

// "make this node the primary for shard id": create it, promote it, or no-op
static void admin_primary(struct worker* w, struct conn* c, uint32_t id) {
  struct shard* s = w->shards[id];
  if(s == NULL) {
    s = worker_shard_open(w, id);
    if(s == NULL) {
      admin_resp(w, c, RESP_503_CLOSE, sizeof(RESP_503_CLOSE)-1);
      return;
    }
    goto success;
  } 

  if(s->status & SHARD_REPLICA) {
    if(s->status & SHARD_REBUILD) {
      admin_resp(w, c, RESP_409_CLOSE, sizeof(RESP_409_CLOSE)-1);
      return;
    }
    s->status &= ~(SHARD_REPLICA | SHARD_FOLLOWING);
    repl_drop_link(w, s);
    // goto success;
  }

success:
  worker_state_save(w);
  admin_resp(w, c, RESP_200_CLOSE, sizeof(RESP_200_CLOSE)-1);
}

// "make this node a replica of shard id following ip:port": create, demote, or retarget
static void admin_replica(struct worker* w, struct conn* c, uint32_t id, const char* ip, uint16_t port) {
  struct sockaddr_in addr;
  if(addr_make(&addr, ip, port) < 0) {
    admin_resp(w, c, RESP_400_CLOSE, sizeof(RESP_400_CLOSE)-1);
    return;
  }

  struct shard* s = w->shards[id];
  if(s == NULL) {
    s = worker_shard_open(w, id);
    if(s == NULL) {
      admin_resp(w, c, RESP_503_CLOSE, sizeof(RESP_503_CLOSE)-1);
      return;
    }
    s->status |= SHARD_REPLICA | SHARD_FOLLOWING;
    s->follow_addr = addr;
    goto success;
  }

  int was_primary = (s->status & SHARD_REPLICA) != 0;
  int new_source = 
    was_primary ||
    s->follow_addr.sin_addr.s_addr != addr.sin_addr.s_addr ||
    s->follow_addr.sin_port != addr.sin_port;
  if(new_source) {
    s->status |= SHARD_REPLICA | SHARD_FOLLOWING | SHARD_REBUILD;
    s->status &= ~SHARD_PAUSED;
    s->rebuild_offset = 0;
    s->follow_addr = addr;
    s->dial_wait = 0;
    repl_drop_link(w, s);
    // goto success;
  }

success:
  worker_state_save(w);
  admin_resp(w, c, RESP_200_CLOSE, sizeof(RESP_200_CLOSE)-1);
}

void admin_on_recv(struct worker* w, struct conn* c, const uint8_t* data, uint32_t len) {
  if(c->status & CONN_WRITING) return;

  int overflow = len > REQ_BUF_CAP - c->req_len;
  if(overflow) {
    admin_resp(w, c, RESP_413_CLOSE, sizeof(RESP_413_CLOSE)-1);
    return;
  }
  memcpy(c->req_buf + c->req_len, data, len);
  c->req_len += len;

  size_t headers_len = HEADERS_LEN;
  struct phr_header headers[HEADERS_LEN];
  const char* method;
  const char* path;
  size_t method_len;
  size_t path_len;
  int version;
  
  int body_idx = phr_parse_request((char*)c->req_buf, c->req_len, &method, &method_len, &path, &path_len, &version, headers, &headers_len, 0);
  const uint8_t* body_buf = c->req_buf + body_idx;
  size_t body_len = c->req_len - body_idx;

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

  int method_get = MATCH_CASE(method, method_len, METHOD_GET);
  int method_post = MATCH_CASE(method, method_len, METHOD_POST);

  size_t idx;
  const char* str;
  size_t str_len;
  int shard_idx;
  int result;
  struct shard* s;
  char ip[16];
  uint32_t port;
  uint32_t resp_len;

  if(method_get) goto get;
  if(method_post) goto post;

  // method != GET, POST
  admin_resp(w, c, RESP_400_CLOSE, sizeof(RESP_400_CLOSE)-1);
  return;

get: 
  if(MATCH_CASE(path, path_len, "/__admin/health")) {
    admin_resp(w, c, RESP_200_CLOSE, sizeof(RESP_200_CLOSE)-1);
    return;
  }

  if(MATCH_CASE(path, path_len, "/__admin/roles")) {
    resp_len = admin_fmt_roles(w, c);
    admin_resp(w, c, c->resp_buf, resp_len);
    return;
  }

  // TODO: throw shard_idx parsing into its own function
  // would probably overwrite the next byte after path
  // im fine with that if it works
  idx = parse_find_r((uint8_t*)path, path_len, '/');
  str = path + idx + 1;
  str_len = path_len - idx - 1;
  result = parse_int((uint8_t*)str, str_len, &shard_idx);
  if(result < 0) {
      admin_resp(w, c, RESP_400_CLOSE, sizeof(RESP_400_CLOSE)-1);
      return;
  }
  path_len = idx;

  s = w->shards[shard_idx];

  if(MATCH_CASE(path, path_len, "/__admin/shard/role")) {
    if(s == NULL)
      admin_resp(w, c, RESP_404_CLOSE, sizeof(RESP_404_CLOSE)-1);
    else
      admin_resp(w, c, RESP_200_CLOSE, sizeof(RESP_200_CLOSE)-1);
    return;
  }

  admin_resp(w, c, RESP_404_CLOSE, sizeof(RESP_404_CLOSE)-1);
  return;
post:
  idx = parse_find_r((uint8_t*)path, path_len, '/');
  str = path + idx + 1;
  str_len = path_len - idx - 1;
  result = parse_int((uint8_t*)str, str_len, &shard_idx);
  if(result < 0) {
      admin_resp(w, c, RESP_400_CLOSE, sizeof(RESP_400_CLOSE)-1);
      return;
  }
  path_len = idx;
  if(MATCH_CASE(path, path_len, "/__admin/shard/primary")) {
    admin_primary(w, c, shard_idx);
    return;
  }

  if(MATCH_CASE(path, path_len, "/__admin/shard/replica")) {
    // TODO: move parsing into admin_replica? length check?
    result = sscanf((char*)body_buf, "%15[0-9.]:%u", ip, &port);
    if(result != 2) {
      admin_resp(w, c, RESP_400_CLOSE, sizeof(RESP_400_CLOSE)-1);
      return;
    }
    admin_replica(w, c, shard_idx, ip, port);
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

