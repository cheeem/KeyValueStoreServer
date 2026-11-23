#pragma once

#include <stdint.h>

struct worker;
#include "worker.h"
#include "wal.h"

#define REQ_BUF_CAP 2048
#define RESP_BUF_CAP 2048
#define RESP_GET_HEADERS_CAP 128

#define KEY_CAP 128
#define VAL_CAP (RESP_BUF_CAP - RESP_GET_HEADERS_CAP - WAL_HEADER_LEN)

struct conn {
  const uint8_t* resp_ptr;
  uint32_t req_len;
  uint32_t resp_len;
  uint32_t resp_sent;
  uint32_t sqe_len;
  uint32_t conn_idx;
  uint32_t gen;
  uint16_t status;
  uint8_t shard_idx;
  uint64_t repl_offset;
  uint64_t repl_acked;
  uint8_t req_buf[REQ_BUF_CAP];
  uint8_t resp_buf[RESP_BUF_CAP];
}; 
// TODO: consider separate req/resp_buf arrays that are indexed with conn_idx

enum conn_status_mask {
  CONN_PEER             = 3,
  CONN_IN_USE           = (1 << 2),
  CONN_KEEP_ALIVE       = (1 << 3),
  CONN_CLOSING          = (1 << 4),
  CONN_RECV_ARMED       = (1 << 5),
  CONN_WRITING          = (1 << 6), // 0 = reading, 1 = writing
  CONN_CANCEL_SUBMITTED = (1 << 7),
  CONN_CLOSE_SUBMITTED  = (1 << 8),
  CONN_REPL_RECEIVER    = (1 << 9),
  CONN_REPL_STREAMING   = (1 << 10),
  CONN_REPL_READING     = (1 << 11),
  CONN_ACK_PENDING      = (1 << 12)
};

struct conn* conn_init(struct worker* w, uint32_t conn_idx, uint8_t socket_idx);
int conn_arm_recv(struct worker* w, struct conn* c);
int conn_start_send(struct worker* w, struct conn* c);
void conn_advance_close(struct worker* w, struct conn* c);
void conn_start_close(struct worker* w, struct conn* c);
void conn_req(struct worker *w, struct conn *c, const uint8_t *data, uint32_t len);
