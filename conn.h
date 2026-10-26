#ifndef KVSS_CONN_H
#define KVSS_CONN_H

#include <stdint.h>

struct worker;
#include "worker.h"

#define REQ_BUF_CAP 2048
#define RESP_BUF_CAP 2048
#define RESP_GET_HEADERS_CAP 128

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
  CONN_WAITING, // awaiting fsync
  CONN_WRITING
};

struct conn {
  const uint8_t* resp_ptr;
  uint32_t req_len;
  uint32_t resp_len;
  uint32_t resp_sent;
  uint32_t gen;
  uint32_t sqe_len;
  int conn_idx;
  uint16_t status;
  enum conn_state state;
  uint8_t req_buf[REQ_BUF_CAP];
  uint8_t resp_buf[RESP_BUF_CAP];
};

struct conn* conn_init(struct worker* w, int conn_idx);
int conn_arm_recv(struct worker* w, struct conn* c);
int conn_start_send(struct worker* w, struct conn* c);
void conn_advance_close(struct worker* w, struct conn* c);
void conn_start_close(struct worker* w, struct conn* c);
void conn_req(struct worker *w, struct conn *c, const uint8_t *data, uint32_t len);

#endif
