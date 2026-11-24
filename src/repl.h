#pragma once

#include <stdint.h>
#include <netinet/in.h>
#include "wal.h"

struct worker;
struct conn;
struct shard;

#define REPL_HELLO_LEN 10 // replica to primary: [u16 shard_idx][u64 offset]
#define REPL_REPLY_LEN 9  // primary to replica: [u8 status][u64 offset]
#define REPL_ACK_LEN 8    // replica to primary: [u64 durable_offset]
#define REPL_WINDOW (WAL_WRITE_BUF_CAP / 2)
#define REPL_DIAL_WAIT_TICKS 200
#define REPL_FSYNC_TICKS 4

enum repl_reply { REPL_OK = 0, REPL_DIVERGED = 1, REPL_REFUSED = 2 };

int addr_make(struct sockaddr_in* addr, const char* ip, unsigned port);
void repl_dial(struct worker* w, struct shard* s);
void repl_drop_link(struct worker* w, struct shard* s);
void repl_on_socket(struct worker* w, uint32_t shard_idx, int res);
void repl_on_connect(struct worker* w, struct conn* c, int res);
void repl_on_read(struct worker* w, struct conn* c, int res);
void repl_on_recv(struct worker* w, struct conn* c, const uint8_t* data, uint32_t len);
void repl_on_sent(struct worker* w, struct conn* c);
void repl_on_durable(struct worker* w, struct shard* s);
void repl_on_conn_close(struct worker* w, struct conn* c);

