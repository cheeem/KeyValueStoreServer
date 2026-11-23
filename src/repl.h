#pragma once

#include <stdint.h>

void repl_on_conn_close(struct worker* w, struct conn* c);
void repl_on_connect(struct worker* w, struct conn* c);
void repl_on_read(struct worker* w, struct conn* c, int res);
void repl_on_recv(struct worker* w, struct conn* c, const uint8_t* data, uint32_t len);
void repl_on_sent(struct worker* w, struct conn* c);
void repl_on_durable(struct worker* w, struct shard* s);
