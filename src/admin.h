#pragma once

#include <stdint.h>

struct worker;
struct conn;

void admin_on_recv(struct worker* w, struct conn* c, const uint8_t* data, uint32_t len);
