#pragma once

#include <stdint.h>

int parse_val_json(const uint8_t* buf, size_t len, const uint8_t** val, uint32_t* val_len);
int parse_int(const uint8_t* ptr, size_t len, int* out);

static inline size_t parse_find(const uint8_t* ptr, size_t len, uint8_t target) {
  size_t i = 0;
  for(; i < len && *(ptr + i) != target; i++);
  return i;
}


static inline size_t parse_find_r(const uint8_t* ptr, size_t len, uint8_t target) {
  size_t i = 0;
  const uint8_t* end = ptr + len;
  for(; i < len && *(end - i) != target; i++);
  return i;
}
