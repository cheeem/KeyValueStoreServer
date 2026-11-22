#include <stdint.h>
#include <stddef.h>
#include <string.h>

#include "parse.h"

#define VAL_JSON_KEY "\"value\""

static inline int is_whitespace(uint8_t ch) {
  return ch == ' ' || ch == '\t' || ch == '\r' || ch == '\n';
}

int parse_val_json(const uint8_t* buf, size_t len, const uint8_t** val, uint32_t* val_len) {
  if(len == 0) return -1;

  uint8_t const* ptr = buf;
  uint8_t const* end = buf + len;
  uint8_t const* last = end - 1;

  for(; ptr < last && is_whitespace(*ptr); ptr++);
  if(*ptr != '{') return -1;
  ptr++;

  for(; ptr < last && is_whitespace(*ptr); ptr++);
  if((ptrdiff_t)(last - ptr) < (ptrdiff_t)(sizeof(VAL_JSON_KEY) + 3)) return -1;
  if(memcmp((const char*)ptr, VAL_JSON_KEY, sizeof(VAL_JSON_KEY)-1) != 0) return -1;
  ptr += sizeof(VAL_JSON_KEY)-1;

  for(; ptr < last && is_whitespace(*ptr); ptr++);
  if(*ptr != ':') return -1;
  ptr++;

  for(; ptr < last && is_whitespace(*ptr); ptr++);
  if(*ptr != '"') return -1;
  ptr++;
  const uint8_t* tmp_val = ptr;

  int escaped = 0;
  for(; ptr < last && (*ptr != '"' || escaped); ptr++) {
    escaped = (!escaped) & (*ptr == '\\');
  }
  if(ptr == last) return -1;
  uint32_t tmp_val_len = (uint32_t)(ptr - tmp_val);
  if(tmp_val_len == 0) return -1;
  ptr++;

  for(; ptr < last && is_whitespace(*ptr); ptr++);
  if(*ptr != '}') return -1;
  ptr++;

  for(; ptr < end && is_whitespace(*ptr); ptr++);
  if(ptr != end) return -1;
  
  *val = tmp_val;
  *val_len = tmp_val_len;
  return 0;
}

int parse_int(const uint8_t* ptr, size_t len, int* out) {
  if(len == 0) return -1;

  int n = 0;
  for(size_t i = 0; i < len; i++) {
    uint8_t c = ptr[i];
    if(c < '0' || c > '9') {
      return -1;
    }
    int digit = c - '0';
    n = n * 10 + digit;
  }

  *out = n;
  return 0;
}
