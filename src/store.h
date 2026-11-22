#pragma once

#include <stdint.h>
#include <stddef.h>

enum store_op { 
  STORE_GET = 0, 
  STORE_PUT = 1,
  STORE_DEL = 2,
};

struct kv_entry {
  uint64_t hash;
  uint32_t key_off; 
  uint32_t key_len;
  uint32_t val_off;
  uint32_t val_len;
  uint32_t val_cap;
};

struct store {
  struct kv_entry* table;
  uint8_t* arena;
  size_t arena_len;
  size_t arena_cap;
  size_t orphaned;
  uint32_t table_cap;
  uint32_t table_len;
};

int store_init(struct store* s);
void store_free(struct store* s);
int store_put(struct store* s, const uint8_t* key, uint32_t key_len, const uint8_t* val, uint32_t val_len);
int store_get(struct store* s, const uint8_t* key, uint32_t key_len, const uint8_t **val, uint32_t* val_len);
