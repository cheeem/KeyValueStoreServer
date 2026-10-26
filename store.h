#ifndef KVSS_STORE_H
#define KVSS_STORE_H

#include <stdint.h>
#include <stddef.h>

struct kv_entry {
  uint64_t hash;
  uint32_t key_off; 
  uint32_t key_len;
  uint32_t val_off;
  uint32_t val_len;
  uint32_t val_cap;
};

struct shard {
  struct kv_entry *tab;
  uint8_t *arena;
  size_t arena_len;
  size_t arena_cap;
  size_t orphaned;
  uint32_t tab_cap;
  uint32_t count;
};

int store_init(struct shard *s);
void store_free(struct shard *s);
int store_put(struct shard *s, const uint8_t *key, uint32_t key_len, const uint8_t *val, uint32_t val_len);
int store_get(struct shard *s, const uint8_t *key, uint32_t key_len, const uint8_t **val, uint32_t *val_len);
uint32_t owner_of(const uint8_t *key, uint32_t key_len, uint32_t nshards);

#endif
