#include <stdlib.h>
#include <string.h>
#include "store.h"

#define TAB_INIT_CAP 4096
#define ARENA_INIT_CAP (1024ull * 1024) // 1 MiB

// http://www.isthe.com/chongo/tech/comp/fnv/
#define FNV_OFFSET_BASIS 0xcbf29ce484222325ULL 
#define FNV_PRIME 0x100000001b3ULL

// https://github.com/aappleby/smhasher/blob/master/src/MurmurHash3.cpp
#define FMIX_MULT_1 0xff51afd7ed558ccdULL
#define FMIX_MULT_2 0xc4ceb9fe1a85ec53ULL

// https://arxiv.org/abs/1406.2294
#define JUMP_LCG_MULT 2862933555777941757ULL

static uint64_t hash64(const uint8_t* data, size_t data_len) {
  uint64_t hash = FNV_OFFSET_BASIS;

  for(size_t i = 0; i < data_len; i++) {
    hash ^= data[i];
    hash *= FNV_PRIME;
  }

  hash ^= hash >> 33;
  hash *= FMIX_MULT_1;
  hash ^= hash >> 33;
  hash *= FMIX_MULT_2;
  hash ^= hash >> 33;
  return hash;
}

static uint32_t jump_hash(uint64_t hash, int32_t buckets_len) {
  int64_t bucket = -1;
  int64_t next = 0;

  while(next < buckets_len) {
    bucket = next;
    hash = hash* JUMP_LCG_MULT + 1;

    double scale = (double)(1LL << 31) / (double)((hash >> 33) + 1);
    next = (int64_t)((double)(bucket + 1) * scale);
  }

  return (uint32_t)bucket;
}

uint32_t owner_of(const uint8_t* key, uint32_t key_len, uint32_t shards_len) {
  return jump_hash(hash64(key, key_len), (int32_t)shards_len);
}

int store_init(struct shard* s) {
  memset(s, 0, sizeof* s);

  s->tab = calloc(TAB_INIT_CAP, sizeof* s->tab);
  s->arena = malloc(ARENA_INIT_CAP);

  int alloc_failed = s->tab == NULL || s->arena == NULL;
  if(alloc_failed) {
    store_free(s);
    return -1;
  }

  s->tab_cap = TAB_INIT_CAP;
  s->arena_cap = ARENA_INIT_CAP;
  return 0;
}

void store_free(struct shard* s) {
  free(s->tab);
  free(s->arena);
  memset(s, 0, sizeof* s);
}

static struct kv_entry* find(struct shard* s, uint64_t hash, const uint8_t* key, uint32_t key_len) {
  uint32_t mask = s->tab_cap - 1;
  uint32_t i = (uint32_t)hash & mask;

  while(1) {
    struct kv_entry* e = &s->tab[i];

    int slot_empty = e->key_len == 0;
    if(slot_empty) return e;

    int same_key =
      e->hash == hash &&
      e->key_len == key_len &&
      memcmp(s->arena + e->key_off, key, key_len) == 0;
    if(same_key) return e;

    i = (i + 1) & mask;
  }
}

static int tab_grow(struct shard* s) {
  int cannot_double = s->tab_cap > UINT32_MAX / 2;
  if(cannot_double) return -1;

  uint32_t new_cap = s->tab_cap* 2;
  uint32_t new_mask = new_cap - 1;

  struct kv_entry* new_tab = calloc(new_cap, sizeof* new_tab);
  if(new_tab == NULL) return -1;

  for(uint32_t i = 0; i < s->tab_cap; i++) {
    const struct kv_entry* e = &s->tab[i];

    int slot_empty = e->key_len == 0;
    if(slot_empty) continue;

    uint32_t j = (uint32_t)e->hash & new_mask;
    while(new_tab[j].key_len != 0) {
      j = (j + 1) & new_mask;
    }
    new_tab[j] = *e;
  }

  free(s->tab);
  s->tab = new_tab;
  s->tab_cap = new_cap;
  return 0;
}

static int arena_reserve(struct shard* s, size_t extra) {
  int offsets_would_overflow = extra > UINT32_MAX - s->arena_len;
  if(offsets_would_overflow) return -1;

  size_t need = s->arena_len + extra;
  int already_fits = need <= s->arena_cap;
  if(already_fits) return 0;

  size_t new_cap = s->arena_cap;
  while(new_cap < need) {
    new_cap *= 2;
  }

  int past_offset_range = new_cap > UINT32_MAX;
  if(past_offset_range) new_cap = UINT32_MAX;

  uint8_t* new_arena = realloc(s->arena, new_cap);
  if(new_arena == NULL) return -1;

  s->arena = new_arena;
  s->arena_cap = new_cap;
  return 0;
}

static int put_existing(struct shard* s, struct kv_entry* e, const uint8_t* val, uint32_t val_len) {
  int fits_in_place = val_len <= e->val_cap;
  if(fits_in_place) {
    memcpy(s->arena + e->val_off, val, val_len);
    e->val_len = val_len;
    return 0;
  }

  if(arena_reserve(s, val_len) < 0) return -1;

  memcpy(s->arena + s->arena_len, val, val_len);
  s->orphaned += e->val_cap;
  e->val_off = (uint32_t)s->arena_len;
  e->val_len = val_len;
  e->val_cap = val_len;
  s->arena_len += val_len;
  return 0;
}

static int put_new(
  struct shard* s,
  struct kv_entry* e,
  uint64_t hash,
  const uint8_t* key,
  uint32_t key_len,
  const uint8_t* val,
  uint32_t val_len
) {
  int load_would_exceed_half = (uint64_t)(s->count + 1) * 2 > s->tab_cap;
  if(load_would_exceed_half) {
    if(tab_grow(s) < 0) return -1;
    e = find(s, hash, key, key_len);
  }

  if(arena_reserve(s, (size_t)key_len + val_len) < 0) return -1;

  uint8_t* dst = s->arena + s->arena_len;
  memcpy(dst, key, key_len);
  memcpy(dst + key_len, val, val_len);

  e->hash = hash;
  e->key_off = (uint32_t)s->arena_len;
  e->key_len = key_len;
  e->val_off = (uint32_t)s->arena_len + key_len;
  e->val_len = val_len;
  e->val_cap = val_len;

  s->arena_len += (size_t)key_len + val_len;
  s->count++;
  return 0;
}

int store_put(struct shard* s, const uint8_t* key, uint32_t key_len, const uint8_t* val, uint32_t val_len) {
  int empty_key = key_len == 0;
  if(empty_key) return -1;

  uint64_t hash = hash64(key, key_len);
  struct kv_entry* e = find(s, hash, key, key_len);

  int key_exists = e->key_len != 0;
  if(key_exists) return put_existing(s, e, val, val_len);

  return put_new(s, e, hash, key, key_len, val, val_len);
}

int store_get(struct shard* s, const uint8_t* key, uint32_t key_len, const uint8_t **val, uint32_t* val_len) {
  int empty_key = key_len == 0;
  if(empty_key) return -1;

  struct kv_entry* e = find(s, hash64(key, key_len), key, key_len);

  int key_missing = e->key_len == 0;
  if(key_missing) return -1;

  *val = s->arena + e->val_off;
  *val_len = e->val_len;
  return 0;
}
