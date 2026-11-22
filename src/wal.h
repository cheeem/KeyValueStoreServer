#pragma once

#include <stdint.h>
#include <stddef.h>

struct store;

#define WAL_WRITE_BUF_CAP (1024ull * 128)
#define WAL_READ_BUF_CAP (1024ull * 1024)
#define WAL_PREALLOC_LEN (1024ull * 1024 * 4)

enum wal_status_mask {
  WAL_ACTIVE_IDX   = 1,
  WAL_WRITING      = (1 << 1),
  WAL_SYNCING      = (1 << 2),
  WAL_WRITE_WANTED = (1 << 3),
  WAL_FSYNC_WANTED = (1 << 4),
  WAL_UNSYNCED     = (1 << 5),
  WAL_RETRY        = (1 << 6),
  WAL_FATAL        = (1 << 7)
};

struct wal {
  uint8_t* bufs[2];
  uint32_t lens[2];
  uint32_t flush_written;
  uint32_t status;
  uint64_t file_offset;
  uint64_t durable_offset;
  uint64_t alloc_len;
  int fd;
};

struct worker;

int wal_replay(int fd, struct store* store, uint64_t* replay_offset);
int wal_init(struct wal* wal, struct store* store, const char* path, const char* dir_path);
int wal_has_room(const struct wal* wal, uint8_t key_len, uint32_t val_len);
int wal_append(struct wal* wal, uint8_t op, const uint8_t* key, uint8_t key_len, const uint8_t* val, uint32_t val_len);
int wal_drained(const struct wal* wal);
void wal_pump(struct worker* w, struct wal* wal, uint8_t shard_idx);
void wal_submit_write(struct worker* w, struct wal* wal, uint8_t shard_idx);
void wal_close(struct wal* wal);
void wal_fatal(struct worker* w, struct wal* wal, int res);
