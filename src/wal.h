#pragma once

#include <stdint.h>
#include <stddef.h>

struct store;

#define WAL_WRITE_BUF_CAP (1024ull * 128)
#define WAL_READ_BUF_CAP (1024ull * 1024)
#define WAL_PREALLOC_LEN (1024ull * 1024 * 4)
#define WAL_HEADER_LEN (sizeof(uint32_t) + sizeof(uint8_t) + sizeof(uint8_t) + sizeof(uint32_t))

enum replay_result {
  REPLAY_MORE = 0,
  REPLAY_INVALID = 1,
  REPLAY_FAILED = -1
};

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

static inline uint64_t wal_end_offset(const struct wal* wal) {
  return wal->file_offset + wal->lens[0] + wal->lens[1];
}

static inline uint32_t wal_room(const struct wal* wal) {
  uint32_t idx = wal->status & WAL_ACTIVE_IDX;
  return (uint32_t)(WAL_WRITE_BUF_CAP - wal->lens[idx]);
}

static inline int wal_has_room(const struct wal* wal, uint8_t key_len, uint32_t val_len) {
  if(wal->status & WAL_FATAL) return 0;
  size_t record_len = WAL_HEADER_LEN + key_len + val_len;
  return record_len <= wal_room(wal);
}

void crc32c_init(void);
int wal_record_len(const uint8_t* buf, size_t len);
int wal_append(struct wal* wal, uint8_t op, const uint8_t* key, uint8_t key_len, const uint8_t* val, uint32_t val_len);
int wal_append_buf(struct wal* wal, const uint8_t* buf, uint32_t len);
int wal_replay(struct store* store, const uint8_t* record, size_t record_len);
int wal_replay_buf(struct store* store, const uint8_t* buf, size_t len, size_t* replay_offset);
int wal_replay_file(int fd, struct store* store, uint64_t* replay_offset);
int wal_init(struct wal* wal, struct store* store, const char* path, const char* dir_path);
void wal_close(struct wal* wal);
void wal_fatal(struct worker* w, struct wal* wal, int res);
void wal_submit_write(struct worker* w, struct wal* wal, uint8_t shard_idx);
void wal_pump(struct worker* w, struct wal* wal, uint8_t shard_idx);
int wal_drained(const struct wal* wal);
