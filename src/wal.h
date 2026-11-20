#ifndef KVSS_WAL
#define KVSS_WAL

#include <stdint.h>
#include <stddef.h>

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
  uint64_t alloc_len;
  int fd;
};

struct worker;

int wal_init(struct wal* wal, struct shard* shard, const char* path, const char* dir_path);
int wal_has_room(const struct wal* wal, uint8_t key_len, uint32_t val_len);
int wal_append(struct wal* wal, enum store_op op, const uint8_t* key, uint8_t key_len, const uint8_t* val, uint32_t val_len);
int wal_drained(const struct wal* wal);
void wal_pump(struct worker* w);
void wal_submit_write(struct worker* w);
void wal_close(struct wal* wal);
void wal_fatal(struct worker* w, int res);

#endif
