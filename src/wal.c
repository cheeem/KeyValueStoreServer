#define _GNU_SOURCE
#include <stdlib.h>
#include <stdint.h>
#include <unistd.h>
#include <fcntl.h>
#include <errno.h>
#include <string.h>
#include <assert.h>
#include <sys/stat.h>
#include <liburing.h>

#include "worker.h"
#include "wal.h"
#include "conn.h"
#include "store.h"
#include "utils.h"
#include "parse.h"
#include "repl.h"

#define WAL_CRC_LEN sizeof(uint32_t)

// extern inline uint64_t wal_end_offset(const struct wal* wal);
// extern inline uint32_t wal_room(const struct wal* wal);
// extern inline int wal_has_room(const struct wal* wal, uint8_t key_len, uint32_t val_len);

static uint32_t crc_table[256];

void crc32c_init(void) { // TODO: add to .h, call in worker_main()
  for(uint32_t i = 0; i < 256; i++) {
    uint32_t c = i;
    for(int k = 0; k < 8; k++) {
      c = (c >> 1) ^ ((c & 1) ? 0x82F63B78u : 0);
    }
    crc_table[i] = c;
  }
}

static uint32_t crc32c(const uint8_t* p, size_t len) {
  uint32_t c = 0xFFFFFFFFu;
  for(size_t i = 0; i < len; i++) {
    c = crc_table[(c ^ p[i]) & 0xFF] ^ (c >> 8);
  }
  return ~c;
}

int wal_record_len(const uint8_t* buf, size_t len) {
  int header_incomplete = len < WAL_HEADER_LEN;
  if(header_incomplete) return 0;

  uint8_t op;
  uint8_t key_len;
  uint32_t val_len;
  const uint8_t* ptr = buf + WAL_CRC_LEN;
  memcpy(&op, ptr, sizeof(op));
  ptr += sizeof(op);
  memcpy(&key_len, ptr, sizeof(key_len));
  ptr += sizeof(key_len);
  memcpy(&val_len, ptr, sizeof(val_len));

  int invalid_type = op != STORE_PUT && op != STORE_DEL;
  int invalid_lengths = key_len == 0 || key_len > KEY_CAP || val_len > VAL_CAP;
  int invalid_del = op == STORE_DEL && val_len != 0;
  if(invalid_type || invalid_lengths || invalid_del) return -1;

  return (int)(WAL_HEADER_LEN + key_len + val_len);
}

int wal_append(struct wal* wal, uint8_t op, const uint8_t* key, uint8_t key_len, const uint8_t* val, uint32_t val_len) {
  assert(op == STORE_PUT || op == STORE_DEL);
  assert(key_len != 0 && key_len <= KEY_CAP && val_len <= VAL_CAP);

  uint32_t idx = wal->status & WAL_ACTIVE_IDX;
  size_t len = wal->lens[idx];
  size_t record_len = WAL_HEADER_LEN + key_len + val_len;

  int buffer_full = record_len > WAL_WRITE_BUF_CAP - len;
  if(buffer_full) return -1;

  uint8_t* ptr0 = wal->bufs[idx] + len;
  uint8_t* ptr = ptr0 + WAL_CRC_LEN;

  memcpy(ptr, &op, sizeof(op));
  ptr += sizeof(op);
  memcpy(ptr, &key_len, sizeof(key_len));
  ptr += sizeof(key_len);
  memcpy(ptr, &val_len, sizeof(val_len));
  ptr += sizeof(val_len);
  memcpy(ptr, key, key_len);
  ptr += key_len;
  if(val_len > 0) memcpy(ptr, val, val_len);

  uint32_t crc = crc32c(ptr0 + WAL_CRC_LEN, record_len - WAL_CRC_LEN);
  memcpy(ptr0, &crc, sizeof(crc));

  wal->lens[idx] = (uint32_t)(len + record_len);
  return 0;
}

int wal_append_buf(struct wal* wal, const uint8_t* buf, uint32_t len) {
  if(wal->status & WAL_FATAL) return -1;
  uint32_t idx = wal->status & WAL_ACTIVE_IDX;
  if(len > WAL_WRITE_BUF_CAP - wal->lens[idx]) return -1;
  memcpy(wal->bufs[idx] + wal->lens[idx], buf, len);
  wal->lens[idx] += len;
  return 0;
}

int wal_replay(struct store* store, const uint8_t* record, size_t record_len) {
  uint32_t record_crc;
  memcpy(&record_crc, record, sizeof(record_crc));
  uint32_t crc = crc32c(record + WAL_CRC_LEN, record_len - WAL_CRC_LEN);
  int invalid_checksum = crc != record_crc;
  if(invalid_checksum) return REPLAY_INVALID;

  uint8_t op = record[WAL_CRC_LEN];
  uint8_t key_len = record[WAL_CRC_LEN + sizeof(op)];
  const uint8_t* key = record + WAL_HEADER_LEN;
  const uint8_t* val = key + key_len;
  uint32_t val_len = (uint32_t)(record_len - WAL_HEADER_LEN - key_len);

  int result = 0;
  switch(op) {
    case(STORE_PUT): 
      result = store_put(store, key, key_len, val, val_len); 
      break;
  }

  if(result < 0)
    return REPLAY_FAILED;
  else
    return REPLAY_MORE;
}

int wal_replay_buf(struct store* store, const uint8_t* buf, size_t len, size_t* replay_offset) {
  int result = REPLAY_MORE;

  size_t idx = 0;
  while(idx < len) {
    int record_len = wal_record_len(buf + idx, len - idx);
    if(record_len < 0) {
      result = REPLAY_INVALID;
      break;
    }

    int record_incomplete = record_len == 0 || (size_t)record_len > len - idx;
    if(record_incomplete) break;

    result = wal_replay(store, buf + idx, (size_t)record_len);
    if(result != REPLAY_MORE) break;
    idx += (size_t)record_len;
  }

  *replay_offset = idx;
  return result;
}

int wal_replay_file(int fd, struct store* store, uint64_t* replay_offset) {
  *replay_offset = 0;

  uint8_t* buf = malloc(WAL_READ_BUF_CAP);
  if(buf == NULL) return -1;

  size_t len = 0;
  uint64_t read_offset = 0;
  int rc = 0;

  while(1) {
    ssize_t bytes;
    do {
      bytes = pread(fd, buf + len, WAL_READ_BUF_CAP - len, (off_t)read_offset);
    } while(bytes < 0 && errno == EINTR);

    if(bytes < 0) {
      rc = -1;
      break;
    }

    int end_of_file = bytes == 0; // leftover bytes are a torn tail
    if(end_of_file) break;

    len += (size_t)bytes;
    read_offset += (uint64_t)bytes;

    size_t consumed = 0;
    int result = wal_replay_buf(store, buf, len, &consumed);
    *replay_offset += consumed;
    if(result == REPLAY_FAILED) {
      rc = -1;
      break;
    }
    if(result == REPLAY_INVALID) break;

    memmove(buf, buf + consumed, len - consumed);
    len -= consumed;
  }

  free(buf);
  return rc;
}

static void wal_free(struct wal* wal) {
  if(wal->fd >= 0) close(wal->fd);
  free(wal->bufs[0]);
  free(wal->bufs[1]);
  memset(wal, 0, sizeof(struct wal));
  wal->fd = -1;
}

int wal_init(struct wal* wal, struct store* store, const char* path, const char* dir_path) {
  int result;
  memset(wal, 0, sizeof(struct wal));
  wal->fd = -1;

  int created = access(path, F_OK) != 0;
  int flags = O_RDWR | O_CREAT | O_CLOEXEC;
  int mode = S_IRUSR | S_IWUSR | S_IRGRP | S_IROTH;
  wal->fd = open(path, flags, mode);
  if(wal->fd < 0) goto error;

  uint64_t replay_offset;
  result = wal_replay_file(wal->fd, store, &replay_offset);
  if(result < 0) goto error;
  result = ftruncate(wal->fd, (off_t)replay_offset);
  if(result < 0) goto error;
  result = fallocate(wal->fd, 0, (off_t)replay_offset, (off_t)WAL_PREALLOC_LEN);
  if(result < 0) goto error;
  result = fsync(wal->fd);
  if(result < 0) goto error;

  if(created) {
    int dir_fd = open(dir_path, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if(dir_fd < 0) goto error;
    result = fsync(dir_fd);
    close(dir_fd);
    if(result < 0) goto error;
  }

  wal->file_offset = replay_offset;
  wal->durable_offset = replay_offset;
  wal->alloc_len = replay_offset + WAL_PREALLOC_LEN;

  wal->bufs[0] = aligned_alloc(4096, WAL_WRITE_BUF_CAP);
  if(wal->bufs[0] == NULL) goto error;
  wal->bufs[1] = aligned_alloc(4096, WAL_WRITE_BUF_CAP);
  if(wal->bufs[1] == NULL) goto error;
  return 0;

error:
  wal_free(wal);
  return -1;
}

void wal_close(struct wal* wal) {
  uint32_t idx = wal->status & WAL_ACTIVE_IDX;

  if((wal->status & (WAL_FATAL | WAL_WRITING | WAL_SYNCING)) == 0 && wal->lens[idx] > 0) {
    const uint8_t* buf = wal->bufs[idx];
    size_t len = wal->lens[idx];
    uint64_t offset = wal->file_offset;

    while(len > 0) {
      ssize_t bytes = pwrite(wal->fd, buf, len, (off_t)offset);
      if(bytes < 0 && errno == EINTR) continue;
      if(bytes <= 0) break;
      buf += bytes;
      len -= (size_t)bytes;
      offset += (uint64_t)bytes;
    }

    if(len == 0) {
      fdatasync(wal->fd);
      wal->lens[idx] = 0;
    }
  }

  if(wal->status & WAL_UNSYNCED) {
    fdatasync(wal->fd);
  }

  wal_free(wal);
}

void wal_fatal(struct worker* w, struct wal* wal, int res) {
  wal->status |= WAL_FATAL;
  wal->status &= ~(WAL_WRITING | WAL_SYNCING | WAL_RETRY);
  w->status |= WKR_FATAL; 
  (void)res; // TODO: log strerror(-res)
}

void wal_submit_write(struct worker* w, struct wal* wal, uint8_t shard_idx) {
  wal->status |= WAL_WRITING;
  
  struct io_uring_sqe* sqe = sqe_get(&w->ring);
  if(sqe == NULL) {
    wal->status |= WAL_RETRY;
    return;
  }
  wal->status &= ~WAL_RETRY;

  uint32_t flush_idx = (wal->status & WAL_ACTIVE_IDX) ^ 1;
  uint8_t* buf = wal->bufs[flush_idx] + wal->flush_written;
  uint32_t len = wal->lens[flush_idx] - wal->flush_written;
  uint64_t offset = wal->file_offset + wal->flush_written;

  io_uring_prep_write(sqe, wal->fd, buf, len, offset);
  io_uring_sqe_set_data64(sqe, ud_new(CQE_WAL_WRITE, shard_idx, 0));
}

static void wal_submit_fsync(struct worker* w, struct wal* wal, uint8_t shard_idx) {
  wal->status |= WAL_SYNCING;

  struct io_uring_sqe* sqe = sqe_get(&w->ring);
  if(sqe == NULL) {
    wal->status |= WAL_RETRY;
    return;
  }
  wal->status &= ~WAL_RETRY;

  io_uring_prep_fsync(sqe, wal->fd, IORING_FSYNC_DATASYNC);
  io_uring_sqe_set_data64(sqe, ud_new(CQE_WAL_FSYNC, shard_idx, 0));
}

void wal_pump(struct worker* w, struct wal* wal, uint8_t shard_idx) {
  if(wal->status & WAL_FATAL) return;

  if(wal->status & WAL_SYNCING) {
    if(wal->status & WAL_RETRY) {
      wal_submit_fsync(w, wal, shard_idx);
    }
    return;
  }

  if(wal->status & WAL_WRITING) {
    if(wal->status & WAL_RETRY) {
      wal_submit_write(w, wal, shard_idx);
    }
    return;
  }

  uint32_t idx = wal->status & WAL_ACTIVE_IDX;
  uint32_t len = wal->lens[idx];
  int has_data = len > 0;
  int over_half_full = len > WAL_WRITE_BUF_CAP / 2;

  if(has_data && ((wal->status & WAL_WRITE_WANTED) || over_half_full)) {
    int needs_more_space = wal->file_offset + len > wal->alloc_len;
    if(needs_more_space) {
      int result = fallocate(wal->fd, 0, (off_t)wal->alloc_len, (off_t)WAL_PREALLOC_LEN);
      if(result < 0) {
        wal_fatal(w, wal, -errno);
        return;
      }
      wal->alloc_len += WAL_PREALLOC_LEN;
    }

    wal->status &= ~WAL_WRITE_WANTED;
    wal->status ^= WAL_ACTIVE_IDX;
    wal->flush_written = 0;
    wal_submit_write(w, wal, shard_idx);
    return;
  }

  if(!has_data) wal->status &= ~WAL_WRITE_WANTED;

  int fsync_wanted = (wal->status & WAL_FSYNC_WANTED) != 0;
  if(fsync_wanted) {
    wal->status &= ~WAL_FSYNC_WANTED;
    int unsynced = (wal->status & WAL_UNSYNCED) != 0;
    if(unsynced) wal_submit_fsync(w, wal, shard_idx);
  }
}

int wal_drained(const struct wal* wal) {
  if(wal->status & WAL_FATAL) return 1;
  if(wal->status & (WAL_WRITING | WAL_SYNCING | WAL_UNSYNCED)) return 0;
  uint32_t idx = wal->status & WAL_ACTIVE_IDX;
  return wal->lens[idx] == 0;
}
