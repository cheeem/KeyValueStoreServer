#define _GNU_SOURCE
#include <stdlib.h>
#include <stdint.h>
#include <unistd.h>
#include <fcntl.h>
#include <errno.h>
#include <string.h>
#include <assert.h>
#include <liburing.h>

#include "utils.h"
#include "worker.h"
#include "parse.h"

#define WAL_WRITE_BUF_CAP (1024ull * 1024) // 1MB
#define WAL_READ_BUF_CAP (1024ull * 1024) // 1MB
#define WAL_PREALLOC_LEN (1024ull * 1024 * 64) // 64MB

#define WAL_CRC_LEN sizeof(uint32_t)
#define WAL_HEADER_LEN (sizeof(uint32_t) + sizeof(uint8_t) + sizeof(uint8_t) + sizeof(uint32_t))

static uint32_t crc_table[256];

void crc32c_init(void) {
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

static int wal_busy(const struct wal* wal) {
  return (wal->status & (WAL_WRITING | WAL_SYNCING)) != 0;
}

int wal_has_room(const struct wal* wal, const struct store_op* op) {
  int failed = (wal->status & WAL_FATAL) != 0;
  if(failed) return 0;

  uint32_t idx = wal->status & WAL_ACTIVE_IDX;
  size_t record_len = WAL_HEADER_LEN + op->key_len + op->val_len;
  return record_len <= WAL_WRITE_BUF_CAP - wal->lens[idx];
}

int wal_append(struct wal* wal, const struct store_op* op) {
  assert(op->type == STORE_PUT || op->type == STORE_DEL);
  assert(op->key_len != 0 && op->key_len <= KEY_CAP && op->val_len <= VAL_CAP);

  uint32_t idx = wal->status & WAL_ACTIVE_IDX;
  size_t len = wal->lens[idx];
  size_t record_len = WAL_HEADER_LEN + op->key_len + op->val_len;

  int buffer_full = record_len > WAL_WRITE_BUF_CAP - len;
  if(buffer_full) return -1;

  uint8_t* ptr0 = wal->bufs[idx] + len;
  uint8_t* ptr = ptr0 + WAL_CRC_LEN;

  memcpy(ptr, &op->type, sizeof(op->type));
  ptr += sizeof(op->type);
  memcpy(ptr, &op->key_len, sizeof(op->key_len));
  ptr += sizeof(op->key_len);
  memcpy(ptr, &op->val_len, sizeof(op->val_len));
  ptr += sizeof(op->val_len);
  memcpy(ptr, op->key, op->key_len);
  ptr += op->key_len;
  if(op->val_len > 0) memcpy(ptr, op->val, op->val_len);

  uint32_t crc = crc32c(ptr0 + WAL_CRC_LEN, record_len - WAL_CRC_LEN);
  memcpy(ptr0, &crc, sizeof(crc));

  wal->lens[idx] = (uint32_t)(len + record_len);
  return 0;
}

int wal_replay(int fd, struct shard* shard, uint64_t* replay_offset) {
  *replay_offset = 0;

  uint8_t* buf = malloc(WAL_READ_BUF_CAP);
  if(buf == NULL) return -1;

  size_t idx = 0;
  size_t len = 0;
  uint64_t read_offset = 0;
  int invalid_tail = 0;
  int failed = 0;

  while(!invalid_tail && !failed) {
    while(1) {
      size_t remaining = len - idx;
      int header_incomplete = remaining < WAL_HEADER_LEN;
      if(header_incomplete) break;

      const uint8_t* ptr0 = buf + idx;
      const uint8_t* ptr = ptr0;
      struct store_op op;
      uint32_t crc_stored;

      memcpy(&crc_stored, ptr, sizeof(crc_stored));
      ptr += sizeof(crc_stored);
      memcpy(&op.type, ptr, sizeof(op.type));
      ptr += sizeof(op.type);
      memcpy(&op.key_len, ptr, sizeof(op.key_len));
      ptr += sizeof(op.key_len);
      memcpy(&op.val_len, ptr, sizeof(op.val_len));
      ptr += sizeof(op.val_len);

      int invalid_type = op.type != STORE_PUT && op.type != STORE_DEL;
      int invalid_lengths = op.key_len == 0 || op.key_len > KEY_CAP || op.val_len > VAL_CAP;
      int invalid_del = op.type == STORE_DEL && op.val_len != 0;
      if(invalid_type || invalid_lengths || invalid_del) {
        invalid_tail = 1;
        break;
      }

      size_t record_len = WAL_HEADER_LEN + op.key_len + op.val_len;
      int record_incomplete = remaining < record_len;
      if(record_incomplete) break;

      uint32_t crc = crc32c(ptr0 + WAL_CRC_LEN, record_len - WAL_CRC_LEN);
      int invalid_checksum = crc != crc_stored;
      if(invalid_checksum) {
        invalid_tail = 1;
        break;
      }

      op.key = ptr;
      op.val = ptr + op.key_len;

      if(op.type == STORE_PUT) {
        int put_failed = store_put(shard, op.key, op.key_len, op.val, op.val_len) < 0;
        if(put_failed) {
          failed = 1;
          break;
        }
      }

      idx += record_len;
      *replay_offset += record_len;
    }
    if(invalid_tail || failed) break;

    memmove(buf, buf + idx, len - idx);
    len -= idx;
    idx = 0;

    ssize_t bytes;
    do {
      bytes = pread(fd, buf + len, WAL_READ_BUF_CAP - len, (off_t)read_offset);
    } while(bytes < 0 && errno == EINTR);

    if(bytes < 0) {
      failed = 1;
      break;
    }

    int end_of_file = bytes == 0;
    if(end_of_file) break;

    len += (size_t)bytes;
    read_offset += (uint64_t)bytes;
  }

  free(buf);
  return failed ? -1 : 0;
}

void wal_close_nosync(struct wal* wal) {
  if(wal->fd >= 0) close(wal->fd);
  free(wal->bufs[0]);
  free(wal->bufs[1]);
  memset(wal, 0, sizeof(struct wal));
  wal->fd = -1;
}

int wal_init(struct wal* wal, struct shard* shard, const char* path, const char* dir_path) {
  memset(wal, 0, sizeof(struct wal));
  wal->fd = -1;
  crc32c_init();

  int created = access(path, F_OK) != 0;
  wal->fd = open(path, O_RDWR | O_CREAT | O_CLOEXEC, 0644);
  if(wal->fd < 0) goto error;

  uint64_t replay_offset;
  int result = wal_replay(wal->fd, shard, &replay_offset);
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
  wal->alloc_len = replay_offset + WAL_PREALLOC_LEN;

  for(int i = 0; i < 2; i++) {
    wal->bufs[i] = aligned_alloc(4096, WAL_WRITE_BUF_CAP);
    if(wal->bufs[i] == NULL) goto error;
  }
  return 0;

error:
  wal_close_nosync(wal);
  return -1;
}

void wal_close(struct wal* wal) {
  int failed = (wal->status & WAL_FATAL) != 0;
  int busy = wal_busy(wal);
  uint32_t idx = wal->status & WAL_ACTIVE_IDX;

  if(!failed && !busy && wal->lens[idx] > 0) {
    const uint8_t* ptr = wal->bufs[idx];
    size_t remaining = wal->lens[idx];
    uint64_t offset = wal->file_offset;

    while(remaining > 0) {
      ssize_t bytes = pwrite(wal->fd, ptr, remaining, (off_t)offset);
      if(bytes < 0 && errno == EINTR) continue;
      if(bytes <= 0) break;
      ptr += bytes;
      remaining -= (size_t)bytes;
      offset += (uint64_t)bytes;
    }

    if(remaining == 0) {
      fdatasync(wal->fd);
      wal->lens[idx] = 0;
    }
  }

  wal_close_nosync(wal);
}

void wal_fatal(struct worker* w, int res) {
  struct wal* wal = &w->wal;
  wal->status |= WAL_FATAL;
  wal->status &= ~(WAL_WRITING | WAL_SYNCING | WAL_RETRY);
  w->status |= WKR_FATAL; 
  (void)res; // TODO: log strerror(-res)
}

void wal_submit_write(struct worker* w) {
  struct wal* wal = &w->wal;
  wal->status |= WAL_WRITING;

  struct io_uring_sqe* sqe = sqe_get(&w->ring);
  if(sqe == NULL) {
    wal->status |= WAL_RETRY;
    return;
  }
  wal->status &= ~WAL_RETRY;

  uint32_t flush_idx = (wal->status & WAL_ACTIVE_IDX) ^ 1;
  uint8_t* buf = wal->bufs[flush_idx] + wal->flush_written;
  uint32_t len = wal->flush_len - wal->flush_written;
  uint64_t offset = wal->file_offset + wal->flush_written;

  io_uring_prep_write(sqe, wal->fd, buf, len, offset);
  io_uring_sqe_set_data64(sqe, CQE_WAL_WRITE);
}

static void wal_submit_fsync(struct worker* w) {
  struct wal* wal = &w->wal;
  wal->status |= WAL_SYNCING;

  struct io_uring_sqe* sqe = sqe_get(&w->ring);
  if(sqe == NULL) {
    wal->status |= WAL_RETRY;
    return;
  }
  wal->status &= ~WAL_RETRY;

  io_uring_prep_fsync(sqe, wal->fd, IORING_FSYNC_DATASYNC);
  io_uring_sqe_set_data64(sqe, CQE_WAL_FSYNC);
}

void wal_pump(struct worker* w) {
  struct wal* wal = &w->wal;

  int failed = (wal->status & WAL_FATAL) != 0;
  if(failed) return;

  if(wal_busy(wal)) {
    int retry = (wal->status & WAL_RETRY) != 0;
    if(!retry) return;

    if(wal->status & WAL_WRITING) wal_submit_write(w);
    else wal_submit_fsync(w);
    return;
  }

  uint32_t idx = wal->status & WAL_ACTIVE_IDX;
  uint32_t len = wal->lens[idx];
  int has_data = len > 0;
  int write_wanted = (wal->status & WAL_WRITE_WANTED) != 0;
  int over_half_full = len > WAL_WRITE_BUF_CAP / 2;

  if(has_data && (write_wanted || over_half_full)) {
    int needs_more_space = wal->file_offset + len > wal->alloc_len;
    if(needs_more_space) {
      int result = fallocate(wal->fd, 0, (off_t)wal->alloc_len, (off_t)WAL_PREALLOC_LEN);
      if(result < 0) {
        wal_fatal(w, -errno);
        return;
      }
      wal->alloc_len += WAL_PREALLOC_LEN;
    }

    wal->status &= ~WAL_WRITE_WANTED;
    wal->flush_len = len;
    wal->flush_written = 0;
    wal->status ^= WAL_ACTIVE_IDX;
    wal_submit_write(w);
    return;
  }

  if(!has_data) wal->status &= ~WAL_WRITE_WANTED;

  int fsync_wanted = (wal->status & WAL_FSYNC_WANTED) != 0;
  if(fsync_wanted) {
    wal->status &= ~WAL_FSYNC_WANTED;
    int unsynced = (wal->status & WAL_UNSYNCED) != 0;
    if(unsynced) wal_submit_fsync(w);
  }
}

int wal_drained(const struct wal* wal) {
  int failed = (wal->status & WAL_FATAL) != 0;
  if(failed) return 1;

  int in_flight_or_unsynced = (wal->status & (WAL_WRITING | WAL_SYNCING | WAL_UNSYNCED)) != 0;
  if(in_flight_or_unsynced) return 0;

  uint32_t idx = wal->status & WAL_ACTIVE_IDX;
  return wal->lens[idx] == 0;
}
