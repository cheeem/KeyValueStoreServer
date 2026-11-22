#include <stdlib.h>
#include <stdint.h>
#include <unistd.h>
#include <fcntl.h>
#include <errno.h>
#include <string.h>
#include <assert.h>
#include <time.h>
#include <sys/stat.h>
#include <liburing.h>

#include "worker.h"
#include "utils.h"
#include "log.h"

#define LOG_WRITE_BUF_CAP (1024ull * 1024) // 1MB
#define LOG_STORE_OP_TYPE_STRING_LEN 3
#define LOG_STORE_OP_VAL_LEN_STRING_LEN 10
#define LOG_STORE_OP_STRING_WHITESPACE_LEN 4

static const char* const LOG_STORE_OP_TYPE_STRINGS[] = {
  "GET",
  "PUT",
  "DEL"
};

void log_clock_update(struct log* log) {
  struct timespec ts;
  clock_gettime(CLOCK_REALTIME_COARSE, &ts);

  int same_second = ts.tv_sec == log->ts_sec;
  if(same_second) return;

  log->ts_sec = ts.tv_sec;
  struct tm tm;
  gmtime_r(&ts.tv_sec, &tm);
  strftime((char*)log->timestamp, sizeof(log->timestamp), "%Y-%m-%dT%H:%M:%SZ", &tm);
}

static size_t serialize_u32(uint8_t* out, uint32_t n) {
  uint8_t buf[10];
  size_t len = 0;
  do { 
    buf[len] = (uint8_t)('0' + n % 10); 
    n /= 10;
    len++;
  } while(n);
  for(size_t i = 0; i < len; i++) {
    out[i] = buf[len - 1 - i];
  }
  return len;
}

int log_append_store_op(struct log* log, uint8_t op, const uint8_t* key, uint8_t key_len, uint32_t val_len) {
  uint32_t idx = log->status & LOG_ACTIVE_IDX;
  size_t len = log->lens[idx];
  size_t max_len = 
      LOG_TIMESTAMP_LEN +
      LOG_STORE_OP_TYPE_STRING_LEN + 
      key_len + 
      LOG_STORE_OP_VAL_LEN_STRING_LEN + 
      LOG_STORE_OP_STRING_WHITESPACE_LEN;

  int buffer_full = max_len > LOG_WRITE_BUF_CAP - len;
  if(buffer_full) {
    return -1;
  }

  uint8_t* ptr = log->bufs[idx] + len;
  memcpy(ptr, log->timestamp, LOG_TIMESTAMP_LEN);
  ptr += LOG_TIMESTAMP_LEN;
  *ptr = ' ';
  ptr++;
  memcpy(ptr, LOG_STORE_OP_TYPE_STRINGS[op], LOG_STORE_OP_TYPE_STRING_LEN);
  ptr += LOG_STORE_OP_TYPE_STRING_LEN;
  *ptr = ' ';
  ptr++;
  memcpy(ptr, key, key_len);
  ptr += key_len;
  *ptr = ' ';
  ptr++;
  ptr += serialize_u32(ptr, val_len);
  *ptr = '\n';
  ptr++;

  log->lens[idx] = (uint32_t)(ptr - log->bufs[idx]);
  return 0;
}

static void log_free(struct log* log) {
  if(log->fd >= 0) close(log->fd);
  free(log->bufs[0]);
  free(log->bufs[1]);
  memset(log, 0, sizeof(struct log));
  log->fd = -1;
}

int log_init(struct log* log, const char* path) {
  memset(log, 0, sizeof(struct log));
  log->fd = -1;
  log_clock_update(log);

  int flags = O_WRONLY | O_APPEND | O_CREAT | O_CLOEXEC;
  int mode = S_IRUSR | S_IWUSR | S_IRGRP | S_IROTH;
  log->fd = open(path, flags, mode);
  if(log->fd < 0) goto error;

  log->bufs[0] = aligned_alloc(4096, LOG_WRITE_BUF_CAP);
  if(log->bufs[0] == NULL) goto error;
  log->bufs[1] = aligned_alloc(4096, LOG_WRITE_BUF_CAP);
  if(log->bufs[1] == NULL) goto error;
  return 0;

error:
  log_free(log);
  return -1;
}

void log_close(struct log* log) {
  uint8_t idx = log->status & LOG_ACTIVE_IDX;

  const uint8_t* buf = log->bufs[idx];
  size_t len = log->lens[idx];

  while(len > 0) {
    ssize_t bytes = write(log->fd, buf, len);
    if(bytes < 0 && errno == EINTR) continue;
    if(bytes <= 0) break;
    buf += bytes;
    len -= bytes;
  }

  if(len == 0) {
    fdatasync(log->fd);
    log->lens[idx] = 0;
  }
  
  log_free(log);
}

void log_error(struct log* log) {
  uint8_t flush_idx = (log->status & LOG_ACTIVE_IDX) ^ 1;
  log->lens[flush_idx] = 0;
  log->flush_written = 0;
  log->status &= ~(LOG_WRITING | LOG_RETRY);
  return;
}

void log_submit_write(struct worker* w) {
  struct log* log = &w->log;
  log->status |= LOG_WRITING;

  struct io_uring_sqe* sqe = sqe_get(&w->ring);
  if(sqe == NULL) {
    log->status |= LOG_RETRY;
    return;
  }
  log->status &= ~LOG_RETRY;

  uint8_t flush_idx = (log->status & LOG_ACTIVE_IDX) ^ 1;
  uint8_t* buf = log->bufs[flush_idx] + log->flush_written;
  uint32_t len = log->lens[flush_idx] - log->flush_written;

  io_uring_prep_write(sqe, log->fd, buf, len, -1);
  io_uring_sqe_set_data64(sqe, CQE_LOG_WRITE);
}

void log_pump(struct worker* w) {
  struct log* log = &w->log;

  if(log->status & LOG_WRITING) {
    if(log->status & LOG_RETRY) {
      log_submit_write(w);
    }
    return;
  }

  uint32_t idx = log->status & LOG_ACTIVE_IDX;
  uint32_t len = log->lens[idx];
  int half_full_or_less = len <= LOG_WRITE_BUF_CAP / 2;

  if(len == 0) {
    log->status &= ~LOG_WRITE_WANTED;
    return;
  }

  if(((log->status & LOG_WRITE_WANTED) == 0) && half_full_or_less) {
    return;
  }

  log->status &= ~LOG_WRITE_WANTED;
  log->status ^= LOG_ACTIVE_IDX;
  log->flush_written = 0;
  log_submit_write(w);
}

int log_drained(const struct log* log) {
  if(log->status & LOG_WRITING) return 0;
  uint32_t idx = log->status & LOG_ACTIVE_IDX;
  return log->lens[idx] == 0;
}
