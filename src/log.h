#ifndef KVSS_LOG
#define KVSS_LOG

#include <stdint.h> 
#include <time.h>

#define LOG_TIMESTAMP_LEN 20

enum log_status_mask {
  LOG_ACTIVE_IDX    = 1,
  LOG_WRITING       = (1 << 1),
  LOG_WRITE_WANTED  = (1 << 2),
  LOG_RETRY         = (1 << 3),
};

struct log {
  uint8_t* bufs[2];
  uint32_t lens[2];
  uint32_t flush_written;
  uint32_t status;
  int fd;
  // TODO: consider making this a static per-thread buf
  time_t ts_sec;
  uint8_t timestamp[LOG_TIMESTAMP_LEN + 1];
};

struct worker;

void log_clock_update(struct log* log);
int log_init(struct log* log, const char* path);
int log_append_store_op(struct log* log, enum store_op op, const uint8_t* key, uint8_t key_len, uint32_t val_len);
int log_drained(const struct log* log);
void log_pump(struct worker* w);
void log_submit_write(struct worker* w);
void log_close(struct log* log);
void log_error(struct log* log);

#endif
