#include "worker.h"

enum wal_status_mask {
  WAL_BUF_ACTIVE_IDX = 1,
  WAL_FLUSHING       = (1 << 1),
  WAL_RETRY          = (1 << 2),
};

struct wal {
  uint8_t* bufs[2];
  size_t lens[2];
  size_t offset;
  size_t flush_len;
  size_t flush_written;
  uint32_t flags;
  uint32_t flush_idx;
  int fd;
};

int main() {
  worker_main((void*)0);
  return 1;
}
