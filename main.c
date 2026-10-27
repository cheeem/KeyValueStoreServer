#include "worker.h"

// TODO: signal handling
// TODO: proper error codes, returning 0 on graceful exits (e.g. CTRL-C)
int main() {
  worker_main((void*)0);
  return 1;
}
