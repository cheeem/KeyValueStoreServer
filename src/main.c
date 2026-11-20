#include <stdlib.h>

#include "worker.h"

int main(int argc, char** argv) {
  int idx = 0;
  if(argc > 1) {
    idx = atoi(argv[1]);
  }
  worker_main((void*)(long long)idx);
  return 1;
}
