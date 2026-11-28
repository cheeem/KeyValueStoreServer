#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/resource.h>
#include <arpa/inet.h>

#include "worker.h"
#include "parse.h"

static int state_load(struct config* cfg) {
  FILE* f = fopen("node.state", "r");
  if(f == NULL) return 0;

  memset(cfg->role, 0, sizeof(cfg->role));
  memset(cfg->wipe, 0, sizeof(cfg->wipe));
  char line[96];

  while(fgets(line, sizeof(line), f)) {
    unsigned idx;
    char kind;
    char buf[32] = "";
    int n = sscanf(line, "%u %c %s", &idx, &kind, buf);
    if(n < 2 || idx >= SHARDS_CAP) continue;

    if(kind == 'P') {
      cfg->role[idx] = SHARD_ROLE_PRIMARY;
      continue;
    }
    
    if(kind != 'R') continue;
    if(n != 3) continue;
    int result = parse_ip(&cfg->follow[idx], buf);
    if(result < 0) continue;
    cfg->role[idx] = SHARD_ROLE_REPLICA;
    cfg->wipe[idx] = strstr(line, " W") != NULL;
    break;
  }
  fclose(f);
  return 1;
}

static void usage(const char* name) {
  fprintf(stderr, "usage: %s [--dir D] [--nginx-addr N] [--coord-addr N] [--node-addr N]\n", name);
}

int main(int argc, char** argv) {
  static struct config cfg;
  const char* dir = NULL;

  for(int i = 1; i < argc; i++) {
    const char* a = argv[i];
    int no_value = i + 1 >= argc;
    if(no_value) goto use;
    const char* v = argv[++i];

    int result = 0;
    if(strcmp(a, "--dir") == 0) dir = v;
    else if(strcmp(a, "--nginx-addr") == 0) result = parse_ip(&cfg.client_ip, v);
    else if(strcmp(a, "--coord-addr") == 0) result = parse_ip(&cfg.admin_ip,  v);
    else if(strcmp(a, "--node-addr" ) == 0) result = parse_ip(&cfg.node_ip,   v);
    else goto use;

    if(result < 0) {
      perror("addr");
      return 1;
    }
  }

  if(dir != NULL && chdir(dir) != 0) {
    perror("chdir");
    return 1;
  }

  state_load(&cfg);

  struct rlimit rl;
  if(getrlimit(RLIMIT_NOFILE, &rl) == 0 && rl.rlim_cur < rl.rlim_max) {
    rl.rlim_cur = rl.rlim_max;
    setrlimit(RLIMIT_NOFILE, &rl);
  }

  worker_main(&cfg);
  return 0;
use:
  usage(argv[0]);
  return 1;
}

