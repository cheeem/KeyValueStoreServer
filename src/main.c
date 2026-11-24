#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/resource.h>

#include "worker.h"
#include "repl.h"

// "0-24,50" -> marks ids; returns -1 on any syntax error or out-of-range id
static int parse_ranges(const char* text, uint8_t* marks) {
  char buf[128];
  if(strlen(text) >= sizeof(buf)) return -1;
  strcpy(buf, text);

  char* save;
  for(char* tok = strtok_r(buf, ",", &save); tok != NULL; tok = strtok_r(NULL, ",", &save)) {
    char* end;
    long lo = strtol(tok, &end, 10);
    long hi = lo;
    if(end == tok) return -1;
    if(*end == '-') hi = strtol(end + 1, &end, 10);
    int invalid = *end != '\0' || lo < 0 || hi < lo || hi >= SHARDS_CAP;
    if(invalid) return -1;
    for(long i = lo; i <= hi; i++) marks[i] = 1;
  }
  return 0;
}

// "node.state" (written by admin changes) overrides --primary/--replica
static int state_load(struct config* cfg) {
  FILE* f = fopen("node.state", "r");
  if(f == NULL) return 0;

  memset(cfg->role, 0, sizeof(cfg->role));
  char line[96];
  while(fgets(line, sizeof(line), f)) {
    unsigned id, port = 0;
    char kind = 0, ip[32] = "";
    int n = sscanf(line, "%u %c %31[0-9.]:%u", &id, &kind, ip, &port);
    if(n < 2 || id >= SHARDS_CAP) continue;
    if(kind == 'P') {
      cfg->role[id] = SHARD_ROLE_PRIMARY;
    } else if(kind == 'R' && n == 4 && addr_make(&cfg->follow[id], ip, port) == 0) {
      cfg->role[id] = SHARD_ROLE_REPLICA;
    }
  }
  fclose(f);
  return 1;
}

static void usage(const char* prog) {
  fprintf(stderr,
    "usage: %s [--dir D] [--client-port N] [--admin-port N] [--node-port N]\n"
    "          [--primary RANGES] [--replica RANGES@IP:PORT]...\n", prog);
}

int main(int argc, char** argv) {
  static struct config cfg;
  cfg.client_port = 9000;
  const char* dir = NULL;

  for(int i = 1; i < argc; i++) {
    const char* a = argv[i];
    int has_value = i + 1 < argc;
    if(!has_value) {
      usage(argv[0]);
      return 1;
    }
    const char* v = argv[++i];

    if(strcmp(a, "--dir") == 0) {
      dir = v;
    } else if(strcmp(a, "--client-port") == 0) {
      cfg.client_port = (uint16_t)atoi(v);
    } else if(strcmp(a, "--admin-port") == 0) {
      cfg.admin_port = (uint16_t)atoi(v);
    } else if(strcmp(a, "--node-port") == 0) {
      cfg.node_port = (uint16_t)atoi(v);
    } else if(strcmp(a, "--primary") == 0) {
      uint8_t marks[SHARDS_CAP] = {0};
      if(parse_ranges(v, marks) < 0) {
        fprintf(stderr, "bad --primary %s\n", v);
        return 1;
      }
      for(int s = 0; s < SHARDS_CAP; s++) if(marks[s]) cfg.role[s] = SHARD_ROLE_PRIMARY;
    } else if(strcmp(a, "--replica") == 0) {
      char buf[160];
      if(strlen(v) >= sizeof(buf)) return 1;
      strcpy(buf, v);
      char* at = strchr(buf, '@');
      char* colon = at ? strrchr(at, ':') : NULL;
      uint8_t marks[SHARDS_CAP] = {0};
      struct sockaddr_in addr;
      int invalid = at == NULL || colon == NULL;
      if(!invalid) {
        *at = '\0';
        *colon = '\0';
        invalid = parse_ranges(buf, marks) < 0 || addr_make(&addr, at + 1, (unsigned)atoi(colon + 1)) < 0;
      }
      if(invalid) {
        fprintf(stderr, "bad --replica %s (want RANGES@IP:PORT)\n", v);
        return 1;
      }
      for(int s = 0; s < SHARDS_CAP; s++) {
        if(!marks[s]) continue;
        cfg.role[s] = SHARD_ROLE_REPLICA;
        cfg.follow[s] = addr;
      }
    } else {
      usage(argv[0]);
      return 1;
    }
  }

  if(dir != NULL && chdir(dir) != 0) {
    perror("chdir");
    return 1;
  }
  int restored = state_load(&cfg);

  struct rlimit rl;
  if(getrlimit(RLIMIT_NOFILE, &rl) == 0 && rl.rlim_cur < rl.rlim_max) {
    rl.rlim_cur = rl.rlim_max;
    setrlimit(RLIMIT_NOFILE, &rl);
  }

  int hosted = 0;
  for(int s = 0; s < SHARDS_CAP; s++) hosted += cfg.role[s] != SHARD_ROLE_NONE;
  fprintf(stderr, "starting: %d shards (%s), client=%u admin=%u node=%u\n",
          hosted, restored ? "from node.state" : "from args",
          cfg.client_port, cfg.admin_port, cfg.node_port);

  worker_main(&cfg);
  return 0;
}

