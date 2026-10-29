#ifndef KVSS_PARSE_H
#define KVSS_PARSE_H

#include <stdint.h>
#include "store.h"

enum parse_result { 
  PR_OK, // TODO: ideally we have a PR_OK_CLOSE to encode the keep_alive = 0
  PR_INCOMPLETE, 
  PR_BAD, 
  PR_TOO_BIG 
};

enum parse_result parse_request(const uint8_t* buf, uint32_t len, struct store_op* op, int* keep_alive);

#endif
