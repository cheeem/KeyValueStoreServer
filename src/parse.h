#ifndef KVSS_PARSE_H
#define KVSS_PARSE_H

#include <stdint.h>
#include "store.h"

int parse_val_json(const uint8_t* buf, size_t len, const uint8_t** val, uint32_t* val_len);
int parse_int(const uint8_t* ptr, size_t len, int* out);

#endif
