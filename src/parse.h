#pragma once

#include <stdint.h>

int parse_val_json(const uint8_t* buf, size_t len, const uint8_t** val, uint32_t* val_len);
int parse_int(const uint8_t* ptr, size_t len, int* out);
