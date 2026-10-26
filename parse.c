#define _GNU_SOURCE
#include <stdint.h>
#include <string.h>
#include <strings.h>

#include "parse.h"
#include "conn.h"

#define REQ_GET_JSON_KEY "\"value\""
#define REQ_GET_JSON_KEY_LEN (sizeof(REQ_GET_JSON_KEY) - 1)

#define KEY_CAP 128
#define VAL_CAP (RESP_BUF_CAP - RESP_GET_HEADERS_CAP)

static int name_is(const uint8_t *name, size_t name_len, const char *lit) {
  size_t lit_len = strlen(lit);
  int lengths_differ = lit_len != name_len;
  if(lengths_differ) return 0;

  return strncasecmp((const char *)name, lit, name_len) == 0;
}

static int has_token(const uint8_t *p, const uint8_t *end, const char *token) {
  size_t token_len = strlen(token);

  while((size_t)(end - p) >= token_len) {
    int token_found = strncasecmp((const char *)p, token, token_len) == 0;
    if(token_found) return 1;
    p++;
  }

  return 0;
}

static int is_json_whitspace(uint8_t ch) {
  return ch == ' ' || ch == '\t' || ch == '\r' || ch == '\n';
}

// TODO: refactor parsing to use token based logic with buffers for strings
// TODO: move parsing logic into its own .c file with header
// TODO: keep this logic, place new token-based logic in its own .c + .h file
// TODO; swap #include and compare

static int json_expect_byte(const uint8_t *b, uint32_t *i, uint32_t len, uint8_t want) {
  int out_of_bytes = *i >= len;
  if(out_of_bytes) return -1;

  int wrong_byte = b[*i] != want;
  if(wrong_byte) return -1;

  (*i)++;
  return 0;
}

static int parse_json_value(const uint8_t *b, uint32_t len, const uint8_t **val, uint32_t *val_len) {
  uint32_t i = 0;
  while(i < len && is_json_whitspace(b[i])) i++;
  if(json_expect_byte(b, &i, len, '{') < 0) return -1;

  while(i < len && is_json_whitspace(b[i])) i++;
  int key_cannot_fit = len - i < REQ_GET_JSON_KEY_LEN;
  if(key_cannot_fit) return -1;

  int key_is_not_value = memcmp(b + i, REQ_GET_JSON_KEY, REQ_GET_JSON_KEY_LEN) != 0;
  if(key_is_not_value) return -1;
  i += REQ_GET_JSON_KEY_LEN;

  while(i < len && is_json_whitspace(b[i])) i++;
  if(json_expect_byte(b, &i, len, ':') < 0) return -1;

  while(i < len && is_json_whitspace(b[i])) i++;
  if(json_expect_byte(b, &i, len, '"') < 0) return -1;

  uint32_t start = i;
  while(i < len && b[i] != '"') {
    int is_escape = b[i] == '\\';
    i += is_escape ? 2 : 1;
  }

  int string_unterminated = i >= len;
  if(string_unterminated) return -1;

  *val = b + start;
  *val_len = i - start;

  i++;
  while(i < len && is_json_whitspace(b[i])) i++;
  if(json_expect_byte(b, &i, len, '}') < 0) return -1;

  while(i < len && is_json_whitspace(b[i])) i++;
  int trailing_garbage = i != len;
  if(trailing_garbage) return -1;

  return 0;
}

static enum parse_result parse_request_line(const uint8_t *p, const uint8_t *end, struct store_op *op, int* keep_alive) {
  size_t line_len = (size_t)(end - p);
  int is_get = line_len >= 5 && memcmp(p, "GET /", 5) == 0;
  int is_post = line_len >= 6 && memcmp(p, "POST /", 6) == 0;

  if(is_get) {
    op->type = STORE_GET;
    p += 5;
  } else if(is_post) {
    op->type = STORE_PUT;
    p += 6;
  } else {
    return PR_BAD;
  }

  const uint8_t *key = p;
  while(p < end && *p != ' ') {
    int control_char = *p < 0x20 || *p == 0x7f;
    if(control_char) return PR_BAD;
    p++;
  }

  uint32_t key_len = (uint32_t)(p - key);
  int key_empty_or_too_long = key_len == 0 || key_len > KEY_CAP;
  int missing_version = p >= end;
  if(key_empty_or_too_long || missing_version) return PR_BAD;

  op->key = key;
  op->key_len = key_len;

  p++; // skip the space before the version
  int version_wrong_length = (size_t)(end - p) != 8;
  if(version_wrong_length) return PR_BAD;

  int not_http_1_x = memcmp(p, "HTTP/1.", 7) != 0;
  if(not_http_1_x) return PR_BAD;

  int is_http_1_1 = p[7] == '1';
  int is_http_1_0 = p[7] == '0';
  if(!is_http_1_1 && !is_http_1_0) return PR_BAD;

  *keep_alive = is_http_1_1; // HTTP/1.1 defaults to keep-alive, 1.0 to close
  return PR_OK;
}

static enum parse_result parse_content_length(const uint8_t *p, const uint8_t *end, uint32_t *content_len) {
  int empty = p == end;
  if(empty) return PR_BAD;

  uint32_t len = 0;
  for(; p < end; p++) {
    int not_digit = *p < '0' || *p > '9';
    if(not_digit) return PR_BAD;

    len = len * 10 + (*p - '0');

    int too_big = len > REQ_BUF_CAP;
    if(too_big) return PR_TOO_BIG;
  }


  *content_len = len;
  return PR_OK;
}

static int is_header_whitspace(uint8_t ch) {
  return ch == ' ' || ch == '\t';
}

static enum parse_result parse_headers(
  const uint8_t *p,
  const uint8_t *header_end,
  int* keep_alive,
  uint32_t *content_len,
  int *have_content_len
) {
  while(p < header_end) {
    const uint8_t *line_end = memmem(p, header_end - p, "\r\n", 2);
    if(line_end == NULL) line_end = header_end; // last header line

    const uint8_t *colon = memchr(p, ':', line_end - p);
    int malformed_line = colon == NULL || colon == p;
    if(malformed_line) return PR_BAD;

    const uint8_t *val_start = colon + 1;
    const uint8_t *val_end = line_end;
    while(val_start < val_end && is_header_whitspace(*val_start)) val_start++;
    while(val_end > val_start && is_header_whitspace(val_end[-1])) val_end--;

    size_t name_len = (size_t)(colon - p);
    int is_content_length = name_is(p, name_len, "content-length");
    int is_connection = name_is(p, name_len, "connection");
    int is_transfer_encoding = name_is(p, name_len, "transfer-encoding");

    if(is_transfer_encoding) return PR_BAD; 

    if(is_content_length) {
      int duplicate = *have_content_len;
      if(duplicate) return PR_BAD;

      enum parse_result r = parse_content_length(val_start, val_end, content_len);
      if(r != PR_OK) return r;
      *have_content_len = 1;
    }

    if(is_connection) {
      int wants_close = has_token(val_start, val_end, "close");
      int wants_keep_alive = has_token(val_start, val_end, "keep-alive");
      if(wants_close) *keep_alive = 0;
      else if(wants_keep_alive) *keep_alive = 1;
    }

    p = line_end + 2;
  }

  return PR_OK;
}

static enum parse_result parse_body(
  const uint8_t *buf,
  uint32_t len,
  uint32_t body_off,
  uint32_t content_len,
  int have_content_len,
  struct store_op *op
) {
  uint32_t body_have = len - body_off;

  if(op->type == STORE_GET) {
    int get_has_body = have_content_len && content_len != 0;
    int pipelined = body_have != 0;
    if(get_has_body || pipelined) return PR_BAD;
    return PR_OK;
  }

  if(!have_content_len) return PR_BAD;

  int body_can_never_fit = content_len > REQ_BUF_CAP - body_off;
  if(body_can_never_fit) return PR_TOO_BIG;

  int body_still_arriving = body_have < content_len;
  if(body_still_arriving) return PR_INCOMPLETE;

  int pipelined = body_have > content_len;
  if(pipelined) return PR_BAD;

  const uint8_t *val;
  uint32_t val_len;
  int body_not_expected_json = parse_json_value(buf + body_off, content_len, &val, &val_len) < 0;
  if(body_not_expected_json) return PR_BAD;

  if(val_len > VAL_CAP) return PR_TOO_BIG;

  op->val = val;
  op->val_len = val_len;
  return PR_OK;
}

enum parse_result parse_request(const uint8_t *buf, uint32_t len, struct store_op *op, int* keep_alive) {
  memset(op, 0, sizeof *op);

  const uint8_t *header_end = memmem(buf, len, "\r\n\r\n", 4);
  int headers_incomplete = header_end == NULL;
  if(headers_incomplete) {
    int buffer_full = len >= REQ_BUF_CAP;
    return buffer_full ? PR_TOO_BIG : PR_INCOMPLETE;
  }

  const uint8_t *line_end = memmem(buf, header_end - buf, "\r\n", 2);
  int no_headers = line_end == NULL;
  const uint8_t *headers_start = no_headers ? header_end : line_end + 2;
  if(no_headers) line_end = header_end;

  enum parse_result r = parse_request_line(buf, line_end, op, keep_alive);
  if(r != PR_OK) return r;

  uint32_t content_len = 0;
  int have_content_len = 0;
  r = parse_headers(headers_start, header_end, keep_alive, &content_len, &have_content_len);
  if(r != PR_OK) return r;

  uint32_t body_off = (uint32_t)(header_end - buf) + 4;
  return parse_body(buf, len, body_off, content_len, have_content_len, op);
}
