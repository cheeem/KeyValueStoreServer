#ifndef KVSS_QUEUE_H
#define KVSS_QUEUE_H

#include <stdint.h>
#include <stdatomic.h>
#include <stdalign.h>

#define QUEUE_CAP 256 // must be a power of 2
#define CACHE_LINE_CAP 64

struct queue {
  alignas(CACHE_LINE_CAP) _Atomic uint32_t head_published;
  alignas(CACHE_LINE_CAP) _Atomic uint32_t tail_published;
  alignas(CACHE_LINE_CAP) uint32_t tail;
  uint32_t head_cached;
  alignas(CACHE_LINE_CAP) uint32_t head;
  uint32_t tail_cached;
  alignas(CACHE_LINE_CAP) void* buf[QUEUE_CAP];
};

void queue_init(struct queue* q);
int queue_not_empty(struct queue* q);
int queue_push(struct queue* q, void* ptr);
void* queue_pop(struct queue* q);

#endif
