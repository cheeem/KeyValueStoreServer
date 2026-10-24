#include <stdint.h>
#include <stdatomic.h>

#include "queue.h"

void queue_init(struct queue *q) {
  atomic_init(&q->head_published, 0);
  atomic_init(&q->tail_published, 0);
  q->tail = 0;
  q->head_cached = 0;
  q->head = 0;
  q->tail_cached = 0;
}

int queue_push(struct queue* q, int fd, int index) {
  uint32_t tail = q->tail;
  int queue_full_maybe = (uint32_t)(tail - q->head_cached) >= QUEUE_CAP;
  if(queue_full_maybe) {
    q->head_cached = atomic_load_explicit(&q->head_published, memory_order_acquire);
    int queue_full = (uint32_t)(tail - q->head_cached) >= QUEUE_CAP;
    if(queue_full) {
      return -1;
    }
  }

  q->buf[tail & (QUEUE_CAP - 1)] = (struct msg) {
    .fd = fd,
    .index = index
  };

  q->tail = tail + 1;
  atomic_store_explicit(&q->tail_published, q->tail, memory_order_release);
  return 0;
}

int queue_pop(struct queue* q, struct msg* msg) {
  uint32_t head = q->head;
  int cache_empty_maybe = head == q->tail_cached;
  if(cache_empty_maybe) {
    q->tail_cached = atomic_load_explicit(&q->tail_published, memory_order_acquire);
    if(head == q->tail_cached) {
      return -1;
    }
  }

  *msg = q->buf[head & (QUEUE_CAP - 1)];

  q->head = head + 1;
  atomic_store_explicit(&q->head_published, q->head, memory_order_release);
  return 0;
}
