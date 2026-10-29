#include <stdlib.h>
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

int queue_not_empty(struct queue* q) {
  int queue_not_empty_cached = q->head != q->tail_cached;
  if(queue_not_empty_cached) {
    return 1;
  }

  q->tail_cached = atomic_load_explicit(&q->tail_published, memory_order_acquire);
  int queue_not_empty = q->head != q->tail_cached;
  return queue_not_empty;
}

int queue_push(struct queue* q, void* ptr) {
  if(q == NULL || ptr == NULL) {
    return -1;
  }

  uint32_t tail = q->tail;
  int queue_full_cached = (uint32_t)(tail - q->head_cached) >= QUEUE_CAP;
  if(queue_full_cached) {
    q->head_cached = atomic_load_explicit(&q->head_published, memory_order_acquire);
    int queue_full = (uint32_t)(tail - q->head_cached) >= QUEUE_CAP;
    if(queue_full) {
      return -1;
    }
  }

  q->buf[tail & (QUEUE_CAP - 1)] = ptr;

  q->tail = tail + 1;
  atomic_store_explicit(&q->tail_published, q->tail, memory_order_release);
  return 0;
}

void* queue_pop(struct queue* q) {
  if(q == NULL) {
    return NULL;
  }

  uint32_t head = q->head;
  int queue_empty_cached = head == q->tail_cached;
  if(queue_empty_cached) {
    q->tail_cached = atomic_load_explicit(&q->tail_published, memory_order_acquire);
    int queue_empty = head == q->tail_cached;
    if(queue_empty) {
      return NULL;
    }
  }

  void* ptr = q->buf[head & (QUEUE_CAP - 1)];

  q->head = head + 1;
  atomic_store_explicit(&q->head_published, q->head, memory_order_release);
  return ptr;
}

// uint32_t queue_pop_all(struct queue* q) {
//   uint32_t head = q->head;
//   int queue_empty_cached = head == q->tail_cached;
//   if(queue_empty_cached) {
//     q->tail_cached = atomic_load_explicit(&q->tail_published, memory_order_acquire);
//   }
//
//   uint32_t len = q->tail_cached - head;
//   uint32_t n 
// }
