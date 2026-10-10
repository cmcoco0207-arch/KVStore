#include "../include/syncQueue.h"

#include <stdlib.h>

int syncQueueInit(BufferQueue *queue, size_t capacity) {
  if (queue == NULL || capacity < 2
      || (capacity & (capacity - 1)) != 0) {
    return -1;
  }

  queue->capacity = capacity;
  queue->mask = capacity - 1;
  queue->buffer = (Buffer *)malloc(sizeof(Buffer) * capacity);
  if (queue->buffer == NULL) {
    queue->capacity = 0;
    queue->mask = 0;
    return -1;
  }

  atomic_init(&queue->tail, 0);
  atomic_init(&queue->head, 0);
  return 0;
}

void syncQueueDestroy(BufferQueue *queue) {
  if (queue == NULL)
    return;

  if (queue->buffer != NULL) {
    free(queue->buffer);
    queue->buffer = NULL;
  }

  queue->capacity = 0;
  queue->mask = 0;
  atomic_store_explicit(&queue->tail, 0, memory_order_relaxed);
  atomic_store_explicit(&queue->head, 0, memory_order_relaxed);
}

size_t syncQueueLength(BufferQueue *queue) {
  if (queue == NULL || queue->buffer == NULL)
    return 0;

  size_t currentTail = atomic_load_explicit(&queue->tail, memory_order_acquire);
  size_t currentHead = atomic_load_explicit(&queue->head, memory_order_acquire);
  return currentTail - currentHead;
}

Buffer *syncQueueFront(BufferQueue *queue) {
  if (queue == NULL || queue->buffer == NULL)
    return NULL;

  size_t currentHead = atomic_load_explicit(&queue->head, memory_order_relaxed);
  size_t currentTail = atomic_load_explicit(&queue->tail, memory_order_acquire);
  if (currentHead == currentTail)
    return NULL;

  return &queue->buffer[currentHead & queue->mask];
}

int syncQueueEnqueue(BufferQueue *queue, const Buffer *data) {
  if (queue == NULL || queue->buffer == NULL || data == NULL)
    return -1;

  size_t currentTail = atomic_load_explicit(&queue->tail, memory_order_relaxed);
  size_t currentHead = atomic_load_explicit(&queue->head, memory_order_acquire);

  if (currentTail - currentHead >= queue->capacity)
    return -1;

  queue->buffer[currentTail & queue->mask] = *data;
  atomic_store_explicit(&queue->tail, currentTail + 1, memory_order_release);
  return 0;
}

int syncQueueDequeue(BufferQueue *queue, Buffer *data) {
  if (queue == NULL || queue->buffer == NULL || data == NULL)
    return -1;

  size_t currentHead = atomic_load_explicit(&queue->head, memory_order_relaxed);
  size_t currentTail = atomic_load_explicit(&queue->tail, memory_order_acquire);

  if (currentHead == currentTail)
    return -1;

  *data = queue->buffer[currentHead & queue->mask];
  atomic_store_explicit(&queue->head, currentHead + 1, memory_order_release);
  return 0;
}
