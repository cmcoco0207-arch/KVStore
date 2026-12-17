#pragma once

#include <stddef.h>
#include <stdatomic.h>

typedef struct Buffer {
  char* buf;
  size_t len;
  size_t offset;
  size_t bufUsed;
} Buffer;

typedef struct BufferQueue {
  size_t capacity;
  size_t mask;
  Buffer *buffer;

  _Alignas(64) _Atomic size_t tail;
  _Alignas(64) _Atomic size_t head;
} BufferQueue;

int syncQueueInit(BufferQueue *queue, size_t capacity);
void syncQueueDestroy(BufferQueue *queue);

size_t syncQueueLength(BufferQueue *queue);
Buffer *syncQueueAt(BufferQueue *queue, size_t offset);
Buffer *syncQueueFront(BufferQueue *queue);
int syncQueueEnqueue(BufferQueue *queue, const Buffer *data);
int syncQueueDequeue(BufferQueue *queue, Buffer *data);
