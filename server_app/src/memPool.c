#include "../include/memPool.h"
#include <assert.h>
#include <sched.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

#define Attempts 25
#define MIN_BLOCK_COUNT 16

static const size_t classSizes[MEM_CLASS_COUNT] = {
    16, 32, 64, 128, 256, 512, 1024, 2048, 4096, 8192};

/* 头部本身按 max_align_t 对齐，返回给调用方的地址也保持 malloc 对齐。 */
struct PoolHeader {
  _Alignas(max_align_t) struct PoolHeader *next;
  unsigned char classIndex;
};

static void lockMemClass(MemPool *pool, uint index) {
  while (1) {
    for (int i = 0; i < Attempts; i++) {
      bool expected = false;
      if (atomic_compare_exchange_weak_explicit(&pool->memLock[index],
                                                &expected, true,
                                                memory_order_acquire,
                                                memory_order_relaxed))
        return;
    }
    while (atomic_load_explicit(&pool->memLock[index], memory_order_relaxed))
      sched_yield();
  }
}

static void unlockMemClass(MemPool *pool, uint index) {
  atomic_store_explicit(&pool->memLock[index], false, memory_order_release);
}

void lockMemPoolForFork(MemPool *memPool) {
  for (uint i = 0; i < MEM_CLASS_COUNT; i++)
    lockMemClass(memPool, i);
}

void unlockMemPoolAfterFork(MemPool *memPool) {
  for (uint i = MEM_CLASS_COUNT; i > 0; i--)
    unlockMemClass(memPool, i - 1);
}

static int addMemBlock(MemPool *pool, uint index) {
  const uint count = pool->batchCounts[index];
  const size_t slotSize = sizeof(PoolHeader) + classSizes[index];
  if (count == 0) {
    return -1;
  }

  MemBlock *block = malloc(sizeof(*block));
  if (block == NULL)
    return -1;
  block->blockP = malloc((size_t)count * slotSize);
  if (block->blockP == NULL) {
    free(block);
    return -1;
  }
  block->count = count;
  block->nextBlock = NULL;

  PoolHeader *head = NULL;
  PoolHeader *tail = NULL;
  for (uint i = 0; i < count; i++) {
    PoolHeader *slot = (PoolHeader *)((char *)block->blockP + (size_t)i * slotSize);
    slot->next = NULL;
    slot->classIndex = (unsigned char)index;
    if (tail != NULL)
      tail->next = slot;
    else
      head = slot;
    tail = slot;
  }
  tail->next = pool->freeHeads[index];
  pool->freeHeads[index] = head;

  if (pool->blockTails[index] != NULL)
    pool->blockTails[index]->nextBlock = block;
  else
    pool->memBlocks[index] = block;
  pool->blockTails[index] = block;
  return 0;
}

int creatMemPool(MemPool *memPool, uint preassignCount) {
  if (memPool == NULL) {
    return -1;
  }
  memset(memPool, 0, sizeof(*memPool));
  if (preassignCount == 0)
    preassignCount = MIN_BLOCK_COUNT;

  for (uint i = 0; i < MEM_CLASS_COUNT; i++) {
    atomic_init(&memPool->memLock[i], false);
    memPool->batchCounts[i] = (i == MEM_CLASS_COUNT - 1 && preassignCount > 1)
                                  ? preassignCount / 2
                                  : preassignCount; // 最后一档块太大了，减半分配
  }
  for (uint i = 0; i < MEM_CLASS_COUNT; i++) {
    if (addMemBlock(memPool, i) != 0) {
      destroyMemPool(memPool);
      return -1;
    }
  }
  return 0;
}

void destroyMemPool(MemPool *memPool) {
  if (memPool == NULL)
    return;

  for (uint i = 0; i < MEM_CLASS_COUNT; i++) {
    lockMemClass(memPool, i);
    MemBlock *block = memPool->memBlocks[i];
    while (block != NULL) {
      MemBlock *next = block->nextBlock;
      free(block->blockP);
      free(block);
      block = next;
    }
    memPool->memBlocks[i] = NULL;
    memPool->blockTails[i] = NULL;
    memPool->freeHeads[i] = NULL;
    unlockMemClass(memPool, i);
  }
}

void *mallocFromMemPool(MemPool *memPool, size_t size) {
  if (memPool == NULL)
    return NULL;

  if (size > classSizes[MEM_CLASS_COUNT - 1]) {
    if (size > SIZE_MAX - sizeof(PoolHeader)) {
      return NULL;
    }
    PoolHeader *slot = malloc(sizeof(PoolHeader) + size);
    if (slot == NULL)
      return NULL;
    slot->classIndex = MEM_CLASS_COUNT;
    return slot + 1;
  }

  uint index = 0;
  while (size > classSizes[index])
    index++;

  lockMemClass(memPool, index);
  if (memPool->freeHeads[index] == NULL
      && addMemBlock(memPool, index) != 0) {
    unlockMemClass(memPool, index);
    return NULL;
  }
  PoolHeader *slot = memPool->freeHeads[index];
  memPool->freeHeads[index] = slot->next;
  unlockMemClass(memPool, index);
  return slot + 1;
}

void freeFromMemPool(MemPool *memPool, void *p) {
  if (memPool == NULL
      || p == NULL)
    return;

  PoolHeader *slot = (PoolHeader *)p - 1;
  uint index = slot->classIndex;

  if (index > MEM_CLASS_COUNT) {
    assert(0 && "freeFromMemPool: invalid pointer");
    return;
  }

  if (index == MEM_CLASS_COUNT) {
    free(slot);
    return;
  }

  lockMemClass(memPool, index);
  slot->next = memPool->freeHeads[index];
  memPool->freeHeads[index] = slot;
  unlockMemClass(memPool, index);
}
