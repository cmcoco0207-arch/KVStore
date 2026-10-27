#include "../include/memPool.h"
#include <assert.h>
#include <sched.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

#define Attempts 25

static void lockMemClass(MemPool *pool, uint index) {

  while (1) {
    for (int i = 0; i < Attempts; i++) {
      bool expected = false;
      if (atomic_compare_exchange_weak_explicit(&pool->memLock[index],
                                                &expected,
                                                true,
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
  for (uint i = 0; i < 10; i++)
    lockMemClass(memPool, i);
}

void unlockMemPoolAfterFork(MemPool *memPool) {
  for (uint i = 10; i > 0; i--)
    unlockMemClass(memPool, i - 1);
}

void creatMemBlock(MemBlock *memBlock) {
  memBlock->nextBlock = NULL;
  memBlock->blcokP = malloc(memBlock->count * memBlock->singleSie);
  assert(memBlock->blcokP != NULL);

  memset(memBlock->blcokP, 0, memBlock->count * memBlock->singleSie);
  memBlock->freeMemHead = memBlock->blcokP;

  char *currentPos = memBlock->blcokP;
  for (uint i = 0; i < memBlock->count - 1; i++) {
    void *nextP = currentPos + memBlock->singleSie;
    *(void **)currentPos = nextP;
    currentPos = nextP;
  }
}

void freeMemBlock(MemBlock *memBlock) {
  MemBlock *nodeBlock = memBlock;
  while (nodeBlock != NULL) {
    MemBlock *next = nodeBlock->nextBlock;
    free(nodeBlock->blcokP);
    free(nodeBlock);
    nodeBlock = next;
  }
  memBlock = NULL;
}

void creatMemPool(MemPool *memPool, uint preassignCount) {
  if (preassignCount == 0)
    preassignCount = 1;
  for (uint i = 0; i < 10; i++)
    atomic_init(&memPool->memLock[i], false);

  memPool->mem16 = (MemBlock *)malloc(sizeof(MemBlock));
  memPool->mem16->singleSie = 16;
  memPool->mem16->count = preassignCount;
  creatMemBlock(memPool->mem16);

  memPool->mem32 = (MemBlock *)malloc(sizeof(MemBlock));
  memPool->mem32->singleSie = 32;
  memPool->mem32->count = preassignCount;
  creatMemBlock(memPool->mem32);

  memPool->mem64 = (MemBlock *)malloc(sizeof(MemBlock));
  memPool->mem64->singleSie = 64;
  memPool->mem64->count = preassignCount;
  creatMemBlock(memPool->mem64);

  memPool->mem128 = (MemBlock *)malloc(sizeof(MemBlock));
  memPool->mem128->singleSie = 128;
  memPool->mem128->count = preassignCount;
  creatMemBlock(memPool->mem128);

  memPool->mem256 = (MemBlock *)malloc(sizeof(MemBlock));
  memPool->mem256->singleSie = 256;
  memPool->mem256->count = preassignCount;
  creatMemBlock(memPool->mem256);

  memPool->mem512 = (MemBlock *)malloc(sizeof(MemBlock));
  memPool->mem512->singleSie = 512;
  memPool->mem512->count = preassignCount;
  creatMemBlock(memPool->mem512);

  memPool->mem1024 = (MemBlock *)malloc(sizeof(MemBlock));
  memPool->mem1024->singleSie = 1024;
  memPool->mem1024->count = preassignCount;
  creatMemBlock(memPool->mem1024);

  memPool->mem2048 = (MemBlock *)malloc(sizeof(MemBlock));
  memPool->mem2048->singleSie = 2048;
  memPool->mem2048->count = preassignCount;
  creatMemBlock(memPool->mem2048);

  memPool->mem4096 = (MemBlock *)malloc(sizeof(MemBlock));
  memPool->mem4096->singleSie = 4096;
  memPool->mem4096->count = preassignCount;
  creatMemBlock(memPool->mem4096);

  memPool->mem8192 = (MemBlock *)malloc(sizeof(MemBlock));
  memPool->mem8192->singleSie = 8192;
  memPool->mem8192->count = preassignCount > 1 ? preassignCount / 2 : 1;
  creatMemBlock(memPool->mem8192);

  memPool->memBlocks[0] = memPool->mem16;
  memPool->memBlocks[1] = memPool->mem32;
  memPool->memBlocks[2] = memPool->mem64;
  memPool->memBlocks[3] = memPool->mem128;
  memPool->memBlocks[4] = memPool->mem256;
  memPool->memBlocks[5] = memPool->mem512;
  memPool->memBlocks[6] = memPool->mem1024;
  memPool->memBlocks[7] = memPool->mem2048;
  memPool->memBlocks[8] = memPool->mem4096;
  memPool->memBlocks[9] = memPool->mem8192;
}

void destroyMemPool(MemPool *memPool) {
  if (memPool == NULL)
    return;
  /* 调用方需先停止使用该池的线程；加锁只保护正在遍历的链表。 */
  for (uint i = 0; i < 10; i++) {
    lockMemClass(memPool, i);
    freeMemBlock(memPool->memBlocks[i]);
    memPool->memBlocks[i] = NULL;
    unlockMemClass(memPool, i);
  }
  memPool->mem16 = memPool->mem32 = memPool->mem64 = NULL;
  memPool->mem128 = memPool->mem256 = memPool->mem512 = NULL;
  memPool->mem1024 = memPool->mem2048 = memPool->mem4096 = NULL;
  memPool->mem8192 = NULL;
}

void *mallocFromMemPool(MemPool *memPool, uint size) {
  if (memPool == NULL) {
    return NULL;
  }
  if (size > 8192) {
    return malloc(size);
  }
  MemBlock *memBlock = NULL;
  uint index = 0;
  for (uint i = 0; i < 10; i++) {
    memBlock = memPool->memBlocks[i];
    assert(memBlock != NULL);
    if (size <= memBlock->singleSie) {
      index = i;
      break;
    }
  }
  lockMemClass(memPool, index);
  MemBlock *tail = memBlock;
  while (memBlock != NULL) {
    if (memBlock->freeMemHead != NULL) {
      break;
    }
    tail = memBlock;
    memBlock = memBlock->nextBlock;
  }
  if (memBlock == NULL) {
    memBlock = (MemBlock *)malloc(sizeof(MemBlock));
    if (memBlock == NULL) {
      unlockMemClass(memPool, index);
      return NULL;
    }
    memBlock->count = tail->count;
    memBlock->singleSie = tail->singleSie;
    creatMemBlock(memBlock);
    tail->nextBlock = memBlock;
  }
  void *p = memBlock->freeMemHead;
  memBlock->freeMemHead = *(void **)p;
  unlockMemClass(memPool, index);
  return p;
}

void freeFromMemPool(MemPool *memPool, void *p) {
  if (memPool == NULL
      || p == NULL) {
    return;
  }
  for (uint i = 0; i < 10; i++) {
    lockMemClass(memPool, i);
    MemBlock *memBlock = memPool->memBlocks[i];
    while (memBlock != NULL) {
      void *endP = (char *)memBlock->blcokP + memBlock->count * memBlock->singleSie;
      if ((uintptr_t)p >= (uintptr_t)memBlock->blcokP
          && (uintptr_t)p < (uintptr_t)endP
          && ((uintptr_t)p - (uintptr_t)memBlock->blcokP) % memBlock->singleSie == 0) {
        memset(p, 0, memBlock->singleSie);
        *(void **)p = memBlock->freeMemHead;
        memBlock->freeMemHead = p;
        unlockMemClass(memPool, i);
        return;
      }
      memBlock = memBlock->nextBlock;
    }
    unlockMemClass(memPool, i);
  }
  free(p);
}
