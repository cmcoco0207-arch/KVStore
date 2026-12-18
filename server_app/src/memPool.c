#include "../include/memPool.h"
#include <assert.h>
#include <sched.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>

#define Attempts 25
#define MIN_BLOCK_COUNT 16
#define MAX_BLOCK_BYTES (128 * 1024u)

static const size_t classSizes[MEM_CLASS_COUNT] = {
    16, 32, 64, 128, 256, 512, 1024, 2048, 4096, 8192};

/* 头部本身按 max_align_t 对齐，返回给调用方的地址也保持 malloc 对齐。 */
typedef struct PoolHeader {
  _Alignas(max_align_t) MemBlock *owner; // NULL 表示由 malloc 分配
  struct PoolHeader *next;
} PoolHeader;

struct MemBlock {
  MemBlock *prev;
  MemBlock *next;
  PoolHeader *freeHead; // 块中空闲的槽链表
  uint classIndex;
  uint used;
  uint capacity;                               // 块能容纳的槽位
  _Alignas(max_align_t) unsigned char slots[]; // 用于定位第一个槽位置的柔性数组，用于后续直接偏移到槽位置，所以内存对齐必须修饰slots
};

/*
 * 块的内存结构：[MemBlock描述][内存对齐的填充][槽位0][槽位1]...
 * 槽的内存结构：[PoolHeader描述][对齐填充][用户区]
 */

// 计算每个档位的槽位之间的步长，用于跨槽在mmap上偏移
static size_t slotSize(uint index) {
  size_t align = _Alignof(PoolHeader);
  size_t slotLength = sizeof(PoolHeader) + classSizes[index];
  return (slotLength + align - 1) / align * align;
}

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

static void linkBlock(MemBlock **head, MemBlock *block) {
  block->prev = NULL;
  block->next = *head;
  if (*head != NULL)
    (*head)->prev = block;
  *head = block;
}

static void unlinkBlock(MemBlock **head, MemBlock *block) {
  if (block->prev != NULL)
    block->prev->next = block->next;
  else
    *head = block->next;
  if (block->next != NULL)
    block->next->prev = block->prev;
}

int creatMemPool(MemPool *memPool) {
  if (memPool == NULL)
    return -1;

  memset(memPool, 0, sizeof(*memPool));

  for (uint i = 0; i < MEM_CLASS_COUNT; i++) {
    atomic_init(&memPool->memLock[i], false);
    const size_t header = offsetof(MemBlock, slots); // 除去头部描述的偏移量
    const size_t stride = slotSize(i);
    size_t count = (MAX_BLOCK_BYTES - header) / stride;
    memPool->mappingBytes[i] = header + count * stride;
  }
  return 0;
}

static void destroyBlocks(MemBlock *block, size_t length) {
  while (block != NULL) {
    MemBlock *next = block->next;
    munmap(block, length);
    block = next;
  }
}

void destroyMemPool(MemPool *memPool) {
  if (memPool == NULL)
    return;
  for (uint i = 0; i < MEM_CLASS_COUNT; i++) {
    lockMemClass(memPool, i);
    destroyBlocks(memPool->befree[i], memPool->mappingBytes[i]);
    destroyBlocks(memPool->full[i], memPool->mappingBytes[i]);
    memPool->befree[i] = NULL;
    memPool->full[i] = NULL;
    unlockMemClass(memPool, i);
  }
}

void *mallocFromMemPool(MemPool *memPool, size_t size) {
  if (memPool == NULL)
    return NULL;

  if (size > classSizes[MEM_CLASS_COUNT - 1]) {
    PoolHeader *slot = malloc(sizeof(PoolHeader) + size);
    if (slot == NULL)
      return NULL;
    slot->owner = NULL;
    return slot + 1;
  }

  uint index = 0;
  while (size > classSizes[index])
    index++;

  lockMemClass(memPool, index);
  MemBlock *block = memPool->befree[index];
  if (!block) {
    size_t length = memPool->mappingBytes[index];
    block = mmap(NULL, length, PROT_READ | PROT_WRITE,
                 MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    if (block == MAP_FAILED) {
      unlockMemClass(memPool, index);
      return NULL;
    }
    block->classIndex = index;
    block->capacity = (length - offsetof(MemBlock, slots)) / slotSize(index);
    linkBlock(&memPool->befree[index], block);
  }

  PoolHeader *slot = block->freeHead;
  if (slot != NULL) {
    block->freeHead = slot->next;
  } else {
    // 槽的分配是顺序的，所以当freeHead为空，说明used之前的槽都已经被使用，直接按顺序分配即可
    slot = (PoolHeader *)(block->slots + block->used * slotSize(index));
    slot->owner = block;
  }
  if (++block->used == block->capacity) {
    unlinkBlock(&memPool->befree[index], block);
    linkBlock(&memPool->full[index], block);
  }
  unlockMemClass(memPool, index);
  return slot + 1;
}

void freeFromMemPool(MemPool *memPool, void *p) {
  if (memPool == NULL || p == NULL)
    return;

  PoolHeader *slot = (PoolHeader *)p - 1;
  MemBlock *block = slot->owner;
  if (block == NULL) {
    free(slot);
    return;
  }

  uint index = block->classIndex;
  assert(index < MEM_CLASS_COUNT);
  lockMemClass(memPool, index);
  if (block->used == block->capacity) {
    unlinkBlock(&memPool->full[index], block);
    linkBlock(&memPool->befree[index], block);
  }
  if (--block->used == 0) {
    unlinkBlock(&memPool->befree[index], block);
    // 与 fork 前的档位锁同步，避免子进程继承已摘链但尚未解除的映射。
    if (munmap(block, memPool->mappingBytes[index]) != 0) {
      // 解除失败时整块仍可用，下一次从首槽重新分配。
      block->freeHead = NULL;
      linkBlock(&memPool->befree[index], block);
    }
  } else {
    slot->next = block->freeHead;
    block->freeHead = slot;
  }
  unlockMemClass(memPool, index);
}
