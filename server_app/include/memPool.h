#pragma once
#include <stddef.h>
#include <stdatomic.h>

typedef unsigned int uint;
#define MEM_CLASS_COUNT 10

typedef struct MemBlock
{
	uint count;
	void* blockP;
	struct MemBlock* nextBlock;
}MemBlock;

typedef struct PoolHeader PoolHeader;

typedef struct MemPool
{
	atomic_bool memLock[MEM_CLASS_COUNT]; // 锁
	MemBlock* memBlocks[MEM_CLASS_COUNT]; // malloc的内存块链表
	MemBlock* blockTails[MEM_CLASS_COUNT];// malloc的内存块链表表尾
	PoolHeader* freeHeads[MEM_CLASS_COUNT]; // 记录空闲的格子的槽位和自身归属
	uint batchCounts[MEM_CLASS_COUNT];	//记录每个内存块中分配了多少小格
}MemPool;

int creatMemPool(MemPool* memPool, uint preassignCount);
void destroyMemPool(MemPool* memPool);


void* mallocFromMemPool(MemPool* memPool, size_t size);
void freeFromMemPool(MemPool* memPool, void* p);

// 锁定和解锁所有内存块 需要外部保证调用顺序
void lockMemPoolForFork(MemPool* memPool);
void unlockMemPoolAfterFork(MemPool* memPool);
