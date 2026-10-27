#pragma once
#include <stdatomic.h>

typedef unsigned int uint;

typedef struct MemBlock
{
	uint count;
	uint singleSie;
	void* blcokP;
	void* freeMemHead;
	struct MemBlock* nextBlock;
}MemBlock;

typedef struct MemPool
{
	MemBlock* mem16;
	MemBlock* mem32;
	MemBlock* mem64;
	MemBlock* mem128;
	MemBlock* mem256;
	MemBlock* mem512;
	MemBlock* mem1024;
	MemBlock* mem2048;
	MemBlock* mem4096;
	MemBlock* mem8192;
	atomic_bool memLock[10]; // 每个尺寸档位独立保护空闲链表和扩容链
	MemBlock* memBlocks[10];
}MemPool;

void creatMemPool(MemPool* memPool, uint preassignCount);

void destroyMemPool(MemPool* memPool);


void* mallocFromMemPool(MemPool* memPool, uint size);
void freeFromMemPool(MemPool* memPool, void* p);

// 锁定和解锁所有内存块
void lockMemPoolForFork(MemPool* memPool);
void unlockMemPoolAfterFork(MemPool* memPool);
