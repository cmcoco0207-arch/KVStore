#pragma once
#include <stddef.h>
#include <stdatomic.h>

typedef unsigned int uint;
#define MEM_CLASS_COUNT 10

typedef struct MemBlock MemBlock;

typedef struct MemPool
{
	atomic_bool memLock[MEM_CLASS_COUNT]; // 锁
	MemBlock* befree[MEM_CLASS_COUNT]; //有空位的大块
	MemBlock* full[MEM_CLASS_COUNT];      // 已用满的大块
	size_t mappingBytes[MEM_CLASS_COUNT]; // 每块的大小
}MemPool;

int creatMemPool(MemPool* memPool);
void destroyMemPool(MemPool* memPool);


void* mallocFromMemPool(MemPool* memPool, size_t size);
void freeFromMemPool(MemPool* memPool, void* p);

// 锁定和解锁所有内存块 需要外部保证调用顺序
void lockMemPoolForFork(MemPool* memPool);
void unlockMemPoolAfterFork(MemPool* memPool);
