#include "../include/memPool.h"
#include <stdlib.h>
#include<assert.h>
#include<string.h>

void creatMemBlock(MemBlock* memBlock)
{
	memBlock->nextBlock = NULL;
	memBlock->blcokP = malloc(memBlock->count * memBlock->singleSie);
	assert(memBlock->blcokP != NULL);

	memset(memBlock->blcokP, 0, memBlock->count * memBlock->singleSie);
	memBlock->freeMemHead = memBlock->blcokP;

	char* currentPos = memBlock->blcokP;
	for (uint i = 0; i < memBlock->count - 1; i++)
	{
		void* nextP = currentPos + memBlock->singleSie;
		*(void**)currentPos = nextP;
		currentPos = nextP;
	}

}

void freeMemBlock(MemBlock* memBlock)
{
	MemBlock* nodeBlock = memBlock;
	while (nodeBlock != NULL)
	{
		MemBlock* next = nodeBlock->nextBlock;
		free(nodeBlock->blcokP);
		free(nodeBlock);
		nodeBlock = next;
	}
	memBlock = NULL;
}

void creatMemPool(MemPool* memPool, uint preassignCount)
{
	memPool->mem16 = (MemBlock*)malloc(sizeof(MemBlock));
	memPool->mem16->singleSie = 16;
	memPool->mem16->count = preassignCount;
	creatMemBlock(memPool->mem16);

	memPool->mem32 = (MemBlock*)malloc(sizeof(MemBlock));
	memPool->mem32->singleSie = 32;
	memPool->mem32->count = preassignCount;
	creatMemBlock(memPool->mem32);

	memPool->mem64 = (MemBlock*)malloc(sizeof(MemBlock));
	memPool->mem64->singleSie = 64;
	memPool->mem64->count = preassignCount;
	creatMemBlock(memPool->mem64);

	memPool->mem128 = (MemBlock*)malloc(sizeof(MemBlock));
	memPool->mem128->singleSie = 128;
	memPool->mem128->count = preassignCount;
	creatMemBlock(memPool->mem128);

	memPool->mem256 = (MemBlock*)malloc(sizeof(MemBlock));
	memPool->mem256->singleSie = 256;
	memPool->mem256->count = preassignCount;
	creatMemBlock(memPool->mem256);

	memPool->mem512 = (MemBlock*)malloc(sizeof(MemBlock));
	memPool->mem512->singleSie = 512;
	memPool->mem512->count = preassignCount;
	creatMemBlock(memPool->mem512);

	memPool->mem1024 = (MemBlock*)malloc(sizeof(MemBlock));
	memPool->mem1024->singleSie = 1024;
	memPool->mem1024->count = preassignCount;
	creatMemBlock(memPool->mem1024);

	memPool->mem2048 = (MemBlock*)malloc(sizeof(MemBlock));
	memPool->mem2048->singleSie = 2048;
	memPool->mem2048->count = preassignCount;
	creatMemBlock(memPool->mem2048);

	memPool->mem4096 = (MemBlock*)malloc(sizeof(MemBlock));
	memPool->mem4096->singleSie = 4096;
	memPool->mem4096->count = preassignCount;
	creatMemBlock(memPool->mem4096);

	memPool->mem8192 = (MemBlock*)malloc(sizeof(MemBlock));
	memPool->mem8192->singleSie = 8192;
	memPool->mem8192->count = preassignCount / 2;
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

void destroyMemPool(MemPool* memPool)
{
	freeMemBlock(memPool->mem16);
	freeMemBlock(memPool->mem32);
	freeMemBlock(memPool->mem64);
	freeMemBlock(memPool->mem128);
	freeMemBlock(memPool->mem256);
	freeMemBlock(memPool->mem512);
	freeMemBlock(memPool->mem1024);
	freeMemBlock(memPool->mem2048);
	freeMemBlock(memPool->mem4096);
	freeMemBlock(memPool->mem8192);

	memset(memPool->memBlocks, 0, sizeof(MemBlock*) * 10);
}

void* mallocFromMemPool(MemPool* memPool, uint size)
{
	if (memPool == NULL)
	{
		return NULL;
	}
	if (size > 8192)
	{
		return malloc(size);
	}
	MemBlock* memBlock = NULL;
	for (uint i = 0; i < 10; i++)
	{
		memBlock = memPool->memBlocks[i];
		assert(memBlock != NULL);
		if (size <= memBlock->singleSie)
		{
			break;
		}
	}
	MemBlock* tail = memBlock;
	while (memBlock != NULL)
	{
		if (memBlock->freeMemHead != NULL)
		{
			break;
		}
		tail = memBlock;
		memBlock = memBlock->nextBlock;
	}
	if (memBlock == NULL)
	{
		memBlock = (MemBlock*)malloc(sizeof(MemBlock));
		memBlock->count = tail->count;
		memBlock->singleSie = tail->singleSie;
		creatMemBlock(memBlock);
		tail->nextBlock = memBlock;
	}
	void* p = memBlock->freeMemHead;
	memBlock->freeMemHead = *(void**)p;
	return p;
}


void freeFromMemPool(MemPool* memPool, void* p)
{
	if (memPool == NULL
		|| p == NULL)
	{
		return;
	}
	MemBlock* memBlock = NULL;

	char vaild = 0;
	for (uint i = 0; i < 10; i++)
	{
		memBlock = memPool->memBlocks[i];
		assert(memBlock != NULL);
		vaild = 0;
		while (memBlock != NULL)
		{
			void* endP = (char*)memBlock->blcokP + memBlock->count * memBlock->singleSie;
			if (p >= memBlock->blcokP
				&& p < endP)
			{
				vaild = 1;
				break;
			}
			memBlock = memBlock->nextBlock;
		}
		if (vaild == 1)
		{
			break;
		}
	}
	if (memBlock == NULL)
	{
		free(p);
		return;
	}
	memset(p, 0, memBlock->singleSie);
	*(void**)p = memBlock->freeMemHead;
	memBlock->freeMemHead = p;
}
