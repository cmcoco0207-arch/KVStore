#include "memPool.h"
#include <stdio.h>
#include<assert.h>

void creatMemBlock(MemBlock* memBlock)
{
	memBlock->blcokP = malloc(memBlock->count * memBlock->singleSie);

	memset(memBlock->blcokP, 0, memBlock->count * memBlock->singleSie);
	memBlock->freeMemHead = memBlock->blcokP;

	assert(memBlock->blcokP != NULL);
	char* currentPos = memBlock->blcokP;
	for (uint i = 0; i < memBlock->count - 1; i++)
	{
		void* nextP = currentPos + memBlock->singleSie;
		*(void**)currentPos = nextP;
		currentPos = nextP;
	}

}

void creatMemPool(MemPool* memPool, uint preassignCount)
{
	memPool->mem16.singleSie = 16;
	memPool->mem16.count = preassignCount;
	creatMemBlock(&memPool->mem16);

	memPool->mem32.singleSie = 32;
	memPool->mem32.count = preassignCount;
	creatMemBlock(&memPool->mem32);

	memPool->mem64.singleSie = 64;
	memPool->mem64.count = preassignCount;
	creatMemBlock(&memPool->mem64);

	memPool->mem128.singleSie = 128;
	memPool->mem128.count = preassignCount;
	creatMemBlock(&memPool->mem128);

	memPool->mem256.singleSie = 256;
	memPool->mem256.count = preassignCount;
	creatMemBlock(&memPool->mem256);

	memPool->mem512.singleSie = 512;
	memPool->mem512.count = preassignCount;
	creatMemBlock(&memPool->mem512);

	memPool->mem1024.singleSie = 1024;
	memPool->mem1024.count = preassignCount;
	creatMemBlock(&memPool->mem1024);

	memPool->mem2048.singleSie = 2048;
	memPool->mem2048.count = preassignCount;
	creatMemBlock(&memPool->mem2048);

	memPool->mem4096.singleSie = 4096;
	memPool->mem4096.count = preassignCount;
	creatMemBlock(&memPool->mem4096);

	memPool->memBlocks[0] = &memPool->mem16;
	memPool->memBlocks[1] = &memPool->mem32;
	memPool->memBlocks[2] = &memPool->mem64;
	memPool->memBlocks[3] = &memPool->mem128;
	memPool->memBlocks[4] = &memPool->mem256;
	memPool->memBlocks[5] = &memPool->mem512;
	memPool->memBlocks[6] = &memPool->mem1024;
	memPool->memBlocks[7] = &memPool->mem2048;
	memPool->memBlocks[8] = &memPool->mem4096;
}

void destroyMemPool(MemPool* memPool)
{
	free(memPool->mem16.blcokP);
	free(memPool->mem32.blcokP);
	free(memPool->mem64.blcokP);
	free(memPool->mem128.blcokP);
	free(memPool->mem256.blcokP);
	free(memPool->mem512.blcokP);
	free(memPool->mem1024.blcokP);
	free(memPool->mem2048.blcokP);
	free(memPool->mem4096.blcokP);

	memset(memPool->mem16.blcokP, 0, sizeof(MemBlock));
	memset(memPool->mem32.blcokP, 0, sizeof(MemBlock));
	memset(memPool->mem64.blcokP, 0, sizeof(MemBlock));
	memset(memPool->mem128.blcokP, 0, sizeof(MemBlock));
	memset(memPool->mem256.blcokP, 0, sizeof(MemBlock));
	memset(memPool->mem512.blcokP, 0, sizeof(MemBlock));
	memset(memPool->mem1024.blcokP, 0, sizeof(MemBlock));
	memset(memPool->mem2048.blcokP, 0, sizeof(MemBlock));
	memset(memPool->mem4096.blcokP, 0, sizeof(MemBlock));
}

void* mallocFromMemPool(MemPool* memPool, uint size)
{
	if (memPool == NULL)
	{
		return NULL;
	}
	if (size > 4096)
	{
		return malloc(size);
	}
	MemBlock* memBlock = NULL;
	for (uint i = 0; i < 9; i++)
	{
		if (size <= memPool->memBlocks[i]->singleSie)
		{
			memBlock = memPool->memBlocks[i];
			break;
		}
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

	for (uint i = 0; i < 9; i++)
	{
		MemBlock* temp = memPool->memBlocks[i];
		void* endP = (char*)temp->blcokP + temp->count * temp->singleSie;
		if (p >= temp->blcokP
			&& p <= endP)
		{
			memBlock = temp;
			break;
		}
	}
	if (memBlock == NULL)
	{
		free(p);
		return;
	}
	memset(p, 0, sizeof(memBlock->singleSie));
	*(void**)p = memBlock->freeMemHead;
	memBlock->freeMemHead = p;
}
