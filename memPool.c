#include "memPool.h"
#include <stdio.h>

void creatMemBlock(MemBlock* memBlock)
{
	memBlock->blcokP = malloc(memBlock->count * memBlock->singleSie);

	memset(memBlock->blcokP, 0, memBlock->count * memBlock->singleSie);
	memBlock->freeMemHead = memBlock->blcokP;

	char* currentPos = memBlock->blcokP;
	for (uint i = 0; i < memBlock->count - 1; i++)
	{
		void* nextP = currentPos + memBlock->singleSie;
		*(void**)currentPos = nextP;
		currentPos = nextP;
	}
	currentPos = NULL;

}

void creatMemPool(MemPool* memPool, uint preassignCount)
{
	memPool->mem16.singleSie = 16;
	memPool->mem16.count = preassignCount;
	creatMemBlock(&memPool->mem16);
}

void destroyMemPool(MemPool* memPool)
{

}
