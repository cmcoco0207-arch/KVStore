#pragma once
#include <stdio.h>
#include <string.h>
#include "memPool.h"

typedef unsigned int uint;

typedef enum NetworkMode
{
	eRector,
	eProactor,
	eCoroutine
}NetworkMode;

typedef enum DataStructure
{
	eArray,
	eRbtree,
	eHash,
	eSkipList
}DataStructure;

typedef enum WorkMode
{
	eAllData,
	eModifi
}WorkMode;


typedef enum Distributed
{
	eMaster,
	eSlaver
}Distributed;


typedef struct Configuration //≈‰÷√–≈œ¢
{
	short startPort;
	int portCount;
	NetworkMode netMode;
	DataStructure structure;
	WorkMode workMode;
	Distributed grade;
	char* kvdb;
}Configuration;

typedef struct CharP
{
	char* buffer;
	uint length;
}CharP;

extern Configuration _config;
extern int _exitKV;
extern MemPool kv_memPool;

void* kvs_malloc(size_t size);
void kvs_free(void* ptr);
