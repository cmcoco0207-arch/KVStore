#pragma once
#include <stdio.h>
#include <string.h>
#include <stdint.h>
#include<assert.h>
#include <stdlib.h>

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


typedef struct Configuration //配置信息
{
	short startPort;
	int portCount;
	NetworkMode netMode;
	DataStructure structure;
	WorkMode workMode;
	Distributed grade;
	char* kvdb;
	int mainIP;
	int mainPort;//主从模式下都表示主机监听端口
}Configuration;

typedef struct CharP
{
	char* buffer;
	size_t length;
}CharP;

enum EngineError
{
	eNoError = 0,

	eOprError = -100,
	eExist,
	eNotExist
};


extern Configuration _config;
extern int _exitKV;
extern MemPool kv_memPool;

void* kvs_malloc(size_t size);
void kvs_free(void* ptr);

void createChar(CharP* p, uint len);
void destroyChar(CharP* p);

//会重新分配des的buffer
int copyChar(CharP* des, CharP* src);
int isSameChar(CharP* a, CharP* b);

double getTimesMs();