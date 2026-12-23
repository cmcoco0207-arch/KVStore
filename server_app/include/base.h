#pragma once
#include <assert.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "memPool.h"

typedef unsigned int uint;

typedef enum NetworkMode {
  eRector,
  eProactor,
  eCoroutine
} NetworkMode;

typedef enum DataStructure {
  eRbtree,
  eHash,
  eSkipList
} DataStructure;

// typedef enum DataSource
//{
//	Auto = 1
// }DataSource;

typedef enum AOFStatus {
  eCLOSEAOF,
  eStartAOF
} AOFStatus;

typedef enum Distributed {
  eMaster,
  eSlaver
} Distributed;

typedef struct CharP {
  char *buffer;
  size_t length;
} CharP;

typedef struct Configuration // 配置信息
{
  short startPort;
  int portCount;
  NetworkMode netMode;
  DataStructure structure;
  AOFStatus aofStatus; // 是否启动aof log
  Distributed grade;
  char *kvdb; // 需要加载的数据源
  int consoleOutput; // 1: LOG 同时输出到终端；0: LOG 仅写日志文件
  int allocatorMode; // 0: malloc/free（可通过 LD_PRELOAD 使用 jemalloc）；1: 内部池

  // 非配置文件管理的配置信息
  char appPath[256];   // 当前进程所在的路径
  int importSource;    // 导入的数据源类型 1 rdb 2 aof
  char *mainIP;        // 主服务器IP
  short mainPort;      // 主服务器端口
  char udsPath[64];    // uds路径
  int udsServerFd;    //uds server
} Configuration;

enum EngineError {
  eNoError = 0,

  eOprError = -100,
  eExist,
  eNotExist,
};

extern Configuration _config;
extern int _exitKV;
extern MemPool kv_memPool;

void *kvs_malloc(size_t size);
void kvs_free(void *ptr);

void createChar(CharP *p, uint len);
void destroyChar(CharP *p);

int copyChar(CharP *des, CharP *src);

int isSameChar(CharP *a, CharP *b);
void appendChar(CharP *des, const CharP *p);

double getTimesMs();
