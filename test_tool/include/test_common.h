#pragma once

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#include "resp.h"

/* -------- 常量 -------- */
#define BufferSize   102400
#define KeyRangeMax  10240
// 基础测试预生成 1000 个随机长度的 Value，后续命令循环复用。
#define TEST_VALUE_POOL_SIZE 1000
#define TEST_KEY_SIZE 32

/* -------- defer 宏 -------- */
#define DEFER_CONCAT_(a, b) a##b
#define DEFER_CONCAT(a, b) DEFER_CONCAT_(a, b)
#ifdef __INTELLISENSE__
#define Exit_Space \
  {                \
  }
#elif defined(__clang__)
__attribute__((weak)) void *_NSConcreteStackBlock[32];
static inline void _defer_run(void (^*_b)(void)) { (*_b)(); }
#define Exit_Space \
  __attribute__((cleanup(_defer_run), unused)) void (^DEFER_CONCAT(_defer_blk_, __LINE__))(void) = ^
#else
#define Exit_Space                                                                                         \
  auto void DEFER_CONCAT(_cleanup_, __LINE__)(int *);                                                      \
  int DEFER_CONCAT(_defer_var_, __LINE__) __attribute__((cleanup(DEFER_CONCAT(_cleanup_, __LINE__)))) = 0; \
  void DEFER_CONCAT(_cleanup_, __LINE__)(int *_)
#endif

/* -------- 公共类型 -------- */
typedef struct CharP {
  char  *data;
  size_t len;
} CharP;

typedef enum CMDType {
  GetType,
  SetType,
  DelType,
  FlushAllType,
  DBSizeType,
  ShutdownType,
  CloseAOFType,
  RunningAOFType,
  ReplicaOfType
} CMDType;

typedef struct CMD {
  CMDType type;
  CharP   key;
  CharP   value;
  size_t expectedValueLen;
  uint64_t expectedValueHash;
  int compareValueHash;
} CMD;

#define TEST_REPORT_MAX_ERRORS 24
typedef struct {
  char messages[TEST_REPORT_MAX_ERRORS][384];
  size_t count;
  size_t omitted;
} TestErrorReport;

typedef struct {
  size_t completed;
  struct timespec start;
  double seconds;
  int started;
  int finished;
} TestCommandStat;

void testStatStart(TestCommandStat *stat);
void testStatFinish(TestCommandStat *stat);
void testStatPrint(const char *phase, TestCommandStat *stat);

typedef struct {
  int commandIndex; // 批次中首条失败命令的下标；通信失败时为 -1。
  size_t failedCount;
  char expected[128];
  char actual[192];
} RequestDiagnostic;

typedef struct {
  char *sendData;
  size_t sendCapacity;
  char *recvData;
  size_t recvCapacity;
} TestBatchBuffers;

void testBatchBuffersFree(TestBatchBuffers *buffers);

typedef struct {
  char text[TEST_KEY_SIZE];
  size_t len;
} TestKey;

typedef struct {
  TestKey *keys;
  size_t keyCount;
  char *valueData;
  CharP values[TEST_VALUE_POOL_SIZE];
} TestDataPool;

int testDataPoolInit(TestDataPool *pool, size_t keyCount);
void testDataPoolFree(TestDataPool *pool);

typedef struct {
  size_t *data;
  size_t  size;
  size_t  capacity;
} Vector_size_t;

/* -------- Vector 操作 -------- */
int    vector_init(Vector_size_t *vec, size_t initial_capacity);
int    vector_push_back(Vector_size_t *vec, size_t value);
size_t vector_get(const Vector_size_t *vec, size_t index);
void   vector_set(Vector_size_t *vec, size_t index, size_t value);
void   vector_free(Vector_size_t *vec);

/* -------- 字符串工具 -------- */
char *char_to_hex_alloc(const char *in_data, size_t in_len, int uppercase);
char *generateRandomString(int min_len, int max_len, int *out_len);

/* -------- 网络工具 -------- */
int  creatConnectedFd(struct sockaddr_in *addr);
int  sendTo(int fd, CharP *msg);
void appendChar(CharP *des, CharP *src, int keepSrc);

/* -------- RESP 工具 -------- */
CharP cmdToRespMsg(CMD *cmds, int size);
int   recvRespAll(int fd, Resp *respArray, int expectedCount, CharP *outBuffer);
void  copyRespData(Resp *resp);
int   validateResp(const CMD *cmd, const Resp *resp);
int   request(int fd, CMD *cmds, int size);
int   requestDetailed(int fd, CMD *cmds, int size, RequestDiagnostic *diagnostic);
uint64_t testValueHash(const char *data, size_t len);
int   testRunBatch(int fd, CMD *cmds, int size, const char *phase,
                   size_t batchNumber, TestErrorReport *report);
int   testRunBatchBuffered(int fd, CMD *cmds, int size, const char *phase,
                           size_t batchNumber, TestErrorReport *report,
                           TestBatchBuffers *buffers);
void  testReportObserved(TestErrorReport *report, const char *step,
                         const char *expected, const char *actual);
void  testReportPrint(const TestErrorReport *report);
