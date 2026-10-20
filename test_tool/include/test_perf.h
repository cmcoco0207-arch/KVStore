#pragma once

#include "test_common.h"

typedef struct {
  size_t count;       // 每个阶段的总命令数；0 表示不运行性能阶段。
  unsigned clients;   // 并发连接数。
  unsigned pipeline;  // 每个连接一次发送的命令数。
  size_t valueBytes;  // 每个 SET/GET 的 Value 长度。
} TestPerfConfig;

typedef struct {
  size_t completed;   // 收到符合预期回复的完整批次所含命令数。
  double seconds;     // 所有客户端同时运行的墙钟时间。
  int started;
} TestPerfResult;

int testPerfConfigValid(const TestPerfConfig *config);
int testRunPerfPhase(struct sockaddr_in *addr, const TestPerfConfig *config,
                     const char *keyPrefix, CMDType type, const char *phase,
                     TestPerfResult *result, TestErrorReport *errors);
void testPrintPerfResult(const char *phase, const TestPerfConfig *config,
                         const TestPerfResult *result, int withValue);
