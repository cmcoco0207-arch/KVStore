#pragma once

#include "test_perf.h"

// 内存压力测试：
// startCount  - 预填充的 KV 数量
// requestCount - 测试阶段的 SET/GET/DEL 混合请求数
// bench        - 独立 key 集合的并发 SET/GET/DEL 性能阶段
int memoryTest(struct sockaddr_in *addr, size_t startCount, size_t requestCount,
               const TestPerfConfig *bench);
