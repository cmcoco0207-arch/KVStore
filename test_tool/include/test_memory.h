#pragma once

#include "test_common.h"

// 内存压力测试：
// startCount  - 预填充的 KV 数量
// requestCount - 测试阶段的 SET/GET/DEL 混合请求数
// batchSize    - 单次发送的最大命令数
int memoryTest(struct sockaddr_in *addr, size_t startCount, size_t requestCount,
               unsigned batchSize, TestDataPool *pool);
