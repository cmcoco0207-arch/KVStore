#pragma once

#include "test_common.h"

// 持久化测试：写入、关闭服务端、重启后逐项验证。
// requestCount - 写入的 KV 数量
int storeTest(struct sockaddr_in *addr, size_t requestCount,
              unsigned batchSize, TestDataPool *pool);
