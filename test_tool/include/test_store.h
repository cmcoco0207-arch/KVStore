#pragma once

#include "test_perf.h"

// 持久化测试（RDB / AOF）：
// requestCount - 写入的 KV 数量
// rdb          - 1 关闭 AOF 用 RDB，0 启用 AOF
// bench        - 关服前并发写入、重启后并发读取的性能阶段
int storeTest(struct sockaddr_in *addr, size_t requestCount, int rdb,
              const TestPerfConfig *bench);
