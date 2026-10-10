#pragma once

#include "test_common.h"

// 持久化测试（RDB / AOF）：
// requestCount - 写入的 KV 数量
// rdb          - 1 关闭 AOF 用 RDB，0 启用 AOF
void storeTest(struct sockaddr_in *addr, size_t requestCount, int rdb);
