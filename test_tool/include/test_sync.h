#pragma once

#include "test_common.h"

// 主从同步测试（1 主多从）：
// 准备初始数据 → 切换期间持续写入并核验 → 主从建立后写入并核验。
// 两步均穿插有界的混合 Value 样本；不区分 RDB/CopyBuffer/旁路传输路径。
// masterAddr  - 主机地址
// slaveAddrs  - 从机地址数组
// slaveCount  - 从机数量
// fullCount   - 切换前准备的普通 KV 条数，纳入第一步校验
// incrCount   - 第一步普通 key 池大小（>0），循环写入至切换完成或流量上限；
//               达到上限时停止写入，继续等待切换并核验已有数据
// steadyCount - 第二步普通业务操作数（>0），包括 SET、覆盖、删除
// 大 Value 的开关、占比、大小、混合样本数由 test_sync.c 中宏控制。
void syncTest(struct sockaddr_in *masterAddr, struct sockaddr_in *slaveAddrs,
              size_t slaveCount, size_t fullCount, size_t incrCount,
              size_t steadyCount);
