#pragma once

#include "test_common.h"

// 主从同步测试（1 主多从）：
// 准备初始数据 → 切换期间持续写入并核验 → 主从建立后写入并核验。
// 全量、切换期、正式同步及标记数据均引用公共 Key/Value 池。
// masterAddr  - 主机地址
// slaveAddrs  - 从机地址数组
// slaveCount  - 从机数量
// fullCount   - 切换前准备的普通 KV 条数，纳入第一步校验
// incrCount   - 第一步普通 key 池大小（>0），循环写入至切换完成或流量上限；
//               达到上限时停止写入，继续等待切换并核验已有数据
// steadyCount - 第二步普通业务操作数（>0），包括 SET、覆盖、删除
// pool - 入口根据 [common] 的 Value 范围预生成的数据池。
int syncTest(struct sockaddr_in *masterAddr, struct sockaddr_in *slaveAddrs,
              size_t slaveCount, size_t fullCount, size_t incrCount,
              size_t steadyCount, unsigned batchSize, TestDataPool *pool);
