#include "../include/test_memory.h"

#define MEMORY_MIXED_PATTERN_SIZE 5

// 每五条混合命令中的第三个 SET 随后会被 DEL，其余 SET 留待最终清理。
static int deletedDuringMixed(size_t keyIndex, size_t startCount,
                              size_t requestCount) {
  if (keyIndex < startCount)
    return 0;
  size_t mixedKey = keyIndex - startCount;
  return mixedKey % 3 == 2 && mixedKey / 3 < requestCount / 5;
}

int memoryTest(struct sockaddr_in *addr, size_t startCount,
               size_t requestCount, unsigned batchSize, TestDataPool *pool) {
  TestErrorReport errors = {};
  TestCommandStat fillStat = {}, mixedStat = {}, cleanupStat = {};
  TestPreparedIO io = {};
  TestPreparedPhase fill = {}, mixed = {}, cleanup = {};
  int fd = -1;
  int passed = 0;
  size_t completedSets = 0;
  uint64_t completedSetValueBytes = 0;

  size_t mixedSetCount = requestCount / MEMORY_MIXED_PATTERN_SIZE * 3;
  size_t remainder = requestCount % MEMORY_MIXED_PATTERN_SIZE;
  mixedSetCount += remainder < 3 ? remainder : 3;
  if (mixedSetCount > SIZE_MAX - startCount)
    goto prepareError;
  size_t keyCount = startCount + mixedSetCount;
  size_t cleanupCount = keyCount - requestCount / MEMORY_MIXED_PATTERN_SIZE;
  if (pool->keyCount != keyCount ||
      testPreparedPhaseInit(&fill, startCount) != 0 ||
      testPreparedPhaseInit(&mixed, requestCount) != 0 ||
      testPreparedPhaseInit(&cleanup, cleanupCount) != 0 ||
      testPreparedIOInit(&io, batchSize, pool->valueMaxSize) != 0)
    goto prepareError;
  for (size_t i = 0; i < startCount; i++)
    if (testPreparedCommandInit(&fill, i, pool, SetType, i) != 0)
      goto prepareError;
  size_t nextKey = startCount, lastSetKey = 0;
  for (size_t i = 0; i < requestCount; i++) {
    size_t slot = i % MEMORY_MIXED_PATTERN_SIZE;
    CMDType type = slot < 3 ? SetType : slot == 3 ? GetType : DelType;
    if (slot < 3)
      lastSetKey = nextKey++;
    if (testPreparedCommandInit(&mixed, i, pool, type, lastSetKey) != 0)
      goto prepareError;
  }
  size_t cleanupIndex = 0;
  for (size_t i = 0; i < keyCount; i++) {
    if (deletedDuringMixed(i, startCount, requestCount))
      continue;
    if (testPreparedCommandInit(&cleanup, cleanupIndex++, pool, DelType, i) != 0)
      goto prepareError;
  }
  fflush(stdout);
  fd = creatConnectedFd(addr);
  if (fd == -1) {
    testReportObserved(&errors, "准备阶段：连接服务端", "TCP 连接成功", "连接失败");
    goto report;
  }
  puts("[开始测试]");
  fflush(stdout);
  if (testPreparedRun(fd, &fill, &io, "预填充：SET", &fillStat, &errors,
                       &completedSets, &completedSetValueBytes) != 0 ||
      testPreparedRun(fd, &mixed, &io, "混合请求：SET/GET/DEL", &mixedStat, &errors,
                       &completedSets, &completedSetValueBytes) != 0 ||
      testPreparedRun(fd, &cleanup, &io, "清理测试数据：DEL", &cleanupStat, &errors,
                       NULL, NULL) != 0)
    goto report;
  passed = 1;
  goto report;

prepareError:
  testReportObserved(&errors, "数据预处理", "生成 Key/Value、操作序列和协议头并预分配缓冲区",
                       "数据量溢出、内存分配或编码失败");
report:
  if (fd != -1)
    close(fd);
  printf("\n========== 内存压力测试报告 ==========\n");
  testStatPrint("预填充 SET", &fillStat);
  testStatPrint("混合 SET/GET/DEL", &mixedStat);
  testStatPrint("清理 DEL", &cleanupStat);
  if (completedSets != 0)
    printf("SET 平均 Value 大小：%.1f 字节\n",
           (double)completedSetValueBytes / completedSets);
  int success = passed && errors.count == 0;
  printf("最终结果：%s\n", success ? "通过" : "失败");
  if (!success)
    testReportPrint(&errors);
  testPreparedPhaseFree(&fill);
  testPreparedPhaseFree(&mixed);
  testPreparedPhaseFree(&cleanup);
  testPreparedIOFree(&io);
  return success ? 0 : -1;
}
