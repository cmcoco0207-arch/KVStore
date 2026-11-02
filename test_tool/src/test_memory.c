#include "../include/test_memory.h"

#define MEMORY_MIXED_PATTERN_SIZE 5

static void makeMemoryCommand(TestDataPool *pool, CMD *cmd,
                              CMDType type, size_t keyIndex) {
  TestKey *key = &pool->keys[keyIndex];
  *cmd = (CMD){.type = type};
  cmd->key = (CharP){.data = key->text, .len = key->len};
  if (type == SetType || type == GetType)
    cmd->value = pool->values[keyIndex % TEST_VALUE_POOL_SIZE];
}

// 每五条混合命令中的第三个 SET 随后会被 DEL，其余 SET 留待最终清理。
static int deletedDuringMixed(size_t keyIndex, size_t startCount,
                              size_t requestCount) {
  if (keyIndex < startCount)
    return 0;
  size_t mixedKey = keyIndex - startCount;
  return mixedKey % 3 == 2 && mixedKey / 3 < requestCount / 5;
}

int memoryTest(struct sockaddr_in *addr, size_t startCount,
               size_t requestCount, unsigned batchSize) {
  TestErrorReport errors = {};
  TestCommandStat fillStat = {}, mixedStat = {}, cleanupStat = {};
  TestDataPool pool = {};
  TestBatchBuffers io = {};
  CMD *cmds = NULL;
  int fd = -1;
  int passed = 0;
  size_t completedSets = 0;
  uint64_t completedSetValueBytes = 0;

  size_t mixedSetCount = requestCount / MEMORY_MIXED_PATTERN_SIZE * 3;
  size_t remainder = requestCount % MEMORY_MIXED_PATTERN_SIZE;
  mixedSetCount += remainder < 3 ? remainder : 3;
  if (mixedSetCount > SIZE_MAX - startCount ||
      testDataPoolInit(&pool, startCount + mixedSetCount) != 0) {
    testReportObserved(&errors, "准备阶段：预生成 Key/Value 池",
                       "生成 1000 个随机长度的 Value 和测试 key",
                       "数据量溢出或内存分配失败");
    goto report;
  }
  cmds = calloc(batchSize, sizeof(*cmds));
  if (cmds == NULL) {
    testReportObserved(&errors, "准备阶段：分配批量命令缓冲区",
                       "可容纳 batchSize 条命令", "内存分配失败");
    goto report;
  }
  fd = creatConnectedFd(addr);
  if (fd == -1) {
    testReportObserved(&errors, "准备阶段：连接服务端", "TCP 连接成功",
                       "连接失败");
    goto report;
  }

  testStatStart(&fillStat);
  for (size_t offset = 0; offset < startCount;) {
    size_t count = startCount - offset;
    if (count > batchSize)
      count = batchSize;
    uint64_t batchValueBytes = 0;
    for (size_t j = 0; j < count; j++) {
      makeMemoryCommand(&pool, &cmds[j], SetType, offset + j);
      batchValueBytes += cmds[j].value.len;
    }
    if (testRunBatchBuffered(fd, cmds, (int)count, "预填充：SET",
                             offset / batchSize + 1, &errors, &io) != 0)
      goto report;
    fillStat.completed += count;
    completedSets += count;
    completedSetValueBytes += batchValueBytes;
    offset += count;
  }
  testStatFinish(&fillStat);

  size_t nextKey = startCount;
  size_t lastSetKey = 0;
  testStatStart(&mixedStat);
  for (size_t offset = 0; offset < requestCount;) {
    size_t count = requestCount - offset;
    if (count > batchSize)
      count = batchSize;
    size_t batchSets = 0;
    uint64_t batchValueBytes = 0;
    for (size_t j = 0; j < count; j++) {
      size_t slot = (offset + j) % MEMORY_MIXED_PATTERN_SIZE;
      if (slot < 3) {
        lastSetKey = nextKey++;
        makeMemoryCommand(&pool, &cmds[j], SetType, lastSetKey);
        batchSets++;
        batchValueBytes += cmds[j].value.len;
      } else {
        makeMemoryCommand(&pool, &cmds[j],
                          slot == 3 ? GetType : DelType, lastSetKey);
      }
    }
    if (testRunBatchBuffered(fd, cmds, (int)count, "混合请求：SET/GET/DEL",
                             offset / batchSize + 1, &errors, &io) != 0)
      goto report;
    mixedStat.completed += count;
    completedSets += batchSets;
    completedSetValueBytes += batchValueBytes;
    offset += count;
  }
  testStatFinish(&mixedStat);

  testStatStart(&cleanupStat);
  size_t keyIndex = 0;
  size_t batchNumber = 0;
  while (keyIndex < pool.keyCount) {
    size_t count = 0;
    while (count < batchSize && keyIndex < pool.keyCount) {
      size_t current = keyIndex++;
      if (deletedDuringMixed(current, startCount, requestCount))
        continue;
      makeMemoryCommand(&pool, &cmds[count++], DelType, current);
    }
    if (count == 0)
      continue;
    if (testRunBatchBuffered(fd, cmds, (int)count, "清理测试数据：DEL",
                             ++batchNumber, &errors, &io) != 0)
      goto report;
    cleanupStat.completed += count;
  }
  testStatFinish(&cleanupStat);
  passed = 1;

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
  free(cmds);
  testDataPoolFree(&pool);
  testBatchBuffersFree(&io);
  return success ? 0 : -1;
}
