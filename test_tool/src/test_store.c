#include "../include/test_store.h"

#define STORE_BATCH_SIZE 10

static void makeStoreCommand(TestDataPool *pool, CMD *cmd,
                             CMDType type, size_t keyIndex) {
  TestKey *key = &pool->keys[keyIndex];
  *cmd = (CMD){.type = type};
  cmd->key = (CharP){.data = key->text, .len = key->len};
  if (type == SetType || type == GetType)
    cmd->value = pool->values[keyIndex % TEST_VALUE_POOL_SIZE];
}

int storeTest(struct sockaddr_in *addr, size_t requestCount) {
  TestErrorReport errors = {};
  TestDataPool pool = {};
  TestBatchBuffers io = {};
  TestCommandStat writeStat = {}, readStat = {};
  int passed = 0;
  int fd = creatConnectedFd(addr);
  if (fd == -1) {
    testReportObserved(&errors, "准备阶段：连接服务端", "TCP 连接成功",
                       "连接失败");
    goto report;
  }
  if (testDataPoolInit(&pool, requestCount) != 0) {
    testReportObserved(&errors, "准备阶段：预生成 Key/Value 池",
                       "可分配并初始化测试数据", "内存分配或 key 格式化失败");
    goto report;
  }

  testStatStart(&writeStat);
  for (size_t offset = 0; offset < requestCount; offset += STORE_BATCH_SIZE) {
    size_t count = requestCount - offset;
    if (count > STORE_BATCH_SIZE)
      count = STORE_BATCH_SIZE;
    CMD cmds[STORE_BATCH_SIZE] = {};
    for (size_t j = 0; j < count; j++)
      makeStoreCommand(&pool, &cmds[j], SetType, offset + j);
    if (testRunBatchBuffered(fd, cmds, (int)count, "关服前写入：SET",
                             offset / STORE_BATCH_SIZE + 1,
                             &errors, &io) != 0)
      goto report;
    writeStat.completed += count;
  }
  testStatFinish(&writeStat);

  CMD shutdownCmd = {.type = ShutdownType};
  if (testRunBatchBuffered(fd, &shutdownCmd, 1,
                           "关闭服务端：SHUTDOWN", 1, &errors, &io) != 0)
    goto report;
  close(fd);
  fd = -1;

  printf("    服务端关闭后，请重启并按回车继续验证...");
  fflush(stdout);
  if (getchar() == EOF) {
    testReportObserved(&errors, "等待服务端重启",
                       "重启服务端后按回车", "标准输入已结束");
    goto report;
  }
  fd = creatConnectedFd(addr);
  if (fd == -1) {
    testReportObserved(&errors, "重启后：连接服务端", "TCP 连接成功",
                       "连接失败，未执行数据验证");
    goto report;
  }

  testStatStart(&readStat);
  for (size_t offset = 0; offset < requestCount; offset += STORE_BATCH_SIZE) {
    size_t count = requestCount - offset;
    if (count > STORE_BATCH_SIZE)
      count = STORE_BATCH_SIZE;
    CMD cmds[STORE_BATCH_SIZE] = {};
    for (size_t j = 0; j < count; j++)
      makeStoreCommand(&pool, &cmds[j], GetType,
                       requestCount - 1 - (offset + j));
    if (testRunBatchBuffered(fd, cmds, (int)count, "重启后核验：GET",
                             offset / STORE_BATCH_SIZE + 1,
                             &errors, &io) != 0)
      goto report;
    readStat.completed += count;
  }
  testStatFinish(&readStat);
  passed = 1;

report:
  if (fd != -1)
    close(fd);
  printf("\n========== 持久化测试报告 ==========\n");
  testStatPrint("关服前 SET", &writeStat);
  testStatPrint("重启后 GET", &readStat);
  int success = passed && errors.count == 0;
  printf("最终结果：%s\n", success ? "通过" : "失败");
  if (!success)
    testReportPrint(&errors);
  testDataPoolFree(&pool);
  testBatchBuffersFree(&io);
  return success ? 0 : -1;
}
