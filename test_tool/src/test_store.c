#include "../include/test_store.h"

#define STORE_BATCH_SIZE 10

int storeTest(struct sockaddr_in *addr, size_t requestCount,
              TestDataPool *pool) {
  TestErrorReport errors = {};
  TestPreparedIO io = {};
  TestBatchBuffers controlIO = {};
  TestPreparedPhase writePhase = {}, readPhase = {};
  TestCommandStat writeStat = {}, readStat = {};
  int passed = 0;
  int fd = -1;
  if (pool->keyCount != requestCount ||
      testPreparedPhaseInit(&writePhase, requestCount) != 0 ||
      testPreparedPhaseInit(&readPhase, requestCount) != 0 ||
      testPreparedIOInit(&io, STORE_BATCH_SIZE, pool->valueMaxSize) != 0)
    goto prepareError;
  for (size_t i = 0; i < requestCount; i++) {
    if (testPreparedCommandInit(&writePhase, i, pool, SetType, i) != 0 ||
        testPreparedCommandInit(&readPhase, i, pool, GetType,
                                  requestCount - 1 - i) != 0)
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
  if (testPreparedRun(fd, &writePhase, &io, "关服前写入：SET", &writeStat,
                       &errors, NULL, NULL) != 0)
    goto report;

  CMD shutdownCmd = {.type = ShutdownType};
  if (testRunBatchBuffered(fd, &shutdownCmd, 1,
                           "关闭服务端：SHUTDOWN", 1, &errors, &controlIO) != 0)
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

  if (testPreparedRun(fd, &readPhase, &io, "重启后核验：GET", &readStat,
                       &errors, NULL, NULL) != 0)
    goto report;
  passed = 1;
  goto report;

prepareError:
  testReportObserved(&errors, "数据预处理", "生成 Key/Value、操作序列和协议头并预分配缓冲区",
                       "数据量溢出、内存分配或编码失败");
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
  testPreparedPhaseFree(&writePhase);
  testPreparedPhaseFree(&readPhase);
  testPreparedIOFree(&io);
  testBatchBuffersFree(&controlIO);
  return success ? 0 : -1;
}
