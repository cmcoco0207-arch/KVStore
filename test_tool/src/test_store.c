#include "../include/test_store.h"

#include <time.h>

#define STORE_BATCH_SIZE 5

typedef struct {
  size_t len;
  uint64_t hash;
} ValueSignature;

static int makeStoreCommand(CMD *cmd, CMDType type, size_t key) {
  char keyBuffer[32];
  int keyLen = snprintf(keyBuffer, sizeof(keyBuffer), "%zu", key);
  if (keyLen <= 0 || (size_t)keyLen >= sizeof(keyBuffer))
    return -1;

  *cmd = (CMD){.type = type};
  cmd->key.data = malloc((size_t)keyLen);
  if (cmd->key.data == NULL)
    return -1;
  cmd->key.len = (size_t)keyLen;
  memcpy(cmd->key.data, keyBuffer, cmd->key.len);
  if (type == SetType) {
    int valueLen = 0;
    cmd->value.data = generateRandomString(1, KeyRangeMax, &valueLen);
    if (cmd->value.data == NULL)
      return -1;
    cmd->value.len = (size_t)valueLen;
  }
  return 0;
}

static void freeStoreBatch(CMD *cmds, size_t count) {
  for (size_t i = 0; i < count; i++) {
    free(cmds[i].key.data);
    if (cmds[i].type == SetType)
      free(cmds[i].value.data);
    cmds[i] = (CMD){};
  }
}

int storeTest(struct sockaddr_in *addr, size_t requestCount, int rdb,
              const TestPerfConfig *bench) {
  TestErrorReport errors = {};
  TestPerfResult benchWrite = {}, benchRead = {};
  size_t written = 0, verified = 0;
  int modeReady = 0, shutdownAccepted = 0, restarted = 0;
  int verifyStarted = 0, passed = 0;
  int fd = -1;
  double shutdownSeconds = 0;
  ValueSignature *signatures = NULL;
  char ip[INET_ADDRSTRLEN] = {};
  inet_ntop(AF_INET, &addr->sin_addr, ip, sizeof(ip));

  fd = creatConnectedFd(addr);
  if (fd == -1) {
    testReportObserved(&errors, "准备阶段：连接服务端", "TCP 连接成功",
                       "连接失败");
    goto report;
  }

  printf("[1] 配置持久化模式\n");
  CMD modeCmd = {.type = rdb == 1 ? CloseAOFType : RunningAOFType};
  if (testRunBatch(fd, &modeCmd, 1,
                   rdb == 1 ? "配置 RDB 模式：CLOSEAOF"
                            : "配置 AOF 模式：RUNAOF", 1, &errors) != 0)
    goto finish;
  modeReady = 1;
  printf("    %s 模式已配置\n", rdb == 1 ? "RDB" : "AOF");

  if (requestCount != 0) {
    signatures = calloc(requestCount, sizeof(*signatures));
    if (signatures == NULL) {
      testReportObserved(&errors, "准备阶段：保存写入值指纹",
                         "可为每个 key 保存长度和指纹", "内存分配失败");
      goto finish;
    }
  }

  srand((unsigned int)time(NULL));
  printf("[2] 写入测试数据 %zu 条...\n", requestCount);
  for (size_t offset = 0; offset < requestCount; offset += STORE_BATCH_SIZE) {
    size_t count = requestCount - offset;
    if (count > STORE_BATCH_SIZE)
      count = STORE_BATCH_SIZE;
    CMD cmds[STORE_BATCH_SIZE] = {};
    int built = 1;
    for (size_t j = 0; j < count; j++) {
      if (makeStoreCommand(&cmds[j], SetType, offset + j) != 0) {
        built = 0;
        break;
      }
    }
    if (!built) {
      testReportObserved(&errors, "写入测试数据：构造 SET",
                         "可生成本批 key/value", "测试端格式化或内存分配失败");
      freeStoreBatch(cmds, count);
      goto finish;
    }
    for (size_t j = 0; j < count; j++) {
      signatures[offset + j].len = cmds[j].value.len;
      signatures[offset + j].hash =
          testValueHash(cmds[j].value.data, cmds[j].value.len);
    }
    int result = testRunBatch(fd, cmds, (int)count, "写入测试数据：SET",
                              offset / STORE_BATCH_SIZE + 1, &errors);
    freeStoreBatch(cmds, count);
    if (result != 0)
      goto finish;
    written += count;
  }
  printf("    写入完成\n");
  CMD dbSize = {.type = DBSizeType};
  if (testRunBatch(fd, &dbSize, 1, "写入后：DBSIZE", 1, &errors) != 0)
    goto finish;

  if (bench != NULL && bench->count != 0) {
    printf("[性能] 持久化模式并发写入：%zu 个 key，%u 客户端，流水线 %u，Value %zu 字节\n",
           bench->count, bench->clients, bench->pipeline, bench->valueBytes);
    if (testRunPerfPhase(addr, bench, "STORE_BENCH", SetType,
                         "持久化压测：SET", &benchWrite, &errors) != 0)
      goto finish;
  }

  printf("[3] 触发服务器关闭（持久化写入磁盘）\n");
  CMD shutdownCmd = {.type = ShutdownType};
  struct timespec shutdownStart = {}, shutdownEnd = {};
  clock_gettime(CLOCK_MONOTONIC, &shutdownStart);
  if (testRunBatch(fd, &shutdownCmd, 1, "触发持久化：SHUTDOWN", 1,
                   &errors) != 0)
    goto finish;
  clock_gettime(CLOCK_MONOTONIC, &shutdownEnd);
  shutdownSeconds = (double)(shutdownEnd.tv_sec - shutdownStart.tv_sec) +
                    (double)(shutdownEnd.tv_nsec - shutdownStart.tv_nsec) /
                        1000000000.0;
  shutdownAccepted = 1;
  close(fd);
  fd = -1;

  printf("    启动服务器后按回车继续...");
  fflush(stdout);
  getchar();
  fd = creatConnectedFd(addr);
  if (fd == -1) {
    testReportObserved(&errors, "重启后：连接服务端", "TCP 连接成功",
                       "连接失败，未执行数据验证");
    goto report;
  }
  restarted = 1;

  verifyStarted = 1;
  printf("[4] 验证持久化后的 key 和 Value，共 %zu 条...\n", requestCount);
  for (size_t offset = 0; offset < requestCount; offset += STORE_BATCH_SIZE) {
    size_t count = requestCount - offset;
    if (count > STORE_BATCH_SIZE)
      count = STORE_BATCH_SIZE;
    CMD cmds[STORE_BATCH_SIZE] = {};
    int built = 1;
    for (size_t j = 0; j < count; j++) {
      size_t key = requestCount - 1 - (offset + j);
      if (makeStoreCommand(&cmds[j], GetType, key) != 0) {
        built = 0;
        break;
      }
      cmds[j].compareValueHash = 1;
      cmds[j].expectedValueLen = signatures[key].len;
      cmds[j].expectedValueHash = signatures[key].hash;
    }
    if (!built) {
      testReportObserved(&errors, "重启后验证：构造 GET",
                         "可生成本批 key", "测试端格式化或内存分配失败");
      freeStoreBatch(cmds, count);
      goto finish;
    }
    int result = testRunBatch(fd, cmds, (int)count, "重启后验证：GET",
                              offset / STORE_BATCH_SIZE + 1, &errors);
    freeStoreBatch(cmds, count);
    if (result != 0)
      goto finish;
    verified += count;
  }
  if (bench != NULL && bench->count != 0) {
    printf("[性能] 重启后并发校验 %zu 个压测 key...\n", bench->count);
    if (testRunPerfPhase(addr, bench, "STORE_BENCH", GetType,
                         "持久化压测：重启后 GET", &benchRead, &errors) != 0)
      goto finish;
  }
  passed = 1;

finish:
  if (fd != -1)
    close(fd);
report:
  printf("\n========== 持久化测试报告 ==========\n");
  printf("服务端：%s:%u；模式：%s\n", ip,
         (unsigned)ntohs(addr->sin_port), rdb == 1 ? "RDB" : "AOF");
  printf("模式配置：%s；写入已确认通过：%zu/%zu\n",
         modeReady ? "成功" : "失败或未执行", written, requestCount);
  printf("关服命令：%s；重启后连接：%s\n",
         shutdownAccepted ? "收到 OK" : "未完成",
         restarted ? "成功" : "未完成");
  if (shutdownAccepted)
    printf("SHUTDOWN 命令耗时：%.3f 秒\n", shutdownSeconds);
  printf("重启后数据校验：%s，已确认通过 %zu/%zu\n",
         verifyStarted ? "已执行" : "未执行", verified, requestCount);
  if (bench != NULL && bench->count != 0) {
    printf("并发压测：%u 客户端；每客户端流水线 %u；Value %zu 字节\n",
           bench->clients, bench->pipeline, bench->valueBytes);
    testPrintPerfResult("持久化写入 SET", bench, &benchWrite, 1);
    testPrintPerfResult("重启后读取 GET", bench, &benchRead, 1);
  }
  int success = passed && errors.count == 0;
  printf("最终结果：%s\n", success ? "通过" : "失败");
  testReportPrint(&errors);
  free(signatures);
  return success ? 0 : -1;
}
