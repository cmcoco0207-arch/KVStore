#include "../include/test_memory.h"

#include <time.h>

#define MEMORY_BATCH_SIZE 5

static int makeMemoryCommand(CMD *cmd, CMDType type, size_t key,
                             const CharP *expectedValue) {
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
  } else if (type == GetType && expectedValue != NULL) {
    cmd->value = *expectedValue; // 借用本批 SET 的期望值。
  }
  return 0;
}

static void freeMemoryBatch(CMD *cmds, size_t count) {
  for (size_t i = 0; i < count; i++) {
    free(cmds[i].key.data);
    if (cmds[i].type == SetType)
      free(cmds[i].value.data);
    cmds[i] = (CMD){};
  }
}

static void memoryAllocationError(TestErrorReport *report, const char *phase) {
  testReportObserved(report, phase, "可构造并记录本批测试命令",
                     "测试端格式化或内存分配失败");
}

int memoryTest(struct sockaddr_in *addr, size_t startCount,
               size_t requestCount, const TestPerfConfig *bench) {
  TestErrorReport errors = {};
  TestPerfResult benchWrite = {}, benchRead = {}, benchDelete = {};
  size_t filled = 0, mixed = 0, cleaned = 0;
  size_t expectedCleanup = 0;
  int stressStarted = 0, cleanupStarted = 0, passed = 0;
  Vector_size_t appendKeys = {}, requestKeys = {};
  char ip[INET_ADDRSTRLEN] = {};
  inet_ntop(AF_INET, &addr->sin_addr, ip, sizeof(ip));

  int fd = creatConnectedFd(addr);
  if (fd == -1) {
    testReportObserved(&errors, "准备阶段：连接服务端", "TCP 连接成功",
                       "连接失败");
    goto report;
  }

  printf("[1] 初始数据库状态\n");
  CMD dbSize = {.type = DBSizeType};
  if (testRunBatch(fd, &dbSize, 1, "初始数据库状态：DBSIZE", 1, &errors) != 0)
    goto finish;

  if (vector_init(&appendKeys, startCount) != 0
      || vector_init(&requestKeys, requestCount) != 0) {
    memoryAllocationError(&errors, "准备阶段：记录测试 key");
    goto finish;
  }

  srand((unsigned int)time(NULL));
  size_t nextKey = 0;
  printf("[2] 填充初始数据 %zu 条...\n", startCount);
  for (size_t offset = 0; offset < startCount; offset += MEMORY_BATCH_SIZE) {
    size_t count = startCount - offset;
    if (count > MEMORY_BATCH_SIZE)
      count = MEMORY_BATCH_SIZE;
    CMD cmds[MEMORY_BATCH_SIZE] = {};
    int built = 1;
    for (size_t j = 0; j < count; j++) {
      if (makeMemoryCommand(&cmds[j], SetType, nextKey++, NULL) != 0) {
        built = 0;
        break;
      }
    }
    if (!built) {
      memoryAllocationError(&errors, "填充初始数据");
      freeMemoryBatch(cmds, count);
      goto finish;
    }
    int result = testRunBatch(fd, cmds, (int)count, "填充初始数据：SET",
                              offset / MEMORY_BATCH_SIZE + 1, &errors);
    if (result == 0) {
      for (size_t j = 0; j < count; j++) {
        if (vector_push_back(&appendKeys, offset + j) != 0) {
          memoryAllocationError(&errors, "填充初始数据：记录 key");
          result = -1;
          break;
        }
      }
      if (result == 0)
        filled += count;
    }
    freeMemoryBatch(cmds, count);
    if (result != 0)
      goto finish;
  }
  printf("    填充完成\n");
  if (testRunBatch(fd, &dbSize, 1, "填充后：DBSIZE", 1, &errors) != 0)
    goto finish;

  stressStarted = 1;
  printf("[3] 混合压力测试（SET/GET/DEL）%zu 条...\n", requestCount);
  for (size_t offset = 0; offset < requestCount; offset += MEMORY_BATCH_SIZE) {
    size_t count = requestCount - offset;
    if (count > MEMORY_BATCH_SIZE)
      count = MEMORY_BATCH_SIZE;
    CMD cmds[MEMORY_BATCH_SIZE] = {};
    size_t keptKeys[2] = {};
    int built = 1;
    size_t lastSetKey = 0;
    for (size_t j = 0; j < count; j++) {
      if (j < 3) {
        lastSetKey = nextKey++;
        if (j < 2)
          keptKeys[j] = lastSetKey;
        built = makeMemoryCommand(&cmds[j], SetType, lastSetKey, NULL) == 0;
      } else {
        built = makeMemoryCommand(&cmds[j], j == 3 ? GetType : DelType,
                                  lastSetKey,
                                  j == 3 ? &cmds[2].value : NULL) == 0;
      }
      if (!built)
        break;
    }
    if (!built) {
      memoryAllocationError(&errors, "混合压力测试");
      freeMemoryBatch(cmds, count);
      goto finish;
    }
    int result = testRunBatch(fd, cmds, (int)count, "混合压力：SET/GET/DEL",
                              offset / MEMORY_BATCH_SIZE + 1, &errors);
    if (result == 0) {
      for (size_t j = 0; j < count && j < 2; j++) {
        if (vector_push_back(&requestKeys, keptKeys[j]) != 0) {
          memoryAllocationError(&errors, "混合压力测试：记录待清理 key");
          result = -1;
          break;
        }
      }
      if (result == 0)
        mixed += count;
    }
    freeMemoryBatch(cmds, count);
    if (result != 0)
      goto finish;
  }
  printf("    压力测试完成\n");
  if (testRunBatch(fd, &dbSize, 1, "压力测试后：DBSIZE", 1, &errors) != 0)
    goto finish;

  cleanupStarted = 1;
  expectedCleanup = requestKeys.size + appendKeys.size;
  printf("[4] 清理测试数据 %zu 条...\n", expectedCleanup);
  for (size_t pool = 0; pool < 2; pool++) {
    Vector_size_t *keys = pool == 0 ? &requestKeys : &appendKeys;
    for (size_t offset = 0; offset < keys->size; offset += MEMORY_BATCH_SIZE) {
      size_t count = keys->size - offset;
      if (count > MEMORY_BATCH_SIZE)
        count = MEMORY_BATCH_SIZE;
      CMD cmds[MEMORY_BATCH_SIZE] = {};
      int built = 1;
      for (size_t j = 0; j < count; j++) {
        if (makeMemoryCommand(&cmds[j], DelType,
                              vector_get(keys, offset + j), NULL) != 0) {
          built = 0;
          break;
        }
      }
      if (!built) {
        memoryAllocationError(&errors, "清理测试数据");
        freeMemoryBatch(cmds, count);
        goto finish;
      }
      int result = testRunBatch(fd, cmds, (int)count, "清理测试数据：DEL",
                                offset / MEMORY_BATCH_SIZE + 1, &errors);
      freeMemoryBatch(cmds, count);
      if (result != 0)
        goto finish;
      cleaned += count;
    }
  }
  if (testRunBatch(fd, &dbSize, 1, "清理后：DBSIZE", 1, &errors) != 0)
    goto finish;

  if (bench != NULL && bench->count != 0) {
    printf("[5] 并发性能测试：%zu 个 key，%u 客户端，流水线 %u，Value %zu 字节\n",
           bench->count, bench->clients, bench->pipeline, bench->valueBytes);
    if (testRunPerfPhase(addr, bench, "MEM_BENCH", SetType,
                         "内存压测：SET", &benchWrite, &errors) != 0)
      goto finish;
    int readOK = testRunPerfPhase(addr, bench, "MEM_BENCH", GetType,
                                  "内存压测：GET", &benchRead, &errors) == 0;
    // 读取校验失败时仍尝试删除压测 key，避免把已写入数据留在服务中。
    int deleteOK = testRunPerfPhase(addr, bench, "MEM_BENCH", DelType,
                                    "内存压测：DEL", &benchDelete, &errors) == 0;
    if (!readOK || !deleteOK)
      goto finish;
  }
  passed = 1;

finish:
  close(fd);
report:
  printf("\n========== 内存压力测试报告 ==========\n");
  printf("服务端：%s:%u\n", ip, (unsigned)ntohs(addr->sin_port));
  printf("初始数据填充：已确认通过 %zu/%zu\n", filled, startCount);
  printf("混合压力请求：%s，已确认通过 %zu/%zu\n",
         stressStarted ? "已执行" : "未执行", mixed, requestCount);
  printf("测试数据清理：%s，已确认通过 %zu/%zu\n",
         cleanupStarted ? "已执行" : "未执行", cleaned,
         cleanupStarted ? expectedCleanup : 0);
  if (bench != NULL && bench->count != 0) {
    printf("并发压测：%u 客户端；每客户端流水线 %u；Value %zu 字节\n",
           bench->clients, bench->pipeline, bench->valueBytes);
    testPrintPerfResult("SET", bench, &benchWrite, 1);
    testPrintPerfResult("GET", bench, &benchRead, 1);
    testPrintPerfResult("DEL", bench, &benchDelete, 0);
  }
  int success = passed && errors.count == 0;
  printf("最终结果：%s\n", success ? "通过" : "失败");
  testReportPrint(&errors);
  vector_free(&requestKeys);
  vector_free(&appendKeys);
  return success ? 0 : -1;
}
