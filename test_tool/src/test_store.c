#include "../include/test_store.h"

#include <time.h>

void storeTest(struct sockaddr_in *addr, size_t requestCount, int rdb) {
  int fd = creatConnectedFd(addr);
  if (fd == -1)
    return;

  printf("[1] 配置持久化模式\n");
  // AOF 开关
  if (rdb == 1) {
    CMD cmd  = {};
    cmd.type = CloseAOFType;
    int res  = request(fd, &cmd, 1);
    if (res == 0)
      printf("    AOF 已关闭，使用 RDB 模式\n");
  } else {
    CMD cmd  = {};
    cmd.type = RunningAOFType;
    int res  = request(fd, &cmd, 1);
    if (res == 0)
      printf("    AOF 已启动\n");
  }

  static int groupSize = 5;
  srand((unsigned int)time(NULL));

  size_t key = 0;
  char   keyBuffer[20] = {};
  CMD   *cmds = (CMD *)malloc(sizeof(CMD) * groupSize);

  size_t batchSize = requestCount / groupSize;
  printf("[2] 写入测试数据 %zu 条...\n", requestCount);
  for (size_t i = 0; i < batchSize; i++) {
    for (size_t j = 0; j < (size_t)groupSize; j++) {
      CMD *cmd = cmds + j;
      memset(cmd, 0, sizeof(CMD));

      cmd->type = SetType;

      int len = snprintf(keyBuffer, 20, "%zu", key);
      key++;

      cmd->key.data = (char *)malloc(len);
      cmd->key.len  = len;
      memcpy(cmd->key.data, keyBuffer, len);

      cmd->value.data = generateRandomString(1, KeyRangeMax, &len);
      cmd->value.len  = len;
    }

    int res = request(fd, cmds, groupSize);

    for (size_t j = 0; j < (size_t)groupSize; j++) {
      CMD *cmd = cmds + j;
      free(cmd->key.data);
      free(cmd->value.data);
    }

    if (res == -1) {
      free(cmds);
      printf("Request fail\n");
      return;
    }
  }

  size_t onecSize = requestCount % groupSize;
  for (size_t i = 0; i < onecSize; i++) {
    CMD cmd  = {};
    cmd.type = SetType;

    int len = snprintf(keyBuffer, 20, "%zu", key);
    key++;

    cmd.key.data = (char *)malloc(len);
    cmd.key.len  = len;
    memcpy(cmd.key.data, keyBuffer, len);

    cmd.value.data = generateRandomString(1, KeyRangeMax, &len);
    cmd.value.len  = len;

    // 注意：原代码此处传的是 cmds 而非 &cmd，保持原逻辑
    int res = request(fd, cmds, 1);

    free(cmd.key.data);
    free(cmd.value.data);

    if (res == -1) {
      free(cmds);
      printf("Request fail\n");
      return;
    }
  }

  printf("    写入完成\n");
  {
    CMD dbSize  = {};
    dbSize.type = DBSizeType;
    request(fd, &dbSize, 1);
  }

  printf("[3] 触发服务器关闭（持久化写入磁盘）\n");
  {
    CMD cmd  = {};
    cmd.type = ShutdownType;
    request(fd, &cmd, 1);
  }
  printf("    按任意键继续，启动服务器后按回车...");
  getchar();

  fd = creatConnectedFd(addr);
  if (fd == -1)
    return;

  printf("[4] 从持久化文件验证数据...\n");

  size_t success = 0;

  for (size_t i = 0; i < batchSize; i++) {
    for (size_t j = 0; j < (size_t)groupSize; j++) {
      CMD *cmd = cmds + j;
      memset(cmd, 0, sizeof(CMD));
      cmd->type = GetType;
      key--;
      int len = snprintf(keyBuffer, 20, "%zu", key);

      cmd->key.data = (char *)malloc(len);
      cmd->key.len  = len;
      memcpy(cmd->key.data, keyBuffer, len);
    }

    int res = request(fd, cmds, groupSize);

    for (size_t j = 0; j < (size_t)groupSize; j++) {
      CMD *cmd = cmds + j;
      free(cmd->key.data);
    }

    if (res == -1) {
      free(cmds);
      printf("Request fail\n");
      return;
    } else if (res == 0) {
      success += groupSize;
    }
  }

  for (size_t i = 0; i < onecSize; i++) {
    CMD cmd  = {};
    cmd.type = GetType;
    key--;
    int len = snprintf(keyBuffer, 20, "%zu", key);

    cmd.key.data = (char *)malloc(len);
    cmd.key.len  = len;
    memcpy(cmd.key.data, keyBuffer, len);

    int res = request(fd, cmds, 1);

    free(cmd.key.data);

    if (res == -1) {
      free(cmds);
      printf("Request fail\n");
      return;
    } else if (res == 0) {
      success++;
    }
  }

  printf("\n========== 持久化测试报告 ==========\n");
  printf("持久化模式     : %s\n", rdb == 1 ? "RDB" : "AOF");
  printf("写入数据条数   : %zu 条\n", requestCount);
  printf("验证成功条数   : %zu 条\n", success);
  printf("验证结果       : %s\n", success == requestCount ? "通过" : "失败");
  printf("======================================\n");

  free(cmds);
  close(fd);
}
