#include "../include/test_memory.h"

#include <time.h>

void memoryTest(struct sockaddr_in *addr, size_t startCount, size_t requestCount) {
  int fd = creatConnectedFd(addr);
  if (fd == -1)
    return;

  printf("[1] 初始数据库状态\n");
  {
    CMD dbSize   = {};
    dbSize.type  = DBSizeType;
    request(fd, &dbSize, 1);
  }

  static int groupSize = 5;
  srand((unsigned int)time(NULL));

  size_t key = 0;
  char   keyBuffer[20] = {};

  Vector_size_t appendKeys = {};
  vector_init(&appendKeys, startCount);

  CMD *cmds = (CMD *)malloc(sizeof(CMD) * groupSize);

  size_t appendSize = startCount / groupSize;
  printf("[2] 填充初始数据 %zu 条...\n", startCount);
  for (size_t i = 0; i < appendSize; i++) {
    for (size_t j = 0; j < (size_t)groupSize; j++) {
      CMD *cmd  = cmds + j;
      cmd->type = SetType;

      int len = snprintf(keyBuffer, 20, "%zu", key);
      vector_push_back(&appendKeys, key);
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

  printf("    填充完成\n");
  {
    CMD dbSize  = {};
    dbSize.type = DBSizeType;
    request(fd, &dbSize, 1);
  }

  printf("[3] 混合压力测试（SET/GET/DEL）%zu 条...\n", requestCount);
  Vector_size_t requesKeys = {};
  vector_init(&requesKeys, requestCount);

  size_t requestSize = requestCount / groupSize;
  for (size_t i = 0; i < requestSize; i++) {
    memset(cmds, 0, sizeof(CMD) * groupSize);
    int keyLen = 0;
    for (size_t j = 0; j < (size_t)groupSize; j++) {
      CMD *cmd = cmds + j;

      if (j < 3) { // Set
        cmd->type = SetType;
        keyLen    = snprintf(keyBuffer, 20, "%zu", key);

        cmd->key.data = (char *)malloc(keyLen);
        cmd->key.len  = keyLen;
        memcpy(cmd->key.data, keyBuffer, keyLen);

        int len         = 0;
        cmd->value.data = generateRandomString(1, KeyRangeMax, &len);
        cmd->value.len  = len;
        if (j != 2)
          vector_push_back(&requesKeys, key);
        key++;
      } else {
        if (j == 3)
          cmd->type = GetType;
        else
          cmd->type = DelType;

        cmd->key.data = (char *)malloc(keyLen);
        cmd->key.len  = keyLen;
        memcpy(cmd->key.data, keyBuffer, keyLen);
      }
    }
    int res = request(fd, cmds, groupSize);

    for (size_t j = 0; j < (size_t)groupSize; j++) {
      CMD *cmd = cmds + j;
      free(cmd->key.data);
      if (cmd->value.data != NULL)
        free(cmd->value.data);
    }

    if (res == -1) {
      free(cmds);
      printf("Request fail\n");
      return;
    }
  }

  size_t delReqSize  = requesKeys.size / groupSize;
  size_t singleSize  = requesKeys.size % groupSize;
  size_t pos         = 0;
  for (size_t i = 0; i < delReqSize; i++) {
    for (size_t j = 0; j < (size_t)groupSize; j++) {
      CMD   *cmd     = cmds + j;
      cmd->type      = DelType;
      size_t delKey  = vector_get(&requesKeys, pos);
      pos++;
      int len = snprintf(keyBuffer, 20, "%zu", delKey);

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
    }
  }

  for (size_t i = 0; i < singleSize; i++) {
    CMD    cmd    = {};
    cmd.type      = DelType;
    size_t delKey = vector_get(&requesKeys, pos);
    pos++;
    int len = snprintf(keyBuffer, 20, "%zu", delKey);

    cmd.key.data = (char *)malloc(len);
    cmd.key.len  = len;
    memcpy(cmd.key.data, keyBuffer, len);

    int res = request(fd, &cmd, 1);
    free(cmd.key.data);
    if (res == -1) {
      free(cmds);
      printf("Request fail\n");
      return;
    }
  }
  vector_free(&requesKeys);

  printf("    压力测试完成\n");
  {
    CMD dbSize  = {};
    dbSize.type = DBSizeType;
    request(fd, &dbSize, 1);
  }

  printf("[4] 清理测试数据...\n");
  size_t delKey = 0;
  pos           = 0;
  for (size_t i = 0; i < appendSize; i++) {
    memset(cmds, 0, sizeof(CMD) * groupSize);
    for (size_t j = 0; j < (size_t)groupSize; j++) {
      CMD *cmd  = cmds + j;
      cmd->type = DelType;
      delKey    = vector_get(&appendKeys, pos);
      pos++;
      int len = snprintf(keyBuffer, 20, "%zu", delKey);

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
    }
  }

  {
    CMD dbSize  = {};
    dbSize.type = DBSizeType;
    request(fd, &dbSize, 1);
  }

  printf("\n========== 内存压力测试报告 ==========\n");
  printf("初始数据填充   : %zu 条\n", startCount);
  printf("混合压力请求   : %zu 条\n", requestCount);
  printf("测试状态       : 完成\n");
  printf("======================================\n");

  vector_free(&appendKeys);
  free(cmds);
  close(fd);
}
