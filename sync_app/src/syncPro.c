#include "../include/hookCmd.h"
#include "../include/sync.h"
#include "kvlog.h"
#include <assert.h>
#include <bits/types.h>
#include <errno.h>
#include <signal.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

volatile sig_atomic_t g_syncAppExit = 0;
atomic_bool g_monitorExit = false; // 线程使用

static void exitSignalHandler(int signalValue) {
  (void)signalValue;
  g_syncAppExit = 1;
}

int main(int argc, char **argv) {
  if (argc != 5 && argc != 6) {
    fprintf(stderr, "Error params\n");
    return -1;
  }

  const char *serverPath = argv[1];
  pid_t serverPid = atoi(argv[2]);
  const char *udsPath = argv[3];
  const char *pingMapPath = argv[4];
  unsigned port = 0;
  const char *portText = strstr(udsPath, "/kvs_");
  if (portText != NULL) {
    unsigned long parsed = strtoul(portText + 5, NULL, 10);
    if (parsed <= 65535)
      port = (unsigned)parsed;
  }
  int consoleOutput = argc == 5 || strcmp(argv[5], "console") == 0;
  if (kvsLogInit("kvstore_sync", port, consoleOutput) != 0) {
    fprintf(stderr, "Cannot open sync log file: %s\n", strerror(errno));
    return -1;
  }

  // 日志初始化后再注册退出信号，启动错误也经过统一日志入口。
  struct sigaction action = {};
  action.sa_handler = exitSignalHandler;
  sigemptyset(&action.sa_mask);
  if (sigaction(SIGTERM, &action, NULL) != 0
      || sigaction(SIGINT, &action, NULL) != 0) {
    LOG_ERROR("Register exit signal failed: %s", strerror(errno));
    return -1;
  }
  LOG_INFO("sync app starting server_pid=%ld", (long)serverPid);

  LOG_INFO("KVStore_Path: %s", serverPath);
  LOG_INFO("KVStore_Pid: %d", serverPid);
  LOG_INFO("USD_PATH: %s", udsPath);
  LOG_INFO("PING MAP Path: %s", pingMapPath);

  // int dbg = 1;
  // int count = 0;
  // while (dbg) {
  //   sleep(1);
  //   count++;
  //   if (count > 15)
  //     break;
  // }

  if (initBPF(serverPath, serverPid, pingMapPath, handleEventCB) != 0) {
    LOG_ERROR("BPF initialization failed server_pid=%ld", (long)serverPid);
    return -1;
  }

  if (initSync(&g_monitorExit, udsPath, queyEnableDev, updateDevState) != 0) {
    LOG_ERROR("sync initialization failed server_pid=%ld", (long)serverPid);
    destroyBPF();
    return -1;
  }
  LOG_INFO("sync app ready server_pid=%ld", (long)serverPid);

  doBPFRingPoll(&g_syncAppExit, &g_monitorExit);

  atomic_store_explicit(&g_monitorExit, true, memory_order_release);
  destroySync();
  destroyBPF();

  LOG_INFO("sync app exit server_pid=%ld", (long)serverPid);
  return 0;
}
