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

  // 处理主进程发来的退出信号
  struct sigaction action = {};
  action.sa_handler = exitSignalHandler;
  sigemptyset(&action.sa_mask);
  action.sa_flags = 0;

  if (sigaction(SIGTERM, &action, NULL) != 0
      || sigaction(SIGINT, &action, NULL) != 0) {
    fprintf(stderr, "Register exit signal failed: %s\n",
            strerror(errno));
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
  int logReady = kvsLogInit("kvstore_sync", port);
  if (argc == 6 && strcmp(argv[5], "file") == 0) {
    if (logReady != 0 || kvsLogRouteStdioToFile() != 0)
      return -1;
  } else if (logReady != 0) {
    fprintf(stderr, "Cannot open sync log file: %s\n", strerror(errno));
  }
  log_info("sync app starting server_pid=%ld", (long)serverPid);

  printf("KVStore_Path: %s\n", serverPath);
  printf("KVStore_Pid: %d\n", serverPid);
  printf("USD_PATH: %s\n", udsPath);
  printf("PING MAP Path: %s\n", pingMapPath);

  // int dbg = 1;
  // int count = 0;
  // while (dbg) {
  //   sleep(1);
  //   count++;
  //   if (count > 15)
  //     break;
  // }

  if (initBPF(serverPath, serverPid, pingMapPath, handleEventCB) != 0) {
    fprintf(stderr, "initBPF fail\n");
    log_error("BPF initialization failed server_pid=%ld", (long)serverPid);
    return -1;
  }

 if (initSync(&g_monitorExit, udsPath,
             queyEnableDev, updateDevState) != 0) {
  fprintf(stderr, "initSync failed\n");
  log_error("sync initialization failed server_pid=%ld", (long)serverPid);
  destroyBPF();
  return -1;
}
  printf("initSync succeed\n");
  log_info("sync app ready server_pid=%ld", (long)serverPid);

  doBPFRingPoll(&g_syncAppExit, &g_monitorExit);

  atomic_store_explicit(&g_monitorExit, true, memory_order_release);
  destroySync();
  destroyBPF();

  printf("sync app exit\n");
  log_info("sync app exit server_pid=%ld", (long)serverPid);
  return 0;
}
