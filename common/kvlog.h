#pragma once

#include "log.h"

// 日志文件默认放在 /tmp/kvstore-logs，可用 KVSTORE_LOG_DIR 覆盖。
// 初始化失败时返回 -1 并保留 errno，由调用方决定如何报告。
int kvsLogInit(const char *component, unsigned port);

// 将当前进程的 stdout/stderr 写入本进程的诊断日志文件。
// 若日志初始化失败，则不会修改 stdout/stderr
int kvsLogRouteStdioToFile(void);

