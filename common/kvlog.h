#pragma once

#include "log.h"

// 日志文件默认放在 /tmp/kvstore-logs，可用 KVSTORE_LOG_DIR 覆盖。
// 初始化失败时保留 log.c 默认的 stderr 输出。
int kvsLogInit(const char *component, unsigned port);

