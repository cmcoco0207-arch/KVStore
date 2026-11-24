#pragma once

#include <stdarg.h>

// 项目自己的日志级别；第三方 log.c 的级别只在 kvlog.c 中转换。
#define KVS_LOG_DEBUG 0
#define KVS_LOG_INFO  1
#define KVS_LOG_WARN  2
#define KVS_LOG_ERROR 3
#define KVS_LOG_FATAL 4

void kvsLogWrite(int level, const char *file, int line, const char *fmt, ...)
    __attribute__((format(printf, 4, 5)));
// 为 libbpf 等提供 va_list 的库转发日志，不暴露第三方日志类型。
void kvsLogVWrite(int level, const char *file, int line, const char *fmt, va_list args)
    __attribute__((format(printf, 4, 0)));

#define LOG_DEBUG(...) kvsLogWrite(KVS_LOG_DEBUG, __FILE__, __LINE__, __VA_ARGS__)
#define LOG_INFO(...)  kvsLogWrite(KVS_LOG_INFO,  __FILE__, __LINE__, __VA_ARGS__)
#define LOG_WARN(...)  kvsLogWrite(KVS_LOG_WARN,  __FILE__, __LINE__, __VA_ARGS__)
#define LOG_ERROR(...) kvsLogWrite(KVS_LOG_ERROR, __FILE__, __LINE__, __VA_ARGS__)
#define LOG_FATAL(...) kvsLogWrite(KVS_LOG_FATAL, __FILE__, __LINE__, __VA_ARGS__)

// 日志文件默认放在 /tmp/kvstore-logs，可用 KVSTORE_LOG_DIR 覆盖。
// 初始化失败时返回 -1 并保留 errno，由调用方决定如何报告。
// consoleOutput=1 时同时输出全部级别到 stderr；文件继续记录 INFO 及以上。
int kvsLogInit(const char *component, unsigned port, int consoleOutput);

