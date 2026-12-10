#include "../include/test_sync.h"

#include <poll.h>
#include <signal.h>
#include <pthread.h>
#include <stdarg.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <time.h>

// 业务 Key/Value 均取自入口创建的公共池；Key 前缀在预处理阶段一次性生成。
#define SYNC_KEY_BUFFER_SIZE TEST_KEY_SIZE
#define SYNC_IO_TIMEOUT_MS 10000
#define SYNC_LARGE_IO_TIMEOUT_MS 30000
#define SYNC_SWITCH_TIMEOUT_MS 120000
#define SYNC_MARKER_TIMEOUT_MS 120000
#define SYNC_MARKER_RETRY_MS 100
#define SYNC_VERIFY_IO_TIMEOUT_MS 1000
#define SYNC_TRANSITION_MAX_BYTES (64U * 1024U * 1024U)
#define SYNC_ERROR_REPORT_MAX 128
#define SYNC_ERROR_TEXT_SIZE 512
#define SYNC_DETAIL_SIZE 192
#define SYNC_VERIFY_FAILURE_DETAILS 8
#define SYNC_CONNECT_TIMEOUT_MS 1000
#define SYNC_RESET_ATTEMPTS 3

typedef struct {
  char messages[SYNC_ERROR_REPORT_MAX][SYNC_ERROR_TEXT_SIZE];
  size_t count;
  size_t omitted;
} ErrorReport;

// key 使用有界集合循环写入，按序号重建最终期望的池内 Value。
typedef struct {
  const char *name;
  TestDataPool *pool;
  size_t keyOffset;
  size_t markerIndex;
  const size_t *oldValueIndexes;
  size_t slots;
  size_t completed;
  size_t sentBytes;
  TestCommandStat writeStat;
  int started;
  int passed;
} PhaseStat;

typedef struct {
  size_t expected;
  size_t checked;
  size_t hits;
  size_t mismatchCount;
  char firstFailedKey[SYNC_KEY_BUFFER_SIZE];
  int started;
  int passed;
} PhaseVerify;

typedef struct {
  struct sockaddr_in *slaveAddr;
  struct sockaddr_in *masterAddr;
  atomic_bool completed;
  int sfd;
  int ok;
  char failureDetail[SYNC_DETAIL_SIZE];
} SlaveSwitchArg;

// 信号回调只记标记，实际断开、等待线程和恢复均在正常执行路径完成。
static volatile sig_atomic_t syncSignal;
static atomic_bool syncAbort;
static bool syncRestoring;

static void onSyncSignal(int signalNumber) { syncSignal = signalNumber; }

static bool syncCancelled(void) {
  return !syncRestoring && (syncSignal != 0 || atomic_load(&syncAbort));
}

static void reportError(ErrorReport *report, const char *format, ...);

static void setDetail(char *buffer, size_t size, const char *format, ...) {
  if (buffer == NULL || size == 0)
    return;
  va_list args;
  va_start(args, format);
  vsnprintf(buffer, size, format, args);
  va_end(args);
}

static void describeBytes(const char *data, size_t len,
                          char *buffer, size_t size) {
  if (len == (size_t)-1) {
    setDetail(buffer, size, "Null Bulk String");
    return;
  }
  if (data == NULL && len != 0) {
    setDetail(buffer, size, "无数据指针，长度=%zu", len);
    return;
  }

  int printable = len <= 40;
  for (size_t i = 0; printable && i < len; i++) {
    unsigned char ch = (unsigned char)data[i];
    if (ch < 32 || ch > 126 || ch == '"' || ch == '\\')
      printable = 0;
  }
  if (printable) {
    setDetail(buffer, size, "\"%.*s\"（%zu 字节）", (int)len,
              data != NULL ? data : "", len);
    return;
  }

  uint64_t hash = UINT64_C(14695981039346656037);
  for (size_t i = 0; i < len; i++) {
    hash ^= (unsigned char)data[i];
    hash *= UINT64_C(1099511628211);
  }
  setDetail(buffer, size, "%zu 字节，FNV64=%016llx", len,
            (unsigned long long)hash);
}

static void describeResp(const Resp *resp, char *buffer, size_t size) {
  char value[SYNC_DETAIL_SIZE] = {};
  switch (resp->type) {
  case eString:
    describeBytes(resp->data.strData.data, resp->data.strData.dataLen,
                  value, sizeof(value));
    setDetail(buffer, size, "简单字符串 %s", value);
    break;
  case eBulkString:
    describeBytes(resp->data.binStrData.data, resp->data.binStrData.dataLen,
                  value, sizeof(value));
    setDetail(buffer, size, "Bulk String %s", value);
    break;
  case eIntegers:
    setDetail(buffer, size, "整数 %d", resp->data.intData.value);
    break;
  case eError:
    setDetail(buffer, size, "服务端错误 %.*s %.*s",
              (int)(resp->data.errData.errType.dataLen < 40
                        ? resp->data.errData.errType.dataLen : 40),
              resp->data.errData.errType.data != NULL
                  ? resp->data.errData.errType.data : "",
              (int)(resp->data.errData.errInfor.dataLen < 80
                        ? resp->data.errData.errInfor.dataLen : 80),
              resp->data.errData.errInfor.data != NULL
                  ? resp->data.errData.errInfor.data : "");
    break;
  default:
    setDetail(buffer, size, "RESP 类型 %d", resp->type);
    break;
  }
}

static void reportObserved(ErrorReport *report, const char *step,
                           const char *expected, const char *actual) {
  reportError(report, "%s\n   预期：%s\n   实际：%s", step, expected, actual);
}

static void formatSlaveLabel(char *buffer, size_t size, size_t slaveNumber,
                             const struct sockaddr_in *addr) {
  char ip[INET_ADDRSTRLEN] = {};
  if (inet_ntop(AF_INET, &addr->sin_addr, ip, sizeof(ip)) == NULL)
    snprintf(ip, sizeof(ip), "未知IP");
  snprintf(buffer, size, "从机 %zu (%s:%u)", slaveNumber, ip,
           (unsigned)ntohs(addr->sin_port));
}

static void reportError(ErrorReport *report, const char *format, ...) {
  if (report->count == SYNC_ERROR_REPORT_MAX) {
    report->omitted++;
    return;
  }

  va_list args;
  va_start(args, format);
  vsnprintf(report->messages[report->count], SYNC_ERROR_TEXT_SIZE,
            format, args);
  va_end(args);
  report->count++;
}

static void printErrorReport(const ErrorReport *report) {
  printf("\n========== 错误报告 ==========\n");
  if (report->count == 0)
    printf("无\n");
  for (size_t i = 0; i < report->count; i++)
    printf("%zu. %s\n", i + 1, report->messages[i]);
  if (report->omitted != 0)
    printf("另有 %zu 条错误未列出\n", report->omitted);
  printf("==============================\n");
}

static uint64_t monotonicMs(void) {
  struct timespec ts = {};
  clock_gettime(CLOCK_MONOTONIC, &ts);
  return (uint64_t)ts.tv_sec * 1000 + (uint64_t)ts.tv_nsec / 1000000;
}

static int waitFd(int fd, short events, int timeoutMs) {
  struct pollfd pfd = {.fd = fd, .events = events};
  uint64_t deadline = monotonicMs() + (uint64_t)timeoutMs;
  while (1) {
    if (syncCancelled()) {
      errno = ECANCELED;
      return -1;
    }
    uint64_t now = monotonicMs();
    if (now >= deadline)
      return -2;
    int remaining = (int)(deadline - now);
    int ret = poll(&pfd, 1, remaining > 100 ? 100 : remaining);
    if (ret < 0 && errno == EINTR)
      continue;
    if (ret == 0)
      continue;
    if (ret < 0)
      return -1;
    if (pfd.revents & (POLLERR | POLLNVAL))
      return -4;
    if (pfd.revents & events)
      return 0;
    if (pfd.revents & POLLHUP)
      return -3;
  }
}

static int connectSyncNode(const struct sockaddr_in *addr) {
  if (syncCancelled()) {
    errno = ECANCELED;
    return -1;
  }
  int fd = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK, 0);
  if (fd < 0)
    return -1;
  int result = connect(fd, (const struct sockaddr *)addr, sizeof(*addr));
  if (result < 0 && errno == EINPROGRESS) {
    result = waitFd(fd, POLLOUT, SYNC_CONNECT_TIMEOUT_MS);
    if (result == -2)
      errno = ETIMEDOUT;
    if (result == 0 || result == -4) {
      int error = 0;
      socklen_t size = sizeof(error);
      result = getsockopt(fd, SOL_SOCKET, SO_ERROR, &error, &size);
      if (result == 0 && error != 0) {
        errno = error;
        result = -1;
      }
    }
  }
  if (result != 0) {
    int saved = errno;
    close(fd);
    errno = saved;
    return -1;
  }
  return fd;
}

static int sendMessageWithTimeout(int fd, const CharP *msg, int timeoutMs,
                                  char *detail, size_t detailSize) {
  size_t pos = 0;
  uint64_t deadline = monotonicMs() + (uint64_t)timeoutMs;

  while (pos < msg->len) {
    uint64_t now = monotonicMs();
    if (now >= deadline) {
      setDetail(detail, detailSize, "发送超时（%d ms，已发送 %zu/%zu 字节）",
                timeoutMs, pos, msg->len);
      return -1;
    }

    int remaining = (int)(deadline - now);
    int waitResult = waitFd(fd, POLLOUT, remaining);
    if (waitResult != 0) {
      if (waitResult == -2)
        setDetail(detail, detailSize,
                  "等待可写超时（%d ms，已发送 %zu/%zu 字节）",
                  timeoutMs, pos, msg->len);
      else if (waitResult == -3)
        setDetail(detail, detailSize,
                  "发送期间连接关闭（已发送 %zu/%zu 字节）", pos, msg->len);
      else if (waitResult == -4)
        setDetail(detail, detailSize,
                  "发送套接字异常（已发送 %zu/%zu 字节）", pos, msg->len);
      else
        setDetail(detail, detailSize,
                  "等待可写失败：%s（已发送 %zu/%zu 字节）",
                  strerror(errno), pos, msg->len);
      return -1;
    }

    ssize_t ret = send(fd, msg->data + pos, msg->len - pos, MSG_NOSIGNAL);
    if (ret > 0) {
      pos += (size_t)ret;
      continue;
    }
    if (ret < 0 && (errno == EINTR || errno == EAGAIN ||
                    errno == EWOULDBLOCK))
      continue;
    if (ret == 0)
      setDetail(detail, detailSize,
                "发送期间连接关闭（已发送 %zu/%zu 字节）", pos, msg->len);
    else
      setDetail(detail, detailSize,
                "send 失败：%s（已发送 %zu/%zu 字节）",
                strerror(errno), pos, msg->len);
    return -1;
  }

  return 0;
}

static int sendCommandOnly(int fd, CMD *cmd, int timeoutMs,
                           char *detail, size_t detailSize) {
  CharP msg = cmdToRespMsg(cmd, 1);
  if (msg.data == NULL) {
    setDetail(detail, detailSize, "请求编码或内存分配失败");
    return -1;
  }

  int ret = sendMessageWithTimeout(fd, &msg, timeoutMs, detail, detailSize);
  free(msg.data);
  return ret;
}

static int appendRecvChunk(CharP *buffer, size_t *capacity,
                           const char *data, size_t dataLen) {
  if (dataLen > (size_t)-1 - buffer->len)
    return -1;

  size_t required = buffer->len + dataLen;
  if (required > *capacity) {
    size_t newCapacity = *capacity == 0 ? 4096 : *capacity;
    while (newCapacity < required) {
      if (newCapacity > (size_t)-1 / 2) {
        newCapacity = required;
        break;
      }
      newCapacity *= 2;
    }

    char *newData = (char *)realloc(buffer->data, newCapacity);
    if (newData == NULL)
      return -1;
    buffer->data = newData;
    *capacity = newCapacity;
  }

  memcpy(buffer->data + buffer->len, data, dataLen);
  buffer->len = required;
  return 0;
}

static int recvOneWithTimeout(int fd, Resp *outResp, int timeoutMs,
                              char *detail, size_t detailSize) {
  CharP recvBuffer = {};
  size_t recvCapacity = 0;
  uint64_t deadline = monotonicMs() + (uint64_t)timeoutMs;
  memset(outResp, 0, sizeof(*outResp));

  while (1) {
    if (syncCancelled()) {
      setDetail(detail, detailSize, "测试已中止，取消等待回复");
      free(recvBuffer.data);
      return -1;
    }
    uint64_t now = monotonicMs();
    if (now >= deadline) {
      setDetail(detail, detailSize,
                "等待回复超时（%d ms，已收到 %zu 字节）",
                timeoutMs, recvBuffer.len);
      free(recvBuffer.data);
      return -2;
    }

    int remaining = (int)(deadline - now);
    struct pollfd pfd = {
        .fd = fd,
        .events = POLLIN | POLLHUP | POLLERR,
    };
    int pollRet = poll(&pfd, 1, remaining > 100 ? 100 : remaining);
    if (pollRet < 0) {
      if (errno == EINTR)
        continue;
      setDetail(detail, detailSize, "等待回复失败：%s", strerror(errno));
      free(recvBuffer.data);
      return -1;
    }
    if (pollRet == 0)
      continue;

    if (pfd.revents & POLLIN) {
      char temp[4096];
      ssize_t recvRet = recv(fd, temp, sizeof(temp), 0);
      if (recvRet > 0) {
        if (appendRecvChunk(&recvBuffer, &recvCapacity, temp,
                            (size_t)recvRet) != 0) {
          setDetail(detail, detailSize, "接收缓冲区扩容失败（已有 %zu 字节）",
                    recvBuffer.len);
          free(recvBuffer.data);
          return -1;
        }

        size_t usedLen = 0;
        int parsed = analysisResp(recvBuffer.data, recvBuffer.len, outResp,
                                  &usedLen);
        if (parsed == 0) {
          copyRespData(outResp);
          free(recvBuffer.data);
          return 0;
        }
        if (parsed == -2) {
          setDetail(detail, detailSize,
                    "收到无效 RESP 回复（已收到 %zu 字节）", recvBuffer.len);
          free(recvBuffer.data);
          return -1;
        }
        continue;
      }
      if (recvRet == 0) {
        setDetail(detail, detailSize,
                  "等待回复时连接关闭（已收到 %zu 字节）", recvBuffer.len);
        free(recvBuffer.data);
        return -3;
      }
      if (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK)
        continue;
      setDetail(detail, detailSize, "接收回复失败：%s", strerror(errno));
      free(recvBuffer.data);
      return -1;
    }

    if (pfd.revents & (POLLHUP | POLLERR | POLLNVAL)) {
      if (pfd.revents & POLLHUP)
        setDetail(detail, detailSize,
                  "等待回复时连接关闭（已收到 %zu 字节）", recvBuffer.len);
      else
        setDetail(detail, detailSize,
                  "等待回复时连接异常（poll revents=%d）", pfd.revents);
      free(recvBuffer.data);
      return pfd.revents & POLLHUP ? -3 : -1;
    }
  }
}

static int sendRecvOne(int fd, CMD *cmd, Resp *outResp, int timeoutMs,
                       char *detail, size_t detailSize) {
  if (sendCommandOnly(fd, cmd, timeoutMs, detail, detailSize) != 0)
    return -1;
  return recvOneWithTimeout(fd, outResp, timeoutMs, detail, detailSize);
}

static int isOK(const Resp *resp) {
  return resp->type == eString && resp->data.strData.dataLen == 2 &&
         resp->data.strData.data != NULL &&
         memcmp(resp->data.strData.data, "OK", 2) == 0;
}

static int sendOneWithTimeout(int fd, CMDType type, const char *key,
                              size_t keyLen, const char *value,
                              size_t valueLen, int timeoutMs,
                              char *detail, size_t detailSize) {
  CMD cmd = {};
  cmd.type = type;
  cmd.key.data = (char *)key;
  cmd.key.len = keyLen;
  if (value != NULL) {
    cmd.value.data = (char *)value;
    cmd.value.len = valueLen;
  }

  Resp resp = {};
  if (sendRecvOne(fd, &cmd, &resp, timeoutMs, detail, detailSize) != 0)
    return -1;

  int ok = type == DelType
               ? resp.type == eIntegers && resp.data.intData.value == 1
               : isOK(&resp);
  if (!ok)
    describeResp(&resp, detail, detailSize);
  freeResp(&resp, 1);
  return ok ? 0 : -1;
}

static int sendOne(int fd, CMDType type, const char *key, size_t keyLen,
                   const char *value, size_t valueLen,
                   char *detail, size_t detailSize) {
  return sendOneWithTimeout(fd, type, key, keyLen, value, valueLen,
                            SYNC_IO_TIMEOUT_MS, detail, detailSize);
}

static int sendSimpleOK(int fd, CMDType type,
                        char *detail, size_t detailSize) {
  CMD cmd = {};
  cmd.type = type;

  Resp resp = {};
  if (sendRecvOne(fd, &cmd, &resp, SYNC_IO_TIMEOUT_MS,
                  detail, detailSize) != 0)
    return -1;

  int ok = isOK(&resp);
  if (!ok)
    describeResp(&resp, detail, detailSize);
  freeResp(&resp, 1);
  return ok ? 0 : -1;
}

static int sendReplicaOfNoOne(int fd,
                              char *detail, size_t detailSize) {
  static const char no[] = "NO";
  static const char one[] = "ONE";

  CMD cmd = {};
  cmd.type = ReplicaOfType;
  cmd.key.data = (char *)no;
  cmd.key.len = sizeof(no) - 1;
  cmd.value.data = (char *)one;
  cmd.value.len = sizeof(one) - 1;

  Resp resp = {};
  if (sendRecvOne(fd, &cmd, &resp, SYNC_IO_TIMEOUT_MS,
                  detail, detailSize) != 0)
    return -1;

  int ok = isOK(&resp);
  if (!ok)
    describeResp(&resp, detail, detailSize);
  freeResp(&resp, 1);
  return ok ? 0 : -1;
}

static int queryDBSize(int fd, int *size,
                       char *detail, size_t detailSize) {
  CMD cmd = {};
  cmd.type = DBSizeType;

  Resp resp = {};
  if (sendRecvOne(fd, &cmd, &resp, SYNC_IO_TIMEOUT_MS,
                  detail, detailSize) != 0)
    return -1;

  int ok = resp.type == eIntegers;
  if (ok) {
    *size = resp.data.intData.value;
    setDetail(detail, detailSize, "DBSIZE 返回 %d", *size);
  } else {
    describeResp(&resp, detail, detailSize);
  }
  freeResp(&resp, 1);
  return ok ? 0 : -1;
}

static int formatIndexed(char *buffer, size_t bufferSize,
                         const char *prefix, size_t index) {
  int len = snprintf(buffer, bufferSize, "%s%zu", prefix, index);
  if (len < 0 || (size_t)len >= bufferSize)
    return -1;
  return len;
}

static int respMatchesValue(const Resp *resp, const char *value,
                            size_t valueLen) {
  return resp->type == eBulkString &&
         resp->data.binStrData.dataLen == valueLen &&
         resp->data.binStrData.data != NULL &&
         memcmp(resp->data.binStrData.data, value, valueLen) == 0;
}

static int respIsMissing(const Resp *resp) {
  if (resp->type != eBulkString)
    return 0;

  // 同时兼容标准 RESP Null Bulk String（$-1）和当前服务端使用的
  // 普通 Bulk String "-1"，避免已删除的 key 被测试误判为仍然存在。
  if (resp->data.binStrData.dataLen == (size_t)-1)
    return 1;

  return resp->data.binStrData.dataLen == 2 &&
         resp->data.binStrData.data != NULL &&
         memcmp(resp->data.binStrData.data, "-1", 2) == 0;
}

static int verifyValueOnceWithTimeout(int fd, const char *key, size_t keyLen,
                                      const char *value, size_t valueLen,
                                      int timeoutMs,
                                      char *actual, size_t actualSize) {
  CMD cmd = {};
  cmd.type = GetType;
  cmd.key.data = (char *)key;
  cmd.key.len = keyLen;

  Resp resp = {};
  if (sendRecvOne(fd, &cmd, &resp, timeoutMs,
                  actual, actualSize) != 0)
    return -1;

  int matched = respMatchesValue(&resp, value, valueLen);
  if (!matched)
    describeResp(&resp, actual, actualSize);
  freeResp(&resp, 1);
  return matched;
}

static int verifyValueOnce(int fd, const char *key, size_t keyLen,
                           const char *value, size_t valueLen,
                           char *actual, size_t actualSize) {
  return verifyValueOnceWithTimeout(fd, key, keyLen, value, valueLen,
                                    valueLen >= 1024 * 1024 ? SYNC_LARGE_IO_TIMEOUT_MS
                                                            : SYNC_VERIFY_IO_TIMEOUT_MS,
                                    actual, actualSize);
}

static int waitForPhaseMarkers(SlaveSwitchArg *args, size_t slaveCount,
                               const char *phaseName, const char *marker,
                               CharP markerValue, bool *ready, ErrorReport *errors) {
  int *fds = (int *)malloc(slaveCount * sizeof(*fds));
  char (*lastActual)[SYNC_DETAIL_SIZE] =
      calloc(slaveCount, sizeof(*lastActual));
  if (fds == NULL || lastActual == NULL) {
    free(fds);
    free(lastActual);
    reportObserved(errors, phaseName, "可分配同步标记等待状态",
                   "内存分配失败");
    return -1;
  }

  size_t pending = 0;
  for (size_t i = 0; i < slaveCount; i++) {
    fds[i] = -1;
    if (args[i].ok)
      pending++;
  }

  uint64_t deadline = monotonicMs() + SYNC_MARKER_TIMEOUT_MS;
  while (pending != 0 && !syncCancelled() && monotonicMs() < deadline) {
    for (size_t i = 0; i < slaveCount; i++) {
      if (!args[i].ok || ready[i])
        continue;

      if (fds[i] == -1)
        fds[i] = connectSyncNode(args[i].slaveAddr);
      if (fds[i] == -1) {
        setDetail(lastActual[i], sizeof(lastActual[i]), "连接从机失败：%s",
                  strerror(errno));
        continue;
      }

      int matched = verifyValueOnceWithTimeout(
          fds[i], marker, strlen(marker), markerValue.data, markerValue.len,
          markerValue.len >= 1024 * 1024 ? SYNC_LARGE_IO_TIMEOUT_MS
                                        : SYNC_VERIFY_IO_TIMEOUT_MS,
          lastActual[i], sizeof(lastActual[i]));
      if (matched == 1) {
        ready[i] = true;
        pending--;
        close(fds[i]);
        fds[i] = -1;
      } else if (matched < 0) {
        // 查询超时或连接关闭后重新连接，避免迟到回复与后续 GET 错位。
        close(fds[i]);
        fds[i] = -1;
      }
    }

    if (pending != 0)
      usleep(SYNC_MARKER_RETRY_MS * 1000);
  }

  for (size_t i = 0; i < slaveCount; i++) {
    if (fds[i] != -1)
      close(fds[i]);
    if (args[i].ok && !ready[i]) {
      char step[SYNC_DETAIL_SIZE];
      char expected[SYNC_DETAIL_SIZE];
      char slaveLabel[64];
      formatSlaveLabel(slaveLabel, sizeof(slaveLabel), i + 1, args[i].slaveAddr);
      snprintf(step, sizeof(step), "%s %s：等待结束标记 %s",
               slaveLabel, phaseName, marker);
      snprintf(expected, sizeof(expected),
               "%d ms 内 GET %s 返回池内标记值（%zu 字节）",
               SYNC_MARKER_TIMEOUT_MS, marker, markerValue.len);
      reportObserved(errors, step, expected,
                     lastActual[i][0] != '\0' ? lastActual[i] : "未得到有效回复");
    }
  }
  free(fds);
  free(lastActual);
  return pending == 0 ? 0 : 1;
}

static int verifyMissingOnce(int fd, const char *key, size_t keyLen,
                             char *actual, size_t actualSize) {
  CMD cmd = {};
  cmd.type = GetType;
  cmd.key.data = (char *)key;
  cmd.key.len = keyLen;

  Resp resp = {};
  if (sendRecvOne(fd, &cmd, &resp, SYNC_VERIFY_IO_TIMEOUT_MS,
                  actual, actualSize) != 0)
    return -1;

  int missing = respIsMissing(&resp);
  if (!missing)
    describeResp(&resp, actual, actualSize);
  freeResp(&resp, 1);
  return missing;
}

static void *slaveSwitchThread(void *arg) {
  SlaveSwitchArg *switchArg = (SlaveSwitchArg *)arg;
  switchArg->ok = 0;
  switchArg->sfd = connectSyncNode(switchArg->slaveAddr);
  if (switchArg->sfd == -1) {
    setDetail(switchArg->failureDetail, sizeof(switchArg->failureDetail),
              "连接从机失败：%s", strerror(errno));
    atomic_store(&switchArg->completed, true);
    return NULL;
  }

  char masterIp[INET_ADDRSTRLEN] = {};
  if (inet_ntop(AF_INET, &switchArg->masterAddr->sin_addr, masterIp,
                sizeof(masterIp)) == NULL) {
    setDetail(switchArg->failureDetail, sizeof(switchArg->failureDetail),
              "主机 IP 转换失败");
    atomic_store(&switchArg->completed, true);
    return NULL;
  }

  char masterPort[16] = {};
  int portLen = snprintf(masterPort, sizeof(masterPort), "%d",
                         ntohs(switchArg->masterAddr->sin_port));
  if (portLen <= 0 || (size_t)portLen >= sizeof(masterPort)) {
    setDetail(switchArg->failureDetail, sizeof(switchArg->failureDetail),
              "主机端口格式化失败");
    atomic_store(&switchArg->completed, true);
    return NULL;
  }

  CMD replicaOf = {};
  replicaOf.type = ReplicaOfType;
  replicaOf.key.data = masterIp;
  replicaOf.key.len = strlen(masterIp);
  replicaOf.value.data = masterPort;
  replicaOf.value.len = (size_t)portLen;

  if (sendCommandOnly(switchArg->sfd, &replicaOf, SYNC_IO_TIMEOUT_MS,
                      switchArg->failureDetail,
                      sizeof(switchArg->failureDetail)) != 0) {
    atomic_store(&switchArg->completed, true);
    return NULL;
  }

  Resp resp = {};
  int recvResult = recvOneWithTimeout(switchArg->sfd, &resp,
                                      SYNC_SWITCH_TIMEOUT_MS,
                                      switchArg->failureDetail,
                                      sizeof(switchArg->failureDetail));
  if (recvResult == 0) {
    switchArg->ok = isOK(&resp);
    if (!switchArg->ok)
      describeResp(&resp, switchArg->failureDetail,
                   sizeof(switchArg->failureDetail));
    freeResp(&resp, 1);
  }

  atomic_store(&switchArg->completed, true);
  return NULL;
}

static int allSwitchCompleted(SlaveSwitchArg *args, size_t count) {
  for (size_t i = 0; i < count; i++) {
    if (!atomic_load(&args[i].completed))
      return 0;
  }
  return 1;
}

static int flushConnectedNode(int fd, char *detail, size_t detailSize) {
  char response[SYNC_DETAIL_SIZE] = {};
  if (sendSimpleOK(fd, FlushAllType, response, sizeof(response)) != 0) {
    setDetail(detail, detailSize, "FLUSHALL：%s", response);
    return -1;
  }

  int size = -1;
  if (queryDBSize(fd, &size, response, sizeof(response)) != 0 || size != 0) {
    setDetail(detail, detailSize, "清空后 %s", response);
    return -1;
  }
  return 0;
}

static void nodeLabel(char *label, size_t size, size_t index,
                      const struct sockaddr_in *addr) {
  if (index == 0) {
    char ip[INET_ADDRSTRLEN] = {};
    inet_ntop(AF_INET, &addr->sin_addr, ip, sizeof(ip));
    snprintf(label, size, "主机 (%s:%u)", ip, (unsigned)ntohs(addr->sin_port));
  } else {
    formatSlaveLabel(label, size, index, addr);
  }
}

// 每项操作失败都重新连接重试，防止迟到回复与下一条清理命令错位。
// 某节点失败仍处理其余节点；仅在最终仍未恢复时记录错误。
static int resetNode(const struct sockaddr_in *addr, size_t index,
                      const char *stage, int action, ErrorReport *errors) {
  char detail[SYNC_DETAIL_SIZE] = {};
  for (int attempt = 0; attempt < SYNC_RESET_ATTEMPTS; attempt++) {
    int fd = connectSyncNode(addr);
    int result = -1;
    if (fd < 0) {
      setDetail(detail, sizeof(detail), "连接失败：%s", strerror(errno));
    } else {
      if (action == 0)
        result = sendReplicaOfNoOne(fd, detail, sizeof(detail));
      else if (action == 1)
        result = flushConnectedNode(fd, detail, sizeof(detail));
      else {
        int size = -1;
        result = queryDBSize(fd, &size, detail, sizeof(detail));
        if (result == 0 && size != 0)
          result = -1;
      }
      close(fd);
    }
    if (result == 0)
      return 0;
    if (syncCancelled())
      break;
    if (attempt + 1 < SYNC_RESET_ATTEMPTS)
      usleep(SYNC_MARKER_RETRY_MS * 1000);
  }
  char label[64], step[SYNC_DETAIL_SIZE];
  nodeLabel(label, sizeof(label), index, addr);
  const char *operation = action == 0 ? "解除复制关系" : action == 1 ? "清空数据" : "复查空库";
  snprintf(step, sizeof(step), "%s：%s %s", stage, label, operation);
  const char *expected = action == 0 ? "REPLICAOF NO ONE 返回 OK，恢复独立主机"
      : action == 1 ? "FLUSHALL 返回 OK，DBSIZE 返回 0" : "全部节点清理后 DBSIZE 仍为 0";
  reportObserved(errors, step, expected, detail);
  return -1;
}

static int restoreEnvironment(struct sockaddr_in *masterAddr,
                              struct sockaddr_in *slaveAddrs,
                              size_t slaveCount, const char *stage,
                              ErrorReport *errors) {
  int ok = 1;
  // 先解除所有节点的复制关系，再清主机、从机，最后用新连接复查。
  // 测试前也执行相同归一化，处理上次失败遗留的角色和数据。
  for (int action = 0; action < 3; action++) {
    if (action == 2)
      usleep(SYNC_MARKER_RETRY_MS * 1000);
    for (size_t i = 0; i <= slaveCount; i++) {
      const struct sockaddr_in *addr = i == 0 ? masterAddr : &slaveAddrs[i - 1];
      if (resetNode(addr, i, stage, action, errors) != 0)
        ok = 0;
    }
  }
  return ok ? 0 : -1;
}

static size_t touchedSlots(size_t writes, size_t slots) {
  return writes < slots ? writes : slots;
}

static size_t lastSequence(size_t writes, size_t slots, size_t index) {
  return index + (writes - 1 - index) / slots * slots;
}

static size_t phaseValueIndex(const PhaseStat *phase, size_t sequence) {
  // 每次循环改变 Value 索引，防止 key 池大小为 1000 倍数时更新值始终相同。
  return (phase->keyOffset % TEST_VALUE_POOL_SIZE +
          (sequence % phase->slots) % TEST_VALUE_POOL_SIZE +
          (sequence / phase->slots) % TEST_VALUE_POOL_SIZE) % TEST_VALUE_POOL_SIZE;
}

static int sendPhaseCommand(int fd, PhaseStat *phase, CMDType type,
                             const char *key, size_t keyLen,
                             const char *value, size_t valueLen,
                             ErrorReport *errors) {
  // 保守计入 RESP 开销。循环 key 限制数据库体积，此上限限制切换期累计流量。
  size_t bytes = keyLen + valueLen + 128;
  phase->sentBytes += bytes;
  int timeout = valueLen >= 1024 * 1024 ? SYNC_LARGE_IO_TIMEOUT_MS : SYNC_IO_TIMEOUT_MS;
  char actual[SYNC_DETAIL_SIZE] = {};
  TestCommandStat commandStat = {};
  testStatStart(&commandStat);
  int result = sendOneWithTimeout(fd, type, key, keyLen, value, valueLen,
                                  timeout, actual, sizeof(actual));
  testStatFinish(&commandStat);
  phase->writeStat.started = 1;
  phase->writeStat.finished = 1;
  phase->writeStat.seconds += commandStat.seconds;
  if (result != 0) {
    char step[SYNC_DETAIL_SIZE];
    snprintf(step, sizeof(step),
             "主机 %s：%s key=%.*s，Value=%zu 字节，已完成业务 %zu 次",
             phase->name, type == DelType ? "DEL" : "SET", (int)keyLen, key,
             valueLen, phase->completed);
    reportObserved(errors, step,
                   type == DelType ? "DEL 返回整数 1"
                                   : "SET 返回简单字符串 \"OK\"",
                   actual);
    return -1;
  }
  phase->writeStat.completed++;
  return 0;
}

static bool hasTransitionCapacity(const PhaseStat *phase, size_t nextBytes) {
  return nextBytes <= SYNC_TRANSITION_MAX_BYTES &&
         phase->sentBytes <= SYNC_TRANSITION_MAX_BYTES - nextBytes;
}

// 返回 0 表示写入完成，1 表示切换期流量已满且本次未写入，-1 表示错误。
// 轮流执行 SET、覆盖、删除；覆盖/删除先 SET，保证它们作用于已有 key。
static int writeOrdinary(int fd, PhaseStat *phase, bool limitBytes,
                         ErrorReport *errors) {
  size_t sequence = phase->completed;
  size_t slot = sequence % phase->slots;
  TestKey *key = &phase->pool->keys[phase->keyOffset + slot];
  size_t valueIndex = phaseValueIndex(phase, sequence);
  CharP value = phase->pool->values[valueIndex];
  CharP old = phase->pool->values[phase->oldValueIndexes[valueIndex]];
  CMDType type = slot % 3 == 2 ? DelType : SetType;
  size_t nextBytes = key->len + (type == DelType ? 0 : value.len) + 128;
  if (slot % 3 != 0) {
    size_t oldBytes = key->len + old.len + 128;
    if (nextBytes > SIZE_MAX - oldBytes)
      return 1;
    nextBytes += oldBytes;
  }
  // 覆盖和删除必须整体完成；达到切换期流量上限后停写，继续等待切换。
  if (limitBytes && !hasTransitionCapacity(phase, nextBytes))
    return 1;
  if (slot % 3 != 0 &&
      sendPhaseCommand(fd, phase, SetType, key->text, key->len,
                       old.data, old.len, errors) != 0)
    return -1;
  if (sendPhaseCommand(fd, phase, type, key->text, key->len,
                       type == DelType ? NULL : value.data,
                       type == DelType ? 0 : value.len, errors) != 0)
    return -1;
  phase->completed++;
  return 0;
}

static int recordCheck(PhaseVerify *result, const char *key, int matched,
                        const char *slaveLabel,
                        const char *phaseName, const char *expected,
                        const char *actual, ErrorReport *errors) {
  result->checked++;
  if (matched == 1) {
    result->hits++;
  } else {
    result->mismatchCount++;
    if (result->firstFailedKey[0] == '\0')
      snprintf(result->firstFailedKey, sizeof(result->firstFailedKey), "%s", key);
    if (result->mismatchCount <= SYNC_VERIFY_FAILURE_DETAILS) {
      char step[SYNC_DETAIL_SIZE];
      snprintf(step, sizeof(step), "%s %s：GET key=%s",
               slaveLabel, phaseName, key);
      reportObserved(errors, step, expected,
                     actual[0] != '\0' ? actual : "回复与预期不符");
    }
  }
  return matched >= 0; // 连接失败/超时后停止读，避免迟到回复与后续 GET 错位。
}

static void verifyPhaseData(int fd, const PhaseStat *phase, size_t fullCount,
                            PhaseVerify *result,
                            const char *slaveLabel, ErrorReport *errors) {
  size_t normalCount = touchedSlots(phase->completed, phase->slots);
  result->started = 1;
  result->expected = fullCount + normalCount;
  char expected[SYNC_DETAIL_SIZE] = {};
  char actual[SYNC_DETAIL_SIZE] = {};
  int ioFailed = 0;
  for (size_t i = 0; i < result->expected; i++) {
    bool initial = i < fullCount;
    size_t slot = initial ? i : i - fullCount;
    TestKey *key = &phase->pool->keys[initial ? i : phase->keyOffset + slot];
    size_t valueIndex = initial ? i % TEST_VALUE_POOL_SIZE
        : phaseValueIndex(phase, lastSequence(phase->completed, phase->slots, slot));
    CharP value = phase->pool->values[valueIndex];
    bool deleted = !initial && slot % 3 == 2;
    actual[0] = '\0';
    int matched = deleted
        ? verifyMissingOnce(fd, key->text, key->len, actual, sizeof(actual))
        : verifyValueOnce(fd, key->text, key->len, value.data, value.len,
                          actual, sizeof(actual));
    if (matched != 1) {
      if (deleted)
        setDetail(expected, sizeof(expected),
                  "key 不存在（GET 返回 Null Bulk String 或 \"-1\"）");
      else
        describeBytes(value.data, value.len, expected, sizeof(expected));
    }
    if (!recordCheck(result, key->text, matched, slaveLabel, phase->name,
                     expected, actual, errors)) {
      ioFailed = 1;
      break;
    }
  }
  result->passed = result->hits == result->expected && !ioFailed;
  if (!result->passed)
    reportError(errors,
                "%s %s 汇总：预期全部 %zu 项一致；实际检查 %zu 项，通过 %zu 项，"
                "不符 %zu 项，首个失败 key=%s；最多详细列出前 %d 项%s",
                slaveLabel, phase->name, result->expected, result->checked,
                result->hits, result->mismatchCount, result->firstFailedKey,
                SYNC_VERIFY_FAILURE_DETAILS,
                ioFailed ? "；GET 通信失败，后续未检查" : "");
}

// 每一步结束后先等待该步标记，再验证冻结的期望数据；第二步不会掩盖第一步结果。
static int verifyPhase(int masterFd, SlaveSwitchArg *args, size_t slaveCount,
                        const PhaseStat *phase, size_t fullCount,
                        PhaseVerify (*results)[2], size_t step,
                        TestCommandStat *readStat, ErrorReport *errors) {
  TestKey *markerKey = &phase->pool->keys[phase->markerIndex];
  const char *marker = markerKey->text;
  CharP markerValue = phase->pool->values[0];
  char actual[SYNC_DETAIL_SIZE] = {};
  if (sendOne(masterFd, SetType, marker, markerKey->len, markerValue.data, markerValue.len,
              actual, sizeof(actual)) != 0) {
    char step[SYNC_DETAIL_SIZE];
    snprintf(step, sizeof(step), "%s：写入结束标记 %s", phase->name, marker);
    reportObserved(errors, step, "SET 返回简单字符串 \"OK\"", actual);
    return -1;
  }

  bool *markerReady = (bool *)calloc(slaveCount, sizeof(*markerReady));
  if (markerReady == NULL) {
    reportObserved(errors, phase->name, "可分配同步标记状态",
                   "内存分配失败");
    return -1;
  }

  int allPassed = 1;
  int markerResult = waitForPhaseMarkers(args, slaveCount, phase->name,
                                         marker, markerValue, markerReady, errors);
  if (markerResult != 0)
    allPassed = 0;
  for (size_t i = 0; i < slaveCount; i++) {
    char slaveLabel[64];
    formatSlaveLabel(slaveLabel, sizeof(slaveLabel), i + 1, args[i].slaveAddr);
    if (!args[i].ok) {
      allPassed = 0;
      continue;
    }
    if (!markerReady[i])
      continue;
    int fd = connectSyncNode(args[i].slaveAddr);
    if (fd == -1) {
      char step[SYNC_DETAIL_SIZE];
      snprintf(step, sizeof(step), "%s %s：开始逐项校验",
               slaveLabel, phase->name);
      reportObserved(errors, step, "可连接从机并读取数据", "连接从机失败");
      allPassed = 0;
      continue;
    }
    TestCommandStat slaveRead = {};
    testStatStart(&slaveRead);
    verifyPhaseData(fd, phase, fullCount, &results[i][step],
                    slaveLabel, errors);
    testStatFinish(&slaveRead);
    readStat->started = 1;
    readStat->finished = 1;
    readStat->completed += results[i][step].checked;
    readStat->seconds += slaveRead.seconds;
    if (!results[i][step].passed)
      allPassed = 0;
    close(fd);
  }
  free(markerReady);
  if (markerResult < 0)
    return -1;
  return allPassed;
}

int syncTest(struct sockaddr_in *masterAddr, struct sockaddr_in *slaveAddrs,
              size_t slaveCount, size_t fullCount, size_t incrCount,
              size_t steadyCount, TestDataPool *pool) {
  ErrorReport errors = {};
  if (masterAddr == NULL || slaveAddrs == NULL || slaveCount == 0 ||
      pool == NULL || incrCount == 0 || steadyCount == 0 ||
      incrCount > SIZE_MAX - fullCount ||
      steadyCount > SIZE_MAX - fullCount - incrCount ||
      fullCount + incrCount + steadyCount > SIZE_MAX - 2 ||
      pool->keyCount != fullCount + incrCount + steadyCount + 2) {
    reportObserved(&errors, "参数检查",
                   "主从地址有效，slaveCount/incrCount/steadyCount 均大于 0",
                   "存在空地址或计数为 0");
    printf("最终结果：失败\n");
    printErrorReport(&errors);
    return -1;
  }

  const size_t offsets[] = {0, fullCount, fullCount + incrCount};
  const size_t counts[] = {fullCount, incrCount, steadyCount};
  const char *prefixes[] = {"FULL_", "SWITCH_", "LIVE_"};
  for (size_t group = 0; group < 3; group++) {
    for (size_t i = 0; i < counts[group]; i++) {
      TestKey *key = &pool->keys[offsets[group] + i];
      int length = formatIndexed(key->text, sizeof(key->text), prefixes[group], i);
      if (length < 0)
        return -1;
      key->len = (size_t)length;
    }
  }
  const char *markers[] = {"SWITCH_END", "LIVE_END"};
  for (size_t i = 0; i < 2; i++) {
    TestKey *key = &pool->keys[pool->keyCount - 2 + i];
    key->len = strlen(markers[i]);
    memcpy(key->text, markers[i], key->len + 1);
  }
  size_t oldValueIndexes[TEST_VALUE_POOL_SIZE];
  for (size_t i = 0; i < TEST_VALUE_POOL_SIZE; i++) {
    size_t candidate = (i + 1) % TEST_VALUE_POOL_SIZE;
    while (candidate != i && pool->values[candidate].len == pool->values[i].len &&
           memcmp(pool->values[candidate].data, pool->values[i].data,
                  pool->values[i].len) == 0)
      candidate = (candidate + 1) % TEST_VALUE_POOL_SIZE;
    if (candidate == i) {
      reportObserved(&errors, "数据预处理：覆盖样本", "池中至少有两个不同的 Value",
                     "全部 Value 相同，无法验证覆盖写入");
      printErrorReport(&errors);
      return -1;
    }
    oldValueIndexes[i] = candidate;
  }
  fflush(stdout);
  syncSignal = 0;
  syncRestoring = false;
  atomic_store(&syncAbort, false);
  struct sigaction stopAction = {}, oldInt = {}, oldTerm = {};
  stopAction.sa_handler = onSyncSignal;
  sigemptyset(&stopAction.sa_mask);
  if (sigaction(SIGINT, &stopAction, &oldInt) != 0) {
    reportObserved(&errors, "准备阶段：注册中断恢复", "注册 SIGINT 成功", strerror(errno));
    printErrorReport(&errors);
    return -1;
  }
  if (sigaction(SIGTERM, &stopAction, &oldTerm) != 0) {
    sigaction(SIGINT, &oldInt, NULL);
    reportObserved(&errors, "准备阶段：注册中断恢复", "注册 SIGTERM 成功", strerror(errno));
    printErrorReport(&errors);
    return -1;
  }
  int masterFd = -1;
  puts("[开始测试]");
  fflush(stdout);
  PhaseStat phases[2] = {
      {.name = "切换期间同步", .pool = pool, .keyOffset = fullCount,
       .markerIndex = pool->keyCount - 2, .oldValueIndexes = oldValueIndexes,
       .slots = incrCount},
      {.name = "正式同步", .pool = pool, .keyOffset = fullCount + incrCount,
       .markerIndex = pool->keyCount - 1, .oldValueIndexes = oldValueIndexes,
       .slots = steadyCount},
  };
  TestCommandStat fullStat = {}, verifyStats[2] = {};
  pthread_t *tids = NULL;
  bool *threadStarted = NULL;
  SlaveSwitchArg *args = NULL;
  PhaseVerify (*results)[2] = NULL;
  int threadsJoined = 0;
  int prepared = 0;

  char actual[SYNC_DETAIL_SIZE] = {};
  if (restoreEnvironment(masterAddr, slaveAddrs, slaveCount, "准备阶段", &errors) != 0)
    goto cleanup;
  masterFd = connectSyncNode(masterAddr);
  if (masterFd == -1) {
    reportObserved(&errors, "准备阶段：连接主机", "TCP 连接成功", strerror(errno));
    goto cleanup;
  }

  tids = calloc(slaveCount, sizeof(*tids));
  threadStarted = calloc(slaveCount, sizeof(*threadStarted));
  args = calloc(slaveCount, sizeof(*args));
  results = calloc(slaveCount, sizeof(*results));
  if (args != NULL) {
    for (size_t i = 0; i < slaveCount; i++)
      args[i].sfd = -1;
  }
  if (tids == NULL || threadStarted == NULL || args == NULL || results == NULL) {
    reportObserved(&errors, "准备阶段：创建测试状态",
                   "可分配线程、切换和验证状态", "内存分配失败");
    goto cleanup;
  }
  testStatStart(&fullStat);
  for (size_t i = 0; i < fullCount; i++) {
    TestKey *key = &pool->keys[i];
    CharP value = pool->values[i % TEST_VALUE_POOL_SIZE];
    actual[0] = '\0';
    if (sendOne(masterFd, SetType, key->text, key->len,
                value.data, value.len, actual, sizeof(actual)) != 0) {
      char step[SYNC_DETAIL_SIZE];
      snprintf(step, sizeof(step), "准备阶段：写入 %s", key->text);
      reportObserved(&errors, step, "SET 返回简单字符串 \"OK\"", actual);
      goto cleanup;
    }
    fullStat.completed++;
  }
  testStatFinish(&fullStat);
  prepared = 1;

  phases[0].started = 1;
  for (size_t i = 0; i < slaveCount; i++) {
    char slaveLabel[64];
    formatSlaveLabel(slaveLabel, sizeof(slaveLabel), i + 1, &slaveAddrs[i]);
    args[i].slaveAddr = &slaveAddrs[i];
    args[i].masterAddr = masterAddr;
    atomic_init(&args[i].completed, false);
    int err = pthread_create(&tids[i], NULL, slaveSwitchThread, &args[i]);
    if (err != 0) {
      char step[SYNC_DETAIL_SIZE];
      char actual[SYNC_DETAIL_SIZE];
      snprintf(step, sizeof(step), "%s：创建切换线程", slaveLabel);
      snprintf(actual, sizeof(actual), "pthread_create 失败：%s", strerror(err));
      reportObserved(&errors, step, "切换线程成功启动", actual);
      atomic_store(&args[i].completed, true);
    } else {
      threadStarted[i] = true;
    }
  }

  int writesOK = 1;
  bool flowLimited = false;
  uint64_t deadline = monotonicMs() + SYNC_SWITCH_TIMEOUT_MS;
  while (!allSwitchCompleted(args, slaveCount)) {
    if (syncCancelled()) {
      writesOK = 0;
      break;
    }
    if (monotonicMs() >= deadline) {
      for (size_t i = 0; i < slaveCount; i++) {
        if (atomic_load(&args[i].completed))
          continue;
        char slaveLabel[64];
        char step[SYNC_DETAIL_SIZE];
        char expected[SYNC_DETAIL_SIZE];
        char actual[SYNC_DETAIL_SIZE];
        formatSlaveLabel(slaveLabel, sizeof(slaveLabel), i + 1, &slaveAddrs[i]);
        snprintf(step, sizeof(step), "%s：等待 REPLICAOF 完成", slaveLabel);
        snprintf(expected, sizeof(expected), "%d ms 内返回简单字符串 \"OK\"",
                 SYNC_SWITCH_TIMEOUT_MS);
        snprintf(actual, sizeof(actual), "已等待 %d ms，切换线程仍未完成",
                 SYNC_SWITCH_TIMEOUT_MS);
        reportObserved(&errors, step, expected, actual);
      }
      writesOK = 0;
      break;
    }
    if (flowLimited) {
      struct timespec pause = {.tv_sec = 0,
                               .tv_nsec = SYNC_MARKER_RETRY_MS * 1000000L};
      nanosleep(&pause, NULL);
      continue;
    }
    int writeResult = writeOrdinary(masterFd, &phases[0], true, &errors);
    if (writeResult > 0) {
      flowLimited = true;
      continue;
    }
    if (writeResult < 0) {
      writesOK = 0;
      break;
    }
  }
  if (!writesOK)
    atomic_store(&syncAbort, true);
  for (size_t i = 0; i < slaveCount; i++) {
    if (threadStarted[i])
      pthread_join(tids[i], NULL);
  }
  threadsJoined = 1;

  int switchesOK = 1;
  for (size_t i = 0; i < slaveCount; i++) {
    char slaveLabel[64];
    formatSlaveLabel(slaveLabel, sizeof(slaveLabel), i + 1, &slaveAddrs[i]);
    if (!args[i].ok) {
      switchesOK = 0;
      if (threadStarted[i]) {
        char step[SYNC_DETAIL_SIZE];
        snprintf(step, sizeof(step), "%s：REPLICAOF 主机", slaveLabel);
        reportObserved(&errors, step,
                       "完成握手、RDB 和 CopyBuffer，返回简单字符串 \"OK\"",
                       args[i].failureDetail[0] != '\0'
                           ? args[i].failureDetail : "未知失败");
      }
    }
    if (args[i].sfd != -1) {
      close(args[i].sfd);
      args[i].sfd = -1;
    }
  }
  if (!writesOK) {
    reportError(&errors,
                "切换期间流程已中止，跳过后续数据校验和正式同步测试；"
                "从机数据尚未核验，切换失败节点见上述错误及汇总");
    goto cleanup;
  }
  int covered = phases[0].completed != 0;
  if (!covered)
    reportObserved(&errors, "切换期间同步：写入覆盖",
                   "从机切换前至少完成一条普通写入",
                   "普通写入完成 0 条，本轮未覆盖切换期");
  int verified = verifyPhase(masterFd, args, slaveCount, &phases[0], fullCount,
                             results, 0, &verifyStats[0], &errors);
  phases[0].passed = switchesOK && covered && verified == 1;
  if (verified < 0)
    goto cleanup;
  if (!switchesOK) {
    reportError(&errors, "正式同步未执行：存在主从关系建立失败的节点");
    goto cleanup;
  }

  phases[1].started = 1;
  for (size_t i = 0; i < steadyCount; i++) {
    if (writeOrdinary(masterFd, &phases[1], false, &errors) != 0)
      goto cleanup;
  }
  verified = verifyPhase(masterFd, args, slaveCount, &phases[1], 0,
                          results, 1, &verifyStats[1], &errors);
  phases[1].passed = verified == 1;

cleanup:
  testStatFinish(&fullStat);
  atomic_store(&syncAbort, true);
  if (!threadsJoined && tids != NULL && threadStarted != NULL) {
    for (size_t i = 0; i < slaveCount; i++) {
      if (threadStarted[i])
        pthread_join(tids[i], NULL);
    }
  }
  if (args != NULL) {
    for (size_t i = 0; i < slaveCount; i++) {
      if (args[i].sfd != -1)
        close(args[i].sfd);
    }
  }
  if (masterFd != -1)
    close(masterFd);
  syncRestoring = true;
  int restored = restoreEnvironment(masterAddr, slaveAddrs, slaveCount, "环境恢复", &errors) == 0;
  if (syncSignal != 0)
    reportError(&errors, "测试收到信号 %d，已中止请求并执行环境恢复", (int)syncSignal);

  printf("\n========== 主从同步测试报告 ==========\n");
  testStatPrint("初始 SET", &fullStat);
  testStatPrint("切换期主机写入", &phases[0].writeStat);
  testStatPrint("切换期从机核验 GET", &verifyStats[0]);
  testStatPrint("正式同步主机写入", &phases[1].writeStat);
  testStatPrint("正式同步从机核验 GET", &verifyStats[1]);
  printf("环境恢复：%s\n", restored ? "成功" : "失败（详见错误报告）");
  int success = prepared && phases[0].passed && phases[1].passed && restored && syncSignal == 0;
  printf("最终结果：%s\n", success ? "通过" : "失败");
  if (!success)
    printErrorReport(&errors);
  free(tids);
  free(threadStarted);
  free(args);
  free(results);
  sigaction(SIGINT, &oldInt, NULL);
  sigaction(SIGTERM, &oldTerm, NULL);
  return success ? 0 : -1;
}
