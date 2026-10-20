#include "../include/test_sync.h"

#include <poll.h>
#include <pthread.h>
#include <stdarg.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <time.h>

/*
 * 普通测试数据使用固定前缀 + 数字序号；大 Value 按固定种子随机抽样。
 * 每次只构造一条命令，避免在小内存机器上保存整批 KV。
 */
#define SYNC_KEY_BUFFER_SIZE 64
#define SYNC_VALUE_BUFFER_SIZE 64
// 设为 0 关闭混合样本；PERCENT 为 0 时混合样本全部使用普通 Value。
#define SYNC_LARGE_VALUE_TEST_ENABLED 0
// 超大Value所占比例
#define SYNC_LARGE_VALUE_PERCENT 5U
#define SYNC_LARGE_VALUE_MIN_SIZE (1U * 1024U * 1024U)
#define SYNC_LARGE_VALUE_MAX_SIZE (2U * 1024U * 1024U)
#define SYNC_LARGE_VALUE_SAMPLE_COUNT 100U
#define SYNC_LARGE_VALUE_RANDOM_SEED 0x7A5B3C1DU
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

_Static_assert(SYNC_LARGE_VALUE_PERCENT <= 100, "invalid large Value percentage");
_Static_assert(SYNC_LARGE_VALUE_SAMPLE_COUNT > 0, "empty mixed sample pool");
_Static_assert(SYNC_LARGE_VALUE_SAMPLE_COUNT * SYNC_LARGE_VALUE_PERCENT % 100 == 0,
               "large Value sample percentage must be exact");
_Static_assert(SYNC_LARGE_VALUE_MIN_SIZE <= SYNC_LARGE_VALUE_MAX_SIZE,
               "large Value size range is invalid");

typedef struct {
  char messages[SYNC_ERROR_REPORT_MAX][SYNC_ERROR_TEXT_SIZE];
  size_t count;
  size_t omitted;
} ErrorReport;

// 普通 key 和混合样本均使用有界集合，按写入序号重建最终期望值。
typedef struct {
  const char *name;
  const char *keyPrefix;
  const char *mixedPrefix;
  uint32_t seed;
  size_t slots;
  size_t completed;
  size_t mixedCompleted;
  size_t largeWrites;
  size_t sentBytes;
  bool largeMask[SYNC_LARGE_VALUE_SAMPLE_COUNT];
  int started;
  int passed;
} PhaseStat;

typedef struct {
  size_t expected;
  size_t checked;
  size_t hits;
  size_t largeExpected;
  size_t largeHits;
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
  struct pollfd pfd = {
      .fd = fd,
      .events = events,
  };

  while (1) {
    int ret = poll(&pfd, 1, timeoutMs);
    if (ret < 0 && errno == EINTR)
      continue;
    if (ret == 0)
      return -2;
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
    int pollRet = poll(&pfd, 1, remaining);
    if (pollRet < 0) {
      if (errno == EINTR)
        continue;
      setDetail(detail, detailSize, "等待回复失败：%s", strerror(errno));
      free(recvBuffer.data);
      return -1;
    }
    if (pollRet == 0) {
      setDetail(detail, detailSize,
                "等待回复超时（%d ms，已收到 %zu 字节）",
                timeoutMs, recvBuffer.len);
      free(recvBuffer.data);
      return -2;
    }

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
  if (sendRecvOne(fd, &cmd, &resp, SYNC_SWITCH_TIMEOUT_MS,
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

static uint32_t nextTestRandom(uint32_t *state) {
  if (*state == 0)
    *state = 0xA341316CU;
  *state ^= *state << 13;
  *state ^= *state >> 17;
  *state ^= *state << 5;
  return *state;
}

static void buildLargeValueMask(bool *mask, size_t count, uint32_t seed) {
  memset(mask, 0, sizeof(*mask) * count);
  size_t target = count * SYNC_LARGE_VALUE_PERCENT / 100;
  size_t selected = 0;
  while (selected < target) {
    size_t index = (size_t)nextTestRandom(&seed) % count;
    if (!mask[index]) {
      mask[index] = true;
      selected++;
    }
  }
}

static size_t largeValueSizeFor(uint32_t phaseSeed, size_t index) {
  uint32_t state = phaseSeed ^ (uint32_t)index ^ 0x9E3779B9U;
  size_t range = SYNC_LARGE_VALUE_MAX_SIZE - SYNC_LARGE_VALUE_MIN_SIZE + 1;
  return SYNC_LARGE_VALUE_MIN_SIZE +
         (size_t)nextTestRandom(&state) % range;
}

static void fillLargeValue(char *buffer, size_t bufferSize, uint32_t seed) {
  uint32_t state = seed;
  for (size_t i = 0; i < bufferSize; i++) {
    state = state * 1664525U + 1013904223U;
    buffer[i] = (char)(state >> 24);
  }
}

static int prepareMixedValue(const char *keyPrefix,
                             const char *smallValuePrefix, size_t index,
                             bool isLarge, uint32_t phaseSeed,
                             char *keyBuffer, char *smallValueBuffer,
                             char *largeValueBuffer, size_t *keyLen,
                             const char **valueData, size_t *valueLen) {
  int formattedKeyLen =
      formatIndexed(keyBuffer, SYNC_KEY_BUFFER_SIZE, keyPrefix, index);
  if (formattedKeyLen < 0)
    return -1;
  *keyLen = (size_t)formattedKeyLen;

  if (isLarge) {
    *valueLen = largeValueSizeFor(phaseSeed, index);
    uint32_t contentSeed =
        phaseSeed ^ (uint32_t)(index * 2654435761U);
    fillLargeValue(largeValueBuffer, *valueLen, contentSeed);
    *valueData = largeValueBuffer;
    return 0;
  }

  int formattedValueLen = formatIndexed(
      smallValueBuffer, SYNC_VALUE_BUFFER_SIZE, smallValuePrefix, index);
  if (formattedValueLen < 0)
    return -1;
  *valueLen = (size_t)formattedValueLen;
  *valueData = smallValueBuffer;
  return 0;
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
                                    SYNC_VERIFY_IO_TIMEOUT_MS,
                                    actual, actualSize);
}

static int waitForPhaseMarkers(SlaveSwitchArg *args, size_t slaveCount,
                               const char *phaseName, const char *marker,
                               bool *ready, ErrorReport *errors) {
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
  while (pending != 0 && monotonicMs() < deadline) {
    for (size_t i = 0; i < slaveCount; i++) {
      if (!args[i].ok || ready[i])
        continue;

      if (fds[i] == -1)
        fds[i] = creatConnectedFd(args[i].slaveAddr);
      if (fds[i] == -1) {
        setDetail(lastActual[i], sizeof(lastActual[i]), "连接从机失败：%s",
                  strerror(errno));
        continue;
      }

      int matched = verifyValueOnceWithTimeout(
          fds[i], marker, strlen(marker), "ready", 5,
          SYNC_VERIFY_IO_TIMEOUT_MS,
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
               "%d ms 内 GET %s 返回 \"ready\"",
               SYNC_MARKER_TIMEOUT_MS, marker);
      reportObserved(errors, step, expected,
                     lastActual[i][0] != '\0' ? lastActual[i] : "未得到有效回复");
    }
  }
  free(fds);
  free(lastActual);
  return pending == 0 ? 0 : 1;
}

static int verifyMixedValue(int fd, const char *keyPrefix,
                            const char *smallValuePrefix, size_t index,
                            bool isLarge, uint32_t phaseSeed, char *keyBuffer,
                            char *smallValueBuffer, char *largeValueBuffer,
                            char *expected, size_t expectedSize,
                            char *actual, size_t actualSize) {
  size_t keyLen = 0;
  size_t valueLen = 0;
  const char *valueData = NULL;
  if (prepareMixedValue(keyPrefix, smallValuePrefix, index, isLarge,
                        phaseSeed, keyBuffer, smallValueBuffer,
                        largeValueBuffer, &keyLen, &valueData,
                        &valueLen) != 0) {
    setDetail(expected, expectedSize, "可生成合法的混合 key/value");
    setDetail(actual, actualSize, "测试数据格式化失败");
    return 0;
  }

  describeBytes(valueData, valueLen, expected, expectedSize);

  int timeoutMs =
      isLarge ? SYNC_LARGE_IO_TIMEOUT_MS : SYNC_VERIFY_IO_TIMEOUT_MS;
  return verifyValueOnceWithTimeout(fd, keyBuffer, keyLen, valueData,
                                    valueLen, timeoutMs, actual, actualSize);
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
  switchArg->sfd = creatConnectedFd(switchArg->slaveAddr);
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

static int flushSlavesRequired(struct sockaddr_in *slaveAddrs,
                               size_t slaveCount, ErrorReport *errors) {
  int allCleaned = 1;
  for (size_t i = 0; i < slaveCount; i++) {
    char slaveLabel[64];
    formatSlaveLabel(slaveLabel, sizeof(slaveLabel), i + 1, &slaveAddrs[i]);
    int fd = creatConnectedFd(&slaveAddrs[i]);
    if (fd == -1) {
      printf("    无法连接%s 进行测试前清理\n", slaveLabel);
      char step[SYNC_DETAIL_SIZE];
      snprintf(step, sizeof(step), "准备阶段：%s 清理", slaveLabel);
      reportObserved(errors, step, "可连接，FLUSHALL 返回 OK，DBSIZE 返回 0",
                     "连接从机失败");
      allCleaned = 0;
      continue;
    }

    char detail[SYNC_DETAIL_SIZE] = {};
    if (flushConnectedNode(fd, detail, sizeof(detail)) != 0) {
      printf("    %s 测试前清理失败\n", slaveLabel);
      char step[SYNC_DETAIL_SIZE];
      snprintf(step, sizeof(step), "准备阶段：%s 清理", slaveLabel);
      reportObserved(errors, step, "FLUSHALL 返回 OK，DBSIZE 返回 0", detail);
      allCleaned = 0;
    }
    close(fd);
  }
  return allCleaned ? 0 : -1;
}

static int restoreEnvironment(struct sockaddr_in *masterAddr,
                              struct sockaddr_in *slaveAddrs,
                              size_t slaveCount, ErrorReport *errors) {
  int ok = 1;
  // 先解除复制关系，再清空从机，避免在清空后继续收到主机的排队写入。
  for (size_t i = 0; i < slaveCount; i++) {
    char slaveLabel[64];
    formatSlaveLabel(slaveLabel, sizeof(slaveLabel), i + 1, &slaveAddrs[i]);
    int fd = creatConnectedFd(&slaveAddrs[i]);
    if (fd == -1) {
      char step[SYNC_DETAIL_SIZE];
      snprintf(step, sizeof(step), "环境恢复：%s", slaveLabel);
      reportObserved(errors, step, "可连接并解除复制关系", "连接从机失败");
      ok = 0;
      continue;
    }
    char detail[SYNC_DETAIL_SIZE] = {};
    if (sendReplicaOfNoOne(fd, detail, sizeof(detail)) != 0) {
      char step[SYNC_DETAIL_SIZE];
      snprintf(step, sizeof(step), "环境恢复：%s 解除复制关系", slaveLabel);
      reportObserved(errors, step, "REPLICAOF NO ONE 返回 OK", detail);
      ok = 0;
      // 回复不确定时重新连接，避免把迟到的回复当作 FLUSHALL 的回复。
      close(fd);
      fd = creatConnectedFd(&slaveAddrs[i]);
    }
    if (fd == -1 || flushConnectedNode(fd, detail, sizeof(detail)) != 0) {
      char step[SYNC_DETAIL_SIZE];
      snprintf(step, sizeof(step), "环境恢复：%s 清理", slaveLabel);
      reportObserved(errors, step, "FLUSHALL 返回 OK，DBSIZE 返回 0",
                     fd == -1 ? "重新连接从机失败" : detail);
      ok = 0;
    }
    if (fd != -1)
      close(fd);
  }

  int fd = creatConnectedFd(masterAddr);
  char detail[SYNC_DETAIL_SIZE] = {};
  if (fd == -1 || flushConnectedNode(fd, detail, sizeof(detail)) != 0) {
    reportObserved(errors, "环境恢复：主机清理",
                   "FLUSHALL 返回 OK，DBSIZE 返回 0",
                   fd == -1 ? "连接主机失败" : detail);
    ok = 0;
  }
  if (fd != -1)
    close(fd);
  return ok ? 0 : -1;
}

static size_t mixedCapacity(void) {
  return SYNC_LARGE_VALUE_TEST_ENABLED ? SYNC_LARGE_VALUE_SAMPLE_COUNT : 0;
}

static size_t touchedSlots(size_t writes, size_t slots) {
  return writes < slots ? writes : slots;
}

static size_t lastSequence(size_t writes, size_t slots, size_t index) {
  return index + (writes - 1 - index) / slots * slots;
}

static uint32_t mixedSeed(const PhaseStat *phase, size_t sequence) {
  return phase->seed ^ (uint32_t)(sequence / SYNC_LARGE_VALUE_SAMPLE_COUNT);
}

static int sendPhaseCommand(int fd, PhaseStat *phase, CMDType type,
                             const char *key, size_t keyLen,
                             const char *value, size_t valueLen, bool isLarge,
                             ErrorReport *errors) {
  // 保守计入 RESP 开销。循环 key 限制数据库体积，此上限限制切换期累计流量。
  size_t bytes = keyLen + valueLen + 128;
  phase->sentBytes += bytes;
  int timeout = isLarge ? SYNC_LARGE_IO_TIMEOUT_MS : SYNC_IO_TIMEOUT_MS;
  char actual[SYNC_DETAIL_SIZE] = {};
  if (sendOneWithTimeout(fd, type, key, keyLen, value, valueLen, timeout,
                         actual, sizeof(actual)) != 0) {
    char step[SYNC_DETAIL_SIZE];
    snprintf(step, sizeof(step),
             "主机 %s：%s key=%.*s，Value=%zu 字节，已完成普通 %zu/混合 %zu 次",
             phase->name, type == DelType ? "DEL" : "SET", (int)keyLen, key,
             valueLen, phase->completed, phase->mixedCompleted);
    reportObserved(errors, step,
                   type == DelType ? "DEL 返回整数 1"
                                   : "SET 返回简单字符串 \"OK\"",
                   actual);
    return -1;
  }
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
  char key[SYNC_KEY_BUFFER_SIZE];
  char value[SYNC_VALUE_BUFFER_SIZE];
  int keyLen = formatIndexed(key, sizeof(key), phase->keyPrefix, slot);
  int valueLen = formatIndexed(value, sizeof(value), "value-", sequence);
  if (keyLen < 0 || valueLen < 0) {
    reportObserved(errors, phase->name, "可生成合法的普通 key/value",
                   "格式化失败，输出缓冲区不足");
    return -1;
  }

  CMDType type = slot % 3 == 2 ? DelType : SetType;
  size_t nextBytes = (size_t)keyLen +
                     (type == DelType ? 0 : (size_t)valueLen) + 128;
  if (slot % 3 != 0)
    nextBytes += (size_t)keyLen + 3 + 128;
  // 覆盖/删除由两条命令组成；停写必须发生在第一条 SET 之前。
  if (limitBytes && !hasTransitionCapacity(phase, nextBytes))
    return 1;

  if (slot % 3 != 0 &&
      sendPhaseCommand(fd, phase, SetType, key, (size_t)keyLen,
                       "old", 3, false, errors) != 0)
    return -1;
  if (sendPhaseCommand(fd, phase, type, key, (size_t)keyLen,
                       type == DelType ? NULL : value,
                       type == DelType ? 0 : (size_t)valueLen,
                       false, errors) != 0)
    return -1;
  phase->completed++;
  return 0;
}

// 返回值与 writeOrdinary 相同，流量检查发生在发送前。
static int writeMixed(int fd, PhaseStat *phase, char *largeValue,
                      bool limitBytes, ErrorReport *errors) {
  size_t sequence = phase->mixedCompleted;
  size_t slot = sequence % SYNC_LARGE_VALUE_SAMPLE_COUNT;
  char key[SYNC_KEY_BUFFER_SIZE];
  char smallValue[SYNC_VALUE_BUFFER_SIZE];
  char valuePrefix[40];
  snprintf(valuePrefix, sizeof(valuePrefix), "mixed-%zu-", sequence);
  size_t keyLen = 0, valueLen = 0;
  const char *valueData = NULL;
  bool isLarge = phase->largeMask[slot];
  if (prepareMixedValue(phase->mixedPrefix, valuePrefix, slot, isLarge,
                        mixedSeed(phase, sequence), key, smallValue, largeValue,
                        &keyLen, &valueData, &valueLen) != 0) {
    reportObserved(errors, phase->name, "可生成合法的混合 key/value",
                   "格式化失败，输出缓冲区不足");
    return -1;
  }
  if (limitBytes &&
      !hasTransitionCapacity(phase, keyLen + valueLen + 128))
    return 1;
  if (sendPhaseCommand(fd, phase, SetType, key, keyLen, valueData, valueLen,
                       isLarge, errors) != 0)
    return -1;
  phase->mixedCompleted++;
  if (isLarge)
    phase->largeWrites++;
  return 0;
}

static int recordCheck(PhaseVerify *result, const char *key, int matched,
                        bool isLarge, const char *slaveLabel,
                        const char *phaseName, const char *expected,
                        const char *actual, ErrorReport *errors) {
  result->checked++;
  if (matched == 1) {
    result->hits++;
    if (isLarge)
      result->largeHits++;
  } else {
    result->mismatchCount++;
    if (result->firstFailedKey[0] == '\0')
      snprintf(result->firstFailedKey, sizeof(result->firstFailedKey), "%s", key);
    if (result->mismatchCount <= SYNC_VERIFY_FAILURE_DETAILS) {
      char step[SYNC_DETAIL_SIZE];
      snprintf(step, sizeof(step), "%s %s：GET key=%s%s",
               slaveLabel, phaseName, key, isLarge ? "（大 Value）" : "");
      reportObserved(errors, step, expected,
                     actual[0] != '\0' ? actual : "回复与预期不符");
    }
  }
  return matched >= 0; // 连接失败/超时后停止读，避免迟到回复与后续 GET 错位。
}

static void verifyPhaseData(int fd, const PhaseStat *phase, size_t fullCount,
                            char *largeValue, PhaseVerify *result,
                            const char *slaveLabel, ErrorReport *errors) {
  size_t normalCount = touchedSlots(phase->completed, phase->slots);
  size_t mixedCount = touchedSlots(phase->mixedCompleted, mixedCapacity());
  result->started = 1;
  result->expected = fullCount + normalCount + mixedCount;
  for (size_t i = 0; i < mixedCount; i++)
    result->largeExpected += phase->largeMask[i] ? 1 : 0;

  char key[SYNC_KEY_BUFFER_SIZE] = {};
  char value[SYNC_VALUE_BUFFER_SIZE] = {};
  char expected[SYNC_DETAIL_SIZE] = {};
  char actual[SYNC_DETAIL_SIZE] = {};
  int ioFailed = 0;
  for (size_t i = 0; i < fullCount; i++) {
    int keyLen = formatIndexed(key, sizeof(key), "FULL_", i);
    int valueLen = formatIndexed(value, sizeof(value), "full-value-", i);
    actual[0] = '\0';
    int matched = keyLen >= 0 && valueLen >= 0
        ? verifyValueOnce(fd, key, (size_t)keyLen, value, (size_t)valueLen,
                          actual, sizeof(actual)) : 0;
    if (matched != 1) {
      if (keyLen >= 0 && valueLen >= 0)
        describeBytes(value, (size_t)valueLen, expected, sizeof(expected));
      else {
        setDetail(expected, sizeof(expected), "合法的 FULL_ key/value");
        setDetail(actual, sizeof(actual), "测试数据格式化失败");
      }
    }
    if (!recordCheck(result, key, matched, false, slaveLabel, phase->name,
                     expected, actual, errors)) {
      ioFailed = 1;
      goto done;
    }
  }
  for (size_t i = 0; i < normalCount; i++) {
    size_t sequence = lastSequence(phase->completed, phase->slots, i);
    int keyLen = formatIndexed(key, sizeof(key), phase->keyPrefix, i);
    int valueLen = formatIndexed(value, sizeof(value), "value-", sequence);
    int matched = 0;
    actual[0] = '\0';
    if (keyLen >= 0 && valueLen >= 0)
      matched = i % 3 == 2
          ? verifyMissingOnce(fd, key, (size_t)keyLen,
                              actual, sizeof(actual))
          : verifyValueOnce(fd, key, (size_t)keyLen, value, (size_t)valueLen,
                            actual, sizeof(actual));
    if (matched != 1) {
      if (keyLen < 0 || valueLen < 0) {
        setDetail(expected, sizeof(expected), "合法的普通 key/value");
        setDetail(actual, sizeof(actual), "测试数据格式化失败");
      } else if (i % 3 == 2) {
        setDetail(expected, sizeof(expected),
                  "key 不存在（GET 返回 Null Bulk String 或 \"-1\"）");
      } else {
        describeBytes(value, (size_t)valueLen, expected, sizeof(expected));
      }
    }
    if (!recordCheck(result, key, matched, false, slaveLabel, phase->name,
                     expected, actual, errors)) {
      ioFailed = 1;
      goto done;
    }
  }
  for (size_t i = 0; i < mixedCount; i++) {
    size_t sequence = lastSequence(phase->mixedCompleted, mixedCapacity(), i);
    char valuePrefix[40];
    snprintf(valuePrefix, sizeof(valuePrefix), "mixed-%zu-", sequence);
    actual[0] = '\0';
    int matched = verifyMixedValue(fd, phase->mixedPrefix, valuePrefix, i,
                                    phase->largeMask[i], mixedSeed(phase, sequence),
                                    key, value, largeValue,
                                    expected, sizeof(expected),
                                    actual, sizeof(actual));
    if (!recordCheck(result, key, matched, phase->largeMask[i], slaveLabel,
                     phase->name, expected, actual, errors)) {
      ioFailed = 1;
      goto done;
    }
  }

done:
  result->passed = result->hits == result->expected &&
                   result->largeHits == result->largeExpected && !ioFailed;
  if (!result->passed)
    reportError(errors,
                "%s %s 汇总：预期全部 %zu 项一致（大 Value %zu 项）；"
                "实际检查 %zu 项，通过 %zu 项（大 Value %zu 项），不符 %zu 项，"
                "首个失败 key=%s；最多详细列出前 %d 项%s",
                slaveLabel, phase->name, result->expected,
                result->largeExpected, result->checked, result->hits,
                result->largeHits, result->mismatchCount,
                result->firstFailedKey, SYNC_VERIFY_FAILURE_DETAILS,
                ioFailed ? "；GET 通信失败，后续未检查" : "");
}

// 每一步结束后先等待该步标记，再验证冻结的期望数据；第二步不会掩盖第一步结果。
static int verifyPhase(int masterFd, SlaveSwitchArg *args, size_t slaveCount,
                        const PhaseStat *phase, size_t fullCount,
                        char *largeValue, PhaseVerify (*results)[2], size_t step,
                        ErrorReport *errors) {
  char marker[SYNC_KEY_BUFFER_SIZE];
  snprintf(marker, sizeof(marker), "%sEND", phase->keyPrefix);
  char actual[SYNC_DETAIL_SIZE] = {};
  if (sendOne(masterFd, SetType, marker, strlen(marker), "ready", 5,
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
                                         marker, markerReady, errors);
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
    int fd = creatConnectedFd(args[i].slaveAddr);
    if (fd == -1) {
      char step[SYNC_DETAIL_SIZE];
      snprintf(step, sizeof(step), "%s %s：开始逐项校验",
               slaveLabel, phase->name);
      reportObserved(errors, step, "可连接从机并读取数据", "连接从机失败");
      allPassed = 0;
      continue;
    }
    verifyPhaseData(fd, phase, fullCount, largeValue, &results[i][step],
                    slaveLabel, errors);
    if (!results[i][step].passed)
      allPassed = 0;
    close(fd);
  }
  free(markerReady);
  if (markerResult < 0)
    return -1;
  return allPassed;
}

static int largeCoverageOK(const PhaseStat *phase, ErrorReport *errors) {
  if (SYNC_LARGE_VALUE_TEST_ENABLED && SYNC_LARGE_VALUE_PERCENT > 0 &&
      phase->largeWrites == 0) {
    reportObserved(errors, phase->name, "本阶段至少成功写入一条大 Value",
                   "大 Value 成功写入 0 条；可增加切换前 fullCount");
    return 0;
  }
  return 1;
}

void syncTest(struct sockaddr_in *masterAddr, struct sockaddr_in *slaveAddrs,
              size_t slaveCount, size_t fullCount, size_t incrCount,
              size_t steadyCount) {
  ErrorReport errors = {};
  if (masterAddr == NULL || slaveAddrs == NULL || slaveCount == 0 ||
      incrCount == 0 || steadyCount == 0) {
    reportObserved(&errors, "参数检查",
                   "主从地址有效，slaveCount/incrCount/steadyCount 均大于 0",
                   "存在空地址或计数为 0");
    printf("最终结果：失败\n");
    printErrorReport(&errors);
    return;
  }

  int masterFd = creatConnectedFd(masterAddr);
  if (masterFd == -1) {
    reportObserved(&errors, "准备阶段：连接主机", "TCP 连接成功",
                   "连接失败");
    printf("最终结果：失败\n");
    printErrorReport(&errors);
    return;
  }
  PhaseStat phases[2] = {
      {.name = "切换期间同步", .keyPrefix = "SWITCH_", .mixedPrefix = "SWITCH_MIX_",
       .seed = SYNC_LARGE_VALUE_RANDOM_SEED ^ 0x2468ACE0U, .slots = incrCount},
      {.name = "正式同步", .keyPrefix = "LIVE_", .mixedPrefix = "LIVE_MIX_",
       .seed = SYNC_LARGE_VALUE_RANDOM_SEED ^ 0x89ABCDEFU, .slots = steadyCount},
  };
  pthread_t *tids = NULL;
  bool *threadStarted = NULL;
  SlaveSwitchArg *args = NULL;
  PhaseVerify (*results)[2] = NULL;
  char *largeValue = NULL;
  int threadsJoined = 0;
  int prepared = 0;

  printf("准备：清空主从数据，写入 %zu 条初始数据\n", fullCount);
  char actual[SYNC_DETAIL_SIZE] = {};
  if (flushConnectedNode(masterFd, actual, sizeof(actual)) != 0) {
    reportObserved(&errors, "准备阶段：主机清理",
                   "FLUSHALL 返回 OK，DBSIZE 返回 0", actual);
    goto cleanup;
  }
  if (flushSlavesRequired(slaveAddrs, slaveCount, &errors) != 0)
    goto cleanup;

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
  if (SYNC_LARGE_VALUE_TEST_ENABLED && SYNC_LARGE_VALUE_PERCENT > 0) {
    largeValue = malloc(SYNC_LARGE_VALUE_MAX_SIZE);
    if (largeValue == NULL) {
      reportObserved(&errors, "准备阶段：创建大 Value 缓冲区",
                     "可分配 2 MiB 缓冲区", "内存分配失败");
      goto cleanup;
    }
  }
  for (size_t step = 0; step < 2; step++) {
    if (mixedCapacity() != 0)
      buildLargeValueMask(phases[step].largeMask, mixedCapacity(), phases[step].seed);
  }
  printf("混合样本：每步 %zu 个 key，大 Value 占样本 %u%%，大小 %u–%u MiB\n",
         mixedCapacity(), SYNC_LARGE_VALUE_TEST_ENABLED ? SYNC_LARGE_VALUE_PERCENT : 0,
         SYNC_LARGE_VALUE_MIN_SIZE / (1024U * 1024U),
         SYNC_LARGE_VALUE_MAX_SIZE / (1024U * 1024U));

  for (size_t i = 0; i < fullCount; i++) {
    char key[SYNC_KEY_BUFFER_SIZE], value[SYNC_VALUE_BUFFER_SIZE];
    int keyLen = formatIndexed(key, sizeof(key), "FULL_", i);
    int valueLen = formatIndexed(value, sizeof(value), "full-value-", i);
    actual[0] = '\0';
    if (keyLen < 0 || valueLen < 0 ||
        sendOne(masterFd, SetType, key, (size_t)keyLen,
                value, (size_t)valueLen, actual, sizeof(actual)) != 0) {
      char step[SYNC_DETAIL_SIZE];
      snprintf(step, sizeof(step), "准备阶段：写入 FULL_%zu", i);
      reportObserved(&errors, step, "SET 返回简单字符串 \"OK\"",
                     keyLen < 0 || valueLen < 0
                         ? "测试数据格式化失败" : actual);
      goto cleanup;
    }
  }
  prepared = 1;

  printf("[1] 切换期间持续写入（普通 key 池 %zu），所有从机结束切换后核验\n",
         incrCount);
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
    if (mixedCapacity() != 0 && !allSwitchCompleted(args, slaveCount)) {
      writeResult = writeMixed(masterFd, &phases[0], largeValue, true, &errors);
      if (writeResult > 0) {
        flowLimited = true;
        continue;
      }
      if (writeResult < 0) {
        writesOK = 0;
        break;
      }
    }
  }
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
  int largeCovered = largeCoverageOK(&phases[0], &errors);
  int verified = verifyPhase(masterFd, args, slaveCount, &phases[0], fullCount,
                             largeValue, results, 0, &errors);
  phases[0].passed = switchesOK && covered && largeCovered && verified == 1;
  if (verified < 0)
    goto cleanup;
  if (!switchesOK) {
    reportError(&errors, "正式同步未执行：存在主从关系建立失败的节点");
    goto cleanup;
  }

  printf("[2] 主从关系建立后执行 %zu 次业务操作，穿插混合样本并核验\n",
         steadyCount);
  phases[1].started = 1;
  size_t rounds = steadyCount > mixedCapacity() ? steadyCount : mixedCapacity();
  for (size_t i = 0; i < rounds; i++) {
    if (i < steadyCount &&
        writeOrdinary(masterFd, &phases[1], false, &errors) != 0)
      goto cleanup;
    if (i < mixedCapacity() &&
        writeMixed(masterFd, &phases[1], largeValue, false, &errors) != 0)
      goto cleanup;
  }
  verified = verifyPhase(masterFd, args, slaveCount, &phases[1], 0,
                          largeValue, results, 1, &errors);
  phases[1].passed = verified == 1 && largeCoverageOK(&phases[1], &errors);

cleanup:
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
  close(masterFd);
  int restored = restoreEnvironment(masterAddr, slaveAddrs, slaveCount, &errors) == 0;

  printf("\n========== 主从同步测试报告 ==========\n");
  if (phases[0].started)
    printf("切换期流量控制：%s；估算写入 %zu/%u 字节%s\n",
           flowLimited ? "下次写入将超限，已停写并继续等待切换" : "未触发停写",
           phases[0].sentBytes, SYNC_TRANSITION_MAX_BYTES,
           flowLimited ? "（限额本身不判定失败）" : "");
  for (size_t step = 0; step < 2; step++) {
    const PhaseStat *phase = &phases[step];
    printf("%s：%s；业务完成 %zu，混合写入 %zu（大 Value %zu）\n",
           phase->name, !phase->started ? "未执行" : phase->passed ? "通过" : "失败",
           phase->completed, phase->mixedCompleted, phase->largeWrites);
  }
  if (results != NULL) {
    for (size_t i = 0; i < slaveCount; i++) {
      char slaveLabel[64];
      formatSlaveLabel(slaveLabel, sizeof(slaveLabel), i + 1, &slaveAddrs[i]);
      const char *switchStatus = threadStarted == NULL || !threadStarted[i]
          ? "未开始" : args[i].ok ? "成功" : "失败";
      printf("%s：切换 %s；", slaveLabel, switchStatus);
      for (size_t step = 0; step < 2; step++) {
        PhaseVerify *result = &results[i][step];
        if (!result->started)
          printf("步骤%zu 未核验%s", step + 1, step == 0 ? "；" : "\n");
        else
          printf("步骤%zu %zu/%zu（大 Value %zu/%zu）%s", step + 1,
                 result->hits, result->expected, result->largeHits,
                 result->largeExpected, step == 0 ? "；" : "\n");
      }
    }
  }
  printf("环境恢复：%s\n", restored ? "成功" : "失败");
  printf("最终结果：%s\n",
         prepared && phases[0].passed && phases[1].passed && restored ? "通过" : "失败");
  printErrorReport(&errors);
  free(tids);
  free(threadStarted);
  free(args);
  free(results);
  free(largeValue);
}
