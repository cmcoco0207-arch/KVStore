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
#define SYNC_LARGE_VALUE_TEST_ENABLED 1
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
#define SYNC_ERROR_TEXT_SIZE 192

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
  const char *failureReason;
} SlaveSwitchArg;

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
    if (ret <= 0)
      return -1;
    if (pfd.revents & (POLLERR | POLLNVAL))
      return -1;
    if (pfd.revents & events)
      return 0;
    if (pfd.revents & POLLHUP)
      return -1;
  }
}

static int sendMessageWithTimeout(int fd, const CharP *msg, int timeoutMs) {
  size_t pos = 0;
  uint64_t deadline = monotonicMs() + (uint64_t)timeoutMs;

  while (pos < msg->len) {
    uint64_t now = monotonicMs();
    if (now >= deadline)
      return -1;

    int remaining = (int)(deadline - now);
    if (waitFd(fd, POLLOUT, remaining) != 0)
      return -1;

    ssize_t ret = send(fd, msg->data + pos, msg->len - pos, MSG_NOSIGNAL);
    if (ret > 0) {
      pos += (size_t)ret;
      continue;
    }
    if (ret < 0 && (errno == EINTR || errno == EAGAIN ||
                    errno == EWOULDBLOCK))
      continue;
    return -1;
  }

  return 0;
}

static int sendCommandOnly(int fd, CMD *cmd, int timeoutMs) {
  CharP msg = cmdToRespMsg(cmd, 1);
  if (msg.data == NULL)
    return -1;

  int ret = sendMessageWithTimeout(fd, &msg, timeoutMs);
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

static int recvOneWithTimeout(int fd, Resp *outResp, int timeoutMs) {
  CharP recvBuffer = {};
  size_t recvCapacity = 0;
  uint64_t deadline = monotonicMs() + (uint64_t)timeoutMs;
  memset(outResp, 0, sizeof(*outResp));

  while (1) {
    uint64_t now = monotonicMs();
    if (now >= deadline) {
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
      free(recvBuffer.data);
      return -1;
    }
    if (pollRet == 0) {
      free(recvBuffer.data);
      return -2;
    }

    if (pfd.revents & POLLIN) {
      char temp[4096];
      ssize_t recvRet = recv(fd, temp, sizeof(temp), 0);
      if (recvRet > 0) {
        if (appendRecvChunk(&recvBuffer, &recvCapacity, temp,
                            (size_t)recvRet) != 0) {
          free(recvBuffer.data);
          return -1;
        }

        size_t usedLen = 0;
        if (analysisResp(recvBuffer.data, recvBuffer.len, outResp,
                         &usedLen) == 0) {
          copyRespData(outResp);
          free(recvBuffer.data);
          return 0;
        }
        continue;
      }
      if (recvRet == 0) {
        free(recvBuffer.data);
        return -3;
      }
      if (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK)
        continue;
      free(recvBuffer.data);
      return -1;
    }

    if (pfd.revents & (POLLHUP | POLLERR | POLLNVAL)) {
      free(recvBuffer.data);
      return pfd.revents & POLLHUP ? -3 : -1;
    }
  }
}

static int sendRecvOne(int fd, CMD *cmd, Resp *outResp, int timeoutMs) {
  if (sendCommandOnly(fd, cmd, timeoutMs) != 0)
    return -1;
  return recvOneWithTimeout(fd, outResp, timeoutMs);
}

static int isOK(const Resp *resp) {
  return resp->type == eString && resp->data.strData.dataLen == 2 &&
         resp->data.strData.data != NULL &&
         memcmp(resp->data.strData.data, "OK", 2) == 0;
}

static int sendOneWithTimeout(int fd, CMDType type, const char *key,
                              size_t keyLen, const char *value,
                              size_t valueLen, int timeoutMs) {
  CMD cmd = {};
  cmd.type = type;
  cmd.key.data = (char *)key;
  cmd.key.len = keyLen;
  if (value != NULL) {
    cmd.value.data = (char *)value;
    cmd.value.len = valueLen;
  }

  Resp resp = {};
  if (sendRecvOne(fd, &cmd, &resp, timeoutMs) != 0)
    return -1;

  int ok = validateResp(&cmd, &resp);
  freeResp(&resp, 1);
  return ok ? 0 : -1;
}

static int sendOne(int fd, CMDType type, const char *key, size_t keyLen,
                   const char *value, size_t valueLen) {
  return sendOneWithTimeout(fd, type, key, keyLen, value, valueLen,
                            SYNC_IO_TIMEOUT_MS);
}

static int sendSimpleOK(int fd, CMDType type) {
  CMD cmd = {};
  cmd.type = type;

  Resp resp = {};
  if (sendRecvOne(fd, &cmd, &resp, SYNC_IO_TIMEOUT_MS) != 0)
    return -1;

  int ok = isOK(&resp);
  freeResp(&resp, 1);
  return ok ? 0 : -1;
}

static int sendReplicaOfNoOne(int fd) {
  static const char no[] = "NO";
  static const char one[] = "ONE";

  CMD cmd = {};
  cmd.type = ReplicaOfType;
  cmd.key.data = (char *)no;
  cmd.key.len = sizeof(no) - 1;
  cmd.value.data = (char *)one;
  cmd.value.len = sizeof(one) - 1;

  Resp resp = {};
  if (sendRecvOne(fd, &cmd, &resp, SYNC_SWITCH_TIMEOUT_MS) != 0)
    return -1;

  int ok = isOK(&resp);
  freeResp(&resp, 1);
  return ok ? 0 : -1;
}

static int queryDBSize(int fd, int *size) {
  CMD cmd = {};
  cmd.type = DBSizeType;

  Resp resp = {};
  if (sendRecvOne(fd, &cmd, &resp, SYNC_IO_TIMEOUT_MS) != 0)
    return -1;

  int ok = resp.type == eIntegers;
  if (ok)
    *size = resp.data.intData.value;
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
                                      int timeoutMs) {
  CMD cmd = {};
  cmd.type = GetType;
  cmd.key.data = (char *)key;
  cmd.key.len = keyLen;

  Resp resp = {};
  if (sendRecvOne(fd, &cmd, &resp, timeoutMs) != 0)
    return -1;

  int matched = respMatchesValue(&resp, value, valueLen);
  freeResp(&resp, 1);
  return matched;
}

static int verifyValueOnce(int fd, const char *key, size_t keyLen,
                           const char *value, size_t valueLen) {
  return verifyValueOnceWithTimeout(fd, key, keyLen, value, valueLen,
                                    SYNC_VERIFY_IO_TIMEOUT_MS);
}

static int waitForPhaseMarkers(SlaveSwitchArg *args, size_t slaveCount,
                               const char *phaseName, const char *marker,
                               bool *ready, ErrorReport *errors) {
  int *fds = (int *)malloc(slaveCount * sizeof(*fds));
  if (fds == NULL) {
    reportError(errors, "%s：分配同步标记等待状态失败", phaseName);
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
      if (fds[i] == -1)
        continue;

      int matched = verifyValueOnceWithTimeout(
          fds[i], marker, strlen(marker), "ready", 5,
          SYNC_VERIFY_IO_TIMEOUT_MS);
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
    if (args[i].ok && !ready[i])
      reportError(errors, "从机 %zu %s：%d ms 内未收到同步标记 %s",
                  i + 1, phaseName, SYNC_MARKER_TIMEOUT_MS, marker);
  }
  free(fds);
  return pending == 0 ? 0 : 1;
}

static int verifyMixedValue(int fd, const char *keyPrefix,
                            const char *smallValuePrefix, size_t index,
                            bool isLarge, uint32_t phaseSeed, char *keyBuffer,
                            char *smallValueBuffer, char *largeValueBuffer) {
  size_t keyLen = 0;
  size_t valueLen = 0;
  const char *valueData = NULL;
  if (prepareMixedValue(keyPrefix, smallValuePrefix, index, isLarge,
                        phaseSeed, keyBuffer, smallValueBuffer,
                        largeValueBuffer, &keyLen, &valueData,
                        &valueLen) != 0)
    return 0;

  int timeoutMs =
      isLarge ? SYNC_LARGE_IO_TIMEOUT_MS : SYNC_VERIFY_IO_TIMEOUT_MS;
  return verifyValueOnceWithTimeout(fd, keyBuffer, keyLen, valueData,
                                    valueLen, timeoutMs);
}

static int verifyMissingOnce(int fd, const char *key, size_t keyLen) {
  CMD cmd = {};
  cmd.type = GetType;
  cmd.key.data = (char *)key;
  cmd.key.len = keyLen;

  Resp resp = {};
  if (sendRecvOne(fd, &cmd, &resp, SYNC_VERIFY_IO_TIMEOUT_MS) != 0)
    return -1;

  int missing = respIsMissing(&resp);
  freeResp(&resp, 1);
  return missing;
}

static void *slaveSwitchThread(void *arg) {
  SlaveSwitchArg *switchArg = (SlaveSwitchArg *)arg;
  switchArg->ok = 0;
  switchArg->sfd = creatConnectedFd(switchArg->slaveAddr);
  if (switchArg->sfd == -1) {
    switchArg->failureReason = "连接从机失败";
    atomic_store(&switchArg->completed, true);
    return NULL;
  }

  char masterIp[INET_ADDRSTRLEN] = {};
  if (inet_ntop(AF_INET, &switchArg->masterAddr->sin_addr, masterIp,
                sizeof(masterIp)) == NULL) {
    switchArg->failureReason = "主机 IP 转换失败";
    atomic_store(&switchArg->completed, true);
    return NULL;
  }

  char masterPort[16] = {};
  int portLen = snprintf(masterPort, sizeof(masterPort), "%d",
                         ntohs(switchArg->masterAddr->sin_port));
  if (portLen <= 0 || (size_t)portLen >= sizeof(masterPort)) {
    switchArg->failureReason = "主机端口格式化失败";
    atomic_store(&switchArg->completed, true);
    return NULL;
  }

  CMD replicaOf = {};
  replicaOf.type = ReplicaOfType;
  replicaOf.key.data = masterIp;
  replicaOf.key.len = strlen(masterIp);
  replicaOf.value.data = masterPort;
  replicaOf.value.len = (size_t)portLen;

  if (sendCommandOnly(switchArg->sfd, &replicaOf, SYNC_IO_TIMEOUT_MS) != 0) {
    switchArg->failureReason = "REPLICAOF 发送失败或超时";
    atomic_store(&switchArg->completed, true);
    return NULL;
  }

  Resp resp = {};
  int recvResult = recvOneWithTimeout(switchArg->sfd, &resp,
                                      SYNC_SWITCH_TIMEOUT_MS);
  if (recvResult == 0) {
    switchArg->ok = isOK(&resp);
    if (!switchArg->ok)
      switchArg->failureReason = "REPLICAOF 返回非 OK 响应";
    freeResp(&resp, 1);
  } else if (recvResult == -2) {
    switchArg->failureReason = "等待 REPLICAOF 回复超时";
  } else if (recvResult == -3) {
    switchArg->failureReason = "等待 REPLICAOF 回复时连接关闭";
  } else {
    switchArg->failureReason = "接收或解析 REPLICAOF 回复失败";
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

static int flushConnectedNode(int fd) {
  if (sendSimpleOK(fd, FlushAllType) != 0)
    return -1;

  int size = -1;
  if (queryDBSize(fd, &size) != 0 || size != 0)
    return -1;
  return 0;
}

static int flushSlavesRequired(struct sockaddr_in *slaveAddrs,
                               size_t slaveCount, ErrorReport *errors) {
  int allCleaned = 1;
  for (size_t i = 0; i < slaveCount; i++) {
    int fd = creatConnectedFd(&slaveAddrs[i]);
    if (fd == -1) {
      printf("    无法连接从机 %zu 进行测试前清理\n", i + 1);
      reportError(errors, "准备阶段：无法连接从机 %zu 进行清理", i + 1);
      allCleaned = 0;
      continue;
    }

    if (flushConnectedNode(fd) != 0) {
      printf("    从机 %zu 测试前清理失败\n", i + 1);
      reportError(errors, "准备阶段：从机 %zu 清理失败（FLUSHALL 或 DBSIZE）",
                  i + 1);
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
    int fd = creatConnectedFd(&slaveAddrs[i]);
    if (fd == -1) {
      reportError(errors, "环境恢复：从机 %zu 连接失败", i + 1);
      ok = 0;
      continue;
    }
    if (sendReplicaOfNoOne(fd) != 0) {
      reportError(errors, "环境恢复：从机 %zu 执行 REPLICAOF NO ONE 失败", i + 1);
      ok = 0;
      // 回复不确定时重新连接，避免把迟到的回复当作 FLUSHALL 的回复。
      close(fd);
      fd = creatConnectedFd(&slaveAddrs[i]);
    }
    if (fd == -1 || flushConnectedNode(fd) != 0) {
      reportError(errors, "环境恢复：从机 %zu 清理失败", i + 1);
      ok = 0;
    }
    if (fd != -1)
      close(fd);
  }

  int fd = creatConnectedFd(masterAddr);
  if (fd == -1 || flushConnectedNode(fd) != 0) {
    reportError(errors, "环境恢复：主机清理失败");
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
                             bool limitBytes, ErrorReport *errors) {
  // 保守计入 RESP 开销。循环 key 限制数据库体积，此上限限制切换期累计流量。
  size_t bytes = keyLen + valueLen + 128;
  if (limitBytes &&
      (bytes > SYNC_TRANSITION_MAX_BYTES ||
       phase->sentBytes > SYNC_TRANSITION_MAX_BYTES - bytes)) {
    reportError(errors, "%s：切换尚未结束，累计写入达到 %u MiB 限额，停止测试",
                phase->name, SYNC_TRANSITION_MAX_BYTES / (1024U * 1024U));
    return -1;
  }
  phase->sentBytes += bytes;
  int timeout = isLarge ? SYNC_LARGE_IO_TIMEOUT_MS : SYNC_IO_TIMEOUT_MS;
  if (sendOneWithTimeout(fd, type, key, keyLen, value, valueLen, timeout) != 0) {
    reportError(errors, "%s：%s key=%.*s 失败（发送、回复超时或响应异常）",
                phase->name, type == DelType ? "DEL" : "SET",
                (int)keyLen, key);
    return -1;
  }
  return 0;
}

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
    reportError(errors, "%s：普通 key/value 格式化失败", phase->name);
    return -1;
  }

  if (slot % 3 != 0 &&
      sendPhaseCommand(fd, phase, SetType, key, (size_t)keyLen,
                       "old", 3, false, limitBytes, errors) != 0)
    return -1;
  CMDType type = slot % 3 == 2 ? DelType : SetType;
  if (sendPhaseCommand(fd, phase, type, key, (size_t)keyLen,
                       type == DelType ? NULL : value,
                       type == DelType ? 0 : (size_t)valueLen,
                       false, limitBytes, errors) != 0)
    return -1;
  phase->completed++;
  return 0;
}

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
    reportError(errors, "%s：混合 key/value 格式化失败", phase->name);
    return -1;
  }
  if (sendPhaseCommand(fd, phase, SetType, key, keyLen, valueData, valueLen,
                       isLarge, limitBytes, errors) != 0)
    return -1;
  phase->mixedCompleted++;
  if (isLarge)
    phase->largeWrites++;
  return 0;
}

static int recordCheck(PhaseVerify *result, const char *key, int matched,
                        bool isLarge) {
  result->checked++;
  if (matched == 1) {
    result->hits++;
    if (isLarge)
      result->largeHits++;
  } else if (result->firstFailedKey[0] == '\0') {
    snprintf(result->firstFailedKey, sizeof(result->firstFailedKey), "%s", key);
  }
  return matched >= 0; // 连接失败/超时后停止读，避免迟到回复与后续 GET 错位。
}

static void verifyPhaseData(int fd, const PhaseStat *phase, size_t fullCount,
                            char *largeValue, PhaseVerify *result,
                            size_t slaveNumber, ErrorReport *errors) {
  size_t normalCount = touchedSlots(phase->completed, phase->slots);
  size_t mixedCount = touchedSlots(phase->mixedCompleted, mixedCapacity());
  result->started = 1;
  result->expected = fullCount + normalCount + mixedCount;
  for (size_t i = 0; i < mixedCount; i++)
    result->largeExpected += phase->largeMask[i] ? 1 : 0;

  char key[SYNC_KEY_BUFFER_SIZE] = {};
  char value[SYNC_VALUE_BUFFER_SIZE] = {};
  int ioFailed = 0;
  for (size_t i = 0; i < fullCount; i++) {
    int keyLen = formatIndexed(key, sizeof(key), "FULL_", i);
    int valueLen = formatIndexed(value, sizeof(value), "full-value-", i);
    int matched = keyLen >= 0 && valueLen >= 0
        ? verifyValueOnce(fd, key, (size_t)keyLen, value, (size_t)valueLen) : 0;
    if (!recordCheck(result, key, matched, false)) {
      ioFailed = 1;
      goto done;
    }
  }
  for (size_t i = 0; i < normalCount; i++) {
    size_t sequence = lastSequence(phase->completed, phase->slots, i);
    int keyLen = formatIndexed(key, sizeof(key), phase->keyPrefix, i);
    int valueLen = formatIndexed(value, sizeof(value), "value-", sequence);
    int matched = 0;
    if (keyLen >= 0 && valueLen >= 0)
      matched = i % 3 == 2
          ? verifyMissingOnce(fd, key, (size_t)keyLen)
          : verifyValueOnce(fd, key, (size_t)keyLen, value, (size_t)valueLen);
    if (!recordCheck(result, key, matched, false)) {
      ioFailed = 1;
      goto done;
    }
  }
  for (size_t i = 0; i < mixedCount; i++) {
    size_t sequence = lastSequence(phase->mixedCompleted, mixedCapacity(), i);
    char valuePrefix[40];
    snprintf(valuePrefix, sizeof(valuePrefix), "mixed-%zu-", sequence);
    int matched = verifyMixedValue(fd, phase->mixedPrefix, valuePrefix, i,
                                    phase->largeMask[i], mixedSeed(phase, sequence),
                                    key, value, largeValue);
    if (!recordCheck(result, key, matched, phase->largeMask[i])) {
      ioFailed = 1;
      goto done;
    }
  }

done:
  result->passed = result->hits == result->expected &&
                   result->largeHits == result->largeExpected && !ioFailed;
  if (!result->passed)
    reportError(errors, "从机 %zu %s：校验 %zu/%zu，通过 %zu，首个失败 key=%s%s",
                slaveNumber, phase->name, result->checked, result->expected,
                result->hits, result->firstFailedKey,
                ioFailed ? "（GET 通信失败，停止后续校验）" : "（数据不符）");
}

// 每一步结束后先等待该步标记，再验证冻结的期望数据；第二步不会掩盖第一步结果。
static int verifyPhase(int masterFd, SlaveSwitchArg *args, size_t slaveCount,
                        const PhaseStat *phase, size_t fullCount,
                        char *largeValue, PhaseVerify (*results)[2], size_t step,
                        ErrorReport *errors) {
  char marker[SYNC_KEY_BUFFER_SIZE];
  snprintf(marker, sizeof(marker), "%sEND", phase->keyPrefix);
  if (sendOne(masterFd, SetType, marker, strlen(marker), "ready", 5) != 0) {
    reportError(errors, "%s：同步结束标记写入失败", phase->name);
    return -1;
  }

  bool *markerReady = (bool *)calloc(slaveCount, sizeof(*markerReady));
  if (markerReady == NULL) {
    reportError(errors, "%s：分配同步标记状态失败", phase->name);
    return -1;
  }

  int allPassed = 1;
  int markerResult = waitForPhaseMarkers(args, slaveCount, phase->name,
                                         marker, markerReady, errors);
  if (markerResult != 0)
    allPassed = 0;
  for (size_t i = 0; i < slaveCount; i++) {
    if (!args[i].ok) {
      allPassed = 0;
      continue;
    }
    if (!markerReady[i])
      continue;
    int fd = creatConnectedFd(args[i].slaveAddr);
    if (fd == -1) {
      reportError(errors, "从机 %zu %s：校验连接失败", i + 1, phase->name);
      allPassed = 0;
      continue;
    }
    verifyPhaseData(fd, phase, fullCount, largeValue, &results[i][step],
                    i + 1, errors);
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
    reportError(errors, "%s：本轮未覆盖大 Value，可增加切换前 fullCount",
                phase->name);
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
    reportError(&errors, "参数无效：地址不能为空，slaveCount/incrCount/steadyCount 必须大于 0");
    printf("最终结果：失败\n");
    printErrorReport(&errors);
    return;
  }

  int masterFd = creatConnectedFd(masterAddr);
  if (masterFd == -1) {
    reportError(&errors, "准备阶段：连接主机失败");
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
  if (flushConnectedNode(masterFd) != 0) {
    reportError(&errors, "准备阶段：主机清理失败");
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
    reportError(&errors, "准备阶段：测试状态内存分配失败");
    goto cleanup;
  }
  if (SYNC_LARGE_VALUE_TEST_ENABLED && SYNC_LARGE_VALUE_PERCENT > 0) {
    largeValue = malloc(SYNC_LARGE_VALUE_MAX_SIZE);
    if (largeValue == NULL) {
      reportError(&errors, "准备阶段：大 Value 缓冲区分配失败");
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
    if (keyLen < 0 || valueLen < 0 ||
        sendOne(masterFd, SetType, key, (size_t)keyLen,
                value, (size_t)valueLen) != 0) {
      reportError(&errors, "准备阶段：初始数据 FULL_%zu 写入失败", i);
      goto cleanup;
    }
  }
  prepared = 1;

  printf("[1] 切换期间持续写入（普通 key 池 %zu），所有从机结束切换后核验\n",
         incrCount);
  phases[0].started = 1;
  for (size_t i = 0; i < slaveCount; i++) {
    args[i].slaveAddr = &slaveAddrs[i];
    args[i].masterAddr = masterAddr;
    atomic_init(&args[i].completed, false);
    int err = pthread_create(&tids[i], NULL, slaveSwitchThread, &args[i]);
    if (err != 0) {
      reportError(&errors, "从机 %zu：切换线程创建失败：%s", i + 1, strerror(err));
      atomic_store(&args[i].completed, true);
    } else {
      threadStarted[i] = true;
    }
  }

  int writesOK = 1;
  uint64_t deadline = monotonicMs() + SYNC_SWITCH_TIMEOUT_MS;
  while (!allSwitchCompleted(args, slaveCount)) {
    if (monotonicMs() >= deadline) {
      reportError(&errors, "切换期间同步：持续写入达到 %d ms 时限", SYNC_SWITCH_TIMEOUT_MS);
      writesOK = 0;
      break;
    }
    if (writeOrdinary(masterFd, &phases[0], true, &errors) != 0) {
      writesOK = 0;
      break;
    }
    if (mixedCapacity() != 0 && !allSwitchCompleted(args, slaveCount) &&
        writeMixed(masterFd, &phases[0], largeValue, true, &errors) != 0) {
      writesOK = 0;
      break;
    }
  }
  for (size_t i = 0; i < slaveCount; i++) {
    if (threadStarted[i])
      pthread_join(tids[i], NULL);
  }
  threadsJoined = 1;

  int switchesOK = 1;
  for (size_t i = 0; i < slaveCount; i++) {
    if (!args[i].ok) {
      switchesOK = 0;
      if (threadStarted[i])
        reportError(&errors, "从机 %zu 切换失败：%s", i + 1,
                    args[i].failureReason != NULL ? args[i].failureReason : "未知原因");
    }
    if (args[i].sfd != -1) {
      close(args[i].sfd);
      args[i].sfd = -1;
    }
  }
  if (!writesOK) {
    reportError(&errors, "写入已中止，跳过后续数据校验和正式同步测试");
    goto cleanup;
  }
  int covered = phases[0].completed != 0;
  if (!covered)
    reportError(&errors, "切换期间同步：未能在切换结束前执行写入，本轮未覆盖该步骤");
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
  for (size_t step = 0; step < 2; step++) {
    const PhaseStat *phase = &phases[step];
    printf("%s：%s；业务完成 %zu，混合写入 %zu（大 Value %zu）\n",
           phase->name, !phase->started ? "未执行" : phase->passed ? "通过" : "失败",
           phase->completed, phase->mixedCompleted, phase->largeWrites);
  }
  if (results != NULL) {
    for (size_t i = 0; i < slaveCount; i++) {
      char ip[INET_ADDRSTRLEN] = {};
      inet_ntop(AF_INET, &slaveAddrs[i].sin_addr, ip, sizeof(ip));
      printf("从机 %zu (%s:%u)：", i + 1, ip, (unsigned)ntohs(slaveAddrs[i].sin_port));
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
