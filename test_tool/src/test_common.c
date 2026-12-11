#include "../include/test_common.h"

#include <assert.h>
#include <poll.h>
#include <limits.h>
#include <netinet/tcp.h>
#include <time.h>

/* -------- 命令字符串（仅 cmdToRespMsg 内部使用） -------- */
static char *GET      = "GET";
static char *SET      = "SET";
static char *DEL      = "DEL";
static char *DBSIZE   = "DBSIZE";
static char *SHUTDOWN = "SHUTDOWN";
static char *CLOSEAOF = "CLOSEAOF";
static char *RUNAOF   = "RUNAOF";
static char *REPLICAOF = "REPLICAOF";
static char *FLUSHALL = "FLUSHALL";

/* -------- char_to_hex_alloc -------- */
char *char_to_hex_alloc(const char *in_data, size_t in_len, int uppercase) {
  if (!in_data)
    return NULL;

  char *out_hex = (char *)malloc(in_len * 2 + 1);
  if (!out_hex)
    return NULL;

  if (in_len == 0) {
    out_hex[0] = '\0';
    return out_hex;
  }

  const char *hex_chars = uppercase ? "0123456789ABCDEF" : "0123456789abcdef";
  const unsigned char *p_in = (const unsigned char *)in_data;

  for (size_t i = 0; i < in_len; i++) {
    out_hex[i * 2]     = hex_chars[(p_in[i] >> 4) & 0x0F];
    out_hex[i * 2 + 1] = hex_chars[p_in[i] & 0x0F];
  }

  out_hex[in_len * 2] = '\0';
  return out_hex;
}

/* -------- Vector -------- */
int vector_init(Vector_size_t *vec, size_t initial_capacity) {
  if (initial_capacity == 0)
    initial_capacity = 4;
  vec->data = (size_t *)malloc(initial_capacity * sizeof(size_t));
  if (vec->data == NULL)
    return -1;
  vec->size     = 0;
  vec->capacity = initial_capacity;
  return 0;
}

int vector_push_back(Vector_size_t *vec, size_t value) {
  if (vec->size >= vec->capacity) {
    size_t  new_capacity = vec->capacity * 2;
    size_t *new_data     = (size_t *)realloc(vec->data, new_capacity * sizeof(size_t));
    if (new_data == NULL)
      return -1;
    vec->data     = new_data;
    vec->capacity = new_capacity;
  }
  vec->data[vec->size] = value;
  vec->size++;
  return 0;
}

size_t vector_get(const Vector_size_t *vec, size_t index) {
  if (index >= vec->size) {
    fprintf(stderr, "Error: Index out of bounds!\n");
    exit(EXIT_FAILURE);
  }
  return vec->data[index];
}

void vector_set(Vector_size_t *vec, size_t index, size_t value) {
  if (index >= vec->size) {
    fprintf(stderr, "Error: Index out of bounds!\n");
    exit(EXIT_FAILURE);
  }
  vec->data[index] = value;
}

void vector_free(Vector_size_t *vec) {
  if (vec->data != NULL) {
    free(vec->data);
    vec->data = NULL;
  }
  vec->size     = 0;
  vec->capacity = 0;
}

/* -------- generateRandomString -------- */
char *generateRandomString(int min_len, int max_len, int *out_len) {
  if (min_len > max_len)
    return NULL;

  int actual_len = rand() % (max_len - min_len + 1) + min_len;
  *out_len = actual_len;

  char *data = (char *)malloc(actual_len);
  if (data == NULL)
    return NULL;

  const char charset[] = "ABCDEFGHIJKLMNOPQRSTUVWXYZ"
                         "abcdefghijklmnopqrstuvwxyz"
                         "0123456789"
                         "\0\n\t\r\"\\\'!@#$%^&*()";
  int charset_size = sizeof(charset);

  for (int i = 0; i < actual_len; i++)
    data[i] = charset[rand() % charset_size];

  return data;
}

static uint64_t nextPoolRandom(uint64_t *state) {
  *state ^= *state << 13;
  *state ^= *state >> 7;
  *state ^= *state << 17;
  return *state;
}

int testDataPoolInit(TestDataPool *pool, size_t keyCount,
                     size_t valueMinSize, size_t valueMaxSize, uint64_t seed) {
  *pool = (TestDataPool){};
  if (valueMinSize == 0 || valueMinSize > valueMaxSize ||
      valueMaxSize > SIZE_MAX / TEST_VALUE_POOL_SIZE - TEST_VALUE_FRAME_OVERHEAD ||
      keyCount > SIZE_MAX / sizeof(TestKey))
    return -1;
  pool->keyCount = keyCount;
  pool->valueMinSize = valueMinSize;
  pool->valueMaxSize = valueMaxSize;
  pool->keys = malloc((keyCount ? keyCount : 1) * sizeof(TestKey));
  pool->valueData = malloc(TEST_VALUE_POOL_SIZE * (valueMaxSize + TEST_VALUE_FRAME_OVERHEAD));
  if (pool->keys == NULL || pool->valueData == NULL)
    return -1;
  for (size_t i = 0; i < keyCount; i++) {
    TestKey *key = &pool->keys[i];
    int length = snprintf(key->text, sizeof(key->text), "%zu", i);
    if (length <= 0 || (size_t)length >= sizeof(key->text))
      return -1;
    key->len = (size_t)length;
  }
  uint64_t state = seed;
  if (state == 0) {
    struct timespec now;
    if (clock_gettime(CLOCK_REALTIME, &now) != 0) {
      perror("读取 Value 池种子时间戳失败");
      return -1;
    }
    state = (uint64_t)now.tv_sec * UINT64_C(1000000000) + (uint64_t)now.tv_nsec;
    if (state == 0)
      state = 1; // xorshift 的状态必须非零。
  }
  for (size_t i = 0; i < TEST_VALUE_POOL_SIZE; i++) {
    CharP *value = &pool->values[i];
    char *frame = pool->valueData + i * (valueMaxSize + TEST_VALUE_FRAME_OVERHEAD);
    value->len = valueMinSize + nextPoolRandom(&state) % (valueMaxSize - valueMinSize + 1);
    int header = snprintf(frame, TEST_VALUE_FRAME_OVERHEAD - 2, "$%zu\r\n", value->len);
    value->data = frame + header;
    memcpy(value->data + value->len, "\r\n", 2);
    pool->valueFrames[i] = (struct iovec){frame, (size_t)header + value->len + 2};
    for (size_t j = 0; j < value->len; j++)
      value->data[j] = (char)nextPoolRandom(&state);
  }
  return 0;
}

void testDataPoolFree(TestDataPool *pool) {
  free(pool->valueData);
  free(pool->keys);
  *pool = (TestDataPool){};
}

/* -------- 网络工具 -------- */
int sendTo(int fd, CharP *msg) {
  size_t pos = 0;
  while (pos < msg->len) {
    ssize_t res = send(fd, msg->data + pos, msg->len - pos, MSG_NOSIGNAL);
    if (res > 0) {
      pos += (size_t)res;
    } else if (res == 0) {
      return 0;
    } else {
      if (errno == EINTR)
        continue;
      if (errno == EWOULDBLOCK || errno == EAGAIN) {
        struct pollfd pfd = {.fd = fd, .events = POLLOUT};
        int ready;
        do {
          ready = poll(&pfd, 1, 30000);
        } while (ready < 0 && errno == EINTR);
        if (ready > 0)
          continue;
        if (ready == 0)
          errno = ETIMEDOUT;
      }
      return -1;
    }
  }
  return (int)pos;
}

int testConfigureSocket(int fd) {
  int noDelay = 1;
  return setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &noDelay, sizeof(noDelay));
}

int creatConnectedFd(struct sockaddr_in *addr) {
  int fd = socket(AF_INET, SOCK_STREAM, 0);
  if (fd == -1) {
    printf("create fd error\n");
    return -1;
  }

  if (connect(fd, (struct sockaddr *)(addr), sizeof(struct sockaddr_in)) != 0) {
    printf("connect fail\n");
    close(fd);
    return -1;
  }

  int flags = fcntl(fd, F_GETFL, 0);
  if (flags == -1 || testConfigureSocket(fd) != 0) {
    close(fd);
    return -1;
  }

  fcntl(fd, F_SETFL, flags | O_NONBLOCK);
  return fd;
}

void appendChar(CharP *des, CharP *src, int keepSrc) {
  if (src->len == 0 || src->len == (size_t)-1)
    return;

  if (des->len == 0) {
    if (keepSrc == 0) {
      des->data = src->data;
      des->len  = src->len;
      src->len  = 0;
      src->data = NULL;
    } else {
      des->data = (char *)malloc(src->len);
      des->len  = src->len;
      memcpy(des->data, src->data, des->len);
    }
  } else {
    size_t len    = des->len + src->len;
    char  *buffer = (char *)malloc(len);
    memcpy(buffer, des->data, des->len);
    memcpy(buffer + des->len, src->data, src->len);

    if (keepSrc == 0) {
      src->data = NULL;
      src->len  = 0;
    }
    free(des->data);
    des->data = buffer;
    des->len  = len;
  }
}

/* -------- RESP 工具 -------- */
CharP cmdToRespMsg(CMD *cmds, int size) {
  CharP msg = {};
  size_t capacity = 0;
  for (int i = 0; i < size; i++) {
    CMD  *cmd  = cmds + i;
    Resp  resp = {};
    Resp elements[3] = {};
    resp.type  = eArr;

    if (cmd->type == SetType) {
      resp.data.arrData.count    = 3;
      resp.data.arrData.contents = elements;

      Resp *cmdEle   = resp.data.arrData.contents;
      Resp *cmdKey   = resp.data.arrData.contents + 1;
      Resp *cmdValue = resp.data.arrData.contents + 2;

      cmdEle->type                    = eBulkString;
      cmdEle->data.binStrData.data    = SET;
      cmdEle->data.binStrData.dataLen = strlen(SET);

      cmdKey->type                    = eBulkString;
      cmdKey->data.binStrData.data    = cmd->key.data;
      cmdKey->data.binStrData.dataLen = cmd->key.len;

      cmdValue->type                    = eBulkString;
      cmdValue->data.binStrData.data    = cmd->value.data;
      cmdValue->data.binStrData.dataLen = cmd->value.len;

    } else if (cmd->type == ReplicaOfType) {
      resp.data.arrData.count    = 3;
      resp.data.arrData.contents = elements;

      Resp *cmdEle   = resp.data.arrData.contents;
      Resp *cmdKey   = resp.data.arrData.contents + 1;
      Resp *cmdValue = resp.data.arrData.contents + 2;

      cmdEle->type                    = eBulkString;
      cmdEle->data.binStrData.data    = REPLICAOF;
      cmdEle->data.binStrData.dataLen = strlen(REPLICAOF);

      cmdKey->type                    = eBulkString;
      cmdKey->data.binStrData.data    = cmd->key.data;
      cmdKey->data.binStrData.dataLen = cmd->key.len;

      cmdValue->type                    = eBulkString;
      cmdValue->data.binStrData.data    = cmd->value.data;
      cmdValue->data.binStrData.dataLen = cmd->value.len;

    } else if (cmd->type == GetType || cmd->type == DelType) {
      resp.data.arrData.count    = 2;
      resp.data.arrData.contents = elements;

      Resp *cmdEle = resp.data.arrData.contents;
      Resp *cmdKey = resp.data.arrData.contents + 1;

      cmdEle->type = eBulkString;
      if (cmd->type == GetType) {
        cmdEle->data.binStrData.data    = GET;
        cmdEle->data.binStrData.dataLen = strlen(GET);
      } else {
        cmdEle->data.binStrData.data    = DEL;
        cmdEle->data.binStrData.dataLen = strlen(DEL);
      }
      cmdKey->type                    = eBulkString;
      cmdKey->data.binStrData.data    = cmd->key.data;
      cmdKey->data.binStrData.dataLen = cmd->key.len;

    } else if (cmd->type == DBSizeType) {
      resp.data.arrData.count    = 1;
      resp.data.arrData.contents = elements;

      Resp *cmdEle              = resp.data.arrData.contents;
      cmdEle->type              = eString;
      cmdEle->data.strData.data    = DBSIZE;
      cmdEle->data.strData.dataLen = strlen(DBSIZE);

    } else if (cmd->type == ShutdownType) {
      resp.data.arrData.count    = 1;
      resp.data.arrData.contents = elements;

      Resp *cmdEle              = resp.data.arrData.contents;
      cmdEle->type              = eString;
      cmdEle->data.strData.data    = SHUTDOWN;
      cmdEle->data.strData.dataLen = strlen(SHUTDOWN);

    } else if (cmd->type == CloseAOFType) {
      resp.data.arrData.count    = 1;
      resp.data.arrData.contents = elements;

      Resp *cmdEle              = resp.data.arrData.contents;
      cmdEle->type              = eString;
      cmdEle->data.strData.data    = CLOSEAOF;
      cmdEle->data.strData.dataLen = strlen(CLOSEAOF);

    } else if (cmd->type == RunningAOFType) {
      resp.data.arrData.count    = 1;
      resp.data.arrData.contents = elements;

      Resp *cmdEle              = resp.data.arrData.contents;
      cmdEle->type              = eString;
      cmdEle->data.strData.data    = RUNAOF;
      cmdEle->data.strData.dataLen = strlen(RUNAOF);

    } else if (cmd->type == FlushAllType) {
      resp.data.arrData.count    = 1;
      resp.data.arrData.contents = elements;

      Resp *cmdEle              = resp.data.arrData.contents;
      cmdEle->type              = eString;
      cmdEle->data.strData.data    = FLUSHALL;
      cmdEle->data.strData.dataLen = strlen(FLUSHALL);

    } else {
      break;
    }

    CharP data = {};
    int   res  = serializeResp(&resp, &data.data, &data.len);
    if (res != 0 || data.data == NULL || data.len > SIZE_MAX - msg.len) {
      free(data.data);
      free(msg.data);
      return (CharP){};
    }
    size_t needed = msg.len + data.len;
    if (needed > capacity) {
      size_t newCapacity = capacity == 0 ? 4096 : capacity;
      while (newCapacity < needed) {
        if (newCapacity > SIZE_MAX / 2) {
          newCapacity = needed;
          break;
        }
        newCapacity *= 2;
      }
      char *grown = realloc(msg.data, newCapacity);
      if (grown == NULL) {
        free(data.data);
        free(msg.data);
        return (CharP){};
      }
      msg.data = grown;
      capacity = newCapacity;
    }
    memcpy(msg.data + msg.len, data.data, data.len);
    msg.len = needed;
    free(data.data);
  }
  return msg;
}

// 循环接收直到解析出 expectedCount 个完整 RESP 回复
// 成功返回 0，失败返回 -1
int recvRespAll(int fd, Resp *respArray, int expectedCount, CharP *outBuffer) {
  CharP  recvBuf    = {};
  size_t capacity = 0;
  size_t parsedLen   = 0;
  int    parsedCount = 0;

  while (parsedCount < expectedCount) {
    char tempBuf[BufferSize];
    int  r = recv(fd, tempBuf, sizeof(tempBuf), 0);

    if (r > 0) {
      if ((size_t)r > SIZE_MAX - recvBuf.len) {
        free(recvBuf.data);
        errno = EOVERFLOW;
        return -1;
      }
      size_t needed = recvBuf.len + (size_t)r;
      if (needed > capacity) {
        size_t newCapacity = capacity == 0 ? BufferSize : capacity;
        while (newCapacity < needed) {
          if (newCapacity > SIZE_MAX / 2) {
            newCapacity = needed;
            break;
          }
          newCapacity *= 2;
        }
        char *grown = realloc(recvBuf.data, newCapacity);
        if (grown == NULL) {
          free(recvBuf.data);
          errno = ENOMEM;
          return -1;
        }
        recvBuf.data = grown;
        capacity = newCapacity;
      }
      memcpy(recvBuf.data + recvBuf.len, tempBuf, (size_t)r);
      recvBuf.len = needed;
    } else if (r == 0) {
      errno = ECONNRESET;
      free(recvBuf.data);
      return -1;
    } else if (errno == EINTR) {
      continue;
    } else if (errno == EAGAIN || errno == EWOULDBLOCK) {
      struct pollfd pfd = {.fd = fd, .events = POLLIN};
      int ready;
      do {
        ready = poll(&pfd, 1, 30000);
      } while (ready < 0 && errno == EINTR);
      if (ready <= 0) {
        if (ready == 0)
          errno = ETIMEDOUT;
        free(recvBuf.data);
        return -1;
      }
      continue;
    } else {
      free(recvBuf.data);
      return -1;
    }

    // 先只统计完整回复；接收缓冲区扩容可能移动地址，不能提前保留解析指针。
    while (parsedCount < expectedCount) {
      if (parsedLen == recvBuf.len)
        break;
      size_t used = 0;
      Resp parsed = {};
      int    res  = analysisResp(recvBuf.data + parsedLen,
                                 recvBuf.len - parsedLen,
                                 &parsed, &used);
      if (res == 0) {
        freeResp(&parsed, 0);
        parsedLen += used;
        parsedCount++;
      } else if (res == -2) {
        free(recvBuf.data);
        errno = EPROTO;
        return -1;
      } else {
        break; // 数据不完整或解析失败，继续接收
      }
    }
  }

  // 全部数据到齐后再解析一次，此时指针指向最终的接收缓冲区。
  parsedLen = 0;
  for (int i = 0; i < expectedCount; i++) {
    size_t used = 0;
    if (analysisResp(recvBuf.data + parsedLen, recvBuf.len - parsedLen,
                     &respArray[i], &used) != 0 || used == 0) {
      free(recvBuf.data);
      errno = EPROTO;
      return -1;
    }
    parsedLen += used;
  }

  *outBuffer = recvBuf;
  return 0;
}

// 深拷贝 RESP 内部指向接收缓冲区的指针到堆（避免缓冲区释放后悬垂）
void copyRespData(Resp *resp) {
  switch (resp->type) {
  case eBulkString:
    if (resp->data.binStrData.dataLen > 0 && resp->data.binStrData.data != NULL) {
      char *copy = (char *)malloc(resp->data.binStrData.dataLen);
      memcpy(copy, resp->data.binStrData.data, resp->data.binStrData.dataLen);
      resp->data.binStrData.data = copy;
    }
    break;
  case eString:
    if (resp->data.strData.dataLen > 0) {
      char *copy = (char *)malloc(resp->data.strData.dataLen);
      memcpy(copy, resp->data.strData.data, resp->data.strData.dataLen);
      resp->data.strData.data = copy;
    }
    break;
  case eError:
    if (resp->data.errData.errType.dataLen > 0) {
      char *copy = (char *)malloc(resp->data.errData.errType.dataLen);
      memcpy(copy, resp->data.errData.errType.data, resp->data.errData.errType.dataLen);
      resp->data.errData.errType.data = copy;
    }
    if (resp->data.errData.errInfor.dataLen > 0) {
      char *copy = (char *)malloc(resp->data.errData.errInfor.dataLen);
      memcpy(copy, resp->data.errData.errInfor.data, resp->data.errData.errInfor.dataLen);
      resp->data.errData.errInfor.data = copy;
    }
    break;
  default:
    break;
  }
}

// 验证单个回复是否符合预期，成功返回 1，失败返回 0
int validateResp(const CMD *cmd, const Resp *resp) {
  if (resp->type == eError) {
    printf("Error response:%s %s\n", resp->data.errData.errType.data,
           resp->data.errData.errInfor.data);
    return 0;
  }

  switch (cmd->type) {
  case SetType:
    if (resp->type == eString && resp->data.strData.dataLen == 2 &&
        memcmp(resp->data.strData.data, "OK", 2) == 0)
      return 1;
    if (resp->type == eIntegers)
      printf("Set fail: %d\n", resp->data.intData.value);
    else
      printf("Set unexpected response type\n");
    return 0;

  case GetType:
    if (resp->type != eBulkString) {
      printf("Get unexpected response type\n");
      return 0;
    }
    if (resp->data.binStrData.dataLen == (size_t)-1) {
      printf("Get fail: Non-existent Key\n");
      return 0;
    }
    if (cmd->value.data == NULL)
      return 1;
    if (cmd->value.len == resp->data.binStrData.dataLen &&
        memcmp(cmd->value.data, resp->data.binStrData.data, cmd->value.len) == 0)
      return 1;
    printf("Get fail: value mismatch\n");
    return 0;

  case DelType:
    if (resp->type == eIntegers && resp->data.intData.value == 1)
      return 1;
    return 0;

  case DBSizeType:
    if (resp->type == eIntegers) {
      printf("DBSize: %d\n", resp->data.intData.value);
      return 1;
    }
    return 0;

  case CloseAOFType:
  case RunningAOFType:
  case ShutdownType:
    if (resp->type == eString && resp->data.strData.dataLen == 2 &&
        memcmp(resp->data.strData.data, "OK", 2) == 0)
      return 1;
    return 0;

  default:
    return 0;
  }
}

int request(int fd, CMD *cmds, int size) {
  // 1. 编码命令为 RESP 消息
  CharP msg = cmdToRespMsg(cmds, size);
  if (msg.data == NULL)
    return -1;

  // 2. 发送消息
  if (sendTo(fd, &msg) != (int)msg.len) {
    free(msg.data);
    return -1;
  }
  free(msg.data);

  // 3. 接收并解析回复
  Resp *respArray = (Resp *)calloc(size, sizeof(Resp));
  CharP recvBuf   = {};
  if (recvRespAll(fd, respArray, size, &recvBuf) != 0) {
    free(respArray);
    return -1;
  }

  // 4. 深拷贝回复数据（脱离接收缓冲区）
  for (int i = 0; i < size; i++)
    copyRespData(&respArray[i]);
  free(recvBuf.data);

  // 5. 验证回复
  int successCount = 0;
  for (int i = 0; i < size; i++) {
    if (validateResp(&cmds[i], &respArray[i]))
      successCount++;
  }

  // 6. 清理
  for (int i = 0; i < size; i++)
    freeResp(&respArray[i], 1);
  free(respArray);

  // 7. 返回结果
  if (successCount == size)
    return 0;
  printf("The returned result does not meet the expectations\n");
  return -2;
}

void testReportObserved(TestErrorReport *report, const char *step,
                        const char *expected, const char *actual) {
  if (report->count >= TEST_REPORT_MAX_ERRORS) {
    report->omitted++;
    return;
  }
  snprintf(report->messages[report->count++],
           sizeof(report->messages[0]),
           "%s\n   预期：%s\n   实际：%s", step, expected, actual);
}

void testReportPrint(const TestErrorReport *report) {
  printf("\n========== 错误报告 ==========\n");
  if (report->count == 0)
    printf("无\n");
  for (size_t i = 0; i < report->count; i++)
    printf("%zu. %s\n", i + 1, report->messages[i]);
  if (report->omitted != 0)
    printf("另有 %zu 条错误未列出\n", report->omitted);
  printf("==============================\n");
}

void testStatStart(TestCommandStat *stat) {
  stat->started = 1;
  clock_gettime(CLOCK_MONOTONIC, &stat->start);
}

void testStatFinish(TestCommandStat *stat) {
  if (!stat->started || stat->finished)
    return;
  struct timespec end;
  clock_gettime(CLOCK_MONOTONIC, &end);
  stat->seconds = (double)(end.tv_sec - stat->start.tv_sec) +
                  (double)(end.tv_nsec - stat->start.tv_nsec) / 1000000000.0;
  stat->finished = 1;
}

void testStatPrint(const char *phase, TestCommandStat *stat) {
  if (!stat->started)
    return;
  testStatFinish(stat);
  printf("%s：命令 %zu；耗时 %.3f 秒；QPS %.0f\n", phase,
         stat->completed, stat->seconds,
         stat->seconds > 0 ? stat->completed / stat->seconds : 0);
}

uint64_t testValueHash(const char *data, size_t len) {
  uint64_t hash = UINT64_C(14695981039346656037);
  for (size_t i = 0; i < len; i++) {
    hash ^= (unsigned char)data[i];
    hash *= UINT64_C(1099511628211);
  }
  return hash;
}

static void expectedReply(const CMD *cmd, char *out, size_t size) {
  switch (cmd->type) {
  case SetType:
  case CloseAOFType:
  case RunningAOFType:
  case ShutdownType:
    snprintf(out, size, "简单字符串 \"OK\"");
    break;
  case GetType:
    if (cmd->expectMissing)
      snprintf(out, size, "key 不存在（Null Bulk String 或 \"-1\"）");
    else if (cmd->compareValueHash)
      snprintf(out, size, "Bulk String %zu 字节，FNV64=%016llx",
               cmd->expectedValueLen,
               (unsigned long long)cmd->expectedValueHash);
    else if (cmd->value.data == NULL)
      snprintf(out, size, "非空 Bulk String（key 存在）");
    else
      snprintf(out, size, "Bulk String %zu 字节，FNV64=%016llx", cmd->value.len,
               (unsigned long long)testValueHash(cmd->value.data, cmd->value.len));
    break;
  case DelType:
    snprintf(out, size, "整数 1（key 已删除）");
    break;
  case DBSizeType:
    snprintf(out, size, "整数（数据库大小）");
    break;
  default:
    snprintf(out, size, "命令的有效回复");
    break;
  }
}

static void observedReply(const Resp *resp, char *out, size_t size) {
  switch (resp->type) {
  case eString:
    snprintf(out, size, "简单字符串 %.*s",
             (int)(resp->data.strData.dataLen < 60
                       ? resp->data.strData.dataLen : 60),
             resp->data.strData.data != NULL ? resp->data.strData.data : "");
    break;
  case eBulkString:
    if (resp->data.binStrData.dataLen == (size_t)-1) {
      snprintf(out, size, "Null Bulk String（key 不存在）");
    } else {
      size_t len = resp->data.binStrData.dataLen;
      uint64_t hash = resp->data.binStrData.data != NULL
          ? testValueHash(resp->data.binStrData.data, len) : 0;
      if (len <= 40 && resp->data.binStrData.data != NULL) {
        int printable = 1;
        for (size_t i = 0; i < len; i++) {
          unsigned char ch = (unsigned char)resp->data.binStrData.data[i];
          if (ch < 32 || ch > 126 || ch == '"' || ch == '\\')
            printable = 0;
        }
        if (printable) {
          snprintf(out, size, "Bulk String \"%.*s\"（%zu 字节）",
                   (int)len, resp->data.binStrData.data, len);
          break;
        }
      }
      snprintf(out, size, "Bulk String %zu 字节，FNV64=%016llx", len,
               (unsigned long long)hash);
    }
    break;
  case eIntegers:
    snprintf(out, size, "整数 %d", resp->data.intData.value);
    break;
  case eError:
    snprintf(out, size, "服务端错误 %.*s %.*s",
             (int)(resp->data.errData.errType.dataLen < 30
                       ? resp->data.errData.errType.dataLen : 30),
             resp->data.errData.errType.data != NULL
                 ? resp->data.errData.errType.data : "",
             (int)(resp->data.errData.errInfor.dataLen < 80
                       ? resp->data.errData.errInfor.dataLen : 80),
             resp->data.errData.errInfor.data != NULL
                 ? resp->data.errData.errInfor.data : "");
    break;
  default:
    snprintf(out, size, "RESP 类型 %d", resp->type);
    break;
  }
}

static int replyMatches(const CMD *cmd, const Resp *resp) {
  switch (cmd->type) {
  case SetType:
  case CloseAOFType:
  case RunningAOFType:
  case ShutdownType:
    return resp->type == eString && resp->data.strData.dataLen == 2
           && memcmp(resp->data.strData.data, "OK", 2) == 0;
  case GetType:
    if (resp->type != eBulkString)
      return 0;
    if (resp->data.binStrData.dataLen == (size_t)-1)
      return cmd->expectMissing;
    if (cmd->expectMissing || (!cmd->value.data && !cmd->compareValueHash)) {
      bool sentinel = resp->data.binStrData.dataLen == 2 &&
                      memcmp(resp->data.binStrData.data, "-1", 2) == 0;
      return cmd->expectMissing ? sentinel : !sentinel;
    }
    if (cmd->compareValueHash)
      return cmd->expectedValueLen == resp->data.binStrData.dataLen
             && testValueHash(resp->data.binStrData.data,
                              resp->data.binStrData.dataLen)
                    == cmd->expectedValueHash;
    return cmd->value.data == NULL
           || (cmd->value.len == resp->data.binStrData.dataLen
               && memcmp(cmd->value.data, resp->data.binStrData.data,
                         cmd->value.len) == 0);
  case DelType:
    return resp->type == eIntegers && resp->data.intData.value == 1;
  case DBSizeType:
    return resp->type == eIntegers;
  default:
    return 0;
  }
}

void testBatchBuffersFree(TestBatchBuffers *buffers) {
  free(buffers->sendData);
  free(buffers->recvData);
  *buffers = (TestBatchBuffers){};
}

static int ensureBatchCapacity(char **data, size_t *capacity, size_t needed) {
  if (needed <= *capacity)
    return 0;
  size_t enlarged = *capacity ? *capacity : 4096;
  while (enlarged < needed) {
    if (enlarged > SIZE_MAX / 2) {
      enlarged = needed;
      break;
    }
    enlarged *= 2;
  }
  char *memory = realloc(*data, enlarged);
  if (memory == NULL) {
    errno = ENOMEM;
    return -1;
  }
  *data = memory;
  *capacity = enlarged;
  return 0;
}

static int appendBatchData(TestBatchBuffers *buffers, size_t *length,
                           const char *data, size_t dataLength) {
  if (dataLength > SIZE_MAX - *length ||
      (dataLength != 0 && data == NULL)) {
    errno = EOVERFLOW;
    return -1;
  }
  if (ensureBatchCapacity(&buffers->sendData, &buffers->sendCapacity,
                          *length + dataLength) != 0)
    return -1;
  if (dataLength != 0)
    memcpy(buffers->sendData + *length, data, dataLength);
  *length += dataLength;
  return 0;
}

static int appendBatchBulk(TestBatchBuffers *buffers, size_t *length,
                           const char *data, size_t dataLength) {
  char header[40];
  int headerLength = snprintf(header, sizeof(header), "$%zu\r\n", dataLength);
  if (headerLength <= 0 || (size_t)headerLength >= sizeof(header))
    return -1;
  return appendBatchData(buffers, length, header, (size_t)headerLength) == 0 &&
                 appendBatchData(buffers, length, data, dataLength) == 0 &&
                 appendBatchData(buffers, length, "\r\n", 2) == 0 ? 0 : -1;
}

static int encodeBatch(CMD *cmds, int count, TestBatchBuffers *buffers,
                       size_t *length) {
  *length = 0;
  for (int i = 0; i < count; i++) {
    const CMD *cmd = &cmds[i];
    const char *name = NULL;
    size_t arguments = 0;
    switch (cmd->type) {
    case SetType: name = "SET"; arguments = 3; break;
    case GetType: name = "GET"; arguments = 2; break;
    case DelType: name = "DEL"; arguments = 2; break;
    case ReplicaOfType: name = "REPLICAOF"; arguments = 3; break;
    case DBSizeType: name = "DBSIZE"; break;
    case ShutdownType: name = "SHUTDOWN"; break;
    case CloseAOFType: name = "CLOSEAOF"; break;
    case RunningAOFType: name = "RUNAOF"; break;
    case FlushAllType: name = "FLUSHALL"; break;
    default: errno = EINVAL; return -1;
    }
    if (arguments == 0) {
      if (appendBatchData(buffers, length, "*1\r\n+", 5) != 0 ||
          appendBatchData(buffers, length, name, strlen(name)) != 0 ||
          appendBatchData(buffers, length, "\r\n", 2) != 0)
        return -1;
      continue;
    }
    const char *arrayHeader = arguments == 3 ? "*3\r\n" : "*2\r\n";
    if (appendBatchData(buffers, length, arrayHeader, 4) != 0 ||
        appendBatchBulk(buffers, length, name, strlen(name)) != 0 ||
        appendBatchBulk(buffers, length, cmd->key.data, cmd->key.len) != 0 ||
        (arguments == 3 &&
         appendBatchBulk(buffers, length, cmd->value.data, cmd->value.len) != 0))
      return -1;
  }
  return 0;
}

static int requestDetailedBuffered(int fd, CMD *cmds, int size,
                                   RequestDiagnostic *diagnostic,
                                   TestBatchBuffers *buffers) {
  *diagnostic = (RequestDiagnostic){.commandIndex = -1};
  if (size <= 0 || buffers == NULL) {
    snprintf(diagnostic->actual, sizeof(diagnostic->actual),
             "无效的命令数量或批处理缓冲区");
    return -1;
  }
  size_t sendLength = 0;
  if (encodeBatch(cmds, size, buffers, &sendLength) != 0) {
    snprintf(diagnostic->actual, sizeof(diagnostic->actual),
             "命令编码或缓冲区分配失败：%s", strerror(errno));
    return -1;
  }
  CharP message = {.data = buffers->sendData, .len = sendLength};
  int sent = sendTo(fd, &message);
  if (sent != (int)sendLength) {
    snprintf(diagnostic->actual, sizeof(diagnostic->actual),
             "发送失败：%s（已发送 %d/%zu 字节）",
             sent < 0 ? strerror(errno) : "连接关闭", sent > 0 ? sent : 0,
             sendLength);
    return -1;
  }

  size_t recvLength = 0;
  int received = 0;
  while (received < size) {
    size_t consumed = 0;
    while (received < size && consumed < recvLength) {
      Resp reply = {};
      size_t used = 0;
      int parseResult = analysisResp(buffers->recvData + consumed,
                                     recvLength - consumed, &reply, &used);
      if (parseResult != 0) {
        if (parseResult == -2) {
          errno = EPROTO;
          goto receiveError;
        }
        break;
      }
      if (used == 0) {
        errno = EPROTO;
        goto receiveError;
      }
      if (cmds[received].type == DBSizeType && size == 1 &&
          replyMatches(&cmds[received], &reply))
        observedReply(&reply, diagnostic->actual, sizeof(diagnostic->actual));
      if (!replyMatches(&cmds[received], &reply)) {
        diagnostic->failedCount++;
        if (diagnostic->commandIndex < 0) {
          diagnostic->commandIndex = received;
          expectedReply(&cmds[received], diagnostic->expected,
                        sizeof(diagnostic->expected));
          observedReply(&reply, diagnostic->actual,
                        sizeof(diagnostic->actual));
        }
      }
      freeResp(&reply, 0);
      consumed += used;
      received++;
    }
    if (consumed != 0) {
      recvLength -= consumed;
      if (recvLength != 0)
        memmove(buffers->recvData, buffers->recvData + consumed, recvLength);
    }
    if (received == size)
      break;
    if (ensureBatchCapacity(&buffers->recvData, &buffers->recvCapacity,
                            recvLength + 1) != 0)
      goto receiveError;
    ssize_t n = recv(fd, buffers->recvData + recvLength,
                     buffers->recvCapacity - recvLength, 0);
    if (n > 0) {
      recvLength += (size_t)n;
      continue;
    }
    if (n == 0) {
      errno = ECONNRESET;
      goto receiveError;
    }
    if (errno == EINTR)
      continue;
    if (errno == EAGAIN || errno == EWOULDBLOCK) {
      struct pollfd pfd = {.fd = fd, .events = POLLIN};
      int ready;
      do {
        ready = poll(&pfd, 1, 30000);
      } while (ready < 0 && errno == EINTR);
      if (ready > 0)
        continue;
      if (ready == 0)
        errno = ETIMEDOUT;
    }
    goto receiveError;
  }
  return diagnostic->failedCount == 0 ? 0 : -2;

receiveError:
  snprintf(diagnostic->actual, sizeof(diagnostic->actual),
           "接收回复失败或回复不完整：%s", strerror(errno));
  return -1;
}

int requestDetailed(int fd, CMD *cmds, int size,
                    RequestDiagnostic *diagnostic) {
  *diagnostic = (RequestDiagnostic){.commandIndex = -1};
  if (size <= 0) {
    snprintf(diagnostic->actual, sizeof(diagnostic->actual),
             "无效的命令数量 %d", size);
    return -1;
  }
  CharP msg = cmdToRespMsg(cmds, size);
  if (msg.data == NULL) {
    snprintf(diagnostic->actual, sizeof(diagnostic->actual),
             "命令编码或内存分配失败");
    return -1;
  }
  int sent = sendTo(fd, &msg);
  if (sent != (int)msg.len) {
    snprintf(diagnostic->actual, sizeof(diagnostic->actual),
             "发送失败：%s（已发送 %d/%zu 字节）",
             sent < 0 ? strerror(errno) : "连接关闭", sent > 0 ? sent : 0,
             msg.len);
    free(msg.data);
    return -1;
  }
  free(msg.data);

  Resp *replies = calloc((size_t)size, sizeof(*replies));
  if (replies == NULL) {
    snprintf(diagnostic->actual, sizeof(diagnostic->actual),
             "回复状态内存分配失败");
    return -1;
  }
  CharP recvBuf = {};
  if (recvRespAll(fd, replies, size, &recvBuf) != 0) {
    snprintf(diagnostic->actual, sizeof(diagnostic->actual),
             "接收回复失败或回复不完整：%s", strerror(errno));
    free(replies);
    return -1;
  }
  for (int i = 0; i < size; i++) {
    if (cmds[i].type == DBSizeType && size == 1
        && replyMatches(&cmds[i], &replies[i]))
      observedReply(&replies[i], diagnostic->actual,
                    sizeof(diagnostic->actual));
    if (!replyMatches(&cmds[i], &replies[i])) {
      diagnostic->failedCount++;
      if (diagnostic->commandIndex < 0) {
        diagnostic->commandIndex = i;
        expectedReply(&cmds[i], diagnostic->expected,
                      sizeof(diagnostic->expected));
        observedReply(&replies[i], diagnostic->actual,
                      sizeof(diagnostic->actual));
      }
    }
    freeResp(&replies[i], 0);
  }
  free(recvBuf.data);
  free(replies);
  return diagnostic->failedCount == 0 ? 0 : -2;
}

int testRunBatchBuffered(int fd, CMD *cmds, int size, const char *phase,
                         size_t batchNumber, TestErrorReport *report,
                         TestBatchBuffers *buffers) {
  RequestDiagnostic diagnostic = {};
  int result = requestDetailedBuffered(fd, cmds, size, &diagnostic, buffers);
  if (result == 0)
    return 0;

  char step[160];
  if (diagnostic.commandIndex >= 0) {
    const CMD *cmd = &cmds[diagnostic.commandIndex];
    const char *name = cmd->type == SetType ? "SET" :
                       cmd->type == GetType ? "GET" :
                       cmd->type == DelType ? "DEL" :
                       cmd->type == DBSizeType ? "DBSIZE" :
                       cmd->type == ShutdownType ? "SHUTDOWN" :
                       cmd->type == CloseAOFType ? "CLOSEAOF" :
                       cmd->type == RunningAOFType ? "RUNAOF" : "命令";
    snprintf(step, sizeof(step), "%s：第 %zu 批第 %d 条 %s key=%.*s",
             phase, batchNumber, diagnostic.commandIndex + 1, name,
             (int)(cmd->key.len < 48 ? cmd->key.len : 48),
             cmd->key.data != NULL ? cmd->key.data : "");
    testReportObserved(report, step, diagnostic.expected, diagnostic.actual);
    if (diagnostic.failedCount > 1) {
      char actual[128];
      snprintf(actual, sizeof(actual), "%zu/%d 条响应不符合预期；上方显示首条",
               diagnostic.failedCount, size);
      testReportObserved(report, phase, "本批全部响应符合预期", actual);
    }
  } else {
    snprintf(step, sizeof(step), "%s：第 %zu 批（%d 条命令）",
             phase, batchNumber, size);
    testReportObserved(report, step, "请求发送成功并收到完整有效回复",
                       diagnostic.actual);
  }
  return result;
}

int testRunBatch(int fd, CMD *cmds, int size, const char *phase,
                 size_t batchNumber, TestErrorReport *report) {
  TestBatchBuffers buffers = {};
  int result = testRunBatchBuffered(fd, cmds, size, phase, batchNumber,
                                    report, &buffers);
  testBatchBuffersFree(&buffers);
  return result;
}

int testPreparedPhaseInit(TestPreparedPhase *phase, size_t count) {
  *phase = (TestPreparedPhase){};
  if (count > SIZE_MAX / sizeof(*phase->commands))
    return -1;
  phase->commands = calloc(count ? count : 1, sizeof(*phase->commands));
  if (phase->commands == NULL)
    return -1;
  phase->count = count;
  return 0;
}

void testPreparedBindValue(TestPreparedCommand *command, const TestDataPool *pool,
                           size_t valueIndex) {
  command->command.value = pool->values[valueIndex];
  if (command->command.type == SetType)
    command->parts[1] = pool->valueFrames[valueIndex];
}

int testPreparedCommandInit(TestPreparedPhase *phase, size_t index,
                             TestDataPool *pool, CMDType type, size_t keyIndex) {
  if (index >= phase->count || keyIndex >= pool->keyCount ||
      (type != SetType && type != GetType && type != DelType))
    return -1;
  TestPreparedCommand *prepared = &phase->commands[index];
  TestKey *key = &pool->keys[keyIndex];
  CMD *cmd = &prepared->command;
  *cmd = (CMD){.type = type, .key = {key->text, key->len}};
  if (type != DelType)
    testPreparedBindValue(prepared, pool, keyIndex % TEST_VALUE_POOL_SIZE);
  const char *name = type == SetType ? "SET" : type == GetType ? "GET" : "DEL";
  int length = snprintf(prepared->header, sizeof(prepared->header),
                         "*%d\r\n$3\r\n%s\r\n$%zu\r\n%.*s\r\n",
                         type == SetType ? 3 : 2, name, key->len,
                         (int)key->len, key->text);
  if (length < 0 || (size_t)length >= sizeof(prepared->header))
    return -1;
  prepared->parts[0] = (struct iovec){prepared->header, (size_t)length};
  return 0;
}

int testPreparedRangeInit(TestPreparedPhase *phase, TestDataPool *pool, CMDType type,
                          size_t firstKey, size_t count, bool reverse) {
  if (firstKey > pool->keyCount || count > pool->keyCount - firstKey ||
      testPreparedPhaseInit(phase, count) != 0)
    return -1;
  for (size_t i = 0; i < count; i++) {
    size_t key = firstKey + (reverse ? count - 1 - i : i);
    if (testPreparedCommandInit(phase, i, pool, type, key) != 0) {
      testPreparedPhaseFree(phase);
      return -1;
    }
  }
  return 0;
}

void testPreparedPhaseFree(TestPreparedPhase *phase) {
  free(phase->commands);
  *phase = (TestPreparedPhase){};
}

int testPreparedIOInit(TestPreparedIO *io, unsigned batchSize, size_t valueMaxSize) {
  *io = (TestPreparedIO){};
  if (batchSize == 0 || batchSize > 1024 || valueMaxSize == 0 ||
      valueMaxSize > SIZE_MAX - 256 ||
      (size_t)batchSize > SIZE_MAX / (valueMaxSize + 256))
    return -1;
  io->timeoutMs = 30000;
  io->batchSize = batchSize;
  io->valueMaxSize = valueMaxSize;
  long limit = sysconf(_SC_IOV_MAX);
  io->maxVectors = limit > 0 ? (size_t)limit : 16;
  io->receiveCapacity = (size_t)batchSize * (valueMaxSize + 256);
  io->vectors = calloc((size_t)batchSize * 2, sizeof(*io->vectors));
  io->receiveData = malloc(io->receiveCapacity);
  if (io->vectors == NULL || io->receiveData == NULL)
    return -1;
  memset(io->receiveData, 0, io->receiveCapacity);
  return 0;
}

void testPreparedIOFree(TestPreparedIO *io) {
  free(io->vectors);
  free(io->receiveData);
  *io = (TestPreparedIO){};
}

// 只解析本测试需要的标量回复，字符串直接引用接收缓冲区，无堆分配。
// 1=完整，0=半包，-1=协议错误。错误回复同样保留，供详细诊断使用。
static int preparedReply(char *data, size_t length, size_t valueMaxSize,
                           Resp *reply, size_t *used) {
  if (length == 0)
    return 0;
  char type = data[0];
  if (type != '+' && type != '-' && type != ':' && type != '$')
    return -1;
  size_t end = 1;
  while (end + 1 < length && !(data[end] == '\r' && data[end + 1] == '\n'))
    end++;
  if (end + 1 >= length)
    return length > 256 ? -1 : 0;
  *used = end + 2;
  *reply = (Resp){.type = (RespDataType)type};
  if (type == '+') {
    reply->data.strData = (StringData){end - 1, data + 1};
    return 1;
  }
  if (type == '-') {
    size_t split = 1;
    while (split < end && data[split] != ' ')
      split++;
    reply->data.errData.errType = (BulkStringData){split - 1, data + 1};
    size_t start = split < end ? split + 1 : end;
    reply->data.errData.errInfor = (BulkStringData){end - start, data + start};
    return 1;
  }
  size_t pos = 1;
  int negative = pos < end && data[pos] == '-';
  if (negative)
    pos++;
  if (pos == end)
    return -1;
  size_t number = 0;
  for (; pos < end; pos++) {
    unsigned digit = (unsigned char)data[pos] - '0';
    if (digit > 9 || number > (SIZE_MAX - digit) / 10)
      return -1;
    number = number * 10 + digit;
  }
  if (type == ':') {
    if (number > (size_t)INT_MAX + (unsigned)negative)
      return -1;
    reply->data.intData.value = negative
        ? (number == (size_t)INT_MAX + 1 ? INT_MIN : -(int)number) : (int)number;
    return 1;
  }
  if (negative) {
    if (number != 1)
      return -1;
    reply->data.binStrData = (BulkStringData){(size_t)-1, NULL};
    return 1;
  }
  if (number > valueMaxSize)
    return -1;
  if (length - *used < number + 2)
    return 0;
  if (data[*used + number] != '\r' || data[*used + number + 1] != '\n')
    return -1;
  reply->data.binStrData = (BulkStringData){number, data + *used};
  *used += number + 2;
  return 1;
}

// 逐条校验收到的完整回复。GET 核验可继续收集差异，传输错误必须停用连接。
static void reportMismatch(TestErrorReport *errors, const char *name, size_t batch,
                           size_t index, const CMD *cmd, const Resp *reply) {
  char step[192], expected[128], actual[192];
  snprintf(step, sizeof(step), "%s：第 %zu 批第 %zu 条 %s key=%.*s",
           name, batch, index + 1,
           cmd->type == SetType ? "SET" : cmd->type == GetType ? "GET" : "DEL",
           (int)cmd->key.len, cmd->key.data);
  expectedReply(cmd, expected, sizeof(expected));
  observedReply(reply, actual, sizeof(actual));
  testReportObserved(errors, step, expected, actual);
}

static int waitPrepared(int fd, short events, const TestPreparedIO *io) {
  struct pollfd pfd = {.fd = fd, .events = events};
  struct timespec start, now;
  clock_gettime(CLOCK_MONOTONIC, &start);
  int remaining = io->timeoutMs;
  while (remaining > 0) {
    if (io->cancelled && io->cancelled()) {
      errno = ECANCELED;
      return -1;
    }
    int slice = io->cancelled && remaining > 100 ? 100 : remaining;
    int ready = poll(&pfd, 1, slice);
    if (ready > 0)
      return 0; // recv/sendmsg 读取实际错误或剩余数据。
    if (ready < 0 && errno != EINTR)
      return -1;
    clock_gettime(CLOCK_MONOTONIC, &now);
    long elapsed = (now.tv_sec - start.tv_sec) * 1000 +
                   (now.tv_nsec - start.tv_nsec) / 1000000;
    remaining = io->timeoutMs - (int)elapsed;
  }
  errno = ETIMEDOUT;
  return -1;
}

static int preparedExchange(int fd, TestPreparedCommand *commands, size_t count,
                            TestPreparedIO *io, size_t batch, const char *name,
                            TestErrorReport *errors, TestVerification *verification) {
  size_t mismatchesBefore = verification->mismatches;
  size_t vectorCount = 0;
  for (size_t i = 0; i < count; i++) {
    size_t parts = commands[i].command.type == SetType ? 2 : 1;
    memcpy(io->vectors + vectorCount, commands[i].parts,
           parts * sizeof(*io->vectors));
    vectorCount += parts;
  }
  size_t sent = 0, received = 0, buffered = 0, consumed = 0;
  while (sent < vectorCount || received < count) {
    if (io->cancelled && io->cancelled()) {
      errno = ECANCELED;
      goto ioError;
    }
    int progress = 0;
    if (sent < vectorCount) {
      size_t available = vectorCount - sent;
      if (available > io->maxVectors)
        available = io->maxVectors;
      struct msghdr message = {.msg_iov = io->vectors + sent,
                               .msg_iovlen = available};
      ssize_t n = sendmsg(fd, &message, MSG_NOSIGNAL | MSG_DONTWAIT);
      if (n > 0) {
        progress = 1;
        size_t left = (size_t)n;
        while (sent < vectorCount && left >= io->vectors[sent].iov_len) {
          left -= io->vectors[sent].iov_len;
          sent++;
        }
        if (sent < vectorCount && left != 0) {
          io->vectors[sent].iov_base = (char *)io->vectors[sent].iov_base + left;
          io->vectors[sent].iov_len -= left;
        }
      } else if (n == 0) {
        errno = ECONNRESET;
        goto ioError;
      } else if (errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR)
        goto ioError;
    }
    if (received < count) {
      if (buffered == io->receiveCapacity) {
        errno = EMSGSIZE;
        goto ioError;
      }
      ssize_t n = recv(fd, io->receiveData + buffered,
                       io->receiveCapacity - buffered, MSG_DONTWAIT);
      if (n > 0) {
        progress = 1;
        buffered += (size_t)n;
      } else if (n == 0) {
        errno = ECONNRESET;
        goto ioError;
      } else if (errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR)
        goto ioError;
      while (received < count && consumed < buffered) {
        Resp reply = {};
        size_t used = 0;
        int result = preparedReply(io->receiveData + consumed,
                                     buffered - consumed, io->valueMaxSize < 2 ? 2 : io->valueMaxSize, &reply, &used);
        if (result == 0)
          break;
        if (result < 0) {
          errno = EPROTO;
          goto ioError;
        }
        CMD *cmd = &commands[received].command;
        if (!replyMatches(cmd, &reply)) {
          if (!verification->firstFailedKey)
            verification->firstFailedKey = cmd->key.data;
          if (verification->mismatches < verification->detailLimit)
            reportMismatch(errors, name, batch, received, cmd, &reply);
          verification->mismatches++;
        }
        verification->checked++;
        received++;
        consumed += used;
      }
      if (received == count && consumed != buffered) {
        errno = EPROTO;
        goto ioError;
      }
    }
    if (!progress && (sent < vectorCount || received < count)) {
#ifdef TCP_QUICKACK
      // 服务端可能分段产生小回复；等待前确认已收到的字节，避免尾部回复
      // 与延迟 ACK/Nagle 相互等待。QUICKACK 只影响当前确认，不是永久开关。
      if (received < count) {
        int quickAck = 1;
        setsockopt(fd, IPPROTO_TCP, TCP_QUICKACK, &quickAck, sizeof(quickAck));
      }
#endif
      short events = (sent < vectorCount ? POLLOUT : 0) |
                     (received < count ? POLLIN : 0);
      if (waitPrepared(fd, events, io) != 0)
        goto ioError;
    }
  }
  return verification->mismatches != mismatchesBefore ? 1 : 0;

ioError: {
    int error = errno;
    char step[192], actual[160];
    size_t index = received < count ? received : count - 1;
    snprintf(step, sizeof(step), "%s：第 %zu 批 key=%.*s", name, batch,
             (int)commands[index].command.key.len, commands[index].command.key.data);
    snprintf(actual, sizeof(actual), "收发失败（已核验 %zu/%zu 条回复）：%s",
             received, count, strerror(error));
    testReportObserved(errors, step, "请求发送成功并收到完整有效回复", actual);
    return -1;
  }
}

// 可多次追加同一阶段的批次。计时仅涵盖实际执行，排除切换等待和重连。
static int runPrepared(int fd, TestPreparedPhase *phase, TestPreparedIO *io,
                       const char *name, TestCommandStat *stat, TestErrorReport *errors,
                       TestVerification *checks,
                       bool continueOnMismatch) {
  TestCommandStat elapsed = {};
  testStatStart(&elapsed);
  int result = 0;
  for (size_t offset = 0; offset < phase->count;) {
    size_t count = phase->count - offset;
    if (count > io->batchSize)
      count = io->batchSize;
    TestPreparedCommand *commands = phase->commands + offset;
    size_t before = checks->checked;
    int rc = preparedExchange(fd, commands, count, io, offset / io->batchSize + 1,
                              name, errors, checks);
    stat->completed += checks->checked - before;
    if (rc < 0 || (rc > 0 && !continueOnMismatch)) {
      result = -1;
      break;
    }
    offset += count;
  }
  testStatFinish(&elapsed);
  stat->seconds += elapsed.seconds;
  stat->started = stat->finished = 1;
  return result;
}

int testPreparedRun(int fd, TestPreparedPhase *phase, TestPreparedIO *io,
                    const char *name, TestCommandStat *stat, TestErrorReport *errors) {
  TestVerification checks = {.detailLimit = 1};
  return runPrepared(fd, phase, io, name, stat, errors, &checks, false);
}

int testPreparedVerify(int fd, TestPreparedPhase *phase, TestPreparedIO *io,
                       const char *name, TestCommandStat *stat, TestErrorReport *errors,
                       TestVerification *checks) {
  return runPrepared(fd, phase, io, name, stat, errors, checks, true);
}
