#include "../include/test_common.h"

#include <assert.h>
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

/* -------- 网络工具 -------- */
int sendTo(int fd, CharP *msg) {
  int res = 0;
  int pos = 0;
  while (1) {
    res = send(fd, msg->data + pos, msg->len - pos, 0);
    if (res > 0) {
      pos += res;
      if (pos == (int)msg->len)
        break;
    } else if (res == 0) {
      return 0;
    } else if (res == -1) {
      if (errno == EWOULDBLOCK || errno == EAGAIN)
        continue;
      return -1;
    }
  }
  return pos;
}

int creatConnectedFd(struct sockaddr_in *addr) {
  int fd = socket(AF_INET, SOCK_STREAM, 0);
  if (fd == -1) {
    printf("create fd error\n");
    return -1;
  }

  if (connect(fd, (struct sockaddr *)(addr), sizeof(struct sockaddr_in)) != 0) {
    printf("connect fail\n");
    return -1;
  }

  int flags = fcntl(fd, F_GETFL, 0);
  if (flags == -1)
    return -1;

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
  for (int i = 0; i < size; i++) {
    CMD  *cmd  = cmds + i;
    Resp  resp = {};
    resp.type  = eArr;

    if (cmd->type == SetType) {
      resp.data.arrData.count    = 3;
      resp.data.arrData.contents = (Resp *)malloc(sizeof(Resp) * 3);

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
      resp.data.arrData.contents = (Resp *)malloc(sizeof(Resp) * 3);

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
      resp.data.arrData.contents = (Resp *)malloc(sizeof(Resp) * 2);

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
      resp.data.arrData.contents = (Resp *)malloc(sizeof(Resp));

      Resp *cmdEle              = resp.data.arrData.contents;
      cmdEle->type              = eString;
      cmdEle->data.strData.data    = DBSIZE;
      cmdEle->data.strData.dataLen = strlen(DBSIZE);

    } else if (cmd->type == ShutdownType) {
      resp.data.arrData.count    = 1;
      resp.data.arrData.contents = (Resp *)malloc(sizeof(Resp));

      Resp *cmdEle              = resp.data.arrData.contents;
      cmdEle->type              = eString;
      cmdEle->data.strData.data    = SHUTDOWN;
      cmdEle->data.strData.dataLen = strlen(SHUTDOWN);

    } else if (cmd->type == CloseAOFType) {
      resp.data.arrData.count    = 1;
      resp.data.arrData.contents = (Resp *)malloc(sizeof(Resp));

      Resp *cmdEle              = resp.data.arrData.contents;
      cmdEle->type              = eString;
      cmdEle->data.strData.data    = CLOSEAOF;
      cmdEle->data.strData.dataLen = strlen(CLOSEAOF);

    } else if (cmd->type == RunningAOFType) {
      resp.data.arrData.count    = 1;
      resp.data.arrData.contents = (Resp *)malloc(sizeof(Resp));

      Resp *cmdEle              = resp.data.arrData.contents;
      cmdEle->type              = eString;
      cmdEle->data.strData.data    = RUNAOF;
      cmdEle->data.strData.dataLen = strlen(RUNAOF);

    } else if (cmd->type == FlushAllType) {
      resp.data.arrData.count    = 1;
      resp.data.arrData.contents = (Resp *)malloc(sizeof(Resp));

      Resp *cmdEle              = resp.data.arrData.contents;
      cmdEle->type              = eString;
      cmdEle->data.strData.data    = FLUSHALL;
      cmdEle->data.strData.dataLen = strlen(FLUSHALL);

    } else {
      break;
    }

    CharP data = {};
    int   res  = serializeResp(&resp, &data.data, &data.len);
    free(resp.data.arrData.contents);
    assert(res == 0);

    if (msg.data == NULL) {
      msg = data;
    } else {
      size_t len = data.len + msg.len;
      char  *p   = (char *)malloc(len);
      memcpy(p, msg.data, msg.len);
      memcpy(p + msg.len, data.data, data.len);
      free(msg.data);
      free(data.data);
      msg.data = p;
      msg.len  = len;
    }
  }
  return msg;
}

// 循环接收直到解析出 expectedCount 个完整 RESP 回复
// 成功返回 0，失败返回 -1
int recvRespAll(int fd, Resp *respArray, int expectedCount, CharP *outBuffer) {
  CharP  recvBuf    = {};
  size_t parsedLen   = 0;
  int    parsedCount = 0;

  while (parsedCount < expectedCount) {
    char tempBuf[BufferSize];
    int  r = recv(fd, tempBuf, sizeof(tempBuf), 0);

    if (r > 0) {
      CharP chunk = {.data = tempBuf, .len = r};
      appendChar(&recvBuf, &chunk, 1);
    } else if (r == 0) {
      free(recvBuf.data);
      return -1;
    } else {
      if (errno != EAGAIN && errno != EWOULDBLOCK)
        continue;
      // 非阻塞 fd 暂无数据，尝试解析已收到的
    }

    // 尝试解析缓冲区里的 RESP
    while (parsedCount < expectedCount) {
      size_t used = 0;
      int    res  = analysisResp(recvBuf.data + parsedLen,
                                 recvBuf.len - parsedLen,
                                 &respArray[parsedCount], &used);
      if (res == 0) {
        parsedLen += used;
        parsedCount++;
      } else {
        break; // 数据不完整或解析失败，继续接收
      }
    }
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
