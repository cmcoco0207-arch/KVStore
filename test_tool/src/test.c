// 原 test.c 已拆分为以下文件：
//   src/test_common.c  —— 公共类型与工具函数
//   src/test_memory.c  —— memoryTest
//   src/test_store.c   —— storeTest
//   src/test_sync.c    —— syncTest

static char *char_to_hex_alloc(const char *in_data, size_t in_len, int uppercase) {
  if (!in_data)
    return NULL;

  char *out_hex = (char *)malloc(in_len * 2 + 1);
  if (!out_hex) {
    return NULL;
  }

  if (in_len == 0) {
    out_hex[0] = '\0';
    return out_hex;
  }

  const char *hex_chars = uppercase ? "0123456789ABCDEF" : "0123456789abcdef";

  const unsigned char *p_in = (const unsigned char *)in_data;

  for (size_t i = 0; i < in_len; i++) {
    out_hex[i * 2] = hex_chars[(p_in[i] >> 4) & 0x0F];
    out_hex[i * 2 + 1] = hex_chars[p_in[i] & 0x0F];
  }

  out_hex[in_len * 2] = '\0';

  return out_hex;
}

typedef struct {
  size_t *data;
  size_t size;
  size_t capacity;
} Vector_size_t;

static int vector_init(Vector_size_t *vec, size_t initial_capacity) {
  if (initial_capacity == 0) {
    initial_capacity = 4;
  }
  vec->data = (size_t *)malloc(initial_capacity * sizeof(size_t));
  if (vec->data == NULL) {
    return -1;
  }
  vec->size = 0;
  vec->capacity = initial_capacity;
  return 0;
}

static int vector_push_back(Vector_size_t *vec, size_t value) {
  if (vec->size >= vec->capacity) {
    size_t new_capacity = vec->capacity * 2;
    size_t *new_data = (size_t *)realloc(vec->data, new_capacity * sizeof(size_t));

    if (new_data == NULL) {
      return -1;
    }
    vec->data = new_data;
    vec->capacity = new_capacity;
  }

  vec->data[vec->size] = value;
  vec->size++;
  return 0;
}

static size_t vector_get(const Vector_size_t *vec, size_t index) {
  if (index >= vec->size) {
    fprintf(stderr, "Error: Index out of bounds!\n");
    exit(EXIT_FAILURE);
  }
  return vec->data[index];
}

static void vector_set(Vector_size_t *vec, size_t index, size_t value) {
  if (index >= vec->size) {
    fprintf(stderr, "Error: Index out of bounds!\n");
    exit(EXIT_FAILURE);
  }
  vec->data[index] = value;
}

static void vector_free(Vector_size_t *vec) {
  if (vec->data != NULL) {
    free(vec->data);
    vec->data = NULL;
  }
  vec->size = 0;
  vec->capacity = 0;
}
static char *GET = "GET";
static char *SET = "SET";
static char *DEL = "DEL";
static char *DBSIZE = "DBSIZE";
static char *SHUTDOWN = "SHUTDOWN";
static char *CLOSEAOF = "CLOSEAOF";
static char *RUNAOF = "RUNAOF";
static char *REPLICAOF = "REPLICAOF";
static char *FLUSHALL = "FLUSHALL";

#define BufferSize 102400
static char fdBuffer[BufferSize] = {};

#define KeyRangeMax 10240

#define DEFER_CONCAT_(a, b) a##b
#define DEFER_CONCAT(a, b) DEFER_CONCAT_(a, b)
#ifdef __INTELLISENSE__
#define Exit_Space \
  {                \
  }
#elif defined(__clang__)
// clang 不支持 GCC 嵌套函数，改用 block(^{}) 实现（需 -fblocks）
// 自带桩符号避免依赖 libBlocksRuntime（仅用于不逃逸的栈 block）
__attribute__((weak)) void *_NSConcreteStackBlock[32];
static inline void _defer_run(void (^*_b)(void)) { (*_b)(); }
#define Exit_Space \
  __attribute__((cleanup(_defer_run), unused)) void (^DEFER_CONCAT(_defer_blk_, __LINE__))(void) = ^
#else
#define Exit_Space                                                                                         \
  auto void DEFER_CONCAT(_cleanup_, __LINE__)(int *);                                                      \
  int DEFER_CONCAT(_defer_var_, __LINE__) __attribute__((cleanup(DEFER_CONCAT(_cleanup_, __LINE__)))) = 0; \
  void DEFER_CONCAT(_cleanup_, __LINE__)(int *_)
#endif

typedef struct CharP {
  char *data;
  size_t len;
} CharP;

typedef enum CMDType {
  GetType,
  SetType,
  DelType,
  FlushAllType,
  DBSizeType,
  ShutdownType,
  CloseAOFType,
  RunningAOFType,
  ReplicaOfType
} CMDType;

typedef struct CMD {
  CMDType type;
  CharP key;
  CharP value;
} CMD;

static int sendTo(int fd, CharP *msg) {
  int res = 0;
  int pos = 0;
  while (1) {
    res = send(fd, msg->data + pos, msg->len - pos, 0);
    if (res > 0) {
      pos += res;
      if (pos == msg->len)
        break;
    } else if (res == 0)
      return 0;
    else if (res == -1) {
      if (errno == EWOULDBLOCK || errno == EAGAIN)
        continue;
      return -1;
    }
  }

  return pos;
}

static int creatConnectedFd(struct sockaddr_in *addr) {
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

static void appendChar(CharP *des, CharP *src, int keepSrc) {
  if (src->len == 0 || src->len == -1)
    return;

  if (des->len == 0) {
    if (keepSrc == 0) {
      des->data = src->data;
      des->len = src->len;
      src->len = 0;
      src->data = NULL;
    } else {
      des->data = (char *)malloc(src->len);
      des->len = src->len;
      memcpy(des->data, src->data, des->len);
    }
  } else {
    size_t len = des->len + src->len;
    char *buffer = (char *)malloc(len);
    memcpy(buffer, des->data, des->len);
    memcpy(buffer + des->len, src->data, src->len);

    if (keepSrc == 0) {
      src->data = NULL;
      src->len = 0;
    }
    free(des->data);
    des->data = buffer;
    des->len = len;
  }
}

static char *generateRandomString(int min_len, int max_len, int *out_len) {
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

  for (int i = 0; i < actual_len; i++) {
    data[i] = charset[rand() % charset_size];
  }

  return data;
}

static CharP cmdToRespMsg(CMD *cmds, int size) {
  CharP msg = {};
  for (size_t i = 0; i < size; i++) {
    CMD *cmd = cmds + i;
    Resp resp = {};
    resp.type = eArr;
    if (cmd->type == SetType) {
      resp.data.arrData.count = 3;
      resp.data.arrData.contents = (Resp *)malloc(sizeof(Resp) * 3);

      Resp *cmdEle = resp.data.arrData.contents;
      Resp *cmdKey = resp.data.arrData.contents + 1;
      Resp *cmdValue = resp.data.arrData.contents + 2;

      cmdEle->type = eBulkString;
      cmdEle->data.binStrData.data = SET;
      cmdEle->data.binStrData.dataLen = strlen(SET);

      cmdKey->type = eBulkString;
      cmdKey->data.binStrData.data = cmd->key.data;
      cmdKey->data.binStrData.dataLen = cmd->key.len;

      cmdValue->type = eBulkString;
      cmdValue->data.binStrData.data = cmd->value.data;
      cmdValue->data.binStrData.dataLen = cmd->value.len;

    } else if (cmd->type == ReplicaOfType) {
      // REPLICAOF 主机IP 主机端口
      resp.data.arrData.count = 3;
      resp.data.arrData.contents = (Resp *)malloc(sizeof(Resp) * 3);

      Resp *cmdEle = resp.data.arrData.contents;
      Resp *cmdKey = resp.data.arrData.contents + 1;
      Resp *cmdValue = resp.data.arrData.contents + 2;

      cmdEle->type = eBulkString;
      cmdEle->data.binStrData.data = REPLICAOF;
      cmdEle->data.binStrData.dataLen = strlen(REPLICAOF);

      cmdKey->type = eBulkString;
      cmdKey->data.binStrData.data = cmd->key.data;
      cmdKey->data.binStrData.dataLen = cmd->key.len;

      cmdValue->type = eBulkString;
      cmdValue->data.binStrData.data = cmd->value.data;
      cmdValue->data.binStrData.dataLen = cmd->value.len;
    } else if (cmd->type == GetType || cmd->type == DelType) {
      resp.data.arrData.count = 2;
      resp.data.arrData.contents = (Resp *)malloc(sizeof(Resp) * 2);

      Resp *cmdEle = resp.data.arrData.contents;
      Resp *cmdKey = resp.data.arrData.contents + 1;

      cmdEle->type = eBulkString;
      if (cmd->type == GetType) {
        cmdEle->data.binStrData.data = GET;
        cmdEle->data.binStrData.dataLen = strlen(GET);
      } else {
        cmdEle->data.binStrData.data = DEL;
        cmdEle->data.binStrData.dataLen = strlen(DEL);
      }
      cmdKey->type = eBulkString;
      cmdKey->data.binStrData.data = cmd->key.data;
      cmdKey->data.binStrData.dataLen = cmd->key.len;
    } else if (cmd->type == DBSizeType) {
      resp.data.arrData.count = 1;
      resp.data.arrData.contents = (Resp *)malloc(sizeof(Resp));

      Resp *cmdEle = resp.data.arrData.contents;
      cmdEle->type = eString;
      cmdEle->data.strData.data = DBSIZE;
      cmdEle->data.strData.dataLen = strlen(DBSIZE);
    } else if (cmd->type == ShutdownType) {
      resp.data.arrData.count = 1;
      resp.data.arrData.contents = (Resp *)malloc(sizeof(Resp));

      Resp *cmdEle = resp.data.arrData.contents;
      cmdEle->type = eString;
      cmdEle->data.strData.data = SHUTDOWN;
      cmdEle->data.strData.dataLen = strlen(SHUTDOWN);
    } else if (cmd->type == CloseAOFType) {
      resp.data.arrData.count = 1;
      resp.data.arrData.contents = (Resp *)malloc(sizeof(Resp));

      Resp *cmdEle = resp.data.arrData.contents;
      cmdEle->type = eString;
      cmdEle->data.strData.data = CLOSEAOF;
      cmdEle->data.strData.dataLen = strlen(CLOSEAOF);
    } else if (cmd->type == RunningAOFType) {
      resp.data.arrData.count = 1;
      resp.data.arrData.contents = (Resp *)malloc(sizeof(Resp));

      Resp *cmdEle = resp.data.arrData.contents;
      cmdEle->type = eString;
      cmdEle->data.strData.data = RUNAOF;
      cmdEle->data.strData.dataLen = strlen(RUNAOF);
    } else if (cmd->type == FlushAllType) {
      resp.data.arrData.count = 1;
      resp.data.arrData.contents = (Resp *)malloc(sizeof(Resp));

      Resp *cmdEle = resp.data.arrData.contents;
      cmdEle->type = eString;
      cmdEle->data.strData.data = FLUSHALL;
      cmdEle->data.strData.dataLen = strlen(FLUSHALL);
    } else {
      break;
    }
    CharP data = {};
    int res = serializeResp(&resp, &data.data, &data.len);
    free(resp.data.arrData.contents);
    assert(res == 0);

    if (msg.data == NULL) {
      msg = data;
    } else {
      size_t len = data.len + msg.len;
      char *p = (char *)malloc(len);
      memcpy(p, msg.data, msg.len);
      memcpy(p + msg.len, data.data, data.len);
      free(msg.data);
      free(data.data);
      msg.data = p;
      msg.len = len;
    }
  }
  return msg;
}

// 循环接收直到解析出 expectedCount 个完整 RESP 回复
// 成功返回 0，失败返回 -1
static int recvRespAll(int fd, Resp *respArray, int expectedCount, CharP *outBuffer) {
  CharP recvBuf = {};
  size_t parsedLen = 0;
  int parsedCount = 0;

  while (parsedCount < expectedCount) {
    char tempBuf[BufferSize];
    int r = recv(fd, tempBuf, sizeof(tempBuf), 0);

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
      int res = analysisResp(recvBuf.data + parsedLen, recvBuf.len - parsedLen,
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
static void copyRespData(Resp *resp) {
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
static int validateResp(const CMD *cmd, const Resp *resp) {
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
    if (resp->data.binStrData.dataLen == -1) {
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

static int request(int fd, CMD *cmds, int size) {
  // 1. 编码命令为 RESP 消息
  CharP msg = cmdToRespMsg(cmds, size);
  if (msg.data == NULL)
    return -1;

  // 2. 发送消息
  if (sendTo(fd, &msg) != msg.len) {
    free(msg.data);
    return -1;
  }
  free(msg.data);

  // 3. 接收并解析回复
  Resp *respArray = (Resp *)calloc(size, sizeof(Resp));
  CharP recvBuf = {};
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

void memoryTest(struct sockaddr_in *addr, size_t startCount, size_t requestCount) {
  int fd = creatConnectedFd(addr);
  if (fd == -1)
    return;
  /*{
          CMD cmd = {};
          cmd.type = ShutdownType;
          int res = request(fd, &cmd, 1);
  }*/
  {
    CMD dbSize = {};
    dbSize.type = DBSizeType;
    printf("initial ");
    int size = request(fd, &dbSize, 1);
  }

  static int groupSize = 5;
  srand((unsigned int)time(NULL));

  size_t key = 0;
  char keyBuffer[20] = {};

  Vector_size_t appendKeys = {};
  vector_init(&appendKeys, startCount);

  CMD *cmds = (CMD *)malloc(sizeof(CMD) * groupSize);

  size_t appendSize = startCount / groupSize;
  printf("Padding data\n");
  for (size_t i = 0; i < appendSize; i++) {
    for (size_t j = 0; j < groupSize; j++) {
      CMD *cmd = cmds + j;
      cmd->type = SetType;

      int len = snprintf(keyBuffer, 20, "%d", key);
      vector_push_back(&appendKeys, key);
      key++;

      cmd->key.data = (char *)malloc(len);
      cmd->key.len = len;
      memcpy(cmd->key.data, keyBuffer, len);

      /*cmd->value.data = (char*)malloc(len);
      cmd->value.len = len;
      memcpy(cmd->value.data, keyBuffer, len);*/

      cmd->value.data = generateRandomString(1, KeyRangeMax, &len);
      cmd->value.len = len;
    }

    int res = request(fd, cmds, groupSize);

    /*for (size_t j = 0; j < groupSize; j++)
    {
            CMD* cmd = cmds + j;
            cmd->type = GetType;
    }
    res = request(fd, cmds, groupSize);
    if (res == -2)
    {
            printf("SET Value error \n");
    }*/

    for (size_t j = 0; j < groupSize; j++) {
      CMD *cmd = cmds + j;
      free(cmd->key.data);
      free(cmd->value.data);
    }

    if (res == -1) {
      free(cmds);
      printf("Request fail\n");
      return;
    }
  }

  printf("Fill in completed\n");
  {
    CMD dbSize = {};
    dbSize.type = DBSizeType;
    int size = request(fd, &dbSize, 1);
  }

  printf("Start testing\n");
  Vector_size_t requesKeys = {};
  vector_init(&requesKeys, requestCount);

  size_t requestSize = requestCount / groupSize;
  for (size_t i = 0; i < requestSize; i++) {
    memset(cmds, 0, sizeof(CMD) * groupSize);
    int keyLen = 0;
    for (size_t j = 0; j < groupSize; j++) {
      CMD *cmd = cmds + j;

      if (j < 3) // Set
      {
        cmd->type = SetType;
        keyLen = snprintf(keyBuffer, 20, "%d", key);

        cmd->key.data = (char *)malloc(keyLen);
        cmd->key.len = keyLen;
        memcpy(cmd->key.data, keyBuffer, keyLen);

        // cmd->value.data = generateRandomString(1, 4096, &cmd->value.len);
        int len = 0;
        cmd->value.data = generateRandomString(1, KeyRangeMax, &len);
        cmd->value.len = len;
        if (j != 2) //
          vector_push_back(&requesKeys, key);
        key++;
      } else {
        if (j == 3)
          cmd->type = GetType;
        else
          cmd->type = DelType;

        cmd->key.data = (char *)malloc(keyLen);
        cmd->key.len = keyLen;
        memcpy(cmd->key.data, keyBuffer, keyLen);
      }
    }
    int res = request(fd, cmds, groupSize);

    for (size_t j = 0; j < groupSize; j++) {
      CMD *cmd = cmds + j;
      free(cmd->key.data);
      if (cmd->value.data != NULL)
        free(cmd->value.data);
    }

    if (res == -1) {
      free(cmds);
      printf("Request fail\n");
      return;
    }
  }

  size_t delReqSize = requesKeys.size / groupSize;
  size_t singleSize = requesKeys.size % groupSize;
  size_t pos = 0;
  for (size_t i = 0; i < delReqSize; i++) {
    for (size_t j = 0; j < groupSize; j++) {
      CMD *cmd = cmds + j;
      cmd->type = DelType;

      size_t key = vector_get(&requesKeys, pos);
      pos++;
      int len = snprintf(keyBuffer, 20, "%d", key);

      cmd->key.data = (char *)malloc(len);
      cmd->key.len = len;
      memcpy(cmd->key.data, keyBuffer, len);
    }

    int res = request(fd, cmds, groupSize);
    for (size_t j = 0; j < groupSize; j++) {
      CMD *cmd = cmds + j;
      free(cmd->key.data);
    }
    if (res == -1) {
      free(cmds);
      printf("Request fail\n");
      return;
    }
  }

  for (size_t i = 0; i < singleSize; i++) {
    CMD cmd = {};
    cmd.type = DelType;

    size_t key = vector_get(&requesKeys, pos);
    pos++;
    int len = snprintf(keyBuffer, 20, "%d", key);

    cmd.key.data = (char *)malloc(len);
    cmd.key.len = len;
    memcpy(cmd.key.data, keyBuffer, len);

    int res = request(fd, &cmd, 1);
    free(cmd.key.data);
    if (res == -1) {
      free(cmds);
      printf("Request fail\n");
      return;
    }
  }
  vector_free(&requesKeys);

  printf("End the test\n");
  {
    CMD dbSize = {};
    dbSize.type = DBSizeType;
    int size = request(fd, &dbSize, 1);
  }

  printf("Restore data\n");
  size_t delKey = 0;
  pos = 0;
  for (size_t i = 0; i < appendSize; i++) {
    memset(cmds, 0, sizeof(CMD) * groupSize);
    for (size_t j = 0; j < groupSize; j++) {
      CMD *cmd = cmds + j;
      cmd->type = DelType;
      delKey = vector_get(&appendKeys, pos);
      pos++;
      int len = snprintf(keyBuffer, 20, "%d", delKey);

      cmd->key.data = (char *)malloc(len);
      cmd->key.len = len;
      memcpy(cmd->key.data, keyBuffer, len);
    }

    int res = request(fd, cmds, groupSize);
    for (size_t j = 0; j < groupSize; j++) {
      CMD *cmd = cmds + j;
      free(cmd->key.data);
    }

    if (res == -1) {
      free(cmds);
      printf("Request fail\n");
      return;
    }
  }

  {
    CMD dbSize = {};
    dbSize.type = DBSizeType;
    int size = request(fd, &dbSize, 1);
  }
  printf("finish\n");

  vector_free(&appendKeys);
  free(cmds);
  close(fd);
}

void storeTest(struct sockaddr_in *addr, size_t requestCount, int rdb) {
  int fd = creatConnectedFd(addr);
  if (fd == -1)
    return;

  // AOF
  if (rdb == 1) {
    CMD cmd = {};
    cmd.type = CloseAOFType;
    int res = request(fd, &cmd, 1);
    if (res == 0)
      printf("AOF has been closed\n");
  } else {
    CMD cmd = {};
    cmd.type = RunningAOFType;
    int res = request(fd, &cmd, 1);
    if (res == 0)
      printf("AOF is already running\n");
  }

  static int groupSize = 5;
  srand((unsigned int)time(NULL));

  size_t key = 0;
  char keyBuffer[20] = {};
  CMD *cmds = (CMD *)malloc(sizeof(CMD) * groupSize);

  size_t batchSize = requestCount / groupSize;
  printf("Padding data\n");
  for (size_t i = 0; i < batchSize; i++) {
    for (size_t j = 0; j < groupSize; j++) {
      CMD *cmd = cmds + j;
      memset(cmd, 0, sizeof(CMD));

      cmd->type = SetType;

      int len = snprintf(keyBuffer, 20, "%d", key);
      key++;

      cmd->key.data = (char *)malloc(len);
      cmd->key.len = len;
      memcpy(cmd->key.data, keyBuffer, len);

      cmd->value.data = generateRandomString(1, KeyRangeMax, &len);
      cmd->value.len = len;
    }

    int res = request(fd, cmds, groupSize);

    for (size_t j = 0; j < groupSize; j++) {
      CMD *cmd = cmds + j;
      free(cmd->key.data);
      free(cmd->value.data);
    }

    if (res == -1) {
      free(cmds);
      printf("Request fail\n");
      return;
    }
  }

  size_t onecSize = requestCount % groupSize;
  for (size_t i = 0; i < onecSize; i++) {
    CMD cmd = {};
    cmd.type = SetType;

    int len = snprintf(keyBuffer, 20, "%d", key);
    key++;

    cmd.key.data = (char *)malloc(len);
    cmd.key.len = len;
    memcpy(cmd.key.data, keyBuffer, len);

    cmd.value.data = generateRandomString(1, KeyRangeMax, &len);
    cmd.value.len = len;

    int res = request(fd, cmds, 1);

    free(cmd.key.data);
    free(cmd.value.data);

    if (res == -1) {
      free(cmds);
      printf("Request fail\n");
      return;
    }
  }
  printf("Fill in completed\n");
  {
    CMD dbSize = {};
    dbSize.type = DBSizeType;
    printf("load ");
    int size = request(fd, &dbSize, 1);
  }
  {
    CMD cmd = {};
    cmd.type = ShutdownType;
    int res = request(fd, &cmd, 1);
  }
  printf("Press any key to continue:");
  getchar();

  fd = creatConnectedFd(addr);
  if (fd == -1)
    return;

  printf("Start the verification process\n");

  size_t success = 0;

  for (size_t i = 0; i < batchSize; i++) {
    for (size_t j = 0; j < groupSize; j++) {
      CMD *cmd = cmds + j;
      memset(cmd, 0, sizeof(CMD));
      cmd->type = GetType;
      key--;
      int len = snprintf(keyBuffer, 20, "%d", key);

      cmd->key.data = (char *)malloc(len);
      cmd->key.len = len;
      memcpy(cmd->key.data, keyBuffer, len);
    }

    int res = request(fd, cmds, groupSize);

    for (size_t j = 0; j < groupSize; j++) {
      CMD *cmd = cmds + j;
      free(cmd->key.data);
    }

    if (res == -1) {
      free(cmds);
      printf("Request fail\n");
      return;
    } else if (res == 0) {
      success += groupSize;
    }
  }

  for (size_t i = 0; i < onecSize; i++) {
    CMD cmd = {};
    cmd.type = GetType;
    key--;
    int len = snprintf(keyBuffer, 20, "%d", key);

    cmd.key.data = (char *)malloc(len);
    cmd.key.len = len;
    memcpy(cmd.key.data, keyBuffer, len);

    int res = request(fd, cmds, 1);

    free(cmd.key.data);

    if (res == -1) {
      free(cmds);
      printf("Request fail\n");
      return;
    } else if (res == 0) {
      success++;
    }
  }

  if (success == requestCount)
    printf("Succeed:%d\n", success);
  else
    printf("Error:%d\n", success);

  free(cmds);
  close(fd);
}

//===================== 主从同步测试 =====================

// 发送单条命令并返回 request 结果（0 成功）。val 为 NULL 表示无 value
static int sendOne(int fd, CMDType type, const char *key, int keyLen,
                   const char *val, int valLen) {
  CMD cmd = {};
  cmd.type = type;
  cmd.key.data = (char *)key;
  cmd.key.len = keyLen;
  if (val != NULL) {
    cmd.value.data = (char *)val;
    cmd.value.len = valLen;
  }
  return request(fd, &cmd, 1);
}

// 只发送不等待回复（用于 REPLICAOF：服务端切换为从机是阻塞且不回包的）
static int sendCmdNoReply(int fd, CMD *cmd) {
  CharP msg = cmdToRespMsg(cmd, 1);
  if (msg.data == NULL)
    return -1;
  int res = sendTo(fd, &msg);
  int ok = (res == (int)msg.len) ? 0 : -1;
  free(msg.data);
  return ok;
}

typedef struct
{
  struct sockaddr_in *masterAddr;
  size_t incrCount;
  unsigned startDelayMs;
  size_t okCount; // 输出：成功写入主机的增量条数
} IncrArg;

// 子线程：切换期间并发向主机写增量数据（key/value 均为 "I<i>"）
static void *incrWriterThread(void *arg) {
  IncrArg *a = (IncrArg *)arg;
  usleep(a->startDelayMs * 1000);

  int fd = creatConnectedFd(a->masterAddr);
  if (fd == -1)
    return NULL;

  char keyBuf[24] = {};
  size_t ok = 0;
  for (size_t i = 0; i < a->incrCount; i++) {
    int len = snprintf(keyBuf, sizeof(keyBuf), "I%zu", i);
    if (sendOne(fd, SetType, keyBuf, len, keyBuf, len) == 0)
      ok++;
  }
  a->okCount = ok;
  close(fd);
  return NULL;
}

// 发送单条命令并取回一个回复（回复里的数据已拷贝，需 freeResp(,1) 释放）。成功返回 0
// 用于清场/验证等场景，不像 request 那样打印校验信息
static int sendRecvOne(int fd, CMD *cmd, Resp *outResp) {
  CharP msg = cmdToRespMsg(cmd, 1);
  if (msg.data == NULL)
    return -1;
  int sendRes = sendTo(fd, &msg);
  if (sendRes != (int)msg.len) {
    free(msg.data);
    return -1;
  }

  CharP repMsg = {};
  int got = 0;
  while (!got) {
    memset(fdBuffer, 0, BufferSize);
    int recvRes = recv(fd, fdBuffer, BufferSize, 0);
    if (recvRes > 0) {
      CharP temp = {.data = fdBuffer, .len = recvRes};
      appendChar(&repMsg, &temp, 1);
      size_t uLen = 0;
      if (analysisResp(repMsg.data, repMsg.len, outResp, &uLen) == 0)
        got = 1;
    } else if (recvRes == 0) {
      free(repMsg.data);
      free(msg.data);
      return -1;
    } else if (errno != EAGAIN && errno != EWOULDBLOCK) {
      free(repMsg.data);
      free(msg.data);
      return -1;
    }
  }

  // 回复里的数据指向 repMsg，拷贝出来后才能释放 repMsg
  if (outResp->type == eBulkString && outResp->data.binStrData.dataLen != (size_t)-1 && outResp->data.binStrData.data != NULL) {
    char *p = (char *)malloc(outResp->data.binStrData.dataLen);
    memcpy(p, outResp->data.binStrData.data, outResp->data.binStrData.dataLen);
    outResp->data.binStrData.data = p;
  } else if (outResp->type == eString) {
    char *p = (char *)malloc(outResp->data.strData.dataLen);
    memcpy(p, outResp->data.strData.data, outResp->data.strData.dataLen);
    outResp->data.strData.data = p;
  }

  free(repMsg.data);
  free(msg.data);
  return 0;
}

// DEL（不关心结果，用于清场）
static void clearKey(int fd, const char *key, int keyLen) {
  CMD cmd = {};
  cmd.type = DelType;
  cmd.key.data = (char *)key;
  cmd.key.len = keyLen;
  Resp resp = {};
  if (sendRecvOne(fd, &cmd, &resp) == 0)
    freeResp(&resp, 1);
}

// GET 校验：命中且值与 expect 相等返回 1，否则 0
static int verifyGet(int fd, const char *key, int keyLen, const char *expect, int expectLen) {
  CMD cmd = {};
  cmd.type = GetType;
  cmd.key.data = (char *)key;
  cmd.key.len = keyLen;
  Resp resp = {};
  if (sendRecvOne(fd, &cmd, &resp) != 0)
    return 0;

  int hit = 0;
  if (resp.type == eBulkString && resp.data.binStrData.dataLen == (size_t)expectLen && resp.data.binStrData.data != NULL && memcmp(resp.data.binStrData.data, expect, expectLen) == 0)
    hit = 1;

  freeResp(&resp, 1);
  return hit;
}

// 主从同步测试：
// 1.清空主机后用增删交替灌全量数据
// 2.向从机发 REPLICAOF 切换，切换期间并发向主机写增量
// 3.切换完成后从从机 GET 校验
// 4.输出全量/增量分开的同步统计
void syncTest(struct sockaddr_in *masterAddr, struct sockaddr_in *slaveAddr,
              size_t fullCount, size_t incrCount) {
  srand((unsigned int)time(NULL));

  int mfd = creatConnectedFd(masterAddr);
  if (mfd == -1) {
    printf("connect master fail\n");
    return;
  }

  // 1. 清空主机测试键
  printf("[1] 清空主机测试键...\n");
  CMD cmd = {};
  cmd.type = FlushAllType;
  Resp resp = {};
  if (sendRecvOne(mfd, &cmd, &resp) == 0)
    freeResp(&resp, 1);

  // 2. 灌全量：SET F<i>（value=key），并穿插抛弃键 T<i> 的 SET+DEL 体现"增删同时"
  char keyBuf[24] = {};
  printf("[2] 灌入全量数据 %zu 条（增删交替）...\n", fullCount);
  size_t masterSet = 0;
  for (size_t i = 0; i < fullCount; i++) {
    int len = snprintf(keyBuf, sizeof(keyBuf), "F%zu", i);
    if (sendOne(mfd, SetType, keyBuf, len, keyBuf, len) == 0)
      masterSet++;

    // 每 4 条在同一批次里 SET 一个抛弃键再 DEL 它
    if (i % 4 == 0) {
      char tBuf[24] = {};
      int tl = snprintf(tBuf, sizeof(tBuf), "T%zu", i);
      CMD batch[2] = {};
      batch[0].type = SetType;
      batch[0].key.data = tBuf;
      batch[0].key.len = tl;
      batch[0].value.data = tBuf;
      batch[0].value.len = tl;
      batch[1].type = DelType;
      batch[1].key.data = tBuf;
      batch[1].key.len = tl;
      request(mfd, batch, 2);
    }
  }

  // 3. 触发从机切换 + 并发写增量
  printf("[3] 触发从机切换并并发写增量 %zu 条...\n", incrCount);
  IncrArg ia = {};
  ia.masterAddr = masterAddr;
  ia.incrCount = incrCount;
  // 不延时：增量与从机切换并发进行。
  ia.startDelayMs = 0;
  ia.okCount = 0;

  int sfd = creatConnectedFd(slaveAddr);
  if (sfd == -1) {
    printf("connect slave fail\n");
    close(mfd);
    return;
  }

  // 向从机发 REPLICAOF（只发不等回复，否则切换阻塞会卡死客户端）
  char mip[INET_ADDRSTRLEN] = {};
  inet_ntop(AF_INET, &masterAddr->sin_addr, mip, sizeof(mip));
  char mport[8] = {};
  snprintf(mport, sizeof(mport), "%d", ntohs(masterAddr->sin_port));

  CMD rep = {};
  rep.type = ReplicaOfType;
  rep.key.data = mip;
  rep.key.len = strlen(mip);
  rep.value.data = mport;
  rep.value.len = strlen(mport);
  sendCmdNoReply(sfd, &rep);

  // 发送增量数据
  pthread_t th;
  pthread_create(&th, NULL, incrWriterThread, &ia);

  // 用一个 DBSIZE 等待从机切换完成（从机切换期间阻塞，处理完才回这个 DBSIZE）
  {
    printf("    等待从机切换完成...\n");
    CMD db = {};
    db.type = DBSizeType;
    request(sfd, &db, 1);
  }

  pthread_join(th, NULL);
  printf("    增量写入主机成功 %zu 条\n", ia.okCount);

  // 4. 从从机验证全量、增量
  printf("[4] 从从机验证数据...\n");
  size_t fullHit = 0;
  size_t incrHit = 0;
  for (size_t i = 0; i < fullCount; i++) {
    int len = snprintf(keyBuf, sizeof(keyBuf), "F%zu", i);
    if (verifyGet(sfd, keyBuf, len, keyBuf, len))
      fullHit++;
  }
  for (size_t i = 0; i < incrCount; i++) {
    int len = snprintf(keyBuf, sizeof(keyBuf), "I%zu", i);
    if (verifyGet(sfd, keyBuf, len, keyBuf, len))
      incrHit++;
  }

  // 5. 输出报告
  printf("\n========== 主从同步测试报告 ==========\n");
  printf("主机 SET 全量数据 : %zu 条\n", masterSet);
  printf("并发写入增量数据  : %zu 条（成功 %zu）\n", incrCount, ia.okCount);
  printf("从机全量同步命中  : %zu / %zu\n", fullHit, masterSet);
  printf("从机增量同步命中  : %zu / %zu\n", incrHit, ia.okCount);
  printf("======================================\n");

  close(sfd);
  close(mfd);
}
