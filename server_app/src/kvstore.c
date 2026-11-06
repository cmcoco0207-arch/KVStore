#define _GNU_SOURCE
#include "base.h"
#include "kvlog.h"
#include "protocol.h"
#include "resp.h"
#include <arpa/inet.h>
#include <ctype.h>
#include <dirent.h>
#include <dlfcn.h>
#include <fcntl.h>
#include <linux/bpf.h>
#include <poll.h>
#include <pthread.h>
#include <sched.h>
#include <signal.h>
#include <spawn.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <sys/time.h>
#include <sys/un.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#include "../include/aof.h"
// #include "../include/defer.h"
#include "../include/dispatcher.h"
#include "../include/distributed.h"
#include "../include/helperFun.h"
#include "../include/kvHash.h"
#include "../include/kvRbTree.h"
#include "../include/kvSkiplist.h"
#include "../include/kvstore.h"
#include "../include/serialize.h"
#include "../include/syncCommand.h"

#define MaxKeyLen 4096
#define NPOS ((size_t)-1)
#define MAX_CONCURRENT_FULL_SYNCS 3
#define MAX_COPY_BUFFER_BYTES (64U * 1024U * 1024U)

extern void registerConnectionCloseCB(void (*cb)(int fd));

// SyncTool g_sync;
RBTree g_rbTree;
HashTable g_hash;
SkipList g_skipList;

int g_pinMapFd = 0;

AOFTool g_aofTool;

// 从机数组
SlaveDev g_slaveDevs[SyncSlaveDevSize];
int g_slaveKey = 1000;

pid_t g_syncAppPid = -1; // 同步进程的pid

static int g_startupConsoleFd = -1;
static pid_t g_serverPid;
static volatile sig_atomic_t g_serviceReady;
static char g_configWarning[128];
static int g_allocatorConfigError; // 记录配置文件中是否配置了错误的选项

static void lockPoolBeforeFork(void) { lockMemPoolForFork(&kv_memPool); }
static void unlockPoolAfterFork(void) { unlockMemPoolAfterFork(&kv_memPool); }

// 作为从机模式时从主机处请求的Key
int g_slaveHandle = 0;

// 当前对话的fd，回调前设置回调后重置
int g_CurrentSessionFd = -1;

static int getSlaveKey() { return g_slaveKey++; }

// 封装处理pin map接口

// 获取可用SlaveDev
static SlaveDev *getUsableSlaveDev() {

  for (int i = 0; i < SyncSlaveDevSize; i++) {
    SyncSlaveDev info = {};
    union bpf_attr attr = {
        .map_fd = g_pinMapFd,
        .key = (uint64_t)(uintptr_t)&i,
        .value = (uint64_t)(uintptr_t)&info,
    };
    if (syscall(SYS_bpf, BPF_MAP_LOOKUP_ELEM, &attr, sizeof(attr)) != 0)
      continue;
    if (info.devId == 0)
      return &g_slaveDevs[i];
  }
  return NULL;
}

// 更新状态
static int slaveMapUpdate(int idx, SlaveDev *info) {
  if (idx < 0 || idx >= SyncSlaveDevSize || info == NULL) {
    errno = EINVAL;
    return -1;
  }
  fprintf(stdout, "slaveMapUpdate: idx=%d state=%d\n", idx, info->state);
  SyncSlaveDev dev = {};
  dev.devId = info->devId;
  dev.port = info->port;
  dev.ip = info->ip;
  dev.state = info->state;

  __u32 key = (__u32)idx;
  union bpf_attr attr = {
      .map_fd = (__u32)g_pinMapFd,
      .key = (uint64_t)(uintptr_t)&key,
      .value = (uint64_t)(uintptr_t)&dev,
      .flags = BPF_ANY,
  };
  int result = (int)syscall(SYS_bpf, BPF_MAP_UPDATE_ELEM, &attr, sizeof(attr));
  if (result == 0)
    log_info("replica state slot=%d handle=%d state=%d fd=%d", idx,
             info->devId, info->state, info->syncFd);
  else
    log_error("replica state update failed slot=%d handle=%d state=%d errno=%d",
              idx, info->devId, info->state, errno);
  return result;
}

static int getPinMapFd() {
  union bpf_attr attr = {};
  attr.pathname = (uintptr_t)_config.pinMapPath;
  return (int)syscall(SYS_bpf, BPF_OBJ_GET, &attr, sizeof(attr));
}

// 从pinmap中同步数据 同步进程在无法与从机同步时将会更新SyncSlaveDev中的devId
static void syncDevInfor() {
  for (size_t i = 0; i < SyncSlaveDevSize; i++) {
    SyncSlaveDev info = {};
    union bpf_attr attr = {
        .map_fd = g_pinMapFd,
        .key = (uint64_t)(uintptr_t)&i,
        .value = (uint64_t)(uintptr_t)&info,
    };
    if (syscall(SYS_bpf, BPF_MAP_LOOKUP_ELEM, &attr, sizeof(attr)) != 0)
      continue;
    SlaveDev *dev = &g_slaveDevs[i];
    dev->devId = info.devId;
  }
}

static int findSlaveDev(int key) {
  syncDevInfor();

  for (size_t i = 0; i < SyncSlaveDevSize; i++) {
    SyncSlaveDev info = {};
    union bpf_attr attr = {
        .map_fd = g_pinMapFd,
        .key = (uint64_t)(uintptr_t)&i,
        .value = (uint64_t)(uintptr_t)&info,
    };
    if (syscall(SYS_bpf, BPF_MAP_LOOKUP_ELEM, &attr, sizeof(attr)) != 0)
      continue;

    if (info.devId == key)
      return (int)i;
  }
  return -1;
}

static int activeFullSyncCount(void) {
  int count = 0;
  for (int i = 0; i < SyncSlaveDevSize; i++) {
    if (g_slaveDevs[i].devId != 0 && g_slaveDevs[i].syncFd > 0
        && g_slaveDevs[i].state < 2)
      count++;
  }
  return count;
}

static void clearFullSyncSlot(int index, const char *reason) {
  SlaveDev *dev = &g_slaveDevs[index];
  log_error("full sync failed slot=%d handle=%d fd=%d state=%d reason=%s",
            index, dev->devId, dev->syncFd, dev->state, reason);
  fprintf(stderr, "Full sync handle=%d fd=%d failed: %s\n",
          dev->devId, dev->syncFd, reason);
  SlaveDev empty = {};
  if (slaveMapUpdate(index, &empty) != 0)
    fprintf(stderr, "Clear full sync map slot %d failed: %s\n",
            index, strerror(errno));
  copyBufferDestroy(&dev->copyBuffer);
  memset(dev, 0, sizeof(*dev));
}

static void onConnectionClosed(int fd) {
  for (int i = 0; i < SyncSlaveDevSize; i++) {
    SlaveDev *dev = &g_slaveDevs[i];
    if (dev->devId == 0 || dev->syncFd != fd)
      continue;
    if (dev->state < 2)
      clearFullSyncSlot(i, "connection closed");
    else
      dev->syncFd = 0;
  }
}

// 建立带超时的非阻塞连接
static int connectToWithTimeout(const char *ip, short port, int timeoutMs) {
  int fd = socket(AF_INET, SOCK_STREAM, 0);
  if (fd < 0)
    return -1;

  int flags = fcntl(fd, F_GETFL, 0);
  if (flags < 0 || fcntl(fd, F_SETFL, flags | O_NONBLOCK) != 0) {
    close(fd);
    return -1;
  }

  struct sockaddr_in serverAddr = {};
  serverAddr.sin_family = AF_INET;
  serverAddr.sin_addr.s_addr = inet_addr(ip);
  serverAddr.sin_port = htons(port);

  if (connect(fd, (struct sockaddr *)&serverAddr, sizeof(serverAddr)) == 0)
    return fd;

  if (errno != EINPROGRESS) {
    close(fd);
    return -1;
  }

  struct pollfd pollFd = {
      .fd = fd,
      .events = POLLOUT,
  };
  int pollRet;
  do {
    pollRet = poll(&pollFd, 1, timeoutMs);
  } while (pollRet < 0 && errno == EINTR);

  if (pollRet <= 0) {
    close(fd);
    return -1;
  }

  int socketError = 0;
  socklen_t errorLen = sizeof(socketError);
  if (getsockopt(fd, SOL_SOCKET, SO_ERROR, &socketError, &errorLen) != 0
      || socketError != 0) {
    close(fd);
    return -1;
  }
  return fd;
}

// 通知主机，本机脱离从机状态。
static int notifyMasterDisconnect() {
  if (_config.mainIP == NULL || g_slaveHandle <= 0)
    return 0;

  int masterFd = connectToWithTimeout(_config.mainIP, _config.mainPort, 500);
  if (masterFd < 0)
    return -1;

  char handle[64] = {};
  intToStr(g_slaveHandle, handle, sizeof(handle));

  Resp contents[2] = {};
  contents[0].type = eBulkString;
  contents[0].data.strData.data = PSYNDISCONNECTCMD;
  contents[0].data.strData.dataLen = strlen(PSYNDISCONNECTCMD);
  contents[1].type = eBulkString;
  contents[1].data.strData.data = handle;
  contents[1].data.strData.dataLen = strlen(handle);

  Resp request = {};
  request.type = eArr;
  request.data.arrData.count = 2;
  request.data.arrData.contents = contents;

  CharP requestData = {};
  if (serializeResp(&request, &requestData.buffer, &requestData.length) != 0) {
    close(masterFd);
    return -1;
  }

  int result = -1;
  if (sendAll(masterFd, requestData.buffer, requestData.length)
      == requestData.length) {
    char replyData[5] = {};
    ssize_t replyLen = recvAll(masterFd, replyData, sizeof(replyData), 500);
    if (replyLen == (ssize_t)sizeof(replyData)) {
      Resp reply = {};
      size_t usedLen = 0;
      if (analysisResp(replyData, sizeof(replyData), &reply, &usedLen) == 0
          && reply.type == eString
          && reply.data.strData.dataLen == 2
          && memcmp(reply.data.strData.data, "OK", 2) == 0) {
        result = 0;
      }
      freeResp(&reply, 0);
    }
  }

  kvs_free(requestData.buffer);
  close(masterFd);
  return result;
}

// static SyncSlaveDev *findSyncSlaveDev(int key) {
//   for (size_t i = 0; i < SlaveDevSize; i++) {
//     if (g_syncSlaveDevs[i].devId == key) {
//       return &g_syncSlaveDevs[i];
//     }
//   }
//   return NULL;
// }

// 写入增量缓冲区
static void inputSlaveDevCopyBuffer(ProtocolCMD *cmd) {
  char *p = NULL;
  size_t len = 0;
  if (serializeProtocolCMD(cmd, &p, &len) != 0) {
    fprintf(stderr, "Serialize copy buffer command failed\n");
    return;
  }

  for (size_t i = 0; i < SyncSlaveDevSize; i++) {
    if (g_slaveDevs[i].devId != 0 && g_slaveDevs[i].state == 1) {
      CopyBuffer *cb = &g_slaveDevs[i].copyBuffer;
      if (cb->bytes > MAX_COPY_BUFFER_BYTES
          || len > MAX_COPY_BUFFER_BYTES - cb->bytes
          || copyBufferAppend(cb, p, len) != 0) {
        int fd = g_slaveDevs[i].syncFd;
        clearFullSyncSlot((int)i, "CopyBuffer limit or allocation failure");
        if (fd > 0)
          shutdown(fd, SHUT_RDWR);
      }
    }
  }
  free(p);
}

SerializeBufferInfor *cbOprInfor = NULL;
int cbOprPos = -1;
static void trCB(CharP *key, CharP *value) {
  memcpy(&cbOprInfor->keys[cbOprPos], key, sizeof(CharP));
  memcpy(&cbOprInfor->values[cbOprPos], value, sizeof(CharP));
  cbOprPos++;
}

// 回收子进程，避免僵尸进程
static void sigchldHandler(int sig __attribute__((unused))) {
  int saved_errno = errno; // 保存原 errno，防止污染
  pid_t pid;
  int status;

  // 必须循环，因为多个 SIGCHLD 信号可能合并成一个
  while ((pid = waitpid(-1, &status, WNOHANG /*非阻塞*/)) > 0) {
    if (WIFEXITED(status)) {
      // 子进程正常退出
      int exit_code = WEXITSTATUS(status);
      if (exit_code != 0) {
        fprintf(stderr, "Child process %d exited with code %d\n", pid, exit_code);
      }
    } else if (WIFSIGNALED(status)) {
      // 子进程被信号杀死
      fprintf(stderr, "Child process %d killed by signal %d\n", pid, WTERMSIG(status));
    }
  }

  errno = saved_errno;
}

static void launchUDS() {

  _config.udsServerFd = 0;

  int usdServer = socket(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK, 0);
  struct sockaddr_un unAddr = {};
  unAddr.sun_family = AF_UNIX;
  strcpy(unAddr.sun_path, _config.udsPath);

  if (bind(usdServer, (struct sockaddr *)&unAddr,
           sizeof(struct sockaddr_un))
      != 0) {
    printf("bind error:%s\n", strerror(errno));
  } else {
    listen(usdServer, 1);
    _config.udsServerFd = usdServer;
  }
}

static int initAOFTool() {
  struct timeval tv;
  gettimeofday(&tv, NULL);
  long long currentTime = (long long)tv.tv_sec * 1000 + tv.tv_usec / 1000;
  char fileName[32] = {};
  int size = sprintf(fileName, "%lld", currentTime);
  strcpy(fileName + size, ".aof.kv");
  if (creatAOFTool(&g_aofTool, fileName, 128) != 0) {
    printf("Create AOF tool fail\n");
    return -1;
  }
  return 0;
}

// 清空存储引擎
static void clearEngine() {
  if (_config.structure == eRbtree) {
    rbTreeDestory(&g_rbTree);
    rbTreeCreate(&g_rbTree);
  } else if (_config.structure == eHash) {
    hashDestory(&g_hash);
    hashCreate(&g_hash);
  } else if (_config.structure == eSkipList) {
    skipListDestory(&g_skipList);
    skipListCreate(&g_skipList);
  }
}

// Gemini
static int checkFilename(const char *filename, int *type) {
  if (!filename)
    return 0;
  *type = 0;

  const char *dot1 = strchr(filename, '.');
  if (!dot1)
    return 0;

  const char *dot2 = strchr(dot1 + 1, '.');
  if (!dot2)
    return 0;

  const char *dot3 = strchr(dot2 + 1, '.');
  if (dot3)
    return 0;

  int third_len = strlen(dot2 + 1);
  if (third_len != 2 || strncmp(dot2 + 1, "kv", 2) != 0) {
    return 0;
  }
  int second_len = dot2 - (dot1 + 1);
  if (second_len == 3) {
    if (strncmp(dot1 + 1, "aof", 3) == 0) {
      if (type)
        *type = 1;
      return 1;
    } else if (strncmp(dot1 + 1, "rdb", 3) == 0) {
      if (type)
        *type = 2;
      return 1;
    }
  }

  return 0;
}

static int doCMD(ProtocolCMD *cmd, CharP *reply);

static int execRDBToPath(const char *fileName) {
  SerializeBufferInfor bufferInfor = {};
  bufferInfor.version = 1;
  switch (_config.structure) {
  case eRbtree: {
    bufferInfor.count = (uint)rbTreeSize(&g_rbTree);
    mallocBufferInfor(&bufferInfor);

    cbOprInfor = &bufferInfor;
    cbOprPos = 0;
    rbTreeTraverse(&g_rbTree, &trCB);
    cbOprInfor = NULL;
    cbOprPos = 0;
  } break;
  case eHash: {
    bufferInfor.count = hashCount(&g_hash);
    mallocBufferInfor(&bufferInfor);

    cbOprInfor = &bufferInfor;
    cbOprPos = 0;
    hashTraverse(&g_hash, &trCB);
    cbOprInfor = NULL;
    cbOprPos = 0;
  } break;
  case eSkipList: {
    bufferInfor.count = skipListCount(&g_skipList);
    mallocBufferInfor(&bufferInfor);

    cbOprInfor = &bufferInfor;
    cbOprPos = 0;
    skipListTraverse(&g_skipList, &trCB);
    cbOprInfor = NULL;
    cbOprPos = 0;
  } break;
  default:
    break;
  }

  int result = serializeArrayOut((char *)fileName, &bufferInfor);

  for (size_t i = 0; i < bufferInfor.count; i++) {
    CharP *key = bufferInfor.keys + i;
    destroyChar(key);
    CharP *value = bufferInfor.values + i;
    destroyChar(value);
  }
  freeBufferInfor(&bufferInfor);
  return result;
}

static char *execRDB() {
  struct timeval tv;
  gettimeofday(&tv, NULL);
  long long currentTime = (long long)tv.tv_sec * 1000 + tv.tv_usec / 1000;
  static char fileName[32] = {};
  snprintf(fileName, sizeof(fileName), "%lld.rdb.kv", currentTime);
  execRDBToPath(fileName);
  return fileName;
}

static int doRDB() {
  printf("Exec RDB\n");
  pid_t pid = fork();
  if (pid > 0)
    return pid;

  if (pid < 0) {
    printf("Fork fail\n");
    return -1;
  }

  execRDB();

  exit(0);
}

static int exitKVStore() {
  if (_config.grade == eSlaver) {
    kvs_free(_config.mainIP);
    _config.mainIP = NULL;
  }

  int pid = doRDB();
  if (pid <= 0)
    return -1;

  int aofResult = 0;
  if (_config.aofStatus == 1) {
    aofResult = destroyAOFTool(&g_aofTool);
    memset(&g_aofTool, 0, sizeof(AOFTool));
  }

  _exitKV = 1;
  if (pid != -1) {
    int statloc = 0;
    while (waitpid(pid, &statloc, WNOHANG) == 0)
      usleep(100000);
  }
  printf("Exit\n");
  return aofResult;
}

// SET Key Value
// tokens[0] : SET
// tokens[1] : Key
// tokens[2] : Value

static int kvSet(CharP *key, CharP *value) {
  int res = -1;
  switch (_config.structure) {
  case eRbtree: {
    res = rbTreeSet(&g_rbTree, key, value);
  } break;
  case eHash: {
    res = hashSet(&g_hash, key, value);
  } break;
  case eSkipList: {
    res = skipListSet(&g_skipList, key, value);
  } break;
  default:
    break;
  }

  return res;
}
static CharP *kvGet(CharP *key) {
  switch (_config.structure) {
  case eRbtree: {
    return rbTreeGet(&g_rbTree, key);
  } break;
  case eHash: {
    return hashGet(&g_hash, key);
  } break;
  case eSkipList: {
    return skipListGet(&g_skipList, key);
  } break;
  default:
    break;
  }
  return NULL;
}
static int kvDel(CharP *key) {
  int res = -1;
  switch (_config.structure) {
  case eRbtree: {
    res = rbTreeDel(&g_rbTree, key);
  } break;
  case eHash: {
    res = hashDel(&g_hash, key);
  } break;
  case eSkipList: {
    res = skipListDel(&g_skipList, key);
  } break;
  default:
    break;
  }
  return res;
}

static int kvExist(CharP *key) {
  switch (_config.structure) {
  case eRbtree: {
    return rbTreeExist(&g_rbTree, key);
  } break;
  case eHash: {
    return hashExist(&g_hash, key);
  } break;
  case eSkipList: {
    return skipListExist(&g_skipList, key);
  } break;
  default:
    break;
  }
  return -1;
}

static int kvDBSize() {
  switch (_config.structure) {
  case eRbtree:
    return rbTreeSize(&g_rbTree);
    break;
  case eHash:
    return hashCount(&g_hash);
    break;
  case eSkipList:
    return skipListCount(&g_skipList);
    break;
  default:
    break;
  }
  return -1;
}

// 执行写操作的函数
// sync_app 通过 ELF 符号名挂载 uprobe，Release 构建也必须保留独立函数。
__attribute__((noinline, used)) static int kvModOpr(int opr, CharP *key,
                                                    CharP *value) {
  int res = -1;
  if (opr == eCmdSet)
    res = kvSet(key, value);
  else if (opr == eCmdDel)
    res = kvDel(key);

  return res;
}

static int syncRDBFromMaster(int masterFd) {
  Resp requestRDB = {};
  requestRDB.type = eArr;
  requestRDB.data.arrData.count = 2;
  requestRDB.data.arrData.contents = (Resp *)kvs_malloc(sizeof(Resp) * 2);
  requestRDB.data.arrData.contents[0].type = eBulkString;
  requestRDB.data.arrData.contents[0].data.strData.data = PSYNCRDBCMD;
  requestRDB.data.arrData.contents[0].data.strData.dataLen = strlen(PSYNCRDBCMD);

  requestRDB.data.arrData.contents[1].type = eBulkString;
  char handle[64] = {};
  intToStr(g_slaveHandle, handle, 64);

  requestRDB.data.arrData.contents[1].data.strData.data = handle;
  requestRDB.data.arrData.contents[1].data.strData.dataLen = strlen(handle);

  CharP pChar = {};
  serializeResp(&requestRDB, &pChar.buffer, &pChar.length);
  kvs_free(requestRDB.data.arrData.contents);

  size_t ret = sendAll(masterFd, pChar.buffer, pChar.length);
  if (ret != pChar.length) {
    printf("Send PSYNC command fail\n");
    log_error("RDB request failed handle=%d fd=%d sent=%zu expected=%zu",
              g_slaveHandle, masterFd, ret, pChar.length);
    kvs_free(pChar.buffer);
    close(masterFd);
    return -2;
  }
  kvs_free(pChar.buffer);

  /*接收RDB数据*/
  // 先接收RDB文件大小，准备接收缓冲区
  size_t recvSize = sizeof(size_t);
  if (recvAll(masterFd, (char *)&recvSize, sizeof(size_t), 30000) != sizeof(size_t)) {
    printf("Recv RDB file size fail\n");
    log_error("RDB header receive failed handle=%d fd=%d", g_slaveHandle,
              masterFd);
    close(masterFd);
    return -2;
  }

  if (recvSize == NPOS) {
    printf("Recv RDB file size fail\n");
    log_error("RDB rejected handle=%d fd=%d", g_slaveHandle, masterFd);
    close(masterFd);
    return -2;
  } else if (recvSize == 0) {
    printf("No RDB file data\n");
    log_info("RDB empty handle=%d fd=%d", g_slaveHandle, masterFd);
    return 0;
  }

  // 接收RDB文件内容
  char *mapData = mmap(NULL, recvSize, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
  if (mapData == MAP_FAILED) {
    printf("Recv RDB file mmap fail\n");
    log_error("RDB allocation failed handle=%d bytes=%zu errno=%d",
              g_slaveHandle, recvSize, errno);
    close(masterFd);
    return -2;
  }
  if ((size_t)recvAll(masterFd, mapData, recvSize, 30000) != recvSize) {
    printf("Recv RDB file fail\n");
    log_error("RDB body receive failed handle=%d bytes=%zu fd=%d",
              g_slaveHandle, recvSize, masterFd);
    munmap(mapData, recvSize);
    close(masterFd);
    return -2;
  }

  // 载入RBD数据
  SerializeBufferInfor bufferInfor = {};
  int parseResult = serializeArrayIn(mapData, recvSize, &bufferInfor);
  if (parseResult != 0) {
    log_error("RDB parse failed handle=%d bytes=%zu error=%d",
              g_slaveHandle, recvSize, parseResult);
    munmap(mapData, recvSize);
    close(masterFd);
    return -2;
  }
  for (uint i = 0; i < bufferInfor.count; i++) {
    CharP *key = &bufferInfor.keys[i];
    CharP *value = &bufferInfor.values[i];
    kvSet(key, value);
    destroyChar(key);
    destroyChar(value);
  }
  munmap(mapData, recvSize);
  log_info("RDB applied handle=%d bytes=%zu keys=%u", g_slaveHandle,
           recvSize, bufferInfor.count);
  freeBufferInfor(&bufferInfor);
  return 0;
}

static int syncCopyCacheFromMaster(int masterFd) {
  // 请求复制缓冲区数据
  Resp requestRDB = {};
  requestRDB.type = eArr;
  requestRDB.data.arrData.count = 2;
  requestRDB.data.arrData.contents = (Resp *)kvs_malloc(sizeof(Resp) * 2);
  requestRDB.data.arrData.contents[0].type = eBulkString;
  requestRDB.data.arrData.contents[0].data.strData.data = PSYNOFFSETCMD;
  requestRDB.data.arrData.contents[0].data.strData.dataLen = strlen(PSYNOFFSETCMD);

  requestRDB.data.arrData.contents[1].type = eBulkString;
  char handle[64] = {};
  intToStr(g_slaveHandle, handle, 64);

  requestRDB.data.arrData.contents[1].data.strData.data = handle;
  requestRDB.data.arrData.contents[1].data.strData.dataLen = strlen(handle);

  {
    CharP pChar = {};
    serializeResp(&requestRDB, &pChar.buffer, &pChar.length);
    kvs_free(requestRDB.data.arrData.contents);

    size_t ret = sendAll(masterFd, pChar.buffer, pChar.length);
    if (ret != pChar.length) {
      printf("Send PSYNC command fail\n");
      log_error("copy buffer request failed handle=%d fd=%d sent=%zu expected=%zu",
                g_slaveHandle, masterFd, ret, pChar.length);
      kvs_free(pChar.buffer);
      close(masterFd);
      return -2;
    }
    kvs_free(pChar.buffer);
  }

  /*读取增量数据*/
  // 读取长度
  size_t recvSize = 0;
  if (recvAll(masterFd, (char *)&recvSize, sizeof(size_t), 30000) != sizeof(size_t)) {
    printf("Recv copy buffer size fail\n");
    log_error("copy buffer header receive failed handle=%d fd=%d",
              g_slaveHandle, masterFd);
    close(masterFd);
    return -2;
  }

  printf("Pending copy size:%zu\n", recvSize);
  log_info("copy buffer received header handle=%d bytes=%zu fd=%d",
           g_slaveHandle, recvSize, masterFd);

  if (recvSize == NPOS) {
    printf("Recv copy buffer size fail\n");
    log_error("copy buffer rejected handle=%d fd=%d", g_slaveHandle,
              masterFd);
    close(masterFd);
    return -2;
  } else if (recvSize == 0) {
    printf("No copy buffer data\n");
    log_info("copy buffer empty handle=%d fd=%d", g_slaveHandle, masterFd);
    close(masterFd);
    return 0;
  }

  char *recvMMap = mmap(NULL, recvSize, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
  if (recvMMap == MAP_FAILED) {
    printf("Recv copy buffer mmap fail\n");
    log_error("copy buffer allocation failed handle=%d bytes=%zu errno=%d",
              g_slaveHandle, recvSize, errno);
    close(masterFd);
    return -2;
  }

  // 读取增量数据
  if ((size_t)recvAll(masterFd, recvMMap, recvSize, 30000) != recvSize) {
    printf("Recv copy buffer fail\n");
    log_error("copy buffer body receive failed handle=%d bytes=%zu fd=%d",
              g_slaveHandle, recvSize, masterFd);
    munmap(recvMMap, recvSize);
    close(masterFd);
    return -2;
  }

  // 解析 cmd
  int count = 0;
  int applyErrors = 0;
  size_t pos = 0;
  while (1) {
    ProtocolCMD cmd = {};
    int res = analysisProtocolCMD(recvMMap + pos, recvSize - pos, &cmd);
    if (res <= 0)
      break;
    CharP key = {.buffer = cmd.key, .length = cmd.keyLen};
    CharP value = {.buffer = cmd.value, .length = cmd.valueLen};
    int applyResult = 0;
    if (cmd.type == eCmdSet)
      applyResult = kvSet(&key, &value);
    else if (cmd.type == eCmdDel)
      applyResult = kvDel(&key);
    else {
      printf("Unknown type of command\n");
      applyResult = -1;
    }
    if (applyResult != 0)
      applyErrors++;
    pos += res;
    count++;
  }

  printf("Recv copy buffer count:%d\n", count);
  log_info("copy buffer applied handle=%d commands=%d parsed_bytes=%zu total_bytes=%zu apply_errors=%d",
           g_slaveHandle, count, pos, recvSize, applyErrors);
  if (pos != recvSize || applyErrors != 0)
    log_error("copy buffer incomplete handle=%d parsed_bytes=%zu total_bytes=%zu apply_errors=%d",
              g_slaveHandle, pos, recvSize, applyErrors);

  munmap(recvMMap, recvSize);
  return 0;
}

// 切换至从机模式 1.先同步RDB数据 2.再同步主服务器的缓冲区数据
static int switchToSlave() {
  printf("Master addr:%s:%d\n", _config.mainIP, _config.mainPort);

  // 连接主服务器
  int masterFd = connectTo(_config.mainIP, _config.mainPort);
  if (masterFd < 0) {
    printf("Connect to master fail\n");
    return -1;
  }

  // 握手
  do {
    Resp requestRDB = {};
    requestRDB.type = eArr;
    requestRDB.data.arrData.count = 2;
    requestRDB.data.arrData.contents = (Resp *)kvs_malloc(sizeof(Resp) * 2);
    requestRDB.data.arrData.contents[0].type = eBulkString;
    requestRDB.data.arrData.contents[0].data.strData.data = PSYNHANDSHAKECMD;
    requestRDB.data.arrData.contents[0].data.strData.dataLen = strlen(PSYNHANDSHAKECMD);

    // 本机 工作端口
    char portStr[6] = {};
    requestRDB.data.arrData.contents[1].type = eBulkString;
    requestRDB.data.arrData.contents[1].data.strData.data = portStr;
    intToStr((int)_config.startPort, portStr, 6);
    requestRDB.data.arrData.contents[1].data.strData.dataLen = strlen(portStr);

    CharP pChar = {};
    serializeResp(&requestRDB, &pChar.buffer, &pChar.length);
    kvs_free(requestRDB.data.arrData.contents);

    size_t ret = sendAll(masterFd, pChar.buffer, pChar.length);
    if (ret != pChar.length) {
      printf("Send PSYNC command fail\n");
      kvs_free(pChar.buffer);
      close(masterFd);
      return -2;
    }
    kvs_free(pChar.buffer);

    int retryCount = 0;

    CharP readP = {};
    static int bufferLen = 1024 * 24;
    char buffer[bufferLen] = {};
    while (1) {
      memset(buffer, 0, bufferLen);
      int res = recv(masterFd, buffer, bufferLen, 0);
      if (res < 0) {
        if (errno == EINTR || errno == EWOULDBLOCK) {
          if (readP.length == 0) { // 没有接受到任何数据 认为主机繁忙需要等待
            usleep(10000);
            retryCount++;
            if (retryCount >= 50) // 500ms 不响应则不在等待
              break;
            continue;
          } else
            break;
        }

        fprintf(stderr, "recv failed: %s\n", strerror(errno));
        destroyChar(&readP);
        close(masterFd);
        return -2;
      } else if (res == 0) {
        fprintf(stderr, "Connection closed by peer\n");
        destroyChar(&readP);
        close(masterFd);
        return -2;
      } else {
        appendChar(&readP, &(CharP){.buffer = buffer, .length = res});
      }
    }

    Resp replyResp = {};
    size_t usedLen = 0;
    if (analysisResp(readP.buffer, readP.length, &replyResp, &usedLen) != 0) {
      destroyChar(&readP);
      close(masterFd);
      return -2;
    }
    if (replyResp.type == eError) {
      fprintf(stderr, "Full sync handshake rejected: %.*s\n",
              (int)replyResp.data.strData.dataLen, replyResp.data.strData.data);
      freeResp(&replyResp, 0);
      destroyChar(&readP);
      close(masterFd);
      return -2;
    }
    ProtocolCMD cmd = {};
    if (respToCMD(&replyResp, &cmd) != 0
        || cmd.type != eCmdSyncReplyHandshake) {
      freeResp(&replyResp, 0);
      destroyChar(&readP);
      close(masterFd);
      return -2;
    }
    CharP reply = {};
    doCMD(&cmd, &reply);
    freeResp(&replyResp, 0);
    destroyChar(&readP);
    if (g_slaveHandle <= 0) {
      close(masterFd);
      return -2;
    }
  } while (0);

  // 同步数据
  clearEngine();

  // 请求RDB
  if (syncRDBFromMaster(masterFd) != 0) {
    fprintf(stderr, "Failed to receive RBD\n");
    return -2;
  }
  fprintf(stdout, "Received RBD successfully\n");

  // 同步主服务器的缓冲区数据
  if (syncCopyCacheFromMaster(masterFd) != 0) {
    fprintf(stderr, "Failed to receive CopyCache\n");
    return -3;
  }

  fprintf(stdout, "Received CopyCache successfully\n");

  close(masterFd);

  _config.grade = eSlaver;
  return 0;
}

// 发送RDB给从服务器 同步数据
static int syncRDBToSlaver(SlaveDev *slaveDev) {
  if (slaveDev == NULL)
    return -1;
  int sessionFD = g_CurrentSessionFd;
  // 启用复制缓存区
  copyBufferInit(&slaveDev->copyBuffer);
  slaveDev->state = 1;

  int index = findSlaveDev(slaveDev->devId);
  if (slaveMapUpdate(index, slaveDev) != 0) {
    clearFullSyncSlot(index, "state 1 map update failed");
    return -1;
  }

  pid_t pid = fork();
  if (pid > 0)
    return 0;
  if (pid < 0) {
    clearFullSyncSlot(index, "RDB fork failed");
    return -1;
  }
  signal(SIGPIPE, SIG_IGN);

  // 调试用：把子进程 pid 打出来，照此 attach；attach 后把 dbg 置 0 继续
  // printf("[RDB child exec sync RDB] pid=%d 等待 attach\n", getpid());
  // fflush(stdout);
  // volatile int dbg = 1;
  // while (dbg)
  //   sleep(1);

  // 子进程进行RDB并返回结果
  char fileName[] = ".sync-rdb-XXXXXX";
  int tempFd = mkstemp(fileName);
  if (tempFd < 0) {
    perror("Create sync RDB file failed");
    _exit(1);
  }
  close(tempFd);
  int saveResult = execRDBToPath(fileName);
  if (saveResult == -2) { // 空数据库没有 RDB 内容
    size_t fileSize = 0;
    int sent = sendAll(sessionFD, (char *)&fileSize, sizeof(fileSize)) == sizeof(fileSize);
    unlink(fileName);
    _exit(sent ? 0 : 1);
  }
  if (saveResult != 0) {
    fprintf(stderr, "Create sync RDB failed: %d\n", saveResult);
    unlink(fileName);
    _exit(1);
  }
  int fileFd = open(fileName, O_RDONLY);
  if (fileFd < 0) {
    perror("Open sync RDB file failed");
    unlink(fileName);
    _exit(1);
  }
  struct stat sb = {};
  if (fstat(fileFd, &sb) != 0 || sb.st_size <= 0) {
    fprintf(stderr, "Sync RDB file is empty or inaccessible\n");
    close(fileFd);
    unlink(fileName);
    _exit(1);
  }

  char *mapData = mmap(NULL, sb.st_size, PROT_READ, MAP_PRIVATE, fileFd, 0);
  if (mapData == MAP_FAILED) {
    printf("Mmap RDB file fail\n");
    close(fileFd);
    unlink(fileName);
    _exit(1);
  }

  size_t fileSize = sb.st_size;

  printf("RDB file size:%zu\n", fileSize);

  // 发送头部描述信息
  int sent = sendAll(sessionFD, (char *)&fileSize, sizeof(size_t)) == sizeof(size_t)
             && sendAll(sessionFD, mapData, fileSize) == fileSize;
  if (!sent)
    fprintf(stderr, "Send sync RDB failed for handle=%d\n", slaveDev->devId);

  munmap(mapData, sb.st_size);
  close(fileFd);
  unlink(fileName);
  _exit(sent ? 0 : 1);
}

static int syncCopyBufferToSlaver(SlaveDev *slaveDev) {
  if (slaveDev == NULL)
    return -1;
  int index = findSlaveDev(slaveDev->devId);
  int sessionFd = g_CurrentSessionFd;
  CharP sendBuffer = {};
  CopyBuffer *copyBuffer = &slaveDev->copyBuffer;
  sendBuffer.length = copyBuffer->bytes;
  if (sendBuffer.length > 0) {
    sendBuffer.buffer = (char *)kvs_malloc(sendBuffer.length);
    if (sendBuffer.buffer == NULL)
      return -1;
    size_t offset = 0;
    for (size_t i = 0; i < copyBufferCount(copyBuffer); i++) {
      const CharP *cmdP = copyBufferAt(copyBuffer, i);
      memcpy(sendBuffer.buffer + offset, cmdP->buffer, cmdP->length);
      offset += cmdP->length;
    }
  }
  printf("Send copy buffer count:%zu size:%zu\n",
         copyBufferCount(copyBuffer), sendBuffer.length);
  log_info("copy buffer snapshot slot=%d handle=%d fd=%d commands=%zu bytes=%zu",
           index, slaveDev->devId, sessionFd, copyBufferCount(copyBuffer),
           sendBuffer.length);

  // 保留原有的 state=2 切换时机；发送完成确认另行设计。
  slaveDev->state = 2;
  if (slaveMapUpdate(index, slaveDev) != 0) {
    destroyChar(&sendBuffer);
    clearFullSyncSlot(index, "state 2 map update failed");
    return -1;
  }

  pid_t pid = fork();
  if (pid > 0) {
    copyBufferDestroy(copyBuffer);
    return 0;
  }
  if (pid < 0) {
    destroyChar(&sendBuffer);
    clearFullSyncSlot(index, "CopyBuffer fork failed");
    return -1;
  }
  signal(SIGPIPE, SIG_IGN);

  // printf("[Child exec sync copy data] pid=%d 等待 attach\n", getpid());
  //  fflush(stdout);
  //  volatile int dbg = 1;
  //  while (dbg)
  //    sleep(1);

  // 发送头部信息
  if (sendAll(sessionFd, (char *)&sendBuffer.length, sizeof(size_t)) != sizeof(size_t)) {
    destroyChar(&sendBuffer);
    printf("Send copy buffer size fail\n");
    _exit(1);
  }

  if (sendBuffer.length == NPOS || sendBuffer.length == 0) {
    destroyChar(&sendBuffer);
    printf("No copy buffer data\n");
    _exit(0);
  }

  // 发送数据
  size_t ret = sendAll(sessionFd, sendBuffer.buffer, sendBuffer.length);
  if (ret != sendBuffer.length) {
    destroyChar(&sendBuffer);
    printf("Send copy buffer fail\n");
    _exit(1);
  }

  printf("Send copy buffer success\n");
  destroyChar(&sendBuffer);
  _exit(0);
}

// 切换至主机模式
static int switchToMaster() {

  if (_config.grade == eMaster) {
    return 0;
  }

  // 先让旧主机撤销本从机的复制槽。旧主机宕机时仍继续升主。
  if (notifyMasterDisconnect() != 0) {
    fprintf(stderr, "Disconnect handshake with old master failed, continue promotion\n");
  }
  g_slaveHandle = 0;

  // 转换状态
  _config.grade = eMaster;

  // 清理资源
  kvs_free(_config.mainIP);
  _config.mainIP = NULL;

  // 启动同步进程
  startSyncAppProcess(&_config, &g_syncAppPid);

  // 等待 sync_app 加载 BPF
  int retry = 0;
  while (access(_config.pinMapPath, F_OK) != 0 && retry < 50) {
    usleep(100 * 1000);
    retry++;
  }

  // 获取pin map fd
  if (access(_config.pinMapPath, F_OK) == 0) {
    g_pinMapFd = getPinMapFd();
    if (g_pinMapFd >= 0)
      printf("sync app ready, fd=%d\n", g_pinMapFd);
  } else {
    fprintf(stderr, "sync app boot failed\n ");
    return -1;
  }

  usleep(200 * 1000);
  // 检查同步进程
  if (existProcess(g_syncAppPid) != 1) {
    fprintf(stderr, "sync app abnormal exit\n ");
    return -1;
  }

  return 0;
}

static int doCMD(ProtocolCMD *cmd, CharP *reply) {
  CharP res = {};

  CharP key = {.buffer = cmd->key, .length = cmd->keyLen};
  CharP value = {.buffer = cmd->value, .length = cmd->valueLen};
  int ret = -1;
  switch (cmd->type) {
  case eCmdSet: {
    ret = kvModOpr(eCmdSet, &key, &value);
    if (ret == 0) {
      inputSlaveDevCopyBuffer(cmd);
    }
    if (ret == 0 && _config.aofStatus == 1) {
      AOFLog log = {};
      if (serializeProtocolCMD(cmd, &log.buffer, &log.size) != 0 || appendLog(&g_aofTool, &log) != 0) {
        free(log.buffer);
        log_error("AOF SET append failed key_len=%d value_len=%d",
                  cmd->keyLen, cmd->valueLen);
        ret = eOprError;
      }
    }
  } break;
  case eCmdGet: {
    CharP *result = kvGet(&key);
    if (result != NULL) {
      ret = 0;
      res.length = result->length;
      res.buffer = (char *)kvs_malloc(res.length);
      memcpy(res.buffer, result->buffer, res.length);
    }
  } break;
  case eCmdDel: {
    ret = kvModOpr(eCmdDel, &key, NULL);
    if (ret == 0) {
      inputSlaveDevCopyBuffer(cmd);
    }
    if (ret == 0 && _config.aofStatus == 1) {
      AOFLog log = {};
      if (serializeProtocolCMD(cmd, &log.buffer, &log.size) != 0 || appendLog(&g_aofTool, &log) != 0) {
        free(log.buffer);
        log_error("AOF DEL append failed key_len=%d", cmd->keyLen);
        ret = eOprError;
      }
    }
  } break;
  case eCmdExist:
    ret = kvExist(&key);
    break;
  case eCmdBGSave:
  case eCmdShutdown: {
    if (cmd->type == eCmdBGSave) {
      doRDB();
      ret = 0;
    } else {
      ret = exitKVStore();
    }
  } break;
  case eCmdFlushAll: {
    clearEngine();
    ret = 0;
    printf("Clear engine\n");
  } break;
  case eCmdDBSize: {
    int size = kvDBSize();
    ret = 0;
    char buffer[20] = {};
    res.length = snprintf(buffer, 19, "%d", size);
    res.length++;
    res.buffer = (char *)kvs_malloc(res.length);
    memset(res.buffer, 0, res.length);
    memcpy(res.buffer, buffer, res.length);
    printf("Query DBSize\n");
  } break;
  case eCmdRunAOF: {
    ret = 0;
    if (_config.aofStatus != 1) {
      if (initAOFTool() == 0)
        _config.aofStatus = 1;
      else
        ret = eOprError;
    }
    printf("Run AOF\n");
  } break;
  case eCmdCloseAOF: {
    ret = 0;
    if (_config.aofStatus != 0) {
      ret = destroyAOFTool(&g_aofTool);
      memset(&g_aofTool, 0, sizeof(AOFTool));
      _config.aofStatus = 0;
    }
    printf("Close AOF\n");
  } break;
  case eCmdAOFStatus: {
    ret = 0;
    char *resMsg = NULL;
    if (_config.aofStatus == 1)
      resMsg = "Running";
    else
      resMsg = "Closed";

    res.length = strlen(resMsg);
    res.buffer = (char *)kvs_malloc(res.length);
    memcpy(res.buffer, resMsg, res.length);

    printf("Query AOF status\n");
  } break;
  case eCmdReplicaOf: { // 切换至从机模式

    // 先判断是否为切换为主机
    if (!strncasecmp(cmd->key, "no", 2)
        && !strncasecmp(cmd->value, "one", 3)) {
      ret = switchToMaster();
      if (ret == -1) {
        _config.grade = eSlaver;
        fprintf(stderr, "Failed to switch to host mode\n");
      }
    } else if (_config.grade != eSlaver) {
      ret = 0;
      _config.mainIP = (char *)kvs_malloc(cmd->keyLen + 1);
      memcpy(_config.mainIP, cmd->key, cmd->keyLen);
      _config.mainIP[cmd->keyLen] = '\0';

      char portBuffer[6] = {};
      memcpy(portBuffer, cmd->value, cmd->valueLen);
      char *end = NULL;
      long port = strtol(portBuffer, &end, 10);
      if (*end != '\0' || port <= 0 || port > 65535) {
        ret = -1;
        break;
      }
      _config.mainPort = (short)port;

      if (_config.grade == eMaster) {
        ret = switchToSlave();
        if (ret == 0) {
          cleaupSyncAppProcess(g_syncAppPid);
          printf("Switch to slave mode\n");
        }
      }
    } else {
      ret = -1;
      fprintf(stderr, "Currently, it is in the machine mode.\n");
    }

    printf("Current mode is %s\n",
           _config.grade == eMaster ? "Master" : "Slaver");
  } break;
  case eCmdPSync: // 从机请求全量同步
  {
    int slaveKey = atoi(cmd->key);
    if (slaveKey <= 0) {
      ret = -1; // 无效的从机Key
    } else {
      ret = 0;
      // 发送RDB给从服务器 同步数据
      int index = findSlaveDev(slaveKey);
      if (index < 0) {
        ret = -2;
      } else {
        SlaveDev *slaveDev = &g_slaveDevs[index];
        if (slaveDev->syncFd != g_CurrentSessionFd || slaveDev->state != 0)
          ret = -2;
        else if (syncRDBToSlaver(slaveDev) != 0)
          ret = -2;
      }
    }
  } break;
  case eCmdPSyncOffset: // 从机请求增量同步
  {
    int slaveKey = atoi(cmd->key);
    if (slaveKey <= 0) {
      ret = -1; // 无效的从机Key
    } else {
      ret = 0;
      int index = findSlaveDev(slaveKey);
      if (index < 0) {
        ret = -2;
      } else {
        SlaveDev *slaveDev = &g_slaveDevs[index];
        if (slaveDev->syncFd != g_CurrentSessionFd || slaveDev->state != 1)
          ret = -2;
        else if (syncCopyBufferToSlaver(slaveDev) != 0) {
          ret = -2;
        }
      }
    }
  } break;
  case eCmdSyncHandshake: {
    // 从机请求握手
    if (_config.grade == eSlaver) {
      ret = -1; // 从机不支持
      break;
    }
    if (activeFullSyncCount() >= MAX_CONCURRENT_FULL_SYNCS) {
      fprintf(stderr, "Full sync busy: %d requests active (limit %d)\n",
              activeFullSyncCount(), MAX_CONCURRENT_FULL_SYNCS);
      ret = -3;
      break;
    }
    int key = getSlaveKey();
    SlaveDev *dev = getUsableSlaveDev();
    if (dev == NULL) {
      ret = -1; // 没有可用的从机位置
    } else {
      dev->devId = key;
      dev->state = 0;
      dev->syncFd = g_CurrentSessionFd;
      // 字符串ip转int
      if (getPeerAddr(g_CurrentSessionFd, &dev->ip, NULL) != 0) {
        memset(dev, 0, sizeof(*dev));
        ret = -1;
        break;
      }

      dev->port = atoi(cmd->key);

      int index = (int)(dev - g_slaveDevs);
      if (slaveMapUpdate(index, dev) != 0) {
        fprintf(stderr, "Register slave in map failed: %s\n", strerror(errno));
        memset(dev, 0, sizeof(SlaveDev));
        ret = -1;
        break;
      }

      // 回复握手
      char buffer[64] = {};
      int size = sprintf(buffer, "%d", key);
      res.length = size;
      res.buffer = (char *)kvs_malloc(res.length);
      memcpy(res.buffer, buffer, res.length);
      ret = 0;
    }
  } break;
  case eCmdPSyncDisconnect: {
    int slaveKey = atoi(cmd->key);
    if (slaveKey <= 0) {
      ret = -1;
      break;
    }

    int index = findSlaveDev(slaveKey);
    if (index < 0) {
      // 重复的请求按成功返回 保证操作幂等
      ret = 0;
      break;
    }

    SlaveDev *dev = &g_slaveDevs[index];
    int peerIp = 0;
    if (dev->ip != 0
        && (getPeerAddr(g_CurrentSessionFd, &peerIp, NULL) != 0
            || peerIp != dev->ip)) {
      ret = -1;
      break;
    }

    SlaveDev emptyDev = {};
    if (slaveMapUpdate(index, &emptyDev) != 0) {
      fprintf(stderr, "Clear disconnected slave from map failed: %s\n",
              strerror(errno));
      ret = -1;
      break;
    }

    copyBufferDestroy(&dev->copyBuffer);
    memset(dev, 0, sizeof(SlaveDev));
    ret = 0;
  } break;
  case eCmdSyncReplyHandshake: { // 主机回复的握手信息
    g_slaveHandle = atoi(cmd->key);
    ret = 0;
  } break;
  default: {
    printf("INVALID COMMAND");
  } break;
  }

  if (ret < 0) {
    if (cmd->type == eCmdSyncHandshake && ret == -3)
      return -3;
    return eOprError;
  }

  if (reply != NULL)
    *reply = res;
  return eNoError;
}

// 把 doCMD 的执行结果(resMsg + 返回码)塑形成回复 Resp。
// 对带返回数据的命令直接转移 resMsg 缓冲区所有权给 reply，避免多拷一次。
static void buildReply(ProtocolCMD *cmd, Resp *reply, CharP *resMsg, int ret) {
  switch (cmd->type) {
  case eCmdGet:
    if (ret == 0) {
      reply->type = eBulkString;
      reply->data.binStrData.data = resMsg->buffer;
      reply->data.binStrData.dataLen = resMsg->length;
      *resMsg = (CharP){};
    } else {
      respSetBulk(reply, "-1", 2);
    }
    break;
  case eCmdDBSize:
    respSetInteger(reply, resMsg->buffer ? atoi(resMsg->buffer) : 0);
    break;
  case eCmdAOFStatus:
    if (ret == 0) {
      reply->type = eString;
      reply->data.strData.data = resMsg->buffer;
      reply->data.strData.dataLen = resMsg->length;
      *resMsg = (CharP){};
    } else {
      respSetError(reply, "ERR", "Failed to get status");
    }
    break;
  case eCmdSet:
  case eCmdRunAOF:
  case eCmdCloseAOF:
  case eCmdBGSave:
  case eCmdShutdown:
  case eCmdFlushAll:
    if (ret == 0)
      respSetString(reply, "OK");
    else
      respSetError(reply, "ERR", "Command failed");
    break;
  case eCmdPSyncDisconnect:
    if (ret == 0)
      respSetString(reply, "OK");
    else
      respSetError(reply, "ERR", "Failed to disconnect replica");
    break;
  case eCmdDel:
    if (ret == eOprError)
      respSetError(reply, "ERR", "DEL failed");
    else
      respSetInteger(reply, ret == 0 ? 1 : 0);
    break;
  case eCmdExist:
    respSetInteger(reply, ret == 0 ? 1 : 0);
    break;
  case eCmdReplicaOf: // 切换主从
    if (ret == 0)
      respSetString(reply, "OK");
    else
      respSetError(reply, "ERR", "Failed to switch to slave mode");
    break;
  case eCmdSyncHandshake: { // 从机请求握手
    if (ret == 0) {
      reply->type = eArr;
      reply->data.arrData.count = 2;
      reply->data.arrData.contents = (Resp *)kvs_malloc(sizeof(Resp) * 2);
      reply->data.arrData.contents[0].type = eBulkString;
      reply->data.arrData.contents[0].data.strData.dataLen = strlen(PSYNREPLYHANDSHAKECMD);

      reply->data.arrData.contents[0].data.strData.data = (char *)kvs_malloc(strlen(PSYNREPLYHANDSHAKECMD));
      memcpy(reply->data.arrData.contents[0].data.strData.data, PSYNREPLYHANDSHAKECMD, strlen(PSYNREPLYHANDSHAKECMD));

      reply->data.arrData.contents[1].type = eBulkString;
      reply->data.arrData.contents[1].data.strData.data = resMsg->buffer;
      reply->data.arrData.contents[1].data.strData.dataLen = resMsg->length;

      *resMsg = (CharP){};
    } else {
      if (ret == -3)
        respSetError(reply, "BUSY", "Full sync limit reached");
      else
        respSetError(reply, "ERR", "Failed to handshake");
      printf("Failed to handshake:%d", ret);
    }
  } break;
  case eCmdPSync: { // 请求全量同步
    if (ret == 0) {
      reply->type = eInvaild;
    } else {
      respSetError(reply, "ERR", "Failed to sync data");
      printf("Failed to sync data:%d", ret);
    }
  } break;
  case eCmdPSyncOffset: { // 请求增量同步
    if (ret == 0) {
      reply->type = eInvaild;
    } else {
      respSetError(reply, "ERR", "Failed to copy data");
      printf("Failed to copy data:%d", ret);
    }
  } break;
  case eCmdSyncReplyHandshake: { // 回复的从机Handle
    if (ret == 0) {

    } else {
      respSetError(reply, "ERR", "Failed to replay handshake");
      printf("Failed to replay handshake:%d", ret);
    }
  } break;
  default:
    reply->type = eInvaild;
    break;
  }
}

static int kvsEventCB(ProtocolCMD *cmd, Resp *reply) {
  if (cmd == NULL || reply == NULL) {
    return eOprError;
  }

  g_CurrentSessionFd = cmd->fd; // 设置当前会话的fd，供 doCMD
                                // 中的命令执行使用，执行完后重置为 -1
  // 业务校验：key 长度（原 checkCMD）
  if ((cmd->type == eCmdGet || cmd->type == eCmdSet || cmd->type == eCmdExist) && cmd->keyLen > MaxKeyLen) {
    respSetError(reply, "ERR", "The KEY exceeds the length limit.");

    g_CurrentSessionFd = -1;
    return eNoError;
  }

  CharP resMsg = {};
  int ret = doCMD(cmd, &resMsg);
  buildReply(cmd, reply, &resMsg, ret);
  destroyChar(&resMsg); // 未转移所有权的结果在此释放（NULL 安全）
  g_CurrentSessionFd = -1;
  return eNoError;
}

static int init_kvengine(void) {

  if (_config.structure == eHash) {
    memset(&g_hash, 0, sizeof(HashTable));
    hashCreate(&g_hash);
  } else if (_config.structure == eRbtree) {
    memset(&g_rbTree, 0, sizeof(RBTree));
    rbTreeCreate(&g_rbTree);
  } else if (_config.structure == eSkipList) {
    memset(&g_skipList, 0, sizeof(RBTree));
    skipListCreate(&g_skipList);
  }

  while (_config.importSource != 0) {
    int fd = open(_config.kvdb, O_RDONLY);
    if (fd == -1) {
      printf("The data source cannot be opened\n");
      break;
    }
    struct stat sb = {};
    fstat(fd, &sb);

    if (sb.st_size == 0) {
      printf("Empty data source\n");
      close(fd);
      break;
    }

    char *mapData = mmap(NULL, sb.st_size, PROT_READ, MAP_PRIVATE, fd, 0);
    if (mapData == MAP_FAILED) {
      fprintf(stderr, "Map data source failed: %s\n", strerror(errno));
      close(fd);
      return -1;
    }

    size_t loadSize = 0;
    if (_config.importSource == 1) {
      SerializeBufferInfor bufferInfor = {};
      int parseResult = serializeArrayIn(mapData, sb.st_size, &bufferInfor);
      if (parseResult != 0) {
        fprintf(stderr, "RDB parse failed: %d\n", parseResult);
        munmap(mapData, sb.st_size);
        close(fd);
        return -1;
      }
      for (uint i = 0; i < bufferInfor.count; i++) {
        CharP *key = &bufferInfor.keys[i];
        CharP *value = &bufferInfor.values[i];
        kvSet(key, value);
        destroyChar(key);
        destroyChar(value);
      }
      freeBufferInfor(&bufferInfor);
      loadSize = bufferInfor.count;
    } else {
      size_t pos = 0;
      while (1) {
        ProtocolCMD cmd = {};
        int res = analysisProtocolCMD(mapData + pos, sb.st_size - pos, &cmd);
        if (res <= 0)
          break;
        CharP key = {.buffer = cmd.key, .length = cmd.keyLen};
        CharP value = {.buffer = cmd.value, .length = cmd.valueLen};
        if (cmd.type == eCmdSet)
          kvSet(&key, &value);
        else if (cmd.type == eCmdDel)
          kvDel(&key);
        else
          printf("Unknown type of command\n");
        pos += res;
        loadSize++;
      }
    }

    munmap(mapData, sb.st_size);
    close(fd);
    printf("Data loading completed:%d\n", (int)loadSize);
    break;
  }

  while (_config.aofStatus == 1) {
    memset(&g_aofTool, 0, sizeof(AOFTool));
    if (initAOFTool() != 0) {
      fprintf(stderr, "AOF initialization failed\n");
      exit(1);
    }
    break;
  }

  // uds 格式/tmp/kvs_监听起始端口_随机字符.sock
  // 初始化uds 填充随机字符
  // 获取20个字节的随机字符，包含数字和大小写字母
  struct timespec ts;
  clock_gettime(CLOCK_REALTIME, &ts);
  srand((unsigned int)(ts.tv_sec ^ ts.tv_nsec));
  char randomStr[21] = {};
  const char charset[] = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ";
  for (int i = 0; i < 20; i++) {
    randomStr[i] = charset[rand() % (sizeof(charset) - 1)];
  }

  memset(_config.udsPath, 0, 64);
  randomStr[20] = '\0';
  char header[] = "/tmp/kvs_";
  strncpy(_config.udsPath, header, sizeof(_config.udsPath) - 1);
  // 添加起始端口的字符串
  char portStr[6] = {};
  char *portP = intToStr(_config.startPort, portStr, 6);
  strncat(_config.udsPath, portP, sizeof(_config.udsPath) - strlen(_config.udsPath) - 1);

  strncat(_config.udsPath, randomStr, sizeof(_config.udsPath) - strlen(_config.udsPath) - 1);
  // 添加.sock后缀
  strncat(_config.udsPath, ".sock", sizeof(_config.udsPath) - strlen(_config.udsPath) - 1);

  // 启动uds
  launchUDS();
  if (_config.udsServerFd <= 0) {
    fprintf(stderr, "Launch uds fail\n");
    return -1;
  } else {
    // 启动同步进程
    memset(_config.pinMapPath, 0, 64);
    // pin 到 /sys/fs/bpf/kvstore/ 子目录（需先 mkdir 并 chown 给运行用户）
    strcpy(_config.pinMapPath, "/sys/fs/bpf/kvstore/sync_app_");
    strcpy(_config.pinMapPath + strlen(_config.pinMapPath), portStr);
    strcpy(_config.pinMapPath + strlen(_config.pinMapPath), randomStr);

    startSyncAppProcess(&_config, &g_syncAppPid);

    // 等待 sync_app 加载 BPF
    int retry = 0;
    while (access(_config.pinMapPath, F_OK) != 0 && retry < 50) {
      usleep(100 * 1000);
      retry++;
    }

    // 获取pin map fd
    if (access(_config.pinMapPath, F_OK) == 0) {
      g_pinMapFd = getPinMapFd();
      if (g_pinMapFd < 0) {
        fprintf(stderr, "Open sync app BPF map failed\n");
        cleaupSyncAppProcess(g_syncAppPid);
        return -1;
      }
      printf("sync app ready, fd=%d\n", g_pinMapFd);
    } else {
      fprintf(stderr, "sync app boot failed\n ");
      exit(-1);
    }

    sleep(1);
    // 检查同步进程
    if (existProcess(g_syncAppPid) != 1) {
      fprintf(stderr, "sync app abnormal exit\n ");
      exit(-1);
    }
  }

  /*memset(&g_sync, 0, sizeof(SyncTool));
  if (_config.grade == eMaster)
  {
          createMasterSyncTool(&g_sync, _config.mainPort);
  }
  else if (_config.grade == eSlaver)
  {
          createSlaverSyncTool(&g_sync, _config.mainIP, _config.mainPort);
  }

  startSyncTool(&g_sync);*/

  return 0;
}

static void dest_kvengine(void) {
  if (_config.structure == eHash) {
    hashDestory(&g_hash);
  } else if (_config.structure == eRbtree) {
    rbTreeDestory(&g_rbTree);
  } else if (_config.structure == eSkipList) {
    skipListDestory(&g_skipList);
  }

  // 回收同步进程
  if (_config.grade == eMaster) {
    cleaupSyncAppProcess(g_syncAppPid);
  }

  // closeSyncTool(&g_sync);
}

static int usesJemallocMalloc(void) {
  void *mallocSymbol = dlsym(RTLD_DEFAULT, "malloc");
  void *freeSymbol = dlsym(RTLD_DEFAULT, "free");
  void *jemallocSymbol = dlsym(RTLD_DEFAULT, "malloc_stats_print");
  Dl_info mallocInfo = {}, freeInfo = {}, jemallocInfo = {};
  return mallocSymbol != NULL && freeSymbol != NULL && jemallocSymbol != NULL
         && dladdr(mallocSymbol, &mallocInfo) != 0
         && dladdr(freeSymbol, &freeInfo) != 0
         && dladdr(jemallocSymbol, &jemallocInfo) != 0
         && mallocInfo.dli_fbase == jemallocInfo.dli_fbase
         && freeInfo.dli_fbase == jemallocInfo.dli_fbase;
}

static void printConfig(const char *configFile, int jemallocActive) {
  printf("configFile:%s\n", configFile);
  printf("startPort:%d\n", _config.startPort);
  printf("portCount:%d\n", _config.portCount);
  printf("netMode:%d\n", _config.netMode);
  printf("structure:%d\n", _config.structure);
  printf("aofStatus:%d\n", _config.aofStatus);
  printf("grade:%d\n", _config.grade);
  printf("kvdb:%s\n", _config.kvdb);
  printf("consoleOutput:%d\n", _config.consoleOutput);
  if (jemallocActive == 1) {
    printf("mallocBackend:%s\n", "jemalloc");
  } else if (_config.allocatorMode == 1) {
    printf("mallocBackend:%s\n", "Internal Memory Pool");
  } else {
    printf("mallocBackend:%s\n", "system malloc");
  }
}

static void printWelcome(void) {
  if (g_startupConsoleFd >= 0) {
    dprintf(g_startupConsoleFd, "Welcome\n");
    g_serviceReady = 1;
  }
}

static void printGoodbye(void) {
  // 防止子进程退出时打印 Goodbye，影响父进程
  if (getpid() == g_serverPid && g_startupConsoleFd >= 0 && g_serviceReady) {
    fflush(stdout);
    fflush(stderr);
    dprintf(g_startupConsoleFd, "Goodbye\n");
  }
  if (g_startupConsoleFd >= 0)
    close(g_startupConsoleFd);
}

static void stopSignalHandler(int signalValue) {
  if (getpid() == g_serverPid && g_startupConsoleFd >= 0 && g_serviceReady)
    write(g_startupConsoleFd, "Goodbye\n", sizeof("Goodbye\n") - 1);
  // SA_RESETHAND 已恢复默认处理；返回后由该信号终止进程。
  kill(getpid(), signalValue);
}

static int is_all_digits(const char *s, size_t len) {
  if (len == 0)
    return 0;
  for (size_t i = 0; i < len; i++) {
    if (!isdigit(s[i]))
      return 0;
  }
  return 1;
}

static int find_max_file(const char *suffix, char *out_name, size_t out_size) {
  DIR *dir = opendir(".");
  if (!dir) {
    snprintf(g_configWarning, sizeof(g_configWarning),
             "Search data source failed: %s", strerror(errno));
    return -1;
  }

  struct dirent *entry;
  size_t suffix_len = strlen(suffix);

  long long max_val = -1;
  char max_name[256] = {0};

  while ((entry = readdir(dir)) != NULL) {
    const char *name = entry->d_name;

    size_t len = strlen(name);
    if (len <= suffix_len)
      continue;

    if (strcmp(name + len - suffix_len, suffix) != 0)
      continue;

    size_t num_len = len - suffix_len;

    if (!is_all_digits(name, num_len))
      continue;

    long long val = 0;
    for (size_t i = 0; i < num_len; i++) {
      val = val * 10 + (name[i] - '0');
    }

    if (val > max_val) {
      max_val = val;
      strncpy(max_name, name, sizeof(max_name) - 1);
    }
  }

  closedir(dir);

  if (max_val == -1)
    return -1;

  strncpy(out_name, max_name, out_size - 1);
  out_name[out_size - 1] = '\0';
  return 0;
}

// 0无数据源  1 RDB	2 AOF
static int getKVDB(char *file) {
  char *aof = ".aof.kv";
  char *rdb = ".rdb.kv";
  if (find_max_file(aof, file, 32) != 0) {
    if (find_max_file(rdb, file, 32) == 0)
      return 1;
    return 0;
  } else
    return 2;
}

static void initConfig(char *configFile) {
  static char kvdb[32] = {};

  _config.startPort = 8000;
  _config.portCount = 10;
  _config.netMode = eRector;
  _config.structure = eRbtree;
  _config.aofStatus = eCLOSEAOF;
  _config.grade = eMaster;
  _config.kvdb = kvdb;
  _config.consoleOutput = 0;
  _config.allocatorMode = 0;

  _config.importSource = 0;

  FILE *fileP = fopen(configFile, "r");
  if (fileP != NULL) {
    char buffer[100];
    while (fgets(buffer, 100, fileP) != NULL) {
      char *key = strtok(buffer, " = ");
      char *value = strtok(NULL, " = ");
      if (key == NULL || value == NULL) {
        continue;
      }
      value[strcspn(value, "\r\n")] = '\0';
      char *endP = NULL;
      int val = strtol(value, &endP, 10);

      if (strcmp(key, "startPort") == 0) {
        _config.startPort = val;
      } else if (strcmp(key, "portCount") == 0) {
        _config.portCount = val;
      } else if (strcmp(key, "netMode") == 0) {
        _config.netMode = val;
      } else if (strcmp(key, "structure") == 0) {
        _config.structure = val;
      } else if (strcmp(key, "kvdb") == 0) {
        memset(_config.kvdb, 0, sizeof(kvdb));
        if (strcmp(value, "auto") == 0)
          _config.importSource = getKVDB(_config.kvdb);
        else if (strcmp(value, "autordb") == 0) {
          char *rdb = ".rdb.kv";
          _config.importSource = 1;
          if (find_max_file(rdb, _config.kvdb, 32) != 0)
            _config.importSource = 0;
        } else {
          memset(_config.kvdb, 0, 32);
          memcpy(_config.kvdb, value, strlen(value));
          checkFilename(_config.kvdb, &_config.importSource);
        }
      } else if (strcmp(key, "aof") == 0) {
        _config.aofStatus = val;
      } else if (strcmp(key, "consoleOutput") == 0) {
        if (strcmp(value, "0") == 0 || strcmp(value, "1") == 0)
          _config.consoleOutput = val;
        else
          snprintf(g_configWarning, sizeof(g_configWarning),
                   "Invalid consoleOutput value: %s (use 0 or 1)", value);
      } else if (strcmp(key, "allocatorMode") == 0) {
        if (strcmp(value, "0") == 0 || strcmp(value, "1") == 0)
          _config.allocatorMode = val;
        else {
          g_allocatorConfigError = 1;
          snprintf(g_configWarning, sizeof(g_configWarning),
                   "Invalid allocatorMode value: %.80s (use 0 or 1)", value);
        }
      }
    }
    fclose(fileP);
  } else {
    snprintf(g_configWarning, sizeof(g_configWarning),
             "Open configuration file failed: %s", strerror(errno));
  }

  memset(g_slaveDevs, 0, sizeof(g_slaveDevs));
}

int main(int argc, char *argv[]) {
  if (argc != 2)
    return -1;

  g_serverPid = getpid();
  g_startupConsoleFd = dup(STDOUT_FILENO);
  if (g_startupConsoleFd < 0)
    return -1;
  if (fcntl(g_startupConsoleFd, F_SETFD, FD_CLOEXEC) < 0) {
    close(g_startupConsoleFd);
    return -1;
  }
  atexit(printGoodbye);
  setvbuf(stdout, NULL, _IONBF, 0);

  memset(&_config, 0, sizeof(Configuration));
  strcpy(_config.appPath, argv[0]);
  initConfig(argv[1]);

  if (g_allocatorConfigError) {
    fprintf(stderr, "%s\n", g_configWarning);
    return -1;
  }

  int jemallocActive = usesJemallocMalloc();
  printConfig(argv[1], jemallocActive);

  int port = _config.startPort;
  int logReady = kvsLogInit("kvstore_server", (unsigned)port);
  if (!_config.consoleOutput) {
    if (logReady != 0 || kvsLogRouteStdioToFile() != 0) {
      dprintf(g_startupConsoleFd, "logStatus: unavailable (%s)\n", strerror(errno));
      return -1;
    }
  } else if (logReady != 0) {
    fprintf(stderr, "Cannot open server log file: %s\n", strerror(errno));
  }
  if (g_configWarning[0] != '\0')
    fprintf(stderr, "%s\n", g_configWarning);

  struct sigaction stopAction = {};
  stopAction.sa_handler = stopSignalHandler;
  sigemptyset(&stopAction.sa_mask);
  stopAction.sa_flags = SA_RESETHAND;
  if (sigaction(SIGINT, &stopAction, NULL) != 0 || sigaction(SIGTERM, &stopAction, NULL) != 0) {
    perror("sigaction stop signal failed");
    return -1;
  }

  if (_config.allocatorMode == 1) {
    if (creatMemPool(&kv_memPool, 20480) != 0) {
      fprintf(stderr, "Memory pool initialization failed: %s\n", strerror(errno));
      return -1;
    }
    int atForkResult = pthread_atfork(lockPoolBeforeFork, unlockPoolAfterFork,
                                      unlockPoolAfterFork); // 防止死锁
    if (atForkResult != 0) {
      fprintf(stderr, "Memory pool fork hook failed: %s\n", strerror(atForkResult));
      destroyMemPool(&kv_memPool);
      return -1;
    }
    printf("Allocator: internal pool (kvs_malloc/kvs_free)\n");
  } else if (jemallocActive) {
    printf("Allocator: jemalloc\n");
  } else {
    printf("Allocator: system malloc\n");
  }

  // 注册 SIGCHLD 信号处理函数，避免僵尸进程
  struct sigaction sa;
  sa.sa_handler = sigchldHandler;
  sigemptyset(&sa.sa_mask);
  sa.sa_flags = SA_RESTART; // 被信号中断的系统调用自动重启 保护epoll等网络事件循环不被中断
  if (sigaction(SIGCHLD, &sa, NULL) == -1) {
    perror("sigaction SIGCHLD failed");
    return -1;
  }

  printf("Init config\n");
  log_info("server configured port=%d mode=%d structure=%d", port,
           _config.grade, _config.structure);

  // RESP 缓冲与业务对象使用相同的分配/释放入口。
  setMallocOpr(kvs_malloc, kvs_free);

  printf("Init kvengine\n");
  if (init_kvengine() != 0) {
    if (_config.allocatorMode == 1)
      destroyMemPool(&kv_memPool);
    return -1;
  }

  registerEventInputCB(kvsEventCB);
  int serverResult = 0;
#if (NETWORK_SELECT == NETWORK_REACTOR)
  registerConnectionCloseCB(onConnectionClosed);
  serverResult = reactor_init(port, msgInputCB);
  if (serverResult == 0) {
    printWelcome();
    serverResult = reactor_run();
  }
#elif (NETWORK_SELECT == NETWORK_PROACTOR)
  ntyco_start(port, kvs_protocol);
#elif (NETWORK_SELECT == NETWORK_NTYCO)
  proactor_start(port, kvs_protocol);
#endif

  dest_kvengine();
  if (_config.allocatorMode == 1)
    destroyMemPool(&kv_memPool);
  printf("Exit Server\n");

  return serverResult;
}
