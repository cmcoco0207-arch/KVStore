#define _GNU_SOURCE
#include "base.h"
#include "coroutine.h"
#include "kvlog.h"
#include "protocol.h"
#include "resp.h"
#include <arpa/inet.h>
#include <dlfcn.h>
#include <fcntl.h>
#include <poll.h>
#include <dirent.h>
#include <limits.h>
#include "exitCode.h"
#include <pthread.h>
#include <signal.h>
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

#define MaxKeyLen 4096
#define NPOS ((size_t)-1)
#define MAX_CONCURRENT_FULL_SYNCS 3
#define RDB_READY_PREFIX "+RDBREADY "
#define SNAPSHOT_WAIT_MS 180000
#define MAX_REPLICAS 10

RBTree g_rbTree;
HashTable g_hash;
SkipList g_skipList;
AOFTool g_aofTool;

typedef struct {
  int handle, controlFd;
  char ip[INET_ADDRSTRLEN], port[6], rdmaPort[6];
  char path[64];
  pid_t rdbApp, rdmaApp, syncApp;
  unsigned retries;
} Slaves;
static Slaves slaveDevs[MAX_REPLICAS];
static int nextHandle = 1000;
static int upstreamControl = -1;

// 记录主机同步进程连接fd，从而拒绝其他fd的写操作
typedef struct SyncAppTrFd {
  int fd;
  struct SyncAppTrFd *next;//为了保证fd的生命周期还是由网络框架管理，所以同步进程FD关闭后的回收还是在回调里面处理，处理不及时可能出现累积
} SyncAppTrFd;
static SyncAppTrFd *SyncAppConnect, *UpSyncAppConnect;//旧的同步fd要暂时保留，解析器需要比对数据是否旧的同步进程，防止命令混乱

static pid_t g_serverPid;
static volatile sig_atomic_t g_serviceReady;
static int g_childLogSockets[2] = {-1, -1};
static char g_configWarning[128];
static int g_allocatorConfigError; // 记录配置文件中是否配置了错误的选项

static void lockPoolBeforeFork(void) { lockMemPoolForFork(&kv_memPool); }
static void unlockPoolAfterFork(void) { unlockMemPoolAfterFork(&kv_memPool); }

// 作为从机模式时从主机处请求的Key
int g_slaveHandle = 0;

// 当前对话的fd，回调前设置回调后重置
int g_CurrentSessionFd = -1;

static int childResult(pid_t pid) {
  int status;
  pid_t rc;
  if (pid <= 0)
    return -1;
  do { rc = waitpid(pid, &status, 0); } while (rc < 0 && errno == EINTR);
  if (rc != pid)
    return -1;
  return WIFEXITED(status) ? WEXITSTATUS(status) : -WTERMSIG(status);
}

static void cancelChild(pid_t pid) {
  if (pid > 0) {
    kill(pid, SIGKILL);
    int code = childResult(pid);
    if (code && code != -SIGKILL)
      LOG_WARN("replication child cleanup pid=%d code=%d", pid, code);
  }
}

static void releaseSlave(Slaves *r) {
  cancelChild(r->syncApp);
  cancelChild(r->rdmaApp);
  cancelChild(r->rdbApp);
  if (r->path[0])
    unlink(r->path);
  if (r->handle && r->controlFd >= 0)
    shutdown(r->controlFd, SHUT_RDWR); // fd 仍由网络层关闭
  *r = (Slaves){};
}

static void releaseReplicas(void) {
  for (int i = 0; i < MAX_REPLICAS; ++i)
    if (slaveDevs[i].handle)
      releaseSlave(&slaveDevs[i]);
}

static void detachUpSyncAppFD(void) {
  if (upstreamControl >= 0)
    close(upstreamControl);
  upstreamControl = -1;
  if (UpSyncAppConnect)
    shutdown(UpSyncAppConnect->fd, SHUT_RDWR);
  UpSyncAppConnect = NULL;
  g_slaveHandle = 0;
}

static void onConnectionClosed(int fd) {
  for (SyncAppTrFd **p = &SyncAppConnect; *p; p = &(*p)->next) {
    if ((*p)->fd == fd) {
      SyncAppTrFd *gone = *p;
      *p = gone->next;
      if (UpSyncAppConnect == gone) {
        LOG_WARN("replication stream closed handle=%d", g_slaveHandle);
        UpSyncAppConnect = NULL;
      }
      free(gone);
      break;
    }
  }
  for (int i = 0; i < MAX_REPLICAS; ++i)
    if (slaveDevs[i].handle && slaveDevs[i].controlFd == fd)
      releaseSlave(&slaveDevs[i]);
}

static int sendControl(int fd, const char *msg) {
  size_t len = strlen(msg);
  return sendAll(fd, msg, len) == len ? 0 : -1;
}

static pid_t startTransfer(Slaves *r) {
  return startAppAndDisableFD((char *[]){"kvstore_rdma", "client", r->path, r->ip, r->rdmaPort, NULL});
}

static void onChildExit(pid_t pid, int status) {
  int code = WIFEXITED(status) ? WEXITSTATUS(status) : -WTERMSIG(status);
  for (int i = 0; i < MAX_REPLICAS; ++i) {
    Slaves *r = &slaveDevs[i];
    if (!r->handle)
      continue;
    if (pid == r->rdbApp) {
      r->rdbApp = 0;
      LOG_INFO("snapshot exit handle=%d pid=%d code=%d", r->handle, pid, code);
      char ready[64];
      snprintf(ready, sizeof(ready), RDB_READY_PREFIX "%d %s\r\n", r->handle, r->rdmaPort);
      if (!code && !sendControl(r->controlFd, ready) && (r->rdmaApp = startTransfer(r)) > 0)
        return;
    } else if (pid == r->rdmaApp) {
      r->rdmaApp = 0;
      LOG_INFO("RDMA client exit handle=%d pid=%d code=%d", r->handle, pid, code);
      if (code == EXIT_CONNECT && r->retries++ < 3 && (r->rdmaApp = startTransfer(r)) > 0)
        return;
      if (!code && !sendControl(r->controlFd, "+OK\r\n")) {
        if (!unlink(r->path))
          r->path[0] = 0;
        return;
      }
    } else if (pid == r->syncApp) {
      r->syncApp = 0;
      LOG_ERROR("command propagation exited handle=%d pid=%d code=%d", r->handle, pid, code);
    } else {
      continue;
    }
    releaseSlave(r);
    return;
  }
  if (code)
    LOG_ERROR("Child process %d exited with result %d", pid, code);
}

SerializeBufferInfor *cbOprInfor = NULL;
int cbOprPos = -1;
static void trCB(CharP *key, CharP *value) {
  memcpy(&cbOprInfor->keys[cbOprPos], key, sizeof(CharP));
  memcpy(&cbOprInfor->values[cbOprPos], value, sizeof(CharP));
  cbOprPos++;
}

// 只唤醒事件线程。阻塞中的从机自行等待接收 PID，异步任务由事件线程回收。
static void sigchldHandler(int sig __attribute__((unused))) {
  int saved = errno;
  char byte = 1;
  ssize_t n;
  do { n = write(g_childLogSockets[1], &byte, 1); } while (n < 0 && errno == EINTR);
  errno = saved;
}

static int logChildExits(int fd) {
  char byte;
  while (read(fd, &byte, 1) > 0) {}
  int status;
  pid_t pid;
  while ((pid = waitpid(-1, &status, WNOHANG)) > 0)
    onChildExit(pid, status);
  return 0;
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
    LOG_ERROR("bind error:%s", strerror(errno));
  } else {
    listen(usdServer, MAX_REPLICAS);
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
    LOG_ERROR("Create AOF tool fail");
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

static int doCMD(ProtocolCMD *cmd, CharP *reply);

static int execRDBToPath(const char *fileName, bool includeEmpty) {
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

  if (!bufferInfor.count && !includeEmpty)
    return -2;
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
  execRDBToPath(fileName, false);
  return fileName;
}

static int doRDB() {
  LOG_INFO("Exec RDB");
  pid_t pid = fork();
  if (pid > 0)
    return pid;

  if (pid < 0) {
    LOG_ERROR("Fork fail");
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
  LOG_INFO("Exit");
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

static int applySnapshot(const char *path) {
  SerializeBufferInfor data = {};
  int fd = open(path, O_RDONLY | O_CLOEXEC);
  struct stat st;
  int rc = -1;
  if (fd < 0)
    return -1;
  if (!fstat(fd, &st) && S_ISREG(st.st_mode) && st.st_size > 0) {
    char *map = mmap(NULL, st.st_size, PROT_READ, MAP_PRIVATE, fd, 0);
    if (map != MAP_FAILED) {
      rc = serializeArrayIn(map, st.st_size, &data);
      munmap(map, st.st_size);
    }
  }
  close(fd);
  if (rc) {
    LOG_ERROR("invalid RDB snapshot handle=%d result=%d", g_slaveHandle, rc);
    return -1;
  }

  // 在独立引擎中构建，完整应用后才替换旧库。
  RBTree tree = {};
  HashTable hash = {};
  SkipList skip = {};
  if (_config.structure == eSkipList)
    rc = skipListCreate(&skip);
  for (uint i = 0; i < data.count; ++i) {
    CharP *key = &data.keys[i], *value = &data.values[i];
    if (!rc) {
      if (_config.structure == eRbtree)
        rc = rbTreeSet(&tree, key, value);
      else if (_config.structure == eHash)
        rc = hashSet(&hash, key, value);
      else
        rc = skipListSet(&skip, key, value);
    }
    destroyChar(key);
    destroyChar(value);
  }
  freeBufferInfor(&data);
  if (_config.structure == eRbtree) {
    if (!rc) { RBTree old = g_rbTree; g_rbTree = tree; tree = old; }
    rbTreeDestory(&tree);
  } else if (_config.structure == eHash) {
    if (!rc) { HashTable old = g_hash; g_hash = hash; hash = old; }
    hashDestory(&hash);
  } else {
    if (!rc) { SkipList old = g_skipList; g_skipList = skip; skip = old; }
    if (skip.header)
      skipListDestory(&skip);
  }
  if (!rc)
    LOG_INFO("RDB applied handle=%d keys=%u", g_slaveHandle, data.count);
  else
    LOG_ERROR("RDB engine insert failed handle=%d code=%d", g_slaveHandle, rc);
  return rc;
}

static void removeReceivedFiles(const char *dir) {
  DIR *directory = opendir(dir);
  if (directory) {
    struct dirent *entry;
    while ((entry = readdir(directory)))
      if (!strcmp(entry->d_name, "rdb") || !strncmp(entry->d_name, "rdb.part.", 9))
        unlinkat(dirfd(directory), entry->d_name, 0);
    closedir(directory);
  }
  rmdir(dir);
}

static int syncRDBFromMaster(int masterFd) {
  struct sockaddr_in local;
  socklen_t len = sizeof(local);
  char ip[INET_ADDRSTRLEN], port[6], handle[20], request[128], line[80];
  unsigned rdmaPort = (uint16_t)_config.startPort + _config.portCount;
  if (!rdmaPort || rdmaPort > UINT16_MAX ||
      getsockname(masterFd, (struct sockaddr *)&local, &len) ||
      !inet_ntop(AF_INET, &local.sin_addr, ip, sizeof(ip)))
    return -1;
  snprintf(port, sizeof(port), "%u", rdmaPort);
  snprintf(handle, sizeof(handle), "%d", g_slaveHandle);
  snprintf(request, sizeof(request), "*3\r\n$8\r\nPSYNCRDB\r\n$%zu\r\n%s\r\n$%zu\r\n%s\r\n",
           strlen(handle), handle, strlen(port), port);
  char dir[] = "/tmp/kvstore-recv-XXXXXX", path[80];
  if (!mkdtemp(dir))
    return -1;
  snprintf(path, sizeof(path), "%s/rdb", dir);
  int rc = -1;
  pid_t pid = -1;
  if (sendControl(masterFd, request))
    goto done;
  pid = startAppAndDisableFD((char *[]){"kvstore_rdma", "server", path, ip, port, NULL});
  if (pid <= 0)
    goto done;
  char expected[64];
  snprintf(expected, sizeof(expected), RDB_READY_PREFIX "%s %s", handle, port);
  // 同时观察控制连接与接收进程：监听失败或发送方退出均可立即结束等待。
  int childFd = syscall(SYS_pidfd_open, pid, 0);
  if (childFd < 0)
    goto done;
  struct pollfd fds[] = {{masterFd, POLLIN, 0}, {childFd, POLLIN, 0}};
  int notified = 0, committed = 0, received = 0;
  while (!committed || !received) {
    int n = poll(fds, 2, SNAPSHOT_WAIT_MS);
    if (n < 0 && errno == EINTR)
      continue;
    if (n <= 0) {
      LOG_ERROR("RDB control wait failed handle=%d result=%d", g_slaveHandle, n);
      break;
    }
    if (fds[0].revents) {
      if (recvCRLFLine(masterFd, line, sizeof(line), 5000) < 0 ||
          strcmp(line, notified ? "+OK" : expected))
        break;
      if (notified)
        committed = 1;
      notified = 1;
    }
    if (fds[1].revents) {
      int code = childResult(pid);
      LOG_INFO("RDMA server exit handle=%d pid=%d code=%d", g_slaveHandle, pid, code);
      pid = -1;
      if (code)
        break;
      received = 1;
      fds[1].fd = -1;
    }
  }
  close(childFd);
  if (committed && received)
    rc = applySnapshot(path);
  if (rc)
    LOG_ERROR("RDB switch failed handle=%d sender_done=%d receiver_done=%d",
              g_slaveHandle, committed, received);
done:
  cancelChild(pid);
  removeReceivedFiles(dir);
  return rc;
}

// 完整接收并应用 RDB 后再对外发布从机角色。
static int switchToSlave() {
  LOG_INFO("Master addr:%s:%d", _config.mainIP, _config.mainPort);

  // 连接主服务器
  int masterFd = connectTo(_config.mainIP, _config.mainPort);
  if (masterFd < 0) {
    LOG_ERROR("Connect to master fail");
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
    intToStr((uint16_t)_config.startPort, portStr, 6);
    requestRDB.data.arrData.contents[1].data.strData.dataLen = strlen(portStr);

    CharP pChar = {};
    serializeResp(&requestRDB, &pChar.buffer, &pChar.length);
    kvs_free(requestRDB.data.arrData.contents);

    size_t ret = sendAll(masterFd, pChar.buffer, pChar.length);
    if (ret != pChar.length) {
      LOG_ERROR("Send PSYNC command fail");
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

        LOG_ERROR("recv failed: %s", strerror(errno));
        destroyChar(&readP);
        close(masterFd);
        return -2;
      } else if (res == 0) {
        LOG_ERROR("Connection closed by peer");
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
      LOG_ERROR("Full sync handshake rejected: %.*s",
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

  if (syncRDBFromMaster(masterFd)) {
    close(masterFd);
    g_slaveHandle = 0;
    return -1;
  }
  releaseReplicas();
  upstreamControl = masterFd;
  _config.grade = eSlaver;
  return 0;
}

// 调用方位于单线程事件回调。fork 和探针就绪之间不返回事件循环。
static int startFullSync(Slaves *r) {
  strcpy(r->path, "/tmp/kvstore-rdb-XXXXXX");
  int fd = mkstemp(r->path);
  if (fd < 0)
    return -1;
  close(fd);
  r->rdbApp = fork();
  if (r->rdbApp == 0) {
    close_range(3, ~0U, 0);
    int rc = execRDBToPath(r->path, true);
    _exit(rc == 0 ? 0 : 1);
  }
  if (r->rdbApp < 0)
    return -1;
  char session[40];
  snprintf(session, sizeof(session), "%u/%d", (uint16_t)_config.startPort, r->handle);
  r->syncApp = startAppAndDisableFD((char *[]){"kvstore_sync", _config.udsPath, r->ip, r->port, session, NULL});
  if (r->syncApp <= 0)
    return -1;
  int childFd = syscall(SYS_pidfd_open, r->syncApp, 0);
  if (childFd < 0)
    return -1;
  struct pollfd fds[] = {{_config.udsServerFd, POLLIN, 0}, {childFd, POLLIN, 0}};
  double deadline = getTimesMs() + 10000;
  int ready = -1;
  while (getTimesMs() < deadline) {
    int remain = (int)(deadline - getTimesMs());
    int n = poll(fds, 2, remain > 0 ? remain : 0);
    if (n < 0 && errno == EINTR)
      continue;
    if (n <= 0 || fds[1].revents)
      break;
    int uds = accept4(_config.udsServerFd, NULL, NULL, SOCK_NONBLOCK | SOCK_CLOEXEC);
    if (uds < 0) {
      if (errno == EINTR || errno == EAGAIN)
        continue;
      break;
    }
    struct ucred peer;
    socklen_t len = sizeof(peer);
    if (getsockopt(uds, SOL_SOCKET, SO_PEERCRED, &peer, &len) || peer.pid != r->syncApp) {
      close(uds);
      continue;
    }
    ready = _config.netMode == eCoroutine ? ntyco_adopt_connection(uds) : reactor_adopt_connection(uds);
    if (ready)
      close(uds);
    break;
  }
  close(childFd);
  if (ready)
    LOG_ERROR("capture startup failed handle=%d pid=%d", r->handle, r->syncApp);
  return ready;
}

static int switchToMaster(void) {
  if (_config.grade != eMaster) {
    detachUpSyncAppFD();
    _config.grade = eMaster;
    kvs_free(_config.mainIP);
    _config.mainIP = NULL;
  }
  return 0;
}

static int positiveNumber(const char *data, int length) {
  int num = 0;
  for (int i = 0; i < length; ++i) {
    int digit = data[i] - '0';
    if (digit < 0 || digit > 9 || num > (INT_MAX-digit)/10)
      return -1;
    num = num*10 + digit;
  }
  return num > 0 ? num : -1;
}

static int appendAofCommand(const ProtocolCMD *cmd) {
  bool isSet = cmd->type == eCmdSet;
  Resp args[] = {
      {.type = eBulkString, .data.binStrData = {.data = isSet ? SETCMD : DELCMD, .dataLen = 3}},
      {.type = eBulkString, .data.binStrData = {.data = cmd->key, .dataLen = cmd->keyLen}},
      {.type = eBulkString, .data.binStrData = {.data = cmd->value, .dataLen = cmd->valueLen}},
  };
  Resp record = {.type = eArr, .data.arrData = {.contents = args, .count = isSet ? 3 : 2}};
  AOFLog log = {};
  if (serializeResp(&record, &log.buffer, &log.size) || appendLog(&g_aofTool, &log)) {
    kvs_free(log.buffer);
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
    if (ret == 0 && _config.aofStatus == 1 && appendAofCommand(cmd) != 0) {
      LOG_ERROR("AOF SET append failed key_len=%d value_len=%d", cmd->keyLen, cmd->valueLen);
      ret = eOprError;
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
    if (ret == 0 && _config.aofStatus == 1 && appendAofCommand(cmd) != 0) {
      LOG_ERROR("AOF DEL append failed key_len=%d", cmd->keyLen);
      ret = eOprError;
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
    LOG_INFO("Clear engine");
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
    LOG_DEBUG("Query DBSize");
  } break;
  case eCmdRunAOF: {
    ret = 0;
    if (_config.aofStatus != 1) {
      if (initAOFTool() == 0)
        _config.aofStatus = 1;
      else
        ret = eOprError;
    }
    LOG_INFO("Run AOF");
  } break;
  case eCmdCloseAOF: {
    ret = 0;
    if (_config.aofStatus != 0) {
      ret = destroyAOFTool(&g_aofTool);
      memset(&g_aofTool, 0, sizeof(AOFTool));
      _config.aofStatus = 0;
    }
    LOG_INFO("Close AOF");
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

    LOG_DEBUG("Query AOF status");
  } break;
  case eCmdReplicaOf: { // 切换至从机模式

    // 先判断是否为切换为主机
    if (!strncasecmp(cmd->key, "no", 2)
        && !strncasecmp(cmd->value, "one", 3)) {
      ret = switchToMaster();
    } else if (_config.grade != eSlaver) {
      int port = positiveNumber(cmd->value, cmd->valueLen);
      if (port < 1 || port > UINT16_MAX || cmd->keyLen <= 0 || cmd->keyLen >= INET_ADDRSTRLEN)
        break;
      _config.mainIP = kvs_malloc(cmd->keyLen + 1);
      if (!_config.mainIP)
        break;
      memcpy(_config.mainIP, cmd->key, cmd->keyLen);
      _config.mainIP[cmd->keyLen] = 0;
      _config.mainPort = (short)port;
      ret = switchToSlave();
      if (ret) {
        kvs_free(_config.mainIP);
        _config.mainIP = NULL;
      }
    } else {
      ret = -1;
      LOG_WARN("Currently, it is in the machine mode.");
    }

    LOG_INFO("Current mode is %s",
             _config.grade == eMaster ? "Master" : "Slaver");
  } break;
  case eCmdSyncHandshake: {
    int port = positiveNumber(cmd->key, cmd->keyLen);
    int active = 0;
    Slaves *slot = NULL;
    for (int i = 0; i < MAX_REPLICAS; ++i) {
      Slaves *r = &slaveDevs[i];
      if (!r->handle)
        slot = r;
      else if (!r->syncApp || r->path[0])
        ++active;
    }
    if (_config.grade != eMaster || !slot || port < 1 || port > UINT16_MAX)
      break;
    if (active >= MAX_CONCURRENT_FULL_SYNCS) {
      ret = -3;
      break;
    }
    if (getPeerAddrStr(cmd->fd, slot->ip, sizeof(slot->ip), NULL))
      break;
    slot->controlFd = cmd->fd;
    slot->handle = nextHandle++;
    snprintf(slot->port, sizeof(slot->port), "%d", port);
    char handle[24];
    res.length = snprintf(handle, sizeof(handle), "%d", slot->handle);
    res.buffer = kvs_malloc(res.length);
    if (!res.buffer) {
      releaseSlave(slot);
      break;
    }
    memcpy(res.buffer, handle, res.length);
    ret = 0;
  } break;
  case eCmdPSync: {
    int handle = positiveNumber(cmd->key, cmd->keyLen);
    int port = positiveNumber(cmd->value, cmd->valueLen);
    for (int i = 0; i < MAX_REPLICAS; ++i) {
      Slaves *r = &slaveDevs[i];
      if (r->handle != handle || r->controlFd != cmd->fd || r->syncApp || port < 1 || port > UINT16_MAX)
        continue;
      snprintf(r->rdmaPort, sizeof(r->rdmaPort), "%d", port);
      ret = startFullSync(r);
      if (ret)
        releaseSlave(r);
      break;
    }
  } break;
  case eCmdSyncStream: {
    char session[40], ip[INET_ADDRSTRLEN];
    int n = snprintf(session, sizeof(session), "%u/%d", (uint16_t)_config.mainPort, g_slaveHandle);
    if (_config.grade != eSlaver || UpSyncAppConnect || !g_slaveHandle ||
        cmd->keyLen != n || memcmp(cmd->key, session, n) ||
        getPeerAddrStr(cmd->fd, ip, sizeof(ip), NULL) || strcmp(ip, _config.mainIP))
      break;
    SyncAppTrFd *entry = malloc(sizeof(*entry));
    if (!entry)
      break;
    *entry = (SyncAppTrFd){cmd->fd, SyncAppConnect};
    UpSyncAppConnect = SyncAppConnect = entry;
    ret = 0;
  } break;
  case eCmdSyncReplyHandshake: { // 主机回复的握手信息
    g_slaveHandle = positiveNumber(cmd->key, cmd->keyLen);
    ret = 0;
  } break;
  default: {
    LOG_ERROR("INVALID COMMAND");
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
  case eCmdDel:
    if (ret == eOprError)
      respSetError(reply, "ERR", "DEL failed");
    else
      respSetInteger(reply, ret == 0 ? 1 : 0);
    break;
  case eCmdSyncStream:
    if (ret == 0)
      respSetString(reply, "OK");
    else
      respSetError(reply, "ERR", "Expired replication stream");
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
      LOG_ERROR("Failed to handshake:%d", ret);
    }
  } break;
  case eCmdPSync: { // 请求全量同步
    if (ret == 0) {
      reply->type = eInvaild;
    } else {
      respSetError(reply, "ERR", "Failed to sync data");
      LOG_ERROR("Failed to sync data:%d", ret);
    }
  } break;
  case eCmdSyncReplyHandshake: { // 回复的从机Handle
    if (ret == 0) {

    } else {
      respSetError(reply, "ERR", "Failed to replay handshake");
      LOG_ERROR("Failed to replay handshake:%d", ret);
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

  for (SyncAppTrFd *trfd = SyncAppConnect; trfd; trfd = trfd->next) {
    if (trfd->fd == cmd->fd && trfd != UpSyncAppConnect) {
      respSetError(reply, "ERR", "Expired replication stream");
      g_CurrentSessionFd = -1;
      return eNoError;
    }
  }

  CharP resMsg = {};
  int ret = doCMD(cmd, &resMsg);
  buildReply(cmd, reply, &resMsg, ret);
  destroyChar(&resMsg); // 未转移所有权的结果在此释放（NULL 安全）
  g_CurrentSessionFd = -1;
  return eNoError;
}

// 参数借用 mmap 中的字节，在调用方释放 record 之前应用。
static int applyAofRecord(Resp *record) {
  if (record->type != eArr)
    return -1;
  ArrayData *args = &record->data.arrData;
  if (args->count != 2 && args->count != 3)
    return -1;
  for (size_t i = 0; i < args->count; ++i) {
    Resp *arg = &args->contents[i];
    if (arg->type != eBulkString || arg->data.binStrData.dataLen > INT_MAX)
      return -1;
  }
  if (args->contents[0].data.binStrData.dataLen != 3)
    return -1;

  ProtocolCMD cmd = {};
  if (respToCMD(record, &cmd))
    return -1;
  CharP key = {.buffer = cmd.key, .length = cmd.keyLen};
  if (cmd.type == eCmdSet) {
    CharP value = {.buffer = cmd.value, .length = cmd.valueLen};
    return kvSet(&key, &value);
  }
  if (cmd.type == eCmdDel) {
    int rc = kvDel(&key);
    // 运行中开启 AOF 时，被删除的 key 可能早于本日志创建。
    return (rc == -1 || rc == eNotExist) ? 0 : rc;
  }
  return -1;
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
      LOG_ERROR("The data source cannot be opened");
      break;
    }
    struct stat sb = {};
    fstat(fd, &sb);

    if (sb.st_size == 0) {
      LOG_INFO("Empty data source");
      close(fd);
      break;
    }

    char *mapData = mmap(NULL, sb.st_size, PROT_READ, MAP_PRIVATE, fd, 0);
    if (mapData == MAP_FAILED) {
      LOG_ERROR("Map data source failed: %s", strerror(errno));
      close(fd);
      return -1;
    }

    size_t loadSize = 0;
    if (_config.importSource == 1) {
      SerializeBufferInfor bufferInfor = {};
      int parseResult = serializeArrayIn(mapData, sb.st_size, &bufferInfor);
      if (parseResult != 0) {
        LOG_ERROR("RDB parse failed: %d", parseResult);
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
      while (pos < (size_t)sb.st_size) {
        Resp record = {};
        size_t used = 0;
        int rc = analysisResp(mapData + pos, (size_t)sb.st_size - pos, &record, &used);
        if (rc == 0) {
          rc = applyAofRecord(&record);
          freeResp(&record, 0);
        }
        if (rc != 0 || used == 0) {
          LOG_ERROR("AOF replay failed: file=%s offset=%zu", _config.kvdb, pos);
          munmap(mapData, sb.st_size);
          close(fd);
          return -1;
        }
        pos += used;
        loadSize++;
      }
    }

    munmap(mapData, sb.st_size);
    close(fd);
    LOG_INFO("Data loading completed:%d", (int)loadSize);
    break;
  }

  while (_config.aofStatus == 1) {
    memset(&g_aofTool, 0, sizeof(AOFTool));
    if (initAOFTool() != 0) {
      LOG_ERROR("AOF initialization failed");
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
    LOG_ERROR("Launch uds fail");
    return -1;
  }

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
  releaseReplicas();
  detachUpSyncAppFD();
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

static void printWelcome(void) {
  printf("Welcome\n");
  g_serviceReady = 1;
}

static void printGoodbye(void) {
  // 防止子进程退出时打印 Goodbye，影响父进程
  if (getpid() == g_serverPid) {
    if (g_childLogSockets[0] >= 0)
      logChildExits(g_childLogSockets[0]);
    if (g_serviceReady)
      printf("Goodbye\n");
  }
}

static void stopSignalHandler(int signalValue) {
  if (getpid() == g_serverPid && g_serviceReady)
    write(STDOUT_FILENO, "Goodbye\n", sizeof("Goodbye\n") - 1);
  // SA_RESETHAND 已恢复默认处理；返回后由该信号终止进程。
  kill(getpid(), signalValue);
}

int main(int argc, char *argv[]) {
  if (argc != 2)
    return -1;

  g_serverPid = getpid();
  atexit(printGoodbye);
  setvbuf(stdout, NULL, _IONBF, 0);

  memset(&_config, 0, sizeof(Configuration));
  strcpy(_config.appPath, argv[0]);
  g_allocatorConfigError = initConfig(&_config, argv[1], g_configWarning, sizeof(g_configWarning)) != 0;

  if (g_allocatorConfigError) {
    fprintf(stderr, "%s\n", g_configWarning);
    return -1;
  }

  int jemallocActive = usesJemallocMalloc();
  printConfiguration(argv[1], &_config, jemallocActive);

  int port = _config.startPort;
  if (kvsLogInit("kvstore_server", (unsigned)port, _config.consoleOutput) != 0) {
    fprintf(stderr, "Cannot open server log file: %s\n", strerror(errno));
    return -1;
  }
  if (g_configWarning[0] != '\0')
    LOG_WARN("%s", g_configWarning);

  int deviceResult = childResult(startAppAndDisableFD((char *[]){"kvstore_rdma", "check", NULL}));
  if (deviceResult) {
    LOG_ERROR("RDMA device check failed code=%d", deviceResult);
    return -1;
  }

  struct sigaction stopAction = {};
  stopAction.sa_handler = stopSignalHandler;
  sigemptyset(&stopAction.sa_mask);
  stopAction.sa_flags = SA_RESETHAND;
  if (sigaction(SIGINT, &stopAction, NULL) != 0 || sigaction(SIGTERM, &stopAction, NULL) != 0) {
    LOG_ERROR("sigaction stop signal failed: %s", strerror(errno));
    return -1;
  }

  if (_config.allocatorMode == 1) {
    if (creatMemPool(&kv_memPool) != 0) {
      LOG_ERROR("Memory pool initialization failed: %s", strerror(errno));
      return -1;
    }
    int atForkResult = pthread_atfork(lockPoolBeforeFork, unlockPoolAfterFork,
                                      unlockPoolAfterFork); // 防止死锁
    if (atForkResult != 0) {
      LOG_ERROR("Memory pool fork hook failed: %s", strerror(atForkResult));
      destroyMemPool(&kv_memPool);
      return -1;
    }
    LOG_INFO("Allocator: internal pool (kvs_malloc/kvs_free)");
  } else if (jemallocActive) {
    LOG_INFO("Allocator: jemalloc");
  } else {
    LOG_INFO("Allocator: system malloc");
  }

  // 注册 SIGCHLD 信号处理函数，避免僵尸进程
  if (socketpair(AF_UNIX, SOCK_SEQPACKET | SOCK_NONBLOCK | SOCK_CLOEXEC, 0,
                 g_childLogSockets) != 0) {
    LOG_ERROR("Child exit notification socket initialization failed: %s",
              strerror(errno));
    return -1;
  }
  struct sigaction sa;
  sa.sa_handler = sigchldHandler;
  sigemptyset(&sa.sa_mask);
  sa.sa_flags = SA_RESTART; // 被信号中断的系统调用自动重启 保护epoll等网络事件循环不被中断
  if (sigaction(SIGCHLD, &sa, NULL) == -1) {
    LOG_ERROR("sigaction SIGCHLD failed: %s", strerror(errno));
    return -1;
  }

  LOG_INFO("server configured port=%d mode=%d structure=%d", port,
           _config.grade, _config.structure);

  // RESP 缓冲与业务对象使用相同的分配/释放入口。
  setMallocOpr(kvs_malloc, kvs_free);

  LOG_INFO("Init kvengine");
  if (init_kvengine() != 0) {
    if (_config.allocatorMode == 1)
      destroyMemPool(&kv_memPool);
    return -1;
  }

  registerEventInputCB(kvsEventCB);
  int serverResult = 0;
  if (_config.netMode == eCoroutine) {
    serverResult = ntyco_init(port, msgInputCB, onConnectionClosed);
    if (serverResult == 0)
      serverResult = ntyco_watch_read_fd(g_childLogSockets[0], logChildExits);
  } else {
    registerConnectionCloseCB(onConnectionClosed);
    serverResult = reactor_init(port, msgInputCB);
    if (serverResult == 0)
      serverResult = reactor_watch_read_fd(g_childLogSockets[0], logChildExits);
  }
  if (serverResult == 0) {
    logChildExits(g_childLogSockets[0]);
    printWelcome();
    serverResult = _config.netMode == eCoroutine ? ntyco_run() : reactor_run();
  } else {
    LOG_ERROR("Network initialization failed netMode=%d", _config.netMode);
  }

  dest_kvengine();
  if (_config.allocatorMode == 1)
    destroyMemPool(&kv_memPool);
  LOG_INFO("Exit Server");

  return serverResult;
}
