#include "kvlog.h"
#include "../include/helperFun.h"
#include "base.h"
#include <arpa/inet.h>
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <libgen.h>
#include <limits.h>
#include <netinet/in.h>
#include <poll.h>
#include <signal.h>
#include <stdio.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

size_t sendAll(int fd, const char *buffer, size_t length) {
  size_t totalSent = 0;
  while (totalSent < length) {
    ssize_t sent = send(fd, buffer + totalSent, length - totalSent, 0);
    if (sent == -1) {
      if (errno == EWOULDBLOCK || errno == EAGAIN)
        continue;
      LOG_ERROR("Send error: %s", strerror(errno));
      return -1;
    }
    totalSent += sent;
  }
  return totalSent;
}

// 从 fd 精确接收 len 字节到 buffer，循环 recv 直到收满。
// 处理非阻塞 fd 的 EINTR/EWOULDBLOCK，超时重试最多 timeoutMs 毫秒。
// 成功返回 len，失败/超时/对端关闭返回 -1。
ssize_t recvAll(int fd, char *buffer, size_t len, unsigned timeoutMs) {
  size_t totalRecv = 0;
  unsigned elapsed = 0;
  const unsigned retryInterval = 10; // 每次 usleep 10ms

  while (totalRecv < len) {
    ssize_t r = recv(fd, buffer + totalRecv, len - totalRecv, MSG_DONTWAIT);
    if (r > 0) {
      totalRecv += r;
      elapsed = 0; // 收到数据，重置超时计数
    } else if (r == 0) {
      // 对端关闭连接，RDB/copyBuffer 不完整
      LOG_ERROR("recvAll: connection closed, expected %zu bytes, got %zu", len, totalRecv);
      return -1;
    } else {
      // r < 0
      if (errno == EINTR) {
        continue; // 信号中断，立即重试
      } else if (errno == EWOULDBLOCK || errno == EAGAIN) {
        // 非阻塞 fd 暂无数据，等待后重试
        usleep(retryInterval * 1000);
        elapsed += retryInterval;
        if (elapsed >= timeoutMs) {
          LOG_ERROR("recvAll: timeout after %u ms, expected %zu bytes, got %zu", elapsed, len, totalRecv);
          return -1;
        }
      } else {
        // 其他错误
        LOG_ERROR("recvAll: recv error: %s", strerror(errno));
        return -1;
      }
    }
  }

  return (ssize_t)totalRecv;
}

ssize_t recvCRLFLine(int fd, char *buffer, size_t capacity, unsigned timeoutMs) {
  struct timespec start, now;
  if (!buffer || capacity < 2 || clock_gettime(CLOCK_MONOTONIC, &start) != 0)
    return -1;

  for (size_t i = 0; i < capacity; ++i) {
    if (clock_gettime(CLOCK_MONOTONIC, &now) != 0)
      return -1;
    int64_t elapsed = ((int64_t)(now.tv_sec - start.tv_sec) * 1000000000 +
                       now.tv_nsec - start.tv_nsec) / 1000000;
    if (elapsed >= timeoutMs) {
      LOG_ERROR("recvCRLFLine: timeout after %u ms", timeoutMs);
      return -1;
    }
    if (recvAll(fd, buffer + i, 1, timeoutMs - (unsigned)elapsed) != 1)
      return -1;
    if (buffer[i] == '\n' && i > 0 && buffer[i - 1] == '\r') {
      buffer[i - 1] = '\0';
      return (ssize_t)(i - 1);
    }
    if (buffer[i] == '\0' || buffer[i] == '\n' || (i > 0 && buffer[i - 1] == '\r'))
      return -1;
  }
  return -1;
}

int connectTo(char *ip, short port) {
  int fd = socket(AF_INET, SOCK_STREAM, 0);
  if (fd < 0) {
    LOG_ERROR("Create socket fail");
    return -1;
  }
  struct sockaddr_in serverAddr = {};
  serverAddr.sin_family = AF_INET;
  serverAddr.sin_addr.s_addr = inet_addr(ip);
  serverAddr.sin_port = htons(port);
  if (connect(fd, (struct sockaddr *)&serverAddr, sizeof(serverAddr)) < 0) {
    LOG_ERROR("Connect to master fail");
    close(fd);
    return -1;
  }

  int flags = fcntl(fd, F_GETFL, 0);
  fcntl(fd, F_SETFL, flags | O_NONBLOCK);

  return fd;
}

int connectToWithTimeout(const char *ip, short port, int timeoutMs) {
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

// 通过 fd 获取对端 IP/端口，成功返回 0
// 注意：port 是这条连接的源端口（对端临时端口），不是对端的监听端口
int getPeerAddr(int fd, int *ip, short *port) {
  struct sockaddr_in addr = {};
  socklen_t len = sizeof(addr);
  if (getpeername(fd, (struct sockaddr *)&addr, &len) != 0)
    return -1;
  if (ip)
    *ip = addr.sin_addr.s_addr; // 网络字节序的 uint32
  if (port)
    *port = ntohs(addr.sin_port); // 转主机字节序
  return 0;
}

// getPeerAddr 的字符串版：ip 以点分十进制写入 ipBuf（建议长度 >= INET_ADDRSTRLEN）
int getPeerAddrStr(int fd, char *ipBuf, size_t ipBufLen, short *port) {
  struct sockaddr_in addr = {};
  socklen_t len = sizeof(addr);
  if (getpeername(fd, (struct sockaddr *)&addr, &len) != 0)
    return -1;
  if (ipBuf && ipBufLen > 0) {
    if (inet_ntop(AF_INET, &addr.sin_addr, ipBuf, ipBufLen) == NULL)
      return -1;
  }
  if (port)
    *port = ntohs(addr.sin_port); // 转主机字节序
  return 0;
}

int getPeerSockaddrIn(int fd, struct sockaddr_in *addr) {
  if (addr == NULL)
    return -1;

  struct sockaddr_in peerAddr = {};
  socklen_t len = sizeof(peerAddr);
  if (getpeername(fd, (struct sockaddr *)&peerAddr, &len) != 0 ||
      peerAddr.sin_family != AF_INET)
    return -1;

  *addr = peerAddr;
  return 0;
}

static int isAllDigits(const char *text, size_t length) {
  if (length == 0)
    return 0;
  for (size_t i = 0; i < length; i++) {
    if (text[i] < '0' || text[i] > '9')
      return 0;
  }
  return 1;
}

int findMaxFile(const char *directory, const char *suffix, char *outName,
                size_t outSize) {
  if (directory == NULL || suffix == NULL || outName == NULL || outSize == 0) {
    errno = EINVAL;
    return -1;
  }

  DIR *dir = opendir(directory);
  if (dir == NULL)
    return -1;

  size_t suffixLength = strlen(suffix);
  long long maxValue = -1;
  char maxName[256] = {};
  struct dirent *entry;
  while ((entry = readdir(dir)) != NULL) {
    const char *name = entry->d_name;
    size_t nameLength = strlen(name);
    if (nameLength <= suffixLength ||
        strcmp(name + nameLength - suffixLength, suffix) != 0)
      continue;

    size_t numberLength = nameLength - suffixLength;
    if (!isAllDigits(name, numberLength))
      continue;

    long long value = 0;
    int overflow = 0;
    for (size_t i = 0; i < numberLength; i++) {
      int digit = name[i] - '0';
      if (value > (LLONG_MAX - digit) / 10) {
        overflow = 1;
        break;
      }
      value = value * 10 + digit;
    }
    if (!overflow && value > maxValue) {
      struct stat st;
      if (fstatat(dirfd(dir), name, &st, 0) != 0 || !S_ISREG(st.st_mode))
        continue;
      maxValue = value;
      strncpy(maxName, name, sizeof(maxName) - 1);
    }
  }

  closedir(dir);
  if (maxValue < 0)
    return 1;

  strncpy(outName, maxName, outSize - 1);
  outName[outSize - 1] = '\0';
  return 0;
}

static int checkDataFilename(const char *filename, int *type) {
  if (filename == NULL || type == NULL)
    return 0;
  *type = 0;

  const char *dot1 = strchr(filename, '.');
  if (dot1 == NULL)
    return 0;
  const char *dot2 = strchr(dot1 + 1, '.');
  if (dot2 == NULL || strchr(dot2 + 1, '.') != NULL)
    return 0;

  if (strcmp(dot2 + 1, "kv") != 0)
    return 0;

  size_t typeLength = (size_t)(dot2 - dot1 - 1);
  if (typeLength == 3 && strncmp(dot1 + 1, "aof", typeLength) == 0) {
    *type = 2;
    return 1;
  }
  if (typeLength == 3 && strncmp(dot1 + 1, "rdb", typeLength) == 0) {
    *type = 1;
    return 1;
  }
  return 0;
}

static int findConfigDataFile(const char *suffix, char *outName,
                              size_t outSize, char *warning,
                              size_t warningSize) {
  int result = findMaxFile(".", suffix, outName, outSize);
  if (result < 0 && warning != NULL && warningSize > 0) {
    snprintf(warning, warningSize, "Search data source failed: %s",
             strerror(errno));
  }
  return result;
}

static int getConfigDataSource(const char *mode, char *file, size_t fileSize, char *warning,
                               size_t warningSize) {
  if (strcmp(mode, "autoaof") == 0)
    return findConfigDataFile(".aof.kv", file, fileSize, warning, warningSize) == 0 ? 2 : 0;

  int hasRdb = findConfigDataFile(".rdb.kv", file, fileSize, warning, warningSize) == 0;
  if (strcmp(mode, "autordb") == 0)
    return hasRdb ? 1 : 0;

  char aof[NAME_MAX + 1];
  if (findConfigDataFile(".aof.kv", aof, sizeof(aof), warning, warningSize) == 0 &&
      (!hasRdb || strtoll(aof, NULL, 10) >= strtoll(file, NULL, 10))) {
    snprintf(file, fileSize, "%s", aof);
    return 2;
  }
  return hasRdb ? 1 : 0;
}

static int loadConfigurationFile(Configuration *config, const char *configFile,
                                 char *kvdbStorage, size_t kvdbStorageSize,
                                 char *warning, size_t warningSize) {
  if (config == NULL || configFile == NULL || kvdbStorage == NULL ||
      kvdbStorageSize == 0) {
    errno = EINVAL;
    if (warning != NULL && warningSize > 0)
      snprintf(warning, warningSize, "Invalid configuration loader arguments");
    return -1;
  }

  config->kvdb = kvdbStorage;
  memset(kvdbStorage, 0, kvdbStorageSize);

  FILE *file = fopen(configFile, "r");
  if (file == NULL) {
    if (warning != NULL && warningSize > 0) {
      snprintf(warning, warningSize, "Open configuration file failed: %s",
               strerror(errno));
    }
    return 0;
  }

  int allocatorConfigError = 0;
  char buffer[NAME_MAX + 64];
  while (fgets(buffer, sizeof(buffer), file) != NULL) {
    char *key = strtok(buffer, " =\t\r\n");
    char *value = strtok(NULL, " =\t\r\n");
    if (key == NULL)
      continue;
    if (value == NULL) {
      if (strcmp(key, "kvdb") == 0) {
        kvdbStorage[0] = '\0';
        config->importSource = 0;
      }
      continue;
    }
    int val = (int)strtol(value, NULL, 10);
    if (strcmp(key, "startPort") == 0) {
      config->startPort = val;
    } else if (strcmp(key, "portCount") == 0) {
      config->portCount = val;
    } else if (strcmp(key, "netMode") == 0) {
      if (strcmp(value, "0") != 0 && strcmp(value, "2") != 0) {
        if (warning && warningSize)
          snprintf(warning, warningSize, "Unsupported netMode: %.60s (use 0 or 2)", value);
        fclose(file);
        return -1;
      }
      config->netMode = val;
    } else if (strcmp(key, "structure") == 0) {
      config->structure = val;
    } else if (strcmp(key, "kvdb") == 0) {
      memset(kvdbStorage, 0, kvdbStorageSize);
      if (strcmp(value, "auto") == 0 || strcmp(value, "autordb") == 0 ||
          strcmp(value, "autoaof") == 0) {
        config->importSource =
            getConfigDataSource(value, kvdbStorage, kvdbStorageSize, warning,
                                warningSize);
      } else {
        snprintf(kvdbStorage, kvdbStorageSize, "%s", value);
        checkDataFilename(kvdbStorage, &config->importSource);
      }
    } else if (strcmp(key, "aof") == 0) {
      config->aofStatus = val;
    } else if (strcmp(key, "consoleOutput") == 0) {
      if (strcmp(value, "0") == 0 || strcmp(value, "1") == 0) {
        config->consoleOutput = val;
      } else if (warning != NULL && warningSize > 0) {
        snprintf(warning, warningSize,
                 "Invalid consoleOutput value: %s (use 0 or 1)", value);
      }
    } else if (strcmp(key, "allocatorMode") == 0) {
      if (strcmp(value, "0") == 0 || strcmp(value, "1") == 0) {
        config->allocatorMode = val;
      } else {
        allocatorConfigError = 1;
        if (warning != NULL && warningSize > 0) {
          snprintf(warning, warningSize,
                   "Invalid allocatorMode value: %.80s (use 0 or 1)", value);
        }
      }
    }
  }
  fclose(file);
  return allocatorConfigError ? -1 : 0;
}

int initConfig(Configuration *config, const char *configFile, char *warning,
               size_t warningSize) {
  static char kvdbStorage[NAME_MAX + 1] = {};
  if (config == NULL || configFile == NULL) {
    errno = EINVAL;
    if (warning != NULL && warningSize > 0)
      snprintf(warning, warningSize, "Invalid configuration loader arguments");
    return -1;
  }

  config->startPort = 8000;
  config->portCount = 10;
  config->netMode = eRector;
  config->structure = eRbtree;
  config->aofStatus = eCLOSEAOF;
  config->grade = eMaster;
  config->kvdb = kvdbStorage;
  config->consoleOutput = 0;
  config->allocatorMode = 0;
  config->importSource = 0;

  return loadConfigurationFile(config, configFile, kvdbStorage,
                               sizeof(kvdbStorage), warning, warningSize);
}

void printConfiguration(const char *configFile, const Configuration *config,
                        int jemallocActive) {
  printf("configFile:%s\n", configFile);
  printf("startPort:%d\n", config->startPort);
  printf("portCount:%d\n", config->portCount);
  printf("netMode:%d\n", config->netMode);
  printf("structure:%d\n", config->structure);
  printf("aofStatus:%d\n", config->aofStatus);
  printf("grade:%d\n", config->grade);
  printf("kvdb:%s\n", config->kvdb);
  printf("consoleOutput:%d\n", config->consoleOutput);
  if (jemallocActive == 1) {
    printf("mallocBackend:%s\n", "jemalloc");
  } else if (config->allocatorMode == 1) {
    printf("mallocBackend:%s\n", "Internal Memory Pool");
  } else {
    printf("mallocBackend:%s\n", "system malloc");
  }
}

#define COPY_BUFFER_INIT_CAP 16

void copyBufferInit(CopyBuffer *cb) {
  if (cb == NULL)
    return;
  cb->items = NULL;
  cb->count = 0;
  cb->capacity = 0;
  cb->bytes = 0;
}

int copyBufferAppend(CopyBuffer *cb, const char *data, size_t len) {
  if (cb == NULL || data == NULL)
    return -1;

  // 容量不足时按翻倍扩容（kvs_malloc 无 realloc，手动搬迁）
  if (cb->count == cb->capacity) {
    size_t newCap = cb->capacity == 0 ? COPY_BUFFER_INIT_CAP : cb->capacity * 2;
    CharP *newItems = (CharP *)kvs_malloc(sizeof(CharP) * newCap);
    if (newItems == NULL)
      return -1;
    if (cb->items != NULL) {
      memcpy(newItems, cb->items, sizeof(CharP) * cb->count);
      kvs_free(cb->items);
    }
    cb->items = newItems;
    cb->capacity = newCap;
  }

  // 拷贝写操作内容，缓冲区自持有
  CharP *item = cb->items + cb->count;
  item->buffer = (char *)kvs_malloc(len);
  if (item->buffer == NULL)
    return -1;
  memcpy(item->buffer, data, len);
  item->length = len;

  cb->count++;
  cb->bytes += len;
  return 0;
}

void copyBufferClear(CopyBuffer *cb) {
  if (cb == NULL)
    return;
  for (size_t i = 0; i < cb->count; i++) {
    destroyChar(cb->items + i);
  }
  cb->count = 0;
  cb->bytes = 0;
}

void copyBufferDestroy(CopyBuffer *cb) {
  if (cb == NULL)
    return;
  copyBufferClear(cb);
  if (cb->items != NULL) {
    kvs_free(cb->items);
    cb->items = NULL;
  }
  cb->capacity = 0;
}

size_t copyBufferCount(const CopyBuffer *cb) {
  return cb == NULL ? 0 : cb->count;
}

const CharP *copyBufferAt(const CopyBuffer *cb, size_t index) {
  if (cb == NULL || index >= cb->count)
    return NULL;
  return cb->items + index;
}

// int 转字符串，写入调用方提供的 buf，返回 buf（参数非法返回 NULL）
char *intToStr(int value, char *buf, size_t bufLen) {
  if (buf == NULL || bufLen == 0)
    return NULL;
  snprintf(buf, bufLen, "%d", value);
  return buf;
}

int startSyncAppProcess(Configuration *config, int *appPid) {

  if (config == NULL || appPid == NULL)
    return -1;

  if (_config.grade != eMaster)
    return -1; // 只接受从机启动同步进程

  // 获取自身运行路径
  char path[256] = {};
  ssize_t len = readlink("/proc/self/exe", path, sizeof(path) - 1);
  if (len == -1) {
    LOG_ERROR("readlink: %s", strerror(errno));
    return -1;
  }
  path[len] = '\0';

  // dirname 可能直接修改传入的字符串，因此只能处理局部副本。
  char appDir[256] = {};
  memcpy(appDir, path, (size_t)len + 1);

  char syncAppPath[256] = {};
  int pathLen = snprintf(syncAppPath, sizeof(syncAppPath),
                         "%s/kvstore_sync", dirname(appDir));
  if (pathLen < 0 || (size_t)pathLen >= sizeof(syncAppPath)) {
    LOG_ERROR("sync_app path is too long");
    return -1;
  }

  char serverPid[32] = {};
  snprintf(serverPid, sizeof(serverPid), "%d", getpid());
  *appPid = fork();

  if (*appPid == 0) {
    // 启动同步进程
    execl(syncAppPath, "kvstore_sync",
          path,
          serverPid,
          _config.udsPath,
          _config.pinMapPath,
          _config.consoleOutput ? "console" : "file",
          NULL);
    // execl 失败
    LOG_ERROR("Failed to exec sync_app: %s", strerror(errno));
    exit(1);
  } else if (*appPid > 0) {
    LOG_INFO("sync_app started, pid=%d", *appPid);
  } else {
    LOG_ERROR("fork fail");
    *appPid = -1;
    return -1;
  }

  return 0;
}
void cleaupSyncAppProcess(int appPid) {
  if (appPid <= 0)
    return;

  int status;
  pid_t result;
  // SIGCHLD 处理函数可能已经回收了同步进程。
  for (int attempt = 0; attempt <= 10; attempt++) {
    do {
      result = waitpid(appPid, &status, WNOHANG);
    } while (result < 0 && errno == EINTR);

    if (result > 0 || (result < 0 && errno == ECHILD)) {
      LOG_INFO("sync_app exited, pid=%d", appPid);
      return;
    }
    if (result < 0) {
      LOG_ERROR("waitpid for sync_app pid=%d failed: %s", appPid, strerror(errno));
      return;
    }
    if (attempt == 10)
      break;
    if (attempt == 0) {
      LOG_INFO("Kill sync app (pid=%d)...", appPid);
      if (kill(appPid, SIGTERM) != 0 && errno != ESRCH) {
        LOG_ERROR("SIGTERM for sync_app pid=%d failed: %s", appPid, strerror(errno));
        return;
      }
    }
    usleep(100 * 1000);
  }

  if (kill(appPid, SIGKILL) != 0 && errno != ESRCH) {
    LOG_ERROR("SIGKILL for sync_app pid=%d failed: %s", appPid, strerror(errno));
    return;
  }
  do {
    result = waitpid(appPid, &status, 0);
  } while (result < 0 && errno == EINTR);
  if (result < 0 && errno != ECHILD)
    LOG_ERROR("waitpid for sync_app pid=%d failed: %s", appPid, strerror(errno));
}
int existProcess(int appPid) {
  if (kill(appPid, 0) == 0)
    return 1;

  if (errno == EPERM)
    return 1; // 进程存在，但当前用户没有权限发送信号

  if (errno == ESRCH)
    return 0; // 进程不存在

  return -1;
}
