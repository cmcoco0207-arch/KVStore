#include "../include/helperFun.h"
#include "base.h"
#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <libgen.h>
#include <netinet/in.h>
#include <signal.h>
#include <stdio.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>

size_t sendAll(int fd, const char *buffer, size_t length) {
  size_t totalSent = 0;
  while (totalSent < length) {
    ssize_t sent = send(fd, buffer + totalSent, length - totalSent, 0);
    if (sent == -1) {
      if (errno == EWOULDBLOCK || errno == EAGAIN)
        continue;
      fprintf(stderr, "Send error: %s\n", strerror(errno));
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
    ssize_t r = recv(fd, buffer + totalRecv, len - totalRecv, 0);
    if (r > 0) {
      totalRecv += r;
      elapsed = 0; // 收到数据，重置超时计数
    } else if (r == 0) {
      // 对端关闭连接，RDB/copyBuffer 不完整
      fprintf(stderr, "recvAll: connection closed, expected %zu bytes, got %zu\n", len, totalRecv);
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
          fprintf(stderr, "recvAll: timeout after %u ms, expected %zu bytes, got %zu\n", elapsed, len, totalRecv);
          return -1;
        }
      } else {
        // 其他错误
        fprintf(stderr, "recvAll: recv error: %s\n", strerror(errno));
        return -1;
      }
    }
  }

  return (ssize_t)totalRecv;
}

int connectTo(char *ip, short port) {
  int fd = socket(AF_INET, SOCK_STREAM, 0);
  if (fd < 0) {
    printf("Create socket fail\n");
    return -1;
  }
  struct sockaddr_in serverAddr = {};
  serverAddr.sin_family = AF_INET;
  serverAddr.sin_addr.s_addr = inet_addr(ip);
  serverAddr.sin_port = htons(port);
  if (connect(fd, (struct sockaddr *)&serverAddr, sizeof(serverAddr)) < 0) {
    printf("Connect to master fail\n");
    close(fd);
    return -1;
  }

  int flags = fcntl(fd, F_GETFL, 0);
  fcntl(fd, F_SETFL, flags | O_NONBLOCK);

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
    perror("readlink");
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
    fprintf(stderr, "sync_app path is too long\n");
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
    fprintf(stderr, "Failed to exec sync_app: %s\n", strerror(errno));
    exit(1);
  } else if (*appPid > 0) {
    printf("sync_app started, pid=%d\n", *appPid);
  } else {
    fprintf(stderr, "fork fail\n");
    *appPid = -1;
    return -1;
  }

  return 0;
}
void cleaupSyncAppProcess(int appPid) {

  if (appPid > 0) {
    printf("Kill sync app (pid=%d)...\n", appPid);
    kill(appPid, SIGTERM); // 优雅关闭

    // 等待最多 1 秒
    int status;
    for (int i = 0; i < 10; i++) {
      if (waitpid(appPid, &status, WNOHANG) > 0) {
        printf("sync_app exited\n");
        break;
      }
      usleep(100 * 1000);
    }

    // 没有退出则强制关闭
    if (kill(appPid, 0) == 0) {
      kill(appPid, SIGKILL);
      waitpid(appPid, &status, 0);
    }
  }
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
