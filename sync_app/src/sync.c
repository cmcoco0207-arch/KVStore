#include "../include/sync.h"
#include "kvlog.h"
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <poll.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/poll.h>
#include <sys/socket.h>
#include <sys/uio.h>
#include <sys/un.h>
#include <time.h>
#include <unistd.h>

#include "../include/resp.h"
#include "syncCommand.h"
#include "syncQueue.h"
// #define UDS_PATH "/tmp/kvstore_uds_server.sock"
#define SyncQueueSize 0x4000
#define BufferQueueSize 0x8000
#define SendBatchSize 32
#define SyncPollIntervalMs 20
#define QueryValueTimeoutMs 30000

typedef struct SyncTool {
  SyncCMDQueue cmdQueue;
  pthread_t thread;
  pthread_cond_t cond;
  pthread_mutex_t mutex;
  pthread_t monitorThread;
  int flag;
  atomic_bool cmdQueueOverflow;
  // 捕获线程更新，消费线程每秒在已有 mutex 下取走这一窗口的计数。
  // size_t enqueued, dropped, capturePeak;

  int udsFd;
  int (*queryFun)(SyncSlaveDev *);       // 查询可用的从机信息
  int (*updateDevState)(SyncSlaveDev *); // 更新从机的状态
} SyncTool;

SyncTool g_syncTool;

// 仅 doRun 线程访问，时间按 CLOCK_MONOTONIC 累加。
// static struct {
//   size_t dequeued, udsQueries, sends, sentBytes, replies, sendPeak;
//   long long dispatchNs, udsNs, sendNs, replyNs, sinceNs;
// } stats;

// static long long monotonicNs(void) {
//   struct timespec ts;
//   clock_gettime(CLOCK_MONOTONIC, &ts);
//   return (long long)ts.tv_sec * 1000000000 + ts.tv_nsec;
// }

// 设备数组，用于pin map和主服务同步状态
SyncSlaveDev g_syncDevs[SyncSlaveDevSize] = {};

typedef struct {
  int enable;        // 0:元素不可用
  int devId;         // 当前槽位对应的从机ID
  int fd;            // 同步进程持有的连接fd
  size_t pendingACK; // 待应对的cmd数量
  BufferQueue sendQueue;
  char *recvBuffer;
  size_t recvBufferLen;
} SyncDevEle;

// 用于通讯的设备数组
SyncDevEle g_devArray[SyncSlaveDevSize] = {};

static int initQueue(SyncCMDQueue *queue, size_t capacity) {
  if (capacity < 2 || (capacity & (capacity - 1)) != 0)
    return -1;

  queue->capacity = capacity;
  queue->mask = capacity - 1;
  queue->buffer = (SyncCMD *)malloc(sizeof(SyncCMD) * capacity);
  if (!queue->buffer)
    return -1;

  atomic_init(&queue->tail, 0);
  atomic_init(&queue->head, 0);

  return 0;
}

static void destroyQueue(SyncCMDQueue *queue) {
  if (queue->buffer) {
    free(queue->buffer);
    queue->buffer = NULL;
  }
}

static int queueEnqueue(SyncCMDQueue *queue, SyncCMD *data, size_t *depth) {
  size_t current_tail = atomic_load_explicit(&queue->tail, memory_order_relaxed);
  size_t current_head = atomic_load_explicit(&queue->head, memory_order_acquire);

  *depth = current_tail - current_head;
  if (*depth >= queue->capacity)
    return -1;

  queue->buffer[current_tail & queue->mask] = *data;

  atomic_store_explicit(&queue->tail, current_tail + 1, memory_order_release);
  // ++*depth;
  return 0;
}

static int queueDequeue(SyncCMDQueue *queue, SyncCMD *data) {

  size_t current_head = atomic_load_explicit(&queue->head, memory_order_relaxed);
  size_t current_tail = atomic_load_explicit(&queue->tail, memory_order_acquire);

  if (current_head == current_tail)
    return -1;

  *data = queue->buffer[current_head & queue->mask];

  atomic_store_explicit(&queue->head, current_head + 1, memory_order_release);

  return 0;
}

static int connectTo(int ip, short port) {
  int fd = socket(AF_INET, SOCK_STREAM, 0);
  if (fd < 0) {
    LOG_ERROR("Failed to create socket: %s", strerror(errno));
    return -1;
  }
  struct sockaddr_in addr = {};
  memset(&addr, 0, sizeof(addr));
  addr.sin_family = AF_INET;
  addr.sin_port = htons(port);
  addr.sin_addr.s_addr = ip;

  if (connect(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
    LOG_ERROR("Failed to connect to slave %s", strerror(errno));
    close(fd);
    return -1;
  }

  // 设为非阻塞
  int flags = fcntl(fd, F_GETFL, 0);
  fcntl(fd, F_SETFL, flags | O_NONBLOCK);

  return fd;
}

// sendQueue 中的 Buffer 结构体由队列保存，Buffer.buf 由同步业务持有。
// 销毁队列前先释放仍未发送的数据，避免断线和退出时泄漏。
static void clearSendQueue(BufferQueue *queue) {
  Buffer buffer = {};
  while (syncQueueDequeue(queue, &buffer) == 0) {
    free(buffer.buf);
    memset(&buffer, 0, sizeof(Buffer));
  }
  syncQueueDestroy(queue);
}

static void clearLocalDev(int index) {
  if (index < 0 || index >= SyncSlaveDevSize)
    return;

  SyncDevEle *dev = &g_devArray[index];
  if (dev->enable == 1 && dev->fd >= 0)
    close(dev->fd);

  clearSendQueue(&dev->sendQueue);
  free(dev->recvBuffer);
  dev->recvBuffer = NULL;
  dev->recvBufferLen = 0;
  dev->enable = 0;
  dev->pendingACK = 0;
  dev->devId = 0;
  dev->fd = -1;
}

static void disableDev(int index, const char *reason) {
  if (index < 0 || index >= SyncSlaveDevSize)
    return;

  if (reason != NULL) {
    LOG_ERROR("bypass disabled slot=%d handle=%d fd=%d queued=%zu pending_replies=%zu reason=%s",
              index, g_syncDevs[index].devId, g_devArray[index].fd,
              g_devArray[index].enable == 1
                  ? syncQueueLength(&g_devArray[index].sendQueue) : 0,
              g_devArray[index].pendingACK, reason);
  }

  if (g_syncTool.updateDevState(&g_syncDevs[index]) != 0) {
    LOG_ERROR("Failed to clear slave %d: %s",
            g_syncDevs[index].devId, strerror(errno));
  }
  clearLocalDev(index);
}

static int updateDevArray() {

  int vaildDevCount = g_syncTool.queryFun(g_syncDevs);
  if (vaildDevCount < 0) {
    return -1;
  }

  // 两个设备数组下标保持一致
  for (int i = 0; i < SyncSlaveDevSize; i++) {
    SyncSlaveDev *syncDev = &g_syncDevs[i];
    SyncDevEle *dev = &g_devArray[i];
    int available = syncDev->devId > 0 && syncDev->state == 2;

    if (dev->enable == 1
        && (!available || dev->devId != syncDev->devId)) {
      // map 槽位已清空或被新设备复用，关闭原连接并清理待发送数据。
      clearLocalDev(i);
    }

    if (!available || dev->enable == 1)
      continue;

    // 连接新的从机
    int fd = connectTo(syncDev->ip, syncDev->port);

    if (fd < 0) {
      LOG_ERROR("bypass connect failed slot=%d handle=%d port=%d errno=%d",
                i, syncDev->devId, syncDev->port, errno);
      if (g_syncTool.updateDevState(syncDev) != 0) {
        LOG_ERROR("Failed to clear slave %d: %s",
                syncDev->devId, strerror(errno));
      }
      syncDev->devId = 0; // 标记无效，防止反复去连接
    } else {
      if (syncQueueInit(&dev->sendQueue, BufferQueueSize) != 0) {
        LOG_ERROR("Failed to initialize slave send queue");
        close(fd);
        if (g_syncTool.updateDevState(syncDev) != 0) {
          LOG_ERROR("Failed to clear slave %d: %s",
                  syncDev->devId, strerror(errno));
        }
        syncDev->devId = 0;
        continue;
      }

      dev->enable = 1;
      dev->devId = syncDev->devId;
      dev->fd = fd;
      dev->pendingACK = 0;
      dev->recvBuffer = NULL;
      dev->recvBufferLen = 0;
      LOG_INFO("bypass connected slot=%d handle=%d port=%d fd=%d",
               i, dev->devId, syncDev->port, fd);
    }
  }

  return vaildDevCount;
}

ssize_t recvAll(int fd, char *buffer, size_t len, unsigned timeoutMs) {
  size_t totalRecv = 0;
  unsigned elapsed = 0;
  const unsigned retryInterval = 1000; // 每次 usleep 1ms

  while (totalRecv < len) {
    ssize_t r = recv(fd, buffer + totalRecv, len - totalRecv, 0);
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
        usleep(retryInterval);
        elapsed += retryInterval;
        if (elapsed / 1000 >= timeoutMs) {
          LOG_ERROR("recvAll: timeout after %u ms, expected %zu bytes, got %zu", elapsed / 1000, len, totalRecv);
          return totalRecv;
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

static int syncCMDToString(SyncCMD *cmd, char **msg, size_t *msgLen) {
  if (cmd == NULL)
    return -1;

  Resp request = {};
  request.type = eArr;
  if (cmd->opr == 1) { // SET
    request.data.arrData.count = 3;
    request.data.arrData.contents = (Resp *)malloc(sizeof(Resp) * 3);
    {
      Resp *oprResp = &request.data.arrData.contents[0];
      oprResp->type = eBulkString;
      oprResp->data.binStrData.data = "SET";
      oprResp->data.binStrData.dataLen = 3;

      Resp *keyResp = &request.data.arrData.contents[1];
      keyResp->type = eBulkString;
      keyResp->data.binStrData.dataLen = cmd->keyLen;
      keyResp->data.binStrData.data = cmd->key;

      Resp *valueResp = &request.data.arrData.contents[2];
      valueResp->type = eBulkString;
      valueResp->data.binStrData.dataLen = cmd->valueLen;
      valueResp->data.binStrData.data = cmd->value;
    }

  } else if (cmd->opr == 3) { // DEL
    request.data.arrData.count = 2;
    request.data.arrData.contents = (Resp *)malloc(sizeof(Resp) * 2);
    {
      Resp *oprResp = &request.data.arrData.contents[0];
      oprResp->type = eBulkString;
      oprResp->data.binStrData.data = "DEL";
      oprResp->data.binStrData.dataLen = 3;

      Resp *keyResp = &request.data.arrData.contents[1];
      keyResp->type = eBulkString;
      keyResp->data.binStrData.dataLen = cmd->keyLen;
      keyResp->data.binStrData.data = cmd->key;
    }
  } else {
    LOG_ERROR("Unknown operation type: %d", cmd->opr);
    return -1;
  }

  serializeResp(&request, msg, msgLen);
  free(request.data.arrData.contents);
  return 0;
}

int handleEventCB(void *ctx, void *data, size_t size) {
  if (size < sizeof(SyncEvent))
    return 0;
  (void)ctx;
  SyncEvent *hdr = (SyncEvent *)data;
  size_t keyLen = hdr->keyLen;
  size_t valueLen = hdr->valueLen;

  // 验证传入的data是否完整
  if (keyLen > size - sizeof(SyncEvent)) {
    LOG_ERROR("captured event invalid key_len=%zu event_bytes=%zu", keyLen,
              size);
    return 0;
  }

  char *key = (char *)malloc(keyLen);
  memcpy(key, (char *)data + sizeof(SyncEvent), keyLen);
  char *value = NULL;
  if (valueLen != VALUE_OVERSIZED_FLAG) {
    value = (char *)malloc(valueLen);
    memcpy(value, (char *)data + sizeof(SyncEvent) + keyLen, valueLen);
  }

  SyncCMD cmd;
  cmd.opr = hdr->type;
  cmd.keyLen = keyLen;
  cmd.valueLen = valueLen;
  memcpy(cmd.targetDevId, hdr->targetDevId, sizeof(cmd.targetDevId));
  cmd.key = key;
  cmd.value = value;

  size_t depth;
  int queued = queueEnqueue(&g_syncTool.cmdQueue, &cmd, &depth) == 0;
  if (!queued) {
    free(cmd.key);
    free(cmd.value);
    if (!atomic_exchange_explicit(&g_syncTool.cmdQueueOverflow, true,
                                  memory_order_acq_rel)) {
      LOG_ERROR("captured command queue full capacity=%u", SyncQueueSize);
    }
  }

  pthread_mutex_lock(&g_syncTool.mutex);
  // if (queued)
  //   g_syncTool.enqueued++;
  // else
  //   g_syncTool.dropped++;
  // if (depth > g_syncTool.capturePeak)
  //   g_syncTool.capturePeak = depth;
  g_syncTool.flag = 1;
  pthread_cond_signal(&g_syncTool.cond);
  pthread_mutex_unlock(&g_syncTool.mutex);

  return 0;
}

static long long monotonicMilliseconds() {
  struct timespec now = {};
  clock_gettime(CLOCK_MONOTONIC, &now);
  return (long long)now.tv_sec * 1000 + now.tv_nsec / 1000 / 1000;
}

static int waitSocketEvent(int fd, short events, long long deadline) {
  while (1) {
    long long remaining = deadline - monotonicMilliseconds();
    if (remaining <= 0) {
      errno = ETIMEDOUT;
      return -1;
    }

    struct pollfd pollFd = {
        .fd = fd,
        .events = events | POLLERR | POLLHUP,
    };
    int ret = poll(&pollFd, 1, (int)remaining);
    if (ret < 0 && errno == EINTR)
      continue;
    if (ret <= 0) {
      if (ret == 0)
        errno = ETIMEDOUT;
      return -1;
    }
    if (pollFd.revents & events)
      return 0;

    errno = ECONNRESET;
    return -1;
  }
}

static int appendQueryValueData(char **buffer, size_t *bufferLen,
                                size_t *capacity, const char *data,
                                size_t dataLen) {
  if (buffer == NULL || bufferLen == NULL || capacity == NULL
      || data == NULL || dataLen > (size_t)-1 - *bufferLen) {
    return -1;
  }

  size_t required = *bufferLen + dataLen;
  if (required > *capacity) {
    size_t newCapacity = *capacity == 0 ? 4096 : *capacity;
    while (newCapacity < required) {
      if (newCapacity > (size_t)-1 / 2) {
        newCapacity = required;
        break;
      }
      newCapacity *= 2;
    }

    char *newBuffer = (char *)malloc(newCapacity);
    if (newBuffer == NULL)
      return -1;
    if (*bufferLen != 0)
      memcpy(newBuffer, *buffer, *bufferLen);
    free(*buffer);
    *buffer = newBuffer;
    *capacity = newCapacity;
  }

  memcpy(*buffer + *bufferLen, data, dataLen);
  *bufferLen = required;
  return 0;
}

int queryValue(SyncCMD *cmd) {
  if (cmd == NULL)
    return -1;

  // 查询 value
  Resp getResp = {};
  getResp.type = eArr;
  getResp.data.arrData.count = 2;
  getResp.data.arrData.contents = (Resp *)malloc(sizeof(Resp) * 2);
  if (getResp.data.arrData.contents == NULL)
    return -1;
  {
    Resp *oprResp = &getResp.data.arrData.contents[0];
    oprResp->type = eBulkString;
    oprResp->data.binStrData.data = "GET";
    oprResp->data.binStrData.dataLen = 3;

    Resp *keyResp = &getResp.data.arrData.contents[1];
    keyResp->type = eBulkString;
    keyResp->data.binStrData.dataLen = cmd->keyLen;
    keyResp->data.binStrData.data = cmd->key;
  }

  char *msg = NULL;
  size_t msgLen = 0;
  if (serializeResp(&getResp, &msg, &msgLen) != 0) {
    free(getResp.data.arrData.contents);
    return -1;
  }

  int result = -1;
  int ret = 0;
  size_t pos = 0;
  long long deadline = monotonicMilliseconds() + QueryValueTimeoutMs;
  while (pos < msgLen) {
    if (waitSocketEvent(g_syncTool.udsFd, POLLOUT, deadline) != 0) {
      LOG_ERROR("wait UDS writable failed: %s", strerror(errno));
      goto cleanup;
    }

    ret = send(g_syncTool.udsFd, msg + pos, msgLen - pos, 0);
    if (ret < 0) {
      if (errno == EINTR
          || errno == EWOULDBLOCK
          || errno == EAGAIN)
        continue;
      LOG_ERROR("send failed: %s", strerror(errno));
      goto cleanup;
    } else if (ret == 0) {
      LOG_ERROR("Connection closed by peer");
      goto cleanup;
    } else {
      pos += ret;
      deadline = monotonicMilliseconds() + QueryValueTimeoutMs;
    }
  }

  free(msg);
  msg = NULL;
  free(getResp.data.arrData.contents);
  getResp.data.arrData.contents = NULL;

  char *buffer = NULL;
  size_t bufferLen = 0;
  size_t bufferCapacity = 0;
  static char recvBuffer[1048576] = {}; // 旁路同步都是大Value 直接使用1m的buffer
  while (1) {
    if (waitSocketEvent(g_syncTool.udsFd, POLLIN, deadline) != 0) {
      LOG_ERROR("wait UDS readable failed: %s", strerror(errno));
      break;
    }

    ret = recv(g_syncTool.udsFd, recvBuffer, sizeof(recvBuffer), 0);
    if (ret < 0) {
      if (errno == EINTR
          || errno == EWOULDBLOCK
          || errno == EAGAIN)
        continue;
      LOG_ERROR("recv failed: %s", strerror(errno));
      break;
    } else if (ret == 0) {
      LOG_ERROR("Connection closed by peer");
      break;
    } else {
      if (appendQueryValueData(&buffer, &bufferLen, &bufferCapacity,
                               recvBuffer, (size_t)ret)
          != 0) {
        LOG_ERROR("Failed to grow query value buffer");
        break;
      }
      // 超时按连续无数据时间计算，持续收到大 Value 时继续等待。
      deadline = monotonicMilliseconds() + QueryValueTimeoutMs;
      // 处理接收到的消息
      Resp repyResp = {};
      size_t usedLen = 0;
      int analysisResult = analysisResp(buffer, bufferLen,
                                        &repyResp, &usedLen);
      if (analysisResult == 0) {
        if (repyResp.type != eBulkString
            || repyResp.data.binStrData.dataLen == (size_t)-1) {
          freeResp(&repyResp, 0);
          LOG_ERROR("Invalid GET response from UDS");
          break;
        }

        cmd->valueLen = repyResp.data.binStrData.dataLen;
        if (cmd->valueLen != 0) {
          cmd->value = (char *)malloc(cmd->valueLen);
          if (cmd->value == NULL) {
            freeResp(&repyResp, 0);
            break;
          }
          memcpy(cmd->value, repyResp.data.binStrData.data,
                 cmd->valueLen);
        }
        freeResp(&repyResp, 0);
        result = 0;
        break;
      }
      if (analysisResult == -2) {
        LOG_ERROR("Invalid RESP response from UDS");
        break;
      }
    }
  }
  free(buffer);

cleanup:
  free(msg);
  free(getResp.data.arrData.contents);
  return result;
}

// 尝试发送缓存队列中的所有数据，IO不可用导致的发送中断都会return 0，发生错误return -1
static int tryToSend(int fd, SyncDevEle *dev) {
  BufferQueue *queue = &dev->sendQueue;
  struct iovec iov[SendBatchSize];
  struct msghdr msg = {.msg_iov = iov};
  while ((msg.msg_iovlen = syncQueueLength(queue)) != 0) {
    if (msg.msg_iovlen > SendBatchSize)
      msg.msg_iovlen = SendBatchSize;
    for (size_t i = 0; i < msg.msg_iovlen; i++) {
      Buffer *buffer = syncQueueAt(queue, i);
      if (buffer == NULL || buffer->buf == NULL || buffer->offset >= buffer->len) {
        errno = EINVAL;
        return -1;
      }
      iov[i].iov_base = buffer->buf + buffer->offset;
      iov[i].iov_len = buffer->len - buffer->offset;
    }

    // stats.sends++;
    ssize_t res = sendmsg(fd, &msg, MSG_NOSIGNAL);
    if (res == 0) {
      errno = EPIPE;
      return -1;
    }

    if (res < 0) {
      if (errno == EINTR)
        continue;
      if (errno == EAGAIN || errno == EWOULDBLOCK)
        return 0;
      return -1;
    }

    // stats.sentBytes += (size_t)res;
    // 一次短写可以跨过多条命令；只给完整送入 TCP 的命令计应答。
    size_t remaining = (size_t)res;
    for (size_t i = 0; i < msg.msg_iovlen; i++) {
      if (remaining < iov[i].iov_len) {
        syncQueueFront(queue)->offset += remaining;
        return 0;
      }
      remaining -= iov[i].iov_len;
      Buffer completed;
      if (syncQueueDequeue(queue, &completed) != 0) {
        errno = EINVAL;
        return -1;
      }
      free(completed.buf);
      dev->pendingACK++;
    }
  }
  return 0;
}

static size_t countRespCommand(int slot, char *buffer, size_t bufferLen,
                        size_t *replyCount, size_t *errorCount);

// 发送待同步的数据
static void syncData() {
  // long long begin = monotonicNs();
  struct pollfd devFds[SyncSlaveDevSize];
  memset(devFds, 0, sizeof(devFds));
  for (int i = 0; i < SyncSlaveDevSize; i++)
    devFds[i].fd = -1;

  // 先进行发送
  for (int i = 0; i < SyncSlaveDevSize; i++) {
    if (g_devArray[i].enable == 1
        && syncQueueLength(&g_devArray[i].sendQueue) != 0) {
      devFds[i].fd = g_devArray[i].fd;
      devFds[i].events = POLLOUT;
    }
  }

  int ret = poll(devFds, SyncSlaveDevSize, 0);
  if (ret > 0) {
    for (int i = 0; i < SyncSlaveDevSize; i++) {
      if (devFds[i].revents & (POLLERR | POLLHUP | POLLNVAL)) {
        disableDev(i, "send connection exception");
        continue;
      }
      if (devFds[i].revents & POLLOUT) {
        if (tryToSend(devFds[i].fd, &g_devArray[i]) != 0) {
          disableDev(i, strerror(errno));
        }
      }
    }
  }

  // 再接收应答数据
  // long long sent = monotonicNs();
  // stats.sendNs += sent - begin;
  memset(devFds, 0, sizeof(devFds));
  for (int i = 0; i < SyncSlaveDevSize; i++)
    devFds[i].fd = -1;

  for (int i = 0; i < SyncSlaveDevSize; i++) {
    if (g_devArray[i].enable == 1) {
      devFds[i].fd = g_devArray[i].fd;
      devFds[i].events = POLLIN | POLLERR | POLLHUP;
    }
  }

  char recvBuffer[1024] = {};
  ret = poll(devFds, SyncSlaveDevSize, 0);
  if (ret > 0) {
    for (int i = 0; i < SyncSlaveDevSize; i++) {
      SyncDevEle *dev = &g_devArray[i];
      if (dev->enable != 1 || devFds[i].revents == 0)
        continue;

      int recvFailed = 0;
      if (devFds[i].revents & POLLIN) {
        while (1) {
          ssize_t recvLen = recv(devFds[i].fd, recvBuffer,
                                 sizeof(recvBuffer), 0);
          if (recvLen > 0) {
            size_t newLen = dev->recvBufferLen + (size_t)recvLen;
            char *newBuffer = (char *)realloc(dev->recvBuffer, newLen);
            if (newBuffer == NULL) {
              recvFailed = 1;
              break;
            }

            dev->recvBuffer = newBuffer;
            memcpy(dev->recvBuffer + dev->recvBufferLen,
                   recvBuffer, (size_t)recvLen);
            dev->recvBufferLen = newLen;
            continue;
          }

          if (recvLen == 0) {
            recvFailed = 1;
            break;
          }

          if (errno == EINTR)
            continue;
          if (errno == EAGAIN || errno == EWOULDBLOCK)
            break;

          recvFailed = 1;
          break;
        }
      }

      if (!recvFailed && dev->recvBufferLen != 0) {
        size_t replyCount = 0;
        size_t errorCount = 0;
        size_t usedLen = countRespCommand(i, dev->recvBuffer,
                                          dev->recvBufferLen,
                                          &replyCount, &errorCount);
        // stats.replies += replyCount;

        if (replyCount > dev->pendingACK) {
          LOG_ERROR("bypass reply count mismatch slot=%d handle=%d replies=%zu pending=%zu",
                    i, g_syncDevs[i].devId, replyCount, dev->pendingACK);
          recvFailed = 1;
        } else {
          dev->pendingACK -= replyCount;
        }

        if (usedLen != 0) {
          size_t remainLen = dev->recvBufferLen - usedLen;
          if (remainLen != 0) {
            memmove(dev->recvBuffer, dev->recvBuffer + usedLen,
                    remainLen);
            dev->recvBufferLen = remainLen;
          } else {
            free(dev->recvBuffer);
            dev->recvBuffer = NULL;
            dev->recvBufferLen = 0;
          }
        }

        if (errorCount != 0) {
          LOG_ERROR("bypass error replies slot=%d handle=%d errors=%zu replies=%zu",
                    i, g_syncDevs[i].devId, errorCount, replyCount);
          recvFailed = 1;
        }
      }

      if (devFds[i].revents & (POLLERR | POLLHUP | POLLNVAL))
        recvFailed = 1;

      if (recvFailed) {
        disableDev(i, "invalid or disconnected RESP connection");
      }
    }
  }
  // stats.replyNs += monotonicNs() - sent;
}

static int hasPendingSyncIO() {
  for (int i = 0; i < SyncSlaveDevSize; i++) {
    if (g_devArray[i].enable == 1
        && (syncQueueLength(&g_devArray[i].sendQueue) != 0
            || g_devArray[i].pendingACK != 0)) {
      return 1;
    }
  }
  return 0;
}

static int hasEnabledDev() {
  for (int i = 0; i < SyncSlaveDevSize; i++) {
    if (g_devArray[i].enable == 1)
      return 1;
  }
  return 0;
}

static void disableAllDevs(const char *reason) {
  for (int i = 0; i < SyncSlaveDevSize; i++) {
    if (g_devArray[i].enable == 1)
      disableDev(i, reason);
  }
}

static void setWaitTimeout(struct timespec *timeout, long timeoutMs) {
  clock_gettime(CLOCK_REALTIME, timeout);
  timeout->tv_sec += timeoutMs / 1000;
  timeout->tv_nsec += (timeoutMs % 1000) * 1000 * 1000;
  if (timeout->tv_nsec >= 1000 * 1000 * 1000) {
    timeout->tv_sec++;
    timeout->tv_nsec -= 1000 * 1000 * 1000;
  }
}

// 解析连续的RESP应答，返回下一个未消费字节的下标
static size_t countRespCommand(int slot, char *buffer, size_t bufferLen,
                        size_t *replyCount, size_t *errorCount) {
  (void)slot; // 仅首条异常应答诊断使用。
  size_t pos = 0;

  if (replyCount == NULL)
    return 0;

  *replyCount = 0;
  if (errorCount != NULL)
    *errorCount = 0;

  if (buffer == NULL || bufferLen == 0)
    return 0;

  while (pos < bufferLen) {
    Resp resp = {};
    size_t usedLen = 0;
    int ret = analysisResp(buffer + pos, bufferLen - pos,
                           &resp, &usedLen);
    if (ret != 0 || usedLen == 0)
      break;

    (*replyCount)++;
    int replyError = 0;
    if (resp.type == eString) {
      replyError = resp.data.strData.dataLen != 2
                   || memcmp(resp.data.strData.data, "OK", 2) != 0;
    } else if (resp.type == eIntegers) {
      // 同步连接上的整数应答来自 DEL。0 表示键已不存在，
      // 对可能重复投递的复制命令同样属于执行成功。
      replyError = resp.data.intData.value < 0;
    } else {
      // RESP错误以及同步连接上不应出现的其他类型都视为异常应答
      replyError = 1;
    }

    if (replyError && errorCount != NULL) {
      // if (*errorCount == 0) {
      //   // 只记录单行应答的有界前缀，避免输出 bulk 数据。
      //   size_t len = 0;
      //   if (resp.type == eError || resp.type == eString || resp.type == eIntegers)
      //     while (len < usedLen && len < 96 && buffer[pos + len] >= ' '
      //            && buffer[pos + len] <= '~')
      //       len++;
      //   LOG_ERROR("first bypass error slot=%d handle=%d type=%d reply=%.*s",
      //             slot, g_devArray[slot].devId, resp.type, (int)len, buffer + pos);
      // }
      (*errorCount)++;
    }

    pos += usedLen;
    freeResp(&resp, 0);
  }

  return pos;
}

// static void reportStats(int final) {
//   long long now = monotonicNs();
//   long long elapsed = now - stats.sinceNs;
//   if (!final && elapsed < 1000000000)
//     return;
//   pthread_mutex_lock(&g_syncTool.mutex);
//   size_t in = g_syncTool.enqueued, dropped = g_syncTool.dropped;
//   size_t peak = g_syncTool.capturePeak;
//   g_syncTool.enqueued = g_syncTool.dropped = g_syncTool.capturePeak = 0;
//   pthread_mutex_unlock(&g_syncTool.mutex);
//   if (in || dropped || stats.dequeued || stats.sends || stats.replies) {
//     LOG_INFO("replication stats elapsed_ms=%lld enqueued=%zu dequeued=%zu dropped=%zu capture_peak=%zu "
//              "dispatch_ms=%.2f uds_queries=%zu uds_ms=%.2f send_ms=%.2f reply_ms=%.2f "
//              "send_calls=%zu sent_bytes=%zu replies=%zu send_queue_peak=%zu",
//              elapsed / 1000000, in, stats.dequeued, dropped, peak, stats.dispatchNs / 1e6,
//              stats.udsQueries, stats.udsNs / 1e6, stats.sendNs / 1e6, stats.replyNs / 1e6,
//              stats.sends, stats.sentBytes, stats.replies, stats.sendPeak);
//   }
//   memset(&stats, 0, sizeof(stats));
//   stats.sinceNs = now;
// }

static void *doRun(void *arg) {
  (void)arg;
  int exit = 0;
  int syncCount = 0;
  int res = 0;
  // stats.sinceNs = monotonicNs();

  while (1) {
    SyncCMD cmd = {};
    syncCount = 0;

    updateDevArray(); // 查询可用的从机信息

    while (queueDequeue(&g_syncTool.cmdQueue, &cmd) == 0) {
      // stats.dequeued++;
      // 事件可能在本轮查询 map 之后才入队；按捕获时的目标及时建立连接。
      int needsUpdate = 0;
      for (int i = 0; i < SyncSlaveDevSize; i++) {
        if (cmd.targetDevId[i] > 0
            && (g_devArray[i].enable != 1
                || g_devArray[i].devId != cmd.targetDevId[i])) {
          needsUpdate = 1;
          break;
        }
      }
      if (needsUpdate)
        updateDevArray();

      int targetCount = 0;
      for (int i = 0; i < SyncSlaveDevSize; i++) {
        if (cmd.targetDevId[i] > 0 && g_devArray[i].enable == 1
            && g_devArray[i].devId == cmd.targetDevId[i])
          targetCount++;
      }
      if (targetCount == 0) {
        free(cmd.key);
        free(cmd.value);
        continue;
      }

      if (cmd.valueLen == VALUE_OVERSIZED_FLAG
          && cmd.opr == 1) { // SET 操作但没有 value，查询 value
        // 查询 value
        // long long begin = monotonicNs();
        int queryResult = queryValue(&cmd);
        // stats.udsQueries++;
        // stats.udsNs += monotonicNs() - begin;
        if (queryResult != 0) {
          LOG_ERROR("oversized value query failed key_len=%zu", cmd.keyLen);
          free(cmd.key);
          if (cmd.value)
            free(cmd.value);
          continue;
        }
      }

      // 发送命令

      // 转换为Resp
      char *buffer = NULL;
      size_t bufferLen = 0;
      // long long begin = monotonicNs();
      res = syncCMDToString(&cmd, &buffer, &bufferLen);
      if (res != 0 || buffer == NULL) {
        LOG_ERROR("bypass command serialization failed opr=%u key_len=%zu value_len=%zu",
                  cmd.opr, cmd.keyLen, cmd.valueLen);
        free(cmd.key);
        free(cmd.value);
        // stats.dispatchNs += monotonicNs() - begin;
        continue;
      }

      // 向有效的从机发送命令
      for (int i = 0; i < SyncSlaveDevSize; i++) {
        SyncDevEle *dev = &g_devArray[i];
        if (cmd.targetDevId[i] > 0 && dev->enable == 1
            && dev->devId == cmd.targetDevId[i]) {
          Buffer sendBuffer = {
              .buf = (char *)malloc(bufferLen),
              .len = bufferLen,
              .offset = 0,
              .bufUsed = 1,
          };
          if (sendBuffer.buf == NULL) {
            disableDev(i, "failed to allocate send buffer");
            continue;
          }

          memcpy(sendBuffer.buf, buffer, bufferLen);
          if (syncQueueEnqueue(&dev->sendQueue, &sendBuffer) != 0) {
            free(sendBuffer.buf);
            disableDev(i, "send queue is full");
          }
          // else {
          //   size_t depth = syncQueueLength(&dev->sendQueue);
          //   if (depth > stats.sendPeak)
          //     stats.sendPeak = depth;
          // }
        }
      }

      free(buffer);
      free(cmd.key);
      free(cmd.value);
      // stats.dispatchNs += monotonicNs() - begin;

      syncCount++;
      if ((syncCount & 0xFF) == 0) {
        syncData();
        // reportStats(0);
      }
    }

    if (atomic_exchange_explicit(&g_syncTool.cmdQueueOverflow, false,
                                 memory_order_acq_rel)) {
      disableAllDevs("synchronization command queue overflow");
    }

    syncData();
    // reportStats(exit);

    if (exit)
      break;

    pthread_mutex_lock(&g_syncTool.mutex);
    while (g_syncTool.flag == 0) {
      long waitMs = hasPendingSyncIO() || hasEnabledDev()
                        ? SyncPollIntervalMs
                        : 100;
      struct timespec timeout = {};
      setWaitTimeout(&timeout, waitMs);
      pthread_cond_timedwait(&g_syncTool.cond, &g_syncTool.mutex,
                             &timeout);
      break;
    }
    if (g_syncTool.flag == 1)
      g_syncTool.flag = 0;
    else if (g_syncTool.flag == 2)
      exit = 1;
    pthread_mutex_unlock(&g_syncTool.mutex);
  }
  return NULL;
}

// UDS 监控线程：检测到 UDS 断开（主进程退出）则同步进程退出，
// 防止主进程意外挂掉后同步进程成为无法回收的孤儿进程。
static void *udsMonitorThread(void *arg) {
  atomic_bool *exitFlag = (atomic_bool *)arg;
  while (!atomic_load_explicit(exitFlag, memory_order_acquire)) {
    struct pollfd pfd = {
        .fd = g_syncTool.udsFd,
        .events = POLLIN | POLLHUP | POLLERR,
    };
    int ret = poll(&pfd, 1, 1000); // 1 秒超时，定期检查
    if (ret < 0) {
      if (errno == EINTR)
        continue;
      LOG_ERROR("udsMonitor: poll error: %s", strerror(errno));
      break;
    }
    if (ret > 0) {
      // POLLHUP: 对端关闭（主进程退出）；POLLERR: 连接异常
      if (pfd.revents & (POLLHUP | POLLERR)) {
        LOG_ERROR("UDS disconnected, master died, sync app exit");
        atomic_store_explicit(exitFlag, true,
                              memory_order_release);
        break;
      }
    }
  }
  return NULL;
}

int initSync(atomic_bool *exitFlag, const char *udsPath, int (*queryFun)(SyncSlaveDev *), int (*updateFun)(SyncSlaveDev *)) {
  // connect to the Unix domain socket
  g_syncTool.queryFun = queryFun;
  g_syncTool.updateDevState = updateFun;
  g_syncTool.udsFd = socket(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK, 0);
  struct sockaddr_un unAddr = {};
  unAddr.sun_family = AF_UNIX;
  strcpy(unAddr.sun_path, udsPath);

  if (connect(g_syncTool.udsFd, (struct sockaddr *)&unAddr, sizeof(struct sockaddr_un)) < 0) {
    LOG_ERROR("connect failed: %s", strerror(errno));
    return -1;
  }

  if (initQueue(&g_syncTool.cmdQueue, SyncQueueSize) != 0) {
    close(g_syncTool.udsFd);
    g_syncTool.udsFd = -1;
    return -1;
  }
  pthread_cond_init(&g_syncTool.cond, NULL);
  pthread_mutex_init(&g_syncTool.mutex, NULL);
  g_syncTool.flag = 0;
  atomic_init(&g_syncTool.cmdQueueOverflow, false);

  pthread_create(&g_syncTool.thread, NULL, doRun, NULL);

  // 启动 UDS 监控线程，检测主进程是否退出
  pthread_t monitorTid;
  pthread_create(&monitorTid, NULL, udsMonitorThread, exitFlag);
  g_syncTool.monitorThread = monitorTid;
  return 0;
}

void destroySync() {
  pthread_mutex_lock(&g_syncTool.mutex);
  g_syncTool.flag = 2;
  pthread_cond_signal(&g_syncTool.cond);
  pthread_mutex_unlock(&g_syncTool.mutex);

  //
  shutdown(g_syncTool.udsFd, SHUT_RDWR);
  pthread_join(g_syncTool.monitorThread, NULL);

  pthread_join(g_syncTool.thread, NULL);

  SyncCMD cmd = {};
  while (queueDequeue(&g_syncTool.cmdQueue, &cmd) == 0) {
    free(cmd.key);
    free(cmd.value);
    memset(&cmd, 0, sizeof(SyncCMD));
  }
  destroyQueue(&g_syncTool.cmdQueue);

  for (int i = 0; i < SyncSlaveDevSize; i++)
    clearLocalDev(i);

  close(g_syncTool.udsFd);
  g_syncTool.udsFd = -1;
  pthread_cond_destroy(&g_syncTool.cond);
  pthread_mutex_destroy(&g_syncTool.mutex);
}
