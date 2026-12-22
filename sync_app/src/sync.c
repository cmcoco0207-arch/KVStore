#define _GNU_SOURCE
#include "sync.h"
#include "hookCmd.h"
#include "syncCommand.h"
#include "syncQueue.h"
#include "resp.h"
#include "kvlog.h"
#include <errno.h>
#include <poll.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/eventfd.h>
#include <sys/socket.h>
#include <sys/uio.h>
#include <sys/un.h>
#include <time.h>
#include <unistd.h>

#define SendBatchSize 32
#define QueryValueTimeoutMs 30000

typedef struct Capture {
  struct Capture *next;
  SyncEvent event;
  char bytes[];
} Capture;

typedef struct {
  char *key, *value;
  size_t keyLen, valueLen;
} SyncCMD;

static pthread_mutex_t queueLock = PTHREAD_MUTEX_INITIALIZER;
static Capture *head, *tail;
static int wakeFd, udsFd, replicaFd;
static atomic_bool stopping;
static atomic_int senderError;
static volatile sig_atomic_t *exitSignal;

static void wakeSender(void) {
  int rc;
  do { rc = eventfd_write(wakeFd, 1); } while (rc < 0 && errno == EINTR);
}

static int captureEvent(void *unused, void *data, size_t size) {
  (void)unused;
  if (*exitSignal || atomic_load(&senderError))
    return -EINTR;
  SyncEvent *e = data;
  if (size < sizeof(*e) || size > EventSize || e->keyLen > size - sizeof(*e) ||
      (e->type != 1 && e->type != 3) || (e->type == 3 && e->valueLen != 0))
    return -EINVAL;
  size_t inlineLen = e->valueLen == VALUE_OVERSIZED_FLAG ? 0 : e->valueLen;
  if (size - sizeof(*e) - e->keyLen != inlineLen)
    return -EINVAL;

  Capture *node = malloc(sizeof(*node) + size - sizeof(*e));
  if (!node)
    return -ENOMEM;
  node->next = NULL;
  node->event = *e;
  memcpy(node->bytes, e + 1, size - sizeof(*e));
  pthread_mutex_lock(&queueLock);
  bool wasEmpty = head == NULL;
  if (tail)
    tail->next = node;
  else
    head = node;
  tail = node;
  pthread_mutex_unlock(&queueLock);
  if (wasEmpty)
    wakeSender();
  return 0;
}

// 在锁内仅移交链表所有权；解析、UDS 回查和 TCP 发送都在锁外进行。
static Capture *takeCaptured(void) {
  pthread_mutex_lock(&queueLock);
  Capture *list = head;
  head = tail = NULL;
  pthread_mutex_unlock(&queueLock);
  return list;
}

static void freeCaptured(Capture *list) {
  while (list) {
    Capture *next = list->next;
    free(list);
    list = next;
  }
}

static int formatCommand(const char *verb, const SyncCMD *cmd, char **msg, size_t *length) {
  bool set = strcmp(verb, "SET") == 0;
  char header[80], valueHeader[48];
  int h = snprintf(header, sizeof(header), "*%d\r\n$3\r\n%s\r\n$%zu\r\n", set ? 3 : 2, verb, cmd->keyLen);
  int v = set ? snprintf(valueHeader, sizeof(valueHeader), "$%zu\r\n", cmd->valueLen) : 0;
  if (h < 0 || (size_t)h >= sizeof(header) || v < 0 || (size_t)v >= sizeof(valueHeader))
    return -1;
  size_t prefix = (size_t)h + cmd->keyLen + 2;
  size_t total = prefix;
  if (set) {
    if (cmd->valueLen > SIZE_MAX - prefix - (size_t)v - 2)
      return -1;
    total += v + cmd->valueLen + 2;
  }
  char *frame = malloc(total);
  if (!frame)
    return -1;
  memcpy(frame, header, h);
  memcpy(frame + h, cmd->key, cmd->keyLen);
  memcpy(frame + prefix - 2, "\r\n", 2);
  if (set) {
    memcpy(frame + prefix, valueHeader, v);
    if (cmd->valueLen)
      memcpy(frame + prefix + v, cmd->value, cmd->valueLen);
    memcpy(frame + total - 2, "\r\n", 2);
  }
  *msg = frame;
  *length = total;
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
    if (atomic_load(&stopping))
      return -1;
    if (remaining <= 0) {
      errno = ETIMEDOUT;
      return -1;
    }

    struct pollfd pollFd = {
        .fd = fd,
        .events = events | POLLERR | POLLHUP,
    };
    int ret = poll(&pollFd, 1, remaining > 100 ? 100 : (int)remaining);
    if (ret < 0 && errno == EINTR)
      continue;
    if (ret == 0)
      continue;
    if (ret < 0)
      return -1;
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

static int queryValue(SyncCMD *cmd) {
  if (cmd == NULL)
    return -1;

  char *msg = NULL;
  size_t msgLen = 0;
  if (formatCommand("GET", cmd, &msg, &msgLen))
    return -1;

  int result = -1;
  int ret = 0;
  size_t pos = 0;
  long long deadline = monotonicMilliseconds() + QueryValueTimeoutMs;
  while (pos < msgLen) {
    if (waitSocketEvent(udsFd, POLLOUT, deadline) != 0) {
      LOG_ERROR("wait UDS writable failed: %s", strerror(errno));
      goto cleanup;
    }

    ret = send(udsFd, msg + pos, msgLen - pos, MSG_NOSIGNAL);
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

  char *buffer = NULL;
  size_t bufferLen = 0;
  size_t bufferCapacity = 0;
  static char recvBuffer[1048576] = {}; // 旁路同步都是大Value 直接使用1m的buffer
  while (1) {
    if (waitSocketEvent(udsFd, POLLIN, deadline) != 0) {
      LOG_ERROR("wait UDS readable failed: %s", strerror(errno));
      break;
    }

    ret = recv(udsFd, recvBuffer, sizeof(recvBuffer), 0);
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
      if (buffer[0] != eBulkString)
        break;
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
  return result;
}

static int tryToSend(int fd, BufferQueue *queue, size_t *pending) {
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
      (*pending)++;
    }
  }
  return 0;
}

static int prepareFrame(Capture *node, BufferQueue *queue) {
  SyncCMD cmd = {.key = node->bytes, .keyLen = node->event.keyLen,
                 .valueLen = node->event.valueLen};
  bool oversized = cmd.valueLen == VALUE_OVERSIZED_FLAG;
  if (oversized) {
    if (queryValue(&cmd))
      return SYNC_UDS;
  } else {
    cmd.value = node->bytes + cmd.keyLen;
  }

  Buffer frame = {};
  int rc = formatCommand(node->event.type == 1 ? "SET" : "DEL", &cmd, &frame.buf, &frame.len);
  if (oversized)
    free(cmd.value);
  if (rc || syncQueueEnqueue(queue, &frame)) {
    free(frame.buf);
    return SYNC_MEMORY;
  }
  return SYNC_OK;
}

// 复制流只发送 SET 和 DEL，所以应答必须是 +OK、:0 或 :1。
static int readReplies(char *buffer, size_t *used, size_t *pending) {
  ssize_t n = recv(replicaFd, buffer + *used, 8192 - *used, 0);
  if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR))
    return SYNC_OK;
  if (n <= 0)
    return SYNC_STREAM;
  *used += n;
  size_t pos = 0;
  while (pos < *used) {
    char *p = buffer + pos;
    size_t left = *used - pos;
    const char *expected;
    if (*pending == 0)
      return SYNC_REPLY;
    if (*p == '+')
      expected = "+OK\r\n";
    else if (*p == ':')
      expected = left > 1 && p[1] == '1' ? ":1\r\n" : ":0\r\n";
    else
      return SYNC_REPLY;
    size_t len = strlen(expected);
    if (memcmp(p, expected, left < len ? left : len))
      return SYNC_REPLY;
    if (left < len)
      break;
    pos += len;
    --*pending;
  }
  *used -= pos;
  memmove(buffer, buffer + pos, *used);
  return SYNC_OK;
}

static int connectReplica(const struct sockaddr_in *addr) {
  if (!connect(replicaFd, (const struct sockaddr *)addr, sizeof(*addr)))
    return SYNC_OK;
  if (errno != EINPROGRESS ||
      waitSocketEvent(replicaFd, POLLOUT, monotonicMilliseconds() + 10000))
    return SYNC_CONNECT;
  int error;
  socklen_t len = sizeof(error);
  if (getsockopt(replicaFd, SOL_SOCKET, SO_ERROR, &error, &len) || error)
    return SYNC_CONNECT;
  return SYNC_OK;
}

static int sendLoop(BufferQueue *frames) {
  Capture *batch = NULL;
  char replies[8192];
  size_t used = 0, pending = 0;
  int rc = SYNC_OK;
  while (!atomic_load(&stopping)) {
    if (!batch)
      batch = takeCaptured();
    while (batch && syncQueueLength(frames) < SendBatchSize) {
      Capture *node = batch;
      batch = node->next;
      rc = prepareFrame(node, frames);
      free(node);
      if (rc)
        goto done;
    }
    struct pollfd fds[] = {
      {.fd = replicaFd, .events = POLLIN | POLLRDHUP},
      {.fd = udsFd, .events = POLLRDHUP},
      {.fd = wakeFd, .events = POLLIN}
    };
    if (syncQueueLength(frames))
      fds[0].events |= POLLOUT;
    int ready = poll(fds, 3, -1);
    if (ready < 0 && errno == EINTR)
      continue;
    if (ready < 0 || (fds[0].revents & (POLLERR | POLLHUP | POLLRDHUP | POLLNVAL))) {
      rc = SYNC_STREAM;
      break;
    }
    if (fds[1].revents) {
      rc = SYNC_UDS;
      break;
    }
    if (fds[2].revents & POLLIN) {
      eventfd_t value;
      if (eventfd_read(wakeFd, &value) && errno != EAGAIN && errno != EINTR) {
        rc = SYNC_THREAD;
        break;
      }
    }
    if ((fds[0].revents & POLLIN) && (rc = readReplies(replies, &used, &pending)))
      break;
    if ((fds[0].revents & POLLOUT) && tryToSend(replicaFd, frames, &pending)) {
      rc = SYNC_STREAM;
      break;
    }
  }
done:
  freeCaptured(batch);
  return rc;
}

// 从机完成载入后才会处理这条请求。拒绝过期会话时，尚未发送任何写命令。
static const char *streamSession;
static int openStream(void) {
  char msg[128];
  size_t length = strlen(streamSession);
  int n = snprintf(msg, sizeof(msg), "*2\r\n$10\r\nPSYNSTREAM\r\n$%zu\r\n%s\r\n", length, streamSession);
  if (n < 0 || (size_t)n >= sizeof(msg))
    return SYNC_ARGUMENT;
  long long deadline = monotonicMilliseconds() + 210000;
  size_t off = 0;
  while (off < (size_t)n) {
    if (waitSocketEvent(replicaFd, POLLOUT, deadline))
      return SYNC_STREAM;
    ssize_t sent = send(replicaFd, msg + off, n - off, MSG_NOSIGNAL);
    if (sent < 0 && (errno == EINTR || errno == EAGAIN))
      continue;
    if (sent <= 0)
      return SYNC_STREAM;
    off += sent;
  }
  char reply[5];
  for (off = 0; off < sizeof(reply);) {
    if (waitSocketEvent(replicaFd, POLLIN, deadline))
      return SYNC_STREAM;
    ssize_t got = recv(replicaFd, reply + off, sizeof(reply)-off, 0);
    if (got < 0 && (errno == EINTR || errno == EAGAIN))
      continue;
    if (got <= 0)
      return SYNC_STREAM;
    off += got;
  }
  return memcmp(reply, "+OK\r\n", 5) ? SYNC_REPLY : SYNC_OK;
}

static void *sender(void *arg) {
  BufferQueue frames = {};
  int rc = connectReplica(arg);
  if (!rc && streamSession)
    rc = openStream();
  if (!rc) {
    if (syncQueueInit(&frames, SendBatchSize))
      rc = SYNC_MEMORY;
    else {
      rc = sendLoop(&frames);
      Buffer frame;
      while (!syncQueueDequeue(&frames, &frame))
        free(frame.buf);
      syncQueueDestroy(&frames);
    }
  }
  if (!atomic_load(&stopping))
    atomic_store(&senderError, rc);
  return NULL;
}

int runSync(int fd, const char *path, struct sockaddr_in replica, const char *session,
            volatile sig_atomic_t *interrupted) {
  struct sockaddr_un local = {.sun_family = AF_UNIX};
  strcpy(local.sun_path, path);
  streamSession = session;
  udsFd = fd;
  exitSignal = interrupted;
  wakeFd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
  if (wakeFd < 0)
    return SYNC_THREAD;
  replicaFd = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
  int rc = replicaFd < 0 ? SYNC_CONNECT : initBPF(getppid(), captureEvent);
  if (!rc && connect(fd, (struct sockaddr *)&local, sizeof(local)))
    rc = SYNC_UDS;
  pthread_t thread;
  if (!rc) {
    if (pthread_create(&thread, NULL, sender, &replica)) {
      rc = SYNC_THREAD;
    } else {
      while (!rc && !*interrupted && !atomic_load(&senderError))
        rc = pollCapture();
      atomic_store(&stopping, true);
      shutdown(udsFd, SHUT_RDWR);
      wakeSender();
      pthread_join(thread, NULL);
      if (!rc)
        rc = atomic_load(&senderError);
    }
  }
  destroyBPF();
  freeCaptured(takeCaptured());
  if (replicaFd >= 0)
    close(replicaFd);
  close(wakeFd);
  return rc;
}
