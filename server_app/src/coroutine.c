#include <nty_coroutine.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>

#include "coroutine.h"
#include "kvlog.h"
#include "server.h"

// 编译显式的 nty_* 接口，保留 libc 的 socket 和文件 I/O 行为。
#undef COROUTINE_HOOK
#include <nty_socket.c>

typedef struct WorkTask {
  int fd;
  struct WorkTask *prev;
  struct WorkTask *next;
} WorkTask;

static WorkTask *g_taskHead;
static msg_handler g_handlerCB;
static void (*g_connectionClosedCB)(int);
static int (*g_readableCB)(int);
static int g_stopping = 0;

static void delTask(WorkTask *task, int doClose) {
  if (task->prev != NULL)
    task->prev->next = task->next;
  else
    g_taskHead = task->next;
  if (task->next != NULL)
    task->next->prev = task->prev;
  if (doClose)
    nty_close(task->fd);
  free(task);
}

static int createTask(int fd, proc_coroutine run) {
  WorkTask *task = calloc(1, sizeof(*task));
  if (!task)
    return -1;
  task->fd = fd;
  nty_coroutine *co = NULL;
  if (nty_coroutine_create(&co, run, task) != 0) {
    free(task);
    return -1;
  }
  task->next = g_taskHead;
  if (g_taskHead != NULL)
    g_taskHead->prev = task;
  g_taskHead = task;
  return 0;
}

static int sendReply(WorkTask *task, const char *reply, int length) {
  int offset = 0;
  while (!g_stopping && offset < length) {
    ssize_t n = nty_send(task->fd, reply + offset, length - offset, MSG_NOSIGNAL);
    if (n > 0) {
      offset += (int)n;
      continue;
    }
    if (n < 0 && (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK))
      continue;
    return -1;
  }
  return offset == length ? 0 : -1;
}

static void stopScheduler(WorkTask *requester) {
  g_stopping = 1;
  // 直接使用shutdown关闭，唤醒epoll上所有fd
  for (WorkTask *task = g_taskHead; task != NULL; task = task->next) {
    if (task != requester)
      shutdown(task->fd, SHUT_RDWR);
  }
}

static void taskRun(void *arg) {

  WorkTask *task = (WorkTask *)arg;

  static char buffer[BUFFER_LENGTH] = {};
  while (!_exitKV && !g_stopping) {
    ssize_t n = nty_recv(task->fd, buffer, sizeof(buffer), 0);
    if (_exitKV || g_stopping)
      break;
    if (n < 0 && (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK))
      continue;
    if (n <= 0)
      break;
    CharP msg = {.buffer = buffer, .length = (size_t)n};
    char *reply = NULL;
    int length = 0;
    int rc = g_handlerCB(task->fd, &msg, &reply, &length);
    int exit = _exitKV; // 后续可能会让渡线程，需要提前记录
    if (rc == eNoError && length > 0)
      rc = sendReply(task, reply, length);
    kvs_free(reply);
    if (exit) {
      stopScheduler(task);
      break;
    }
    if (rc != eNoError)
      break;
  }
  g_connectionClosedCB(task->fd);
  CharP empty = {};
  char *reply = NULL;
  int length = 0;
  g_handlerCB(task->fd, &empty, &reply, &length);
  kvs_free(reply);
  delTask(task, 1);
}

int ntyco_adopt_connection(int fd) {
  return createTask(fd, taskRun);
}

static int acceptUDS(int fd) {
  // UDS 需要单独处理，nty_accept会持续重试
  struct pollfd fds = {.fd = fd, .events = POLLIN | POLLERR | POLLHUP};
  if (nty_poll_inner(&fds, 1, 1) < 0)//让出线程
    return -1;
  return accept4(fd, NULL, NULL, SOCK_NONBLOCK | SOCK_CLOEXEC);
}

static void acceptCB(void *arg) {
  WorkTask *task = arg;
  int isUnixListener = task->fd == _config.udsServerFd;
  while (!g_stopping) {
    int fd = isUnixListener ? acceptUDS(task->fd)
                            : nty_accept(task->fd, NULL, NULL);
    if (g_stopping) {
      if (fd >= 0)
        nty_close(fd);
      break;
    }
    if (fd < 0) {
      if (errno != EINTR && errno != EAGAIN && errno != EWOULDBLOCK)
        LOG_ERROR("NtyCo accept fd=%d failed: %s", task->fd, strerror(errno));
      continue;
    }
    int noDelay = 1;
    if (!isUnixListener &&
        setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &noDelay, sizeof(noDelay)) != 0) {
      LOG_ERROR("TCP_NODELAY fd=%d failed: %s", fd, strerror(errno));
      nty_close(fd);
      continue;
    }
    // nty_accept 设置了非阻塞模式，另外保留 exec 时关闭的行为。
    if ((!isUnixListener && fcntl(fd, F_SETFD, FD_CLOEXEC) != 0) || createTask(fd, taskRun) != 0) {
      LOG_ERROR("NtyCo cannot start client fd=%d", fd);
      nty_close(fd);
    }
  }
  delTask(task, 1);
}

//监视特定fd，只监视可读的时候交由上一次处理
static void watchReadable(void *arg) {
  WorkTask *task = arg;
  while (!g_stopping) {
    char byte = {};
    ssize_t n = nty_recv(task->fd, &byte, sizeof(byte), MSG_PEEK);
    if (g_stopping)
      break;
    if (n < 0 && (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK))
      continue;
    if (n <= 0)
      break;
    g_readableCB(task->fd);
  }
  delTask(task, 0);
}

static int abortInit() {
  g_stopping = 1;
  nty_schedule_run();
  unlink(_config.udsPath);
  return -1;
}

int ntyco_init(unsigned short port, msg_handler handler, void (*onClose)(int)) {
  g_handlerCB = handler;
  g_connectionClosedCB = onClose;
  if (createTask(_config.udsServerFd, acceptCB) != 0) {
    close(_config.udsServerFd);
    return abortInit();
  }
  for (int i = 0; i < _config.portCount; i++) {
    int fd = r_init_server(port + i);
    if (fd < 0)
      return abortInit();
    if (createTask(fd, acceptCB) != 0) {
      close(fd);
      return abortInit();
    }
  }
  return 0;
}

int ntyco_watch_read_fd(int fd, int (*callback)(int)) {
  g_readableCB = callback;
  return createTask(fd, watchReadable) == 0 ? 0 : abortInit();
}

int ntyco_run() {
  nty_schedule_run();
  unlink(_config.udsPath);
  return 0;
}
