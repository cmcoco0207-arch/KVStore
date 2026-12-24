#include "kvlog.h"
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <pthread.h>
#include <stdio.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <sys/un.h>
#include <unistd.h>

#include "base.h"
#include "server.h"
#define CONNECTION_SIZE 10000

// #define UDS_PATH "/tmp/kvstore_uds_server.sock"

#define TIME_SUB_MS(tv1, tv2) \
  ((tv1.tv_sec - tv2.tv_sec) * 1000 + (tv1.tv_usec - tv2.tv_usec) / 1000)

typedef int (*msg_handler)(int key, CharP *msg, char **response, int *replyLen);

static msg_handler kvs_handler;
static void (*connectionCloseCB)(int fd);
static int watchedReadFd = -1;
static int (*watchedReadCallback)(int);

void registerConnectionCloseCB(void (*cb)(int fd)) {
  connectionCloseCB = cb;
}

int kvs_request(struct conn *c) {

  CharP msg = {};
  msg.buffer = c->rbuffer;
  msg.length = c->rlength;

  c->rlength = 0;

  char *response = NULL;
  int responseLen = 0;
  int res = kvs_handler(c->fd, &msg, &response, &responseLen);
  if (res != eNoError)
    return res;
  if (responseLen == 0) {
    return -1;
  }

  c->wSumLen += responseLen;

  RWBuffer *tailBuffer = c->wBuffer;
  if (tailBuffer == NULL) {
    tailBuffer = (RWBuffer *)kvs_malloc(sizeof(RWBuffer));
    memset(tailBuffer, 0, sizeof(RWBuffer));
    c->wBuffer = tailBuffer;
  } else {
    while (tailBuffer->next != NULL) // �Ҷ�β
      tailBuffer = tailBuffer->next;

    RWBuffer *wBuffer = (RWBuffer *)kvs_malloc(sizeof(RWBuffer));
    memset(wBuffer, 0, sizeof(RWBuffer));
    tailBuffer->next = wBuffer;
    tailBuffer = wBuffer;
  }

  tailBuffer->buffer = response;
  tailBuffer->len = responseLen;

  return eNoError;
}

int accept_cb(int fd);
int recv_cb(int fd);
int send_cb(int fd);

int epfd = 0;
struct timeval begin;

struct conn conn_list[CONNECTION_SIZE] = {0};

// fd

int set_event(int fd, int event, int flag) {

  if (flag) { // non-zero add

    struct epoll_event ev = {};
    ev.events = event;
    ev.data.fd = fd;
    return epoll_ctl(epfd, EPOLL_CTL_ADD, fd, &ev);
  } else { // zero mod

    struct epoll_event ev = {};
    ev.events = event;
    ev.data.fd = fd;
    return epoll_ctl(epfd, EPOLL_CTL_MOD, fd, &ev);
  }
}

int event_register(int fd, int event) {

  if (fd < 0 || fd >= CONNECTION_SIZE)
    return -1;

  conn_list[fd].fd = fd;
  conn_list[fd].r_action.recv_callback = recv_cb;
  conn_list[fd].send_callback = send_cb;

  memset(conn_list[fd].rbuffer, 0, BUFFER_LENGTH);
  conn_list[fd].rlength = 0;

  conn_list[fd].wBuffer = NULL;
  // conn_list[fd].wBuffer = kvs_malloc(sizeof(RWBuffer));
  // memset(conn_list[fd].wBuffer, 0, sizeof(RWBuffer));

  return set_event(fd, event, 1);
}

int reactor_adopt_connection(int fd) {
  return event_register(fd, EPOLLIN);
}

// listenfd(sockfd) --> EPOLLIN --> accept_cb
int accept_cb(int fd) {

  struct sockaddr_in clientaddr = {};
  socklen_t len = sizeof(clientaddr);

  int clientfd = accept(fd, (struct sockaddr *)&clientaddr, &len);
  if (clientfd < 0) {
    LOG_ERROR("accept errno: %d --> %s", errno, strerror(errno));
    return -1;
  }

  int noDelay = 1;
  if (fd != _config.udsServerFd &&
      setsockopt(clientfd, IPPROTO_TCP, TCP_NODELAY, &noDelay, sizeof(noDelay)) != 0) {
    LOG_ERROR("TCP_NODELAY fd=%d failed: %s", clientfd, strerror(errno));
    close(clientfd);
    return -1;
  }

  int flags = fcntl(clientfd, F_GETFL, 0);
  fcntl(clientfd, F_SETFL, flags | O_NONBLOCK);

  event_register(clientfd, EPOLLIN); // | EPOLLET

  return 0;
}

static void freeFdBuffer(int fd) {
  conn_list[fd].wSumLen = 0;
  RWBuffer *wBuffer = conn_list[fd].wBuffer;
  while (wBuffer != NULL) {
    RWBuffer *p = wBuffer->next;
    kvs_free(wBuffer->buffer);
    kvs_free(wBuffer);
    wBuffer = p;
  }
  conn_list[fd].wBuffer = NULL;
}

static void closeConnection(int fd) {
  if (fd < 0 || fd >= CONNECTION_SIZE)
    return;

  if (connectionCloseCB != NULL)
    connectionCloseCB(fd);

  // 传入空消息，清理 dispatcher 中该 fd 对应的半包缓存。
  if (kvs_handler != NULL) {
    CharP emptyMsg = {};
    char *response = NULL;
    int responseLen = 0;
    kvs_handler(fd, &emptyMsg, &response, &responseLen);
    if (response != NULL)
      kvs_free(response);
  }

  epoll_ctl(epfd, EPOLL_CTL_DEL, fd, NULL);
  freeFdBuffer(fd);
  close(fd);
  memset(&conn_list[fd], 0, sizeof(struct conn));
  conn_list[fd].fd = -1;
}

int recv_cb(int fd) {
  memset(conn_list[fd].rbuffer, 0, BUFFER_LENGTH);
  int count = recv(fd, conn_list[fd].rbuffer, BUFFER_LENGTH, 0);
  if (count == 0) { // disconnect
    closeConnection(fd);
    return 0;
  } else if (count < 0) {                     //
    if (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK)
      return 0;

    LOG_ERROR("recv fd %d failed: %s", fd, strerror(errno));
    closeConnection(fd);
    return 0;
  }

  conn_list[fd].rlength = count;

  int res = kvs_request(&conn_list[fd]);
  if (res == eNoError)
    set_event(fd, EPOLLOUT, 0);
  else if (res == eOprError)
    closeConnection(fd);
  return count;
}

int send_cb(int fd) {

  ssize_t count = 0;
  if (conn_list[fd].wSumLen != 0) {
    RWBuffer *headBuffer = conn_list[fd].wBuffer;
    while (headBuffer != NULL) {
      count = send(fd, headBuffer->buffer, headBuffer->len, MSG_NOSIGNAL);
      if (count == 0) {
        closeConnection(fd);
        return 0;
      } else if (count > 0) {
        conn_list[fd].wSumLen -= (int)count;
        if (count == (ssize_t)headBuffer->len) {
          RWBuffer *nextP = headBuffer->next;

          kvs_free(headBuffer->buffer);
          kvs_free(headBuffer);
          headBuffer = nextP;
          conn_list[fd].wBuffer = headBuffer;
        } else // �����������ȴ��´η���
        {
          headBuffer->len -= (int)count;
          char *tempBuffer = (char *)kvs_malloc(headBuffer->len);
          memcpy(tempBuffer, headBuffer->buffer + count, headBuffer->len);
          kvs_free(headBuffer->buffer);
          headBuffer->buffer = tempBuffer;
          set_event(fd, EPOLLOUT, 0);
          break;
        }
      } else if (count < 0) {
        if (errno == EINTR)
          continue;
        if (errno == EWOULDBLOCK || errno == EAGAIN) {
          set_event(fd, EPOLLOUT, 0);
          return 0;
        }
        LOG_ERROR("send fd %d failed: %s", fd, strerror(errno));
        closeConnection(fd);
        return -1;
      }
    }
  }
  if (conn_list[fd].wSumLen == 0)
    set_event(fd, EPOLLIN, 0);
  return (int)count;
}

int r_init_server(unsigned short port) {

  int sockfd = socket(AF_INET, SOCK_STREAM, 0);
  if (sockfd < 0)
    return -1;
  int opt = 1;
  setsockopt(sockfd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

  int flags = fcntl(sockfd, F_GETFL, 0);
  fcntl(sockfd, F_SETFL, flags | O_NONBLOCK);

  struct sockaddr_in servaddr = {};
  servaddr.sin_family = AF_INET;
  servaddr.sin_addr.s_addr = htonl(INADDR_ANY); // 0.0.0.0
  servaddr.sin_port = htons(port);              // 0-1023,

  if (-1 ==
      bind(sockfd, (struct sockaddr *)&servaddr, sizeof(struct sockaddr))) {
    int bindError = errno;
    LOG_ERROR("bind failed: %s", strerror(bindError));
    close(sockfd);
    errno = bindError;
    return -1;
  }

  if (listen(sockfd, 1024) != 0) {
    int listenError = errno;
    LOG_ERROR("listen failed: %s", strerror(listenError));
    close(sockfd);
    errno = listenError;
    return -1;
  }
  // printf("listen finshed: %d\n", sockfd); // 3

  return sockfd;
}

int reactor_watch_read_fd(int fd, int (*callback)(int)) {
  if (fd < 0 || callback == NULL || watchedReadFd >= 0) {
    errno = EINVAL;
    return -1;
  }
  if (set_event(fd, EPOLLIN, 1) != 0)
    return -1;
  // 调用方持有并关闭该 fd，不按客户端连接清理。
  watchedReadFd = fd;
  watchedReadCallback = callback;
  return 0;
}

int reactor_init(unsigned short port, msg_handler handler) {

  // unsigned short port = 2000;
  kvs_handler = handler;

  epfd = epoll_create(1);
  if (epfd < 0)
    return -1;

  int i = 0;
  for (i = 0; i < _config.portCount; i++) {

    int sockfd = r_init_server(port + i);
    if (sockfd < 0)
      goto startup_failed;

    conn_list[sockfd].fd = sockfd;
    conn_list[sockfd].r_action.recv_callback = accept_cb;

    if (set_event(sockfd, EPOLLIN, 1) != 0)
      goto startup_failed;
  }

  // 添加uds
  conn_list[_config.udsServerFd].fd = _config.udsServerFd;
  conn_list[_config.udsServerFd].r_action.recv_callback = accept_cb;
  if (set_event(_config.udsServerFd, EPOLLIN, 1) != 0)
    goto startup_failed;


  gettimeofday(&begin, NULL);
  return 0;

startup_failed:
  LOG_ERROR("Reactor startup failed: %s", strerror(errno));
  for (size_t fd = 0; fd < CONNECTION_SIZE; fd++) {
    if (conn_list[fd].fd > 0) {
      close(conn_list[fd].fd);
      conn_list[fd].fd = 0;
    }
  }
  close(epfd);
  unlink(_config.udsPath);
  return -1;
}

int reactor_run(void) {
  while (1) { // mainloop

    {
      struct epoll_event events[1024] = {0};
      int nready = epoll_wait(epfd, events, 1024, -1);

      for (int i = 0; i < nready; i++) {

        int connfd = events[i].data.fd;

        if (connfd == watchedReadFd) {
          watchedReadCallback(connfd);
          continue;
        }

        if (events[i].events & EPOLLIN) {
          conn_list[connfd].r_action.recv_callback(connfd);
        }

        if (events[i].events & EPOLLOUT) {
          conn_list[connfd].send_callback(connfd);
        }
      }
    }

    if (_exitKV > 0) {
      struct epoll_event events[1024] = {0};
      int nready = epoll_wait(epfd, events, 1024, -1);
      for (int i = 0; i < nready; i++) {
        int connfd = events[i].data.fd;
        if (connfd == watchedReadFd) {
          watchedReadCallback(connfd);
          continue;
        }
        if (events[i].events & EPOLLOUT)
          conn_list[connfd].send_callback(connfd);
      }
      break;
    }
  }

  for (size_t i = 0; i < CONNECTION_SIZE; i++) {
    if (conn_list[i].fd > 0) {
      freeFdBuffer(conn_list[i].fd);
      close(conn_list[i].fd);
    }
  }
  close(epfd);

  unlink(_config.udsPath);

  return 0;
}
