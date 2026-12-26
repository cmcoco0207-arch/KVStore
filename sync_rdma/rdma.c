#include "rdma.h"
#include "exitCode.h"
#include <arpa/inet.h>
#include <fcntl.h>
#include <infiniband/verbs.h>
#include <inttypes.h>
#include <rdma/rdma_cma.h>
#include <rdma/rdma_verbs.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <time.h>

typedef struct RemoteInfo {
  uint64_t recvAddr;
  uint64_t sendAddr;
  uint64_t length;
  uint32_t recvRkey;
  uint32_t sendRkey;
} RemoteInfo;

typedef enum RDMATaskType {
  RDMA_TASK_SEND,
  RDMA_TASK_RECV,
  RDMA_TASK_WRITE,
  RDMA_TASK_READ
} RDMATaskType;

typedef enum RDMATaskState {
  RDMA_TASK_FREE,
  RDMA_TASK_PENDING,
  RDMA_TASK_DONE
} RDMATaskState;

typedef struct RDMATask {
  uint64_t id;
  RDMATaskType type;
  RDMATaskState state;
  struct ibv_wc result;
} RDMATask;

#define RDMA_TASK_CAPACITY 8
#define RDMA_RESOLVE_TIMEOUT_MS 1000
#define RDMA_HANDSHAKE_TIMEOUT_MS 30000

typedef struct RDMAImp {
  struct rdma_event_channel *eventChannel;
  struct rdma_cm_id *cmID;
  struct rdma_cm_id *connectdCMID;
  struct ibv_pd *pd;
  struct ibv_cq *cq;
  struct ibv_mr *recvMR;
  struct ibv_mr *sendMR;
  struct ibv_mr *snapshotMR;
  struct rdma_cm_event *event;
  RemoteInfo remoteInfo;
  uint64_t nextTaskId;
  uint64_t recvTaskId;                // 0 表示没有post接收任务
  RDMATask tasks[RDMA_TASK_CAPACITY]; // 等待完成的任务列表
} RDMAImp;

static void printErrnoError(const char *msg) {
  int savedErrno = errno;
  fprintf(stderr, "%s: %s", msg, strerror(savedErrno));
  errno = savedErrno;
}

static RDMATask *findRDMATask(RDMAImp *imp, uint64_t id) {
  for (size_t i = 0; i < RDMA_TASK_CAPACITY; ++i) {
    if (imp->tasks[i].state != RDMA_TASK_FREE && imp->tasks[i].id == id) {
      return &imp->tasks[i];
    }
  }
  return NULL;
}

static RDMATask *registerRDMATask(RDMAImp *imp, RDMATaskType type) {

  for (size_t i = 0; i < RDMA_TASK_CAPACITY; ++i) {
    RDMATask *task = &imp->tasks[i];
    if (task->state == RDMA_TASK_FREE) {
      task->id = ++imp->nextTaskId;
      task->type = type;
      task->state = RDMA_TASK_PENDING;
      return task;
    }
  }
  fprintf(stderr, "RDMA task table is full");
  return NULL;
}

static void releaseRDMATask(RDMAImp *imp, RDMATask *task) {
  if (imp->recvTaskId == task->id) {
    imp->recvTaskId = 0;
  }
  memset(task, 0, sizeof(*task));
}

static int matchesRDMAOpcode(RDMATaskType type, enum ibv_wc_opcode opcode) {
  switch (type) {
  case RDMA_TASK_SEND:
    return opcode == IBV_WC_SEND;
  case RDMA_TASK_RECV:
    return opcode == IBV_WC_RECV || opcode == IBV_WC_RECV_RDMA_WITH_IMM;
  case RDMA_TASK_WRITE:
    return opcode == IBV_WC_RDMA_WRITE;
  case RDMA_TASK_READ:
    return opcode == IBV_WC_RDMA_READ;
  }
  return 0;
}

// timeoutMs 为 -1 时无限等待，为 0 时最多轮询一次。
static int waitRDMACompletion(RDMAConnManger *manger, uint64_t id,
                              struct ibv_wc *result, int timeoutMs) {
  RDMAImp *imp = manger->imp;
  RDMATask *expected = findRDMATask(imp, id);
  if (expected == NULL) {
    fprintf(stderr, "RDMA task not found id=%lu", id);
    manger->status = eRDMAError;
    return -1;
  }

  struct timespec started = {};
  if (timeoutMs > 0 && expected->state != RDMA_TASK_DONE
      && clock_gettime(CLOCK_MONOTONIC, &started) != 0) {
    printErrnoError("RDMA wait clock_gettime failed");
    manger->status = eRDMAError;
    return -1;
  }
  int polled = 0;
  while (expected->state != RDMA_TASK_DONE) {
    if (polled && timeoutMs >= 0) {
      int timedOut = timeoutMs == 0;
      if (timeoutMs > 0) {
        struct timespec now;
        if (clock_gettime(CLOCK_MONOTONIC, &now) != 0) {
          printErrnoError("RDMA wait clock_gettime failed");
          manger->status = eRDMAError;
          return -1;
        }
        int64_t elapsedNs = ((int64_t)now.tv_sec - started.tv_sec) * INT64_C(1000000000)
                            + now.tv_nsec - started.tv_nsec;
        timedOut = elapsedNs >= (int64_t)timeoutMs * INT64_C(1000000);
      }
      if (timedOut) {
        fprintf(stderr, "RDMA completion timeout id=%" PRIu64 " type=%d timeout_ms=%d",
                id, expected->type, timeoutMs);
        // 超时并未取消网卡上的 WR，不能释放任务记录或复用缓冲区。
        manger->status = eRDMAError;
        return -1;
      }
    }

    struct ibv_wc wc = {};
    int count = ibv_poll_cq(imp->cq, 1, &wc);
    polled = 1;
    if (count < 0) {
      fprintf(stderr, "ibv_poll_cq failed result=%d waiting_id=%lu", count, id);
      manger->status = eRDMAError;
      return -1;
    }
    if (count == 0) {
      continue;
    }

    RDMATask *completed = findRDMATask(imp, wc.wr_id);
    if (completed == NULL || completed->state != RDMA_TASK_PENDING) {
      fprintf(stderr, "Unknown or duplicate RDMA completion id=%lu"
                      " waiting_id=%lu",
              wc.wr_id, id);
      manger->status = eRDMAError;
      return -1;
    }

    if (wc.status == IBV_WC_SUCCESS && !matchesRDMAOpcode(completed->type, wc.opcode)) {
      fprintf(stderr, "RDMA completion opcode mismatch id=%lu type=%d opcode=%d",
              wc.wr_id, completed->type, wc.opcode);
      manger->status = eRDMAError;
      return -1;
    }
    completed->result = wc;
    completed->state = RDMA_TASK_DONE;
  }

  *result = expected->result;
  releaseRDMATask(imp, expected);
  if (result->status != IBV_WC_SUCCESS) {
    fprintf(stderr, "RDMA completion failed id=%lu"
                    " status=%d vendor_err=%u",
            result->wr_id, result->status, result->vendor_err);
    manger->status = eRDMAError;
    return -1;
  }
  return 0;
}

static char *getRemoteAddress(struct rdma_cm_id *cmID) {

  if (cmID == NULL) {
    return NULL;
  }

  static char ip[INET_ADDRSTRLEN] = {};

  struct sockaddr *addr = rdma_get_peer_addr(cmID);
  if (!addr || addr->sa_family != AF_INET) {
    return NULL;
  }

  struct sockaddr_in *in = (struct sockaddr_in *)addr;
  if (!inet_ntop(AF_INET, &in->sin_addr, ip, sizeof(ip))) {
    return NULL;
  }

  return ip;
}

static int tryGetRDMAEvent(RDMAConnManger *manger, enum rdma_cm_event_type eventType,
                           int timeoutMs) {

  if (manger == NULL || manger->imp == NULL || manger->imp->eventChannel == NULL
      || timeoutMs < -1) {
    return -1;
  }

  int fd = manger->imp->eventChannel->fd;
  int flags = fcntl(fd, F_GETFL, 0);
  // 无限等待直接阻塞读 CM 事件，限时等待使用非阻塞 fd。
  int desiredFlags = timeoutMs < 0 ? (flags & ~O_NONBLOCK) : (flags | O_NONBLOCK);
  if (flags < 0 || (flags != desiredFlags && fcntl(fd, F_SETFL, desiredFlags) != 0)) {
    printErrnoError("Set RDMA event channel flags failed");
    manger->status = eRDMAError;
    return -1;
  }

  struct rdma_cm_event *event = NULL;
  struct timespec started;
  if (timeoutMs > 0 && clock_gettime(CLOCK_MONOTONIC, &started) != 0) {
    printErrnoError("RDMA event clock_gettime failed");
    manger->status = eRDMAError;
    return -1;
  }

  while (rdma_get_cm_event(manger->imp->eventChannel, &event) != 0) {
    int interrupted = errno == EINTR;
    if (!interrupted && errno != EAGAIN && errno != EWOULDBLOCK) {
      printErrnoError("rdma_get_cm_event failed");
      manger->status = eRDMAError;
      return -1;
    }
    if (timeoutMs < 0)
      continue;

    int64_t remainingNs = (int64_t)timeoutMs * INT64_C(1000000);
    if (timeoutMs > 0) {
      struct timespec now;
      if (clock_gettime(CLOCK_MONOTONIC, &now) != 0) {
        printErrnoError("RDMA event clock_gettime failed");
        manger->status = eRDMAError;
        return -1;
      }
      remainingNs -= ((int64_t)now.tv_sec - started.tv_sec) * INT64_C(1000000000)
                     + now.tv_nsec - started.tv_nsec;
    }
    if (remainingNs <= 0) {
      fprintf(stderr, "RDMA CM event timeout expected=%d timeout_ms=%d", eventType, timeoutMs);
      manger->status = eRDMAError;
      return -1;
    }
    if (!interrupted) {
      // 没有就绪事件时让出 CPU，每次最多休眠 1 ms。
      struct timespec delay = {.tv_nsec = remainingNs < 1000000 ? remainingNs : 1000000};
      if (nanosleep(&delay, NULL) != 0 && errno != EINTR) {
        printErrnoError("RDMA event nanosleep failed");
        manger->status = eRDMAError;
        return -1;
      }
    }
  }

  if (event->event == eventType && event->status != 0) {
    fprintf(stderr, "RDMA CM event failed event=%d status=%d", eventType, event->status);
    // 留给销毁流程确认事件并释放关联 ID。
    manger->imp->event = event;
    if (eventType == RDMA_CM_EVENT_CONNECT_REQUEST) {
      manger->imp->connectdCMID = event->id;
    }
    manger->status = eRDMAError;
    return -1;
  }

  // 识别错误
  StatusCode prevStatus = manger->status;
  manger->status = eRDMAError;
  switch (event->event) {
  case RDMA_CM_EVENT_ADDR_ERROR: {
    fprintf(stderr, "RDMA_CM_EVENT_ADDR_ERROR: %s", strerror(event->status));
  } break;
  case RDMA_CM_EVENT_ROUTE_ERROR: {
    fprintf(stderr, "RDMA_CM_EVENT_ROUTE_ERROR: %s", strerror(event->status));
  } break;
  case RDMA_CM_EVENT_UNREACHABLE: {
    fprintf(stderr, "RDMA_CM_EVENT_UNREACHABLE: %s", strerror(event->status));
  } break;
  case RDMA_CM_EVENT_CONNECT_ERROR: {
    fprintf(stderr, "RDMA_CM_EVENT_CONNECT_ERROR: %s", strerror(event->status));
  } break;
  case RDMA_CM_EVENT_REJECTED: {
    fprintf(stderr, "RDMA_CM_EVENT_REJECTED: %s", strerror(event->status));
  } break;
  default:
    manger->status = prevStatus;
    break;
  }

  // 拦截一下断连状态
  if (manger->status == eRDMAConnected && event->event == RDMA_CM_EVENT_DISCONNECTED) {
    manger->status = eRDMADisconnected;
  }

  if (event->event != eventType) {
    fprintf(stdout, "Unexpected RDMA event");
    rdma_ack_cm_event(event);
    return 1;
  } else {
    manger->imp->event = event;
  }

  return 0;
}

int checkRDMAAvailable() {
  int count = 0;
  struct ibv_device **devices = ibv_get_device_list(&count);
  if (devices == NULL) {
    printErrnoError("Cannot enumerate RDMA devices");
    return -1;
  }

  int activeDev = 0;
  for (int i = 0; i < count && !activeDev; ++i) {
    struct ibv_device *device = devices[i];
    struct ibv_context *ctx = ibv_open_device(device);
    if (ctx == NULL) {
      continue;
    }
    struct ibv_device_attr attr = {};
    int rc = ibv_query_device(ctx, &attr);
    if (rc == 0) {
      activeDev++;
    }
    ibv_close_device(ctx);
  }
  ibv_free_device_list(devices);
  if (!activeDev) {
    fprintf(stderr, "No usable RDMA port: devices=%d; check rdma link show and device permissions", count);
    return -1;
  }
  struct rdma_event_channel *channel = rdma_create_event_channel();
  if (channel == NULL) {
    printErrnoError("Cannot open RDMA CM event channel");
    return -1;
  }
  rdma_destroy_event_channel(channel);
  return 0;
}

int initRDMAContext(RDMAConnManger *manger) {

  if (manger == NULL) {
    return -1;
  }
  manger->imp = calloc(1, sizeof(RDMAImp));
  if (manger->imp == NULL)
    return -1;

  manger->imp->eventChannel = rdma_create_event_channel();
  if (manger->imp->eventChannel == NULL) {
    printErrnoError("rdma_create_event_channel failed");
    free(manger->imp);
    manger->imp = NULL;
    return -1;
  }

  if (rdma_create_id(manger->imp->eventChannel, &manger->imp->cmID, NULL, RDMA_PS_TCP) != 0) {
    printErrnoError("rdma_create_id failed");
    rdma_destroy_event_channel(manger->imp->eventChannel);
    free(manger->imp);
    manger->imp = NULL;
    return -1;
  }

  if (manger->bufferCapacity == 0) {
    manger->bufferCapacity = 32 * 1024 * 1024; // 默认32MB
  }

  return 0;
}

int destroyRDMAContext(RDMAConnManger *manger) {

  if (manger == NULL || manger->imp == NULL) {
    return 0;
  }

  RDMAImp *imp = manger->imp;

  // CM事件未回应是，销毁cmID会阻塞
  if (imp->event != NULL) {
    if (rdma_ack_cm_event(imp->event) != 0) {
      printErrnoError("rdma_ack_cm_event failed during destroy");
      manger->status = eRDMAError;
      return -1;
    }
    imp->event = NULL;
  }

  if (manger->status == eRDMAConnected && imp->connectdCMID != NULL) {
    if (rdma_disconnect(imp->connectdCMID) != 0) {
      printErrnoError("rdma_disconnect failed during destroy");
    }
  }
  manger->status = eRDMAError;

  if (imp->connectdCMID != NULL && imp->connectdCMID->qp != NULL) {
    rdma_destroy_qp(imp->connectdCMID);
  }
  // 客户端可能在设置 connectdCMID 之前建连失败。
  if (imp->cmID != NULL && imp->cmID != imp->connectdCMID && imp->cmID->qp != NULL) {
    rdma_destroy_qp(imp->cmID);
  }

  if (imp->snapshotMR != NULL) {
    void *address = imp->snapshotMR->addr;
    size_t length = imp->snapshotMR->length;
    if (ibv_dereg_mr(imp->snapshotMR) != 0) {
      fprintf(stderr, "ibv_dereg_mr snapshotMR failed\n");
      return -1;
    }
    imp->snapshotMR = NULL;
    munmap(address, length);
  }
  if (manger->imp->recvMR != NULL) {
    if (ibv_dereg_mr(imp->recvMR) != 0) {
      fprintf(stderr, "ibv_dereg_mr recvMR failed");
      return -1;
    }
    imp->recvMR = NULL;
  }
  if (manger->imp->sendMR != NULL) {
    if (ibv_dereg_mr(imp->sendMR) != 0) {
      fprintf(stderr, "ibv_dereg_mr sendMR failed");
      return -1;
    }
    imp->sendMR = NULL;
  }

  free(manger->recvBuffer);
  manger->recvBuffer = NULL;
  free(manger->sendBuffer);
  manger->sendBuffer = NULL;

  if (manger->imp->cq != NULL) {
    if (ibv_destroy_cq(imp->cq) != 0) {
      fprintf(stderr, "ibv_destroy_cq failed");
      return -1;
    }
    imp->cq = NULL;
  }
  if (manger->imp->pd != NULL) {
    if (ibv_dealloc_pd(imp->pd) != 0) {
      fprintf(stderr, "ibv_dealloc_pd failed");
      return -1;
    }
    imp->pd = NULL;
  }

  // 区分 connectdCMID 和 cmID，避免重复销毁。
  if (imp->connectdCMID != NULL && imp->connectdCMID != imp->cmID) {
    if (rdma_destroy_id(imp->connectdCMID) != 0) {
      printErrnoError("rdma_destroy_id connected failed");
      return -1;
    }
    imp->connectdCMID = NULL;
  }

  if (manger->imp->cmID != NULL) {
    if (rdma_destroy_id(imp->cmID) != 0) {
      printErrnoError("rdma_destroy_id failed");
      return -1;
    }
    imp->cmID = NULL;
    imp->connectdCMID = NULL;
  }

  if (manger->imp->eventChannel != NULL) {
    rdma_destroy_event_channel(manger->imp->eventChannel);
  }

  free(manger->imp);

  memset(manger, 0, sizeof(RDMAConnManger));

  return 0;
}

static int ackRDMAEvent(RDMAConnManger *manger) {

  if (manger == NULL || manger->imp == NULL || manger->imp->eventChannel == NULL || manger->imp->event == NULL) {
    return -1;
  }

  if (rdma_ack_cm_event(manger->imp->event) != 0) {
    printErrnoError("rdma_ack_cm_event failed");
    return -1;
  }
  manger->imp->event = NULL;

  return 0;
}

static int initRDMAVerbs(RDMAConnManger *manger, struct rdma_cm_id *cmID) {
  if (cmID == NULL) {
    return -1;
  }

  struct ibv_context *devVerbs = cmID->verbs;
  manger->imp->pd = ibv_alloc_pd(devVerbs);
  if (manger->imp->pd == NULL) {
    printErrnoError("ibv_alloc_pd failed");
    return -1;
  }
  manger->imp->cq = ibv_create_cq(devVerbs, 1024, NULL, NULL, 0);
  if (manger->imp->cq == NULL) {
    printErrnoError("ibv_create_cq failed");
    return -1;
  }

  struct ibv_qp_init_attr qp_attr;
  memset(&qp_attr, 0, sizeof(qp_attr));
  qp_attr.send_cq = manger->imp->cq;
  qp_attr.recv_cq = manger->imp->cq;
  qp_attr.qp_type = IBV_QPT_RC;
  qp_attr.cap.max_send_wr = 128;
  qp_attr.cap.max_recv_wr = 128;
  qp_attr.cap.max_send_sge = 1;
  qp_attr.cap.max_recv_sge = 1;

  if (0 != rdma_create_qp(cmID, manger->imp->pd, &qp_attr)) {
    printErrnoError("rdma_create_qp");
    return -1;
  }

  return 0;
}

static int regMR(RDMAConnManger *manger) {

  if (manger == NULL || manger->imp == NULL || manger->imp->pd == NULL) {
    return -1;
  }

  manger->recvBuffer = (char *)malloc(manger->bufferCapacity);
  manger->sendBuffer = (char *)malloc(manger->bufferCapacity);
  if (manger->recvBuffer == NULL || manger->sendBuffer == NULL) {
    printErrnoError("RDMA buffer allocation failed");
    return -1;
  }

  manger->imp->recvMR = ibv_reg_mr(manger->imp->pd,
                                   manger->recvBuffer,
                                   manger->bufferCapacity,
                                   IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE);
  if (manger->imp->recvMR == NULL) {
    printErrnoError("ibv_reg_mr recvMR failed");
    return -1;
  }

  manger->imp->sendMR = ibv_reg_mr(manger->imp->pd,
                                   manger->sendBuffer,
                                   manger->bufferCapacity,
                                   IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_READ);
  if (manger->imp->sendMR == NULL) {
    printErrnoError("ibv_reg_mr sendMR failed");
    return -1;
  }

  return 0;
}

static int postRecv(RDMAConnManger *manger) {

  // 单个 recvBuffer 在旧接收结果被领取前不能重复投递。
  if (manger->imp->recvTaskId != 0) {
    fprintf(stderr, "RDMA receive task has not been consumed");
    return -1;
  }
  RDMATask *task = registerRDMATask(manger->imp, RDMA_TASK_RECV);
  if (task == NULL) {
    return -1;
  }

  struct ibv_sge sge = {};
  sge.addr = (uintptr_t)manger->recvBuffer;
  sge.length = manger->bufferCapacity;
  sge.lkey = manger->imp->recvMR->lkey;

  struct ibv_recv_wr recvWR = {};
  struct ibv_recv_wr *badWR = NULL;

  recvWR.wr_id = task->id;
  recvWR.sg_list = &sge;
  recvWR.num_sge = 1;

  if (ibv_post_recv(manger->imp->connectdCMID->qp, &recvWR, &badWR) != 0) {
    fprintf(stderr, "ibv_post_recv failed");
    releaseRDMATask(manger->imp, task);
    return -1;
  }

  manger->imp->recvTaskId = task->id;
  return 0;
}

static int postSend(RDMAConnManger *manger, uint64_t *taskId) {

  RDMATask *task = registerRDMATask(manger->imp, RDMA_TASK_SEND);
  if (task == NULL) {
    return -1;
  }

  struct ibv_sge sge = {};
  sge.addr = (uintptr_t)manger->sendBuffer;
  sge.length = manger->sendLength;
  sge.lkey = manger->imp->sendMR->lkey;

  struct ibv_send_wr sendWR = {};
  struct ibv_send_wr *badWR = NULL;

  sendWR.wr_id = task->id;
  sendWR.sg_list = &sge;
  sendWR.num_sge = 1;
  sendWR.opcode = IBV_WR_SEND;
  sendWR.send_flags = IBV_SEND_SIGNALED; // 申请cqe

  if (ibv_post_send(manger->imp->connectdCMID->qp, &sendWR, &badWR) != 0) {
    fprintf(stderr, "ibv_post_send failed");
    releaseRDMATask(manger->imp, task);
    return -1;
  }

  *taskId = task->id;
  return 0;
}

static size_t sendRDMADataWithTimeout(RDMAConnManger *manger, const char *data,
                                      size_t length, int timeoutMs);

static int syncRKey(RDMAConnManger *manger, int timeoutMs) {

  if (manger == NULL || manger->imp == NULL || manger->imp->connectdCMID == NULL) {
    return -1;
  }

  static char buffer[sizeof(struct RemoteInfo)] = {};

  RemoteInfo remoteInfo = {};
  remoteInfo.sendAddr = (uint64_t)manger->imp->sendMR->addr;
  remoteInfo.recvAddr = (uint64_t)manger->imp->recvMR->addr;
  remoteInfo.length = (uint64_t)manger->imp->sendMR->length;
  remoteInfo.sendRkey = manger->imp->sendMR->rkey;
  remoteInfo.recvRkey = manger->imp->recvMR->rkey;

  memcpy(buffer, &remoteInfo, sizeof(struct RemoteInfo));

  return sendRDMADataWithTimeout(manger, buffer, sizeof(struct RemoteInfo), timeoutMs);
}

int listenRDMA(RDMAConnManger *manger, struct sockaddr_in addr, uint16_t *port) {

  if (manger == NULL || manger->imp == NULL) {
    return -1;
  }

  if (manger->imp->cmID == NULL || manger->imp->eventChannel == NULL
      || manger->bufferCapacity < sizeof(RemoteInfo) || port == NULL) {
    manger->status = eRDMAError;
    fprintf(stderr, "Invalid RDMA server context");
    return -1;
  }
  if (manger->imp->connectdCMID != NULL) {
    fprintf(stderr, "RDMA context is already in use");
    return -1;
  }

  manger->status = eRDMAError;
  if (rdma_bind_addr(manger->imp->cmID, (struct sockaddr *)&addr) != 0) {
    printErrnoError("rdma_bind_addr failed");
    return -1;
  }
  if (rdma_listen(manger->imp->cmID, 10) != 0) {
    printErrnoError("rdma_listen failed");
    return -1;
  }

  *port = ntohs(rdma_get_src_port(manger->imp->cmID));
  if (*port == 0)
    return -1;
  manger->status = eRDMAListening;
  return 0;
}

int buildRDMAServer(RDMAConnManger *manger, struct sockaddr_in addr, int timeoutMs) {
  uint16_t port;
  if (timeoutMs < -1 || listenRDMA(manger, addr, &port) != 0)
    return -1;
  return acceptRDMA(manger, timeoutMs);
}

int acceptRDMA(RDMAConnManger *manger, int timeoutMs) {
  if (!manger || !manger->imp || manger->status != eRDMAListening || timeoutMs < -1)
    return -1;
  manger->status = eRDMAError;
  if (tryGetRDMAEvent(manger, RDMA_CM_EVENT_CONNECT_REQUEST, timeoutMs) != 0) {
    fprintf(stderr, "tryGetRDMAEvent failed");
    return -1;
  }

  manger->imp->connectdCMID = manger->imp->event->id;
  if (manger->imp->event->status != 0 || manger->imp->connectdCMID == NULL) {
    fprintf(stderr, "RDMA connect request failed status=%d", manger->imp->event->status);
    goto fail;
  }
  if (ackRDMAEvent(manger) != 0) {
    goto fail;
  }

  if (initRDMAVerbs(manger, manger->imp->connectdCMID) != 0
      || regMR(manger) != 0) {
    goto fail;
  }

  // 对端在连接建立后会立即发送远端信息，必须先准备好接收缓冲区。
  if (postRecv(manger) != 0) {
    goto fail;
  }

  if (0 != rdma_accept(manger->imp->connectdCMID, NULL)) {
    printErrnoError("rdma_accept failed");
    goto fail;
  }

  if (tryGetRDMAEvent(manger, RDMA_CM_EVENT_ESTABLISHED, RDMA_HANDSHAKE_TIMEOUT_MS) != 0) {
    fprintf(stderr, "tryGetRDMAEvent RDMA_CM_EVENT_ESTABLISHED failed");
    goto fail;
  }
  if (manger->imp->event->status != 0) {
    fprintf(stderr, "RDMA connection establishment failed status=%d", manger->imp->event->status);
    goto fail;
  }
  if (ackRDMAEvent(manger) != 0) {
    goto fail;
  }

  manger->status = eRDMAConnected;

  // 必须收到完整的远端信息，握手才算完成。
  char *buffer = NULL;
  size_t ret = recvRDMAData(manger, &buffer, RDMA_HANDSHAKE_TIMEOUT_MS);
  if (ret != sizeof(RemoteInfo) || buffer == NULL) {
    fprintf(stderr, "Failed to receive RDMA remote info: expected=%zu received=%zu",
            sizeof(RemoteInfo), ret);
    free(buffer);
    goto fail;
  }

  memcpy(&manger->imp->remoteInfo, buffer, sizeof(RemoteInfo));

  free(buffer);

  const char *remoteAddress = getRemoteAddress(manger->imp->connectdCMID);
  fprintf(stdout, "Connection established with: %s", remoteAddress ? remoteAddress : "unknown");
  return 0;

fail:
  manger->status = eRDMAError;
  return -1;
}

int connectRDMA(RDMAConnManger *manger, struct sockaddr_in serverAddr, int timeoutMs) {

  if (manger == NULL || manger->imp == NULL) {
    return -1;
  }

  manger->status = eRDMAError;
  if (manger->imp->cmID == NULL || manger->imp->eventChannel == NULL
      || manger->bufferCapacity < sizeof(RemoteInfo) || manger->imp->connectdCMID != NULL
      || timeoutMs < -1) {
    fprintf(stderr, "Invalid or busy RDMA client context");
    return -1;
  }
  if (rdma_resolve_addr(manger->imp->cmID, NULL, (struct sockaddr *)&serverAddr,
                        RDMA_RESOLVE_TIMEOUT_MS)
      != 0) {
    printErrnoError("rdma_resolve_addr failed");
    return -1;
  }

  if (tryGetRDMAEvent(manger, RDMA_CM_EVENT_ADDR_RESOLVED, RDMA_RESOLVE_TIMEOUT_MS) != 0) {
    fprintf(stderr, "tryGetRDMAEvent RDMA_CM_EVENT_ADDR_RESOLVED failed");
    return -1;
  }

  if (ackRDMAEvent(manger) != 0) {
    return -1;
  }

  if (rdma_resolve_route(manger->imp->cmID, RDMA_RESOLVE_TIMEOUT_MS) != 0) {
    printErrnoError("rdma_resolve_route failed");
    return -1;
  }

  if (tryGetRDMAEvent(manger, RDMA_CM_EVENT_ROUTE_RESOLVED, RDMA_RESOLVE_TIMEOUT_MS) != 0) {
    fprintf(stderr, "tryGetRDMAEvent RDMA_CM_EVENT_ROUTE_RESOLVED failed");
    return -1;
  }

  if (ackRDMAEvent(manger) != 0) {
    return -1;
  }

  if (initRDMAVerbs(manger, manger->imp->cmID) != 0 || regMR(manger) != 0) {
    return -1;
  }

  if (rdma_connect(manger->imp->cmID, NULL) != 0) {
    printErrnoError("rdma_connect failed");
    return -1;
  }

  if (tryGetRDMAEvent(manger, RDMA_CM_EVENT_ESTABLISHED, timeoutMs) != 0) {
    fprintf(stderr, "tryGetRDMAEvent RDMA_CM_EVENT_ESTABLISHED failed");
    return -1;
  }

  if (ackRDMAEvent(manger) != 0) {
    return -1;
  }

  manger->status = eRDMAConnected;
  manger->imp->connectdCMID = manger->imp->cmID;

  if (postRecv(manger) != 0) {
    manger->status = eRDMAError;
    return -1;
  }

  // 服务端在连接建立后等待本端内存信息，完整发送后才算握手成功。
  int sent = syncRKey(manger, RDMA_HANDSHAKE_TIMEOUT_MS);
  if (sent != (int)sizeof(RemoteInfo)) {
    fprintf(stderr, "Failed to send RDMA remote info: expected=%zu sent=%d",
            sizeof(RemoteInfo), sent);
    manger->status = eRDMAError;
    return -1;
  }

  fprintf(stdout, "Connection established with: %s", getRemoteAddress(manger->imp->cmID));

  return 0;
}

size_t sendRDMAData(RDMAConnManger *manger, const char *data, size_t length) {
  return sendRDMADataWithTimeout(manger, data, length, -1);
}

static size_t sendRDMADataWithTimeout(RDMAConnManger *manger, const char *data,
                                      size_t length, int timeoutMs) {

  if (manger == NULL || manger->imp == NULL || manger->imp->connectdCMID == NULL
      || data == NULL || length == 0) {
    return -1;
  }

  if (manger->status != eRDMAConnected) {
    fprintf(stderr, "RDMA connection is not established");
    return -1;
  }

  size_t actualLength = length > manger->bufferCapacity ? manger->bufferCapacity : length;

  memcpy(manger->sendBuffer, data, actualLength);
  manger->sendLength = actualLength;

  uint64_t taskId;
  if (postSend(manger, &taskId) != 0) {
    return -1;
  }
  struct ibv_wc result = {};
  if (waitRDMACompletion(manger, taskId, &result, timeoutMs) != 0) {
    return -1;
  }
  return actualLength;
}

// 输出缓冲区归调用方，可独立于连接生存。
static size_t copyRDMAResult(RDMAConnManger *manger, char **buffer, size_t length) {
  if (length == 0)
    return 0;
  if (length <= manger->bufferCapacity) {
    *buffer = malloc(length);
    if (*buffer != NULL) {
      memcpy(*buffer, manger->recvBuffer, length);
      return length;
    }
  }
  fprintf(stderr, "Cannot copy RDMA completion: bytes=%zu capacity=%zu", length, manger->bufferCapacity);
  manger->status = eRDMAError;
  return (size_t)-1;
}

size_t recvRDMAData(RDMAConnManger *manger, char **buffer, int timeoutMs) {

  if (buffer == NULL)
    return (size_t)-1;
  *buffer = NULL;
  if (manger == NULL || manger->imp == NULL || manger->imp->connectdCMID == NULL
      || manger->status != eRDMAConnected || timeoutMs < -1) {
    return -1;
  }

  if (manger->imp->recvTaskId == 0) {
    fprintf(stderr, "No RDMA receive task has been posted");
    return -1;
  }
  struct ibv_wc result = {};
  if (waitRDMACompletion(manger, manger->imp->recvTaskId, &result, timeoutMs) != 0) {
    return -1;
  }

  size_t length = copyRDMAResult(manger, buffer, result.byte_len);
  if (length != (size_t)-1 && postRecv(manger) != 0) {
    free(*buffer);
    *buffer = NULL;
    manger->status = eRDMAError;
    return (size_t)-1;
  }
  return length;
}

size_t doRDMAWrite(RDMAConnManger *manger, const char *data, size_t length) {

  if (manger == NULL || manger->imp == NULL || manger->imp->connectdCMID == NULL
      || data == NULL || length == 0) {
    return -1;
  }

  if (manger->status != eRDMAConnected) {
    fprintf(stderr, "RDMA connection is not established");
    return -1;
  }

  size_t actualLength = length > manger->bufferCapacity ? manger->bufferCapacity : length;

  memcpy(manger->sendBuffer, data, actualLength);

  struct ibv_sge sge = {};
  sge.addr = (uintptr_t)manger->sendBuffer;
  sge.length = actualLength;
  sge.lkey = manger->imp->sendMR->lkey;

  struct ibv_send_wr writeWR = {};
  struct ibv_send_wr *badWR = NULL;

  writeWR.opcode = IBV_WR_RDMA_WRITE_WITH_IMM;
  writeWR.send_flags = IBV_SEND_SIGNALED;
  writeWR.sg_list = &sge;
  writeWR.num_sge = 1;
  writeWR.wr.rdma.remote_addr = (uintptr_t)manger->imp->remoteInfo.recvAddr; // 写入目标:远端内存地址
  writeWR.wr.rdma.rkey = manger->imp->remoteInfo.recvRkey;

  RDMATask *task = registerRDMATask(manger->imp, RDMA_TASK_WRITE);
  if (task == NULL) {
    return -1;
  }
  writeWR.wr_id = task->id;
  if (ibv_post_send(manger->imp->connectdCMID->qp, &writeWR, &badWR) != 0) {
    fprintf(stderr, "ibv_post_send failed");
    releaseRDMATask(manger->imp, task);
    return -1;
  }

  struct ibv_wc result;
  if (waitRDMACompletion(manger, task->id, &result, -1) != 0) {
    return -1;
  }
  return actualLength;
}
size_t doRDMARead(RDMAConnManger *manger, char **buffer, int timeoutMs) {

  if (buffer == NULL)
    return (size_t)-1;
  *buffer = NULL;
  if (manger == NULL || manger->imp == NULL || manger->imp->connectdCMID == NULL
      || timeoutMs < -1) {
    return -1;
  }

  if (manger->status != eRDMAConnected) {
    fprintf(stderr, "RDMA connection is not established");
    return -1;
  }

  struct ibv_sge sge = {};
  memset(&sge, 0, sizeof(sge));
  sge.addr = (uintptr_t)manger->recvBuffer;
  sge.length = manger->bufferCapacity;
  sge.lkey = manger->imp->recvMR->lkey;

  struct ibv_send_wr wr, *badWR = NULL;
  memset(&wr, 0, sizeof(wr));
  wr.opcode = IBV_WR_RDMA_READ;
  wr.send_flags = IBV_SEND_SIGNALED;
  wr.sg_list = &sge;
  wr.num_sge = 1;
  wr.wr.rdma.remote_addr = (uintptr_t)manger->imp->remoteInfo.sendAddr; // 读取源:远端内存地址
  wr.wr.rdma.rkey = manger->imp->remoteInfo.sendRkey;                   // 远端内存的rkey

  RDMATask *task = registerRDMATask(manger->imp, RDMA_TASK_READ);
  if (task == NULL) {
    return -1;
  }
  wr.wr_id = task->id;
  int ret = ibv_post_send(manger->imp->connectdCMID->qp, &wr, &badWR);
  if (ret) {
    fprintf(stderr, "ibv_post_send failed");
    releaseRDMATask(manger->imp, task);
    return -1;
  }

  struct ibv_wc result = {};
  if (waitRDMACompletion(manger, task->id, &result, timeoutMs) != 0) {
    return -1;
  }
  return copyRDMAResult(manger, buffer, result.byte_len);
}

int prepareSnapshotRegion(RDMAConnManger *ctx, int fd, uint64_t length, SnapshotRegion *region) {
  if (!ctx || ctx->status != eRDMAConnected || !ctx->imp || ctx->imp->snapshotMR || !length || fd < -1 || (fd == -1 && !region))
    return EXIT_ARGUMENT;
  RDMAImp *imp = ctx->imp;
  struct rdma_cm_id *id = imp->connectdCMID;
  struct ibv_device_attr device;
  struct ibv_port_attr port;
  int rc = ibv_query_device(id->verbs, &device);
  if (!rc)
    rc = ibv_query_port(id->verbs, id->port_num, &port);
  if (rc) {
    fprintf(stderr, "Cannot query snapshot MR limits: %s\n", strerror(rc));
    return EXIT_SNAPSHOT_MR;
  }
  if (length > SIZE_MAX || length > UINT32_MAX || length > device.max_mr_size || length > port.max_msg_sz) {
    fprintf(stderr, "Snapshot too large for one WRITE: bytes=%" PRIu64 " max_mr=%" PRIu64 " max_msg=%" PRIu32 "\n",
            length, device.max_mr_size, port.max_msg_sz);
    return EXIT_SNAPSHOT_LIMIT;
  }

  int target = fd == -1;
  void *address = mmap(NULL, (size_t)length, target ? PROT_READ | PROT_WRITE : PROT_READ,
                       target ? MAP_PRIVATE | MAP_ANONYMOUS : MAP_PRIVATE, fd, 0);
  if (address == MAP_FAILED) {
    fprintf(stderr, "Map snapshot bytes=%" PRIu64 ": %s\n", length, strerror(errno));
    return EXIT_MEMORY;
  }
  struct ibv_mr *mr = ibv_reg_mr(imp->pd, address, (size_t)length,
                                 target ? IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE : 0);
  if (!mr) {
    fprintf(stderr, "Register snapshot MR bytes=%" PRIu64 ": %s\n", length, strerror(errno));
    munmap(address, (size_t)length);
    return EXIT_SNAPSHOT_MR;
  }
  imp->snapshotMR = mr;
  if (region)
    *region = (SnapshotRegion){.address = (uintptr_t)address, .length = length, .rkey = mr->rkey};
  return EXIT_OK;
}

int writeSnapshotOnce(RDMAConnManger *ctx, const SnapshotRegion *target, int timeoutMs) {
  if (!ctx || ctx->status != eRDMAConnected || !ctx->imp || !target || timeoutMs < -1)
    return EXIT_ARGUMENT;
  RDMAImp *imp = ctx->imp;
  struct ibv_mr *source = imp->snapshotMR;
  if (!source || !target->address || target->length != source->length || target->length - 1 > UINT64_MAX - target->address)
    return EXIT_PROTOCOL;

  RDMATask *task = registerRDMATask(imp, RDMA_TASK_WRITE);
  if (!task)
    return EXIT_SNAPSHOT_WRITE;
  struct ibv_sge sge = {.addr = (uintptr_t)source->addr, .length = (uint32_t)source->length, .lkey = source->lkey};
  struct ibv_send_wr wr = {.wr_id = task->id, .sg_list = &sge, .num_sge = 1, .opcode = IBV_WR_RDMA_WRITE, .send_flags = IBV_SEND_SIGNALED};
  wr.wr.rdma.remote_addr = target->address;
  wr.wr.rdma.rkey = target->rkey;
  struct ibv_send_wr *bad;
  int rc = ibv_post_send(imp->connectdCMID->qp, &wr, &bad);
  if (rc) {
    fprintf(stderr, "Post snapshot WRITE bytes=%zu: %s\n", source->length, strerror(rc));
    releaseRDMATask(imp, task);
    return EXIT_SNAPSHOT_WRITE;
  }
  struct ibv_wc result = {};
  return waitRDMACompletion(ctx, task->id, &result, timeoutMs) ? EXIT_SNAPSHOT_WRITE : EXIT_OK;
}
