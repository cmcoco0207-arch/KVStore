/*
 * RDMA操作的封装
 * server端和client端，需要调用的函数不同
 * 整个流程是同步的，内部会阻塞来等待一些事务
 * 建连、recv和read出现超时后，需要销毁context重新初始化，不能继续复用
 * 出现Error状态时，外部需要调用destroyRDMAContext来释放资源
 */
#pragma once
#include <netinet/in.h>
#include <stdint.h>

struct RDMAImp;

typedef enum StatusCode {
  eRDMANone = 0,
  eRDMAListening = 3,
  eRDMAConnected = 1,
  eRDMADisconnected = 2,
  eRDMAError = -1
} StatusCode;

typedef struct RDMAConnManger {

  struct RDMAImp *imp;
  StatusCode status;
  char *recvBuffer;
  char *sendBuffer;
  size_t recvLength;
  size_t sendLength;

  size_t bufferCapacity;

} RDMAConnManger;

// 检查RDMA是否可用
int checkRDMAAvailable();

// 初始化RDMA
int initRDMAContext(RDMAConnManger *manger);

// 释放RDMA资源，成功后清空结构体，可重复调用。
// 返回 -1 时保留尚未释放的资源，由调用方再次调用完成清理。
int destroyRDMAContext(RDMAConnManger *manger);

// 端口 0 由内核分配，port 返回实际监听端口（主机字节序）。
int listenRDMA(RDMAConnManger *manger, struct sockaddr_in addr, uint16_t *port);
int acceptRDMA(RDMAConnManger *manger, int timeoutMs);

// 建立RDMA服务端，并阻塞等待连接及远端信息握手完成。
// 返回 -1 后调用 destroyRDMAContext 清理，再重新初始化。
// 一个manger只负责一个连接，多个客户端需要多个server manger。
// timeoutMs 只控制等待客户端连接请求：-1 无限，0 不等待，正数为毫秒。
// 收到请求后的连接确认、远端信息握手分别使用独立的 30 秒超时。
int buildRDMAServer(RDMAConnManger *manger, struct sockaddr_in addr, int timeoutMs);

// 连接RDMA服务端并发送本端内存信息
// timeoutMs 只控制等待连接建立事件；
int connectRDMA(RDMAConnManger *manger, struct sockaddr_in serverAddr, int timeoutMs);

// send/recv数据，阻塞直到完成 data过大时需要外部多次调用
size_t sendRDMAData(RDMAConnManger *manger, const char *data, size_t length);

// recv 和 read 返回独立副本，由调用方 free。长度为 0 或失败时 *buffer 为 NULL。
// timeoutMs：-1 无限等待，0 最多轮询一次，正数为毫秒。
// 超时返回 (size_t)-1 并进入 eRDMAError，须销毁 context 后重新初始化。
size_t recvRDMAData(RDMAConnManger *manger, char **buffer, int timeoutMs);

// RDMA WRITE 和 READ，阻塞直到完成 data过大时需要外部多次调用
size_t doRDMAWrite(RDMAConnManger *manger, const char *data, size_t length);
// timeoutMs 含义及超时后的清理要求同 recvRDMAData。
size_t doRDMARead(RDMAConnManger *manger, char **buffer, int timeoutMs);

typedef struct SnapshotRegion {
  uint64_t address;
  uint64_t length;
  uint32_t rkey;
} SnapshotRegion;

// fd >= 0：映射只读快照源，region 可为空；fd == -1：申请并返回远端可写的接收区。
// 非空区域由 context 持有，两个快照接口返回 exitCode.h 中的退出码。
int prepareSnapshotRegion(RDMAConnManger *ctx, int fd, uint64_t length, SnapshotRegion *region);
int writeSnapshotOnce(RDMAConnManger *ctx, const SnapshotRegion *target, int timeoutMs);
