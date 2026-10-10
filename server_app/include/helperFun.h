#pragma once
#include "base.h"
#include <fcntl.h>

size_t sendAll(int fd, const char *buffer, size_t length);
// 从 fd 精确接收 len 字节到 buffer，处理非阻塞 fd 的 EINTR/EWOULDBLOCK，
// 超时最多 timeoutMs 毫秒。成功返回 len，失败/超时/对端关闭返回 -1。
ssize_t recvAll(int fd, char *buffer, size_t len, unsigned timeoutMs);
int connectTo(char* ip, short port);
// 通过 fd 获取对端 IP/端口（port 为连接源端口，非对端监听端口），成功返回 0
int getPeerAddr(int fd, int *ip, short *port);
// 同上，ip 以点分十进制字符串写入 ipBuf（建议长度 >= INET_ADDRSTRLEN=16）
int getPeerAddrStr(int fd, char *ipBuf, size_t ipBufLen, short *port);

// CopyBuffer：发送RDB期间暂存写操作的动态数组
void copyBufferInit(CopyBuffer *cb);
// 追加一条写操作（内部拷贝一份 data，调用方内存可自行释放）
int copyBufferAppend(CopyBuffer *cb, const char *data, size_t len);
// 清空所有写操作（释放元素内容，保留数组容量以便复用）
void copyBufferClear(CopyBuffer *cb);
// 销毁缓冲区（释放所有内容与数组本身）
void copyBufferDestroy(CopyBuffer *cb);
// 当前暂存的写操作条数
size_t copyBufferCount(const CopyBuffer *cb);
// 取第 index 条写操作，越界返回 NULL
const CharP *copyBufferAt(const CopyBuffer *cb, size_t index);

// int 转字符串，写入调用方提供的 buf（建议长度 >= 12），返回 buf
char *intToStr(int value, char *buf, size_t bufLen);

//启动同步进程
int startSyncAppProcess(Configuration* config, int * appPid);
//清理同步进程
void cleaupSyncAppProcess(int appPid);

//判断进程是否存在
int existProcess(int appPid);