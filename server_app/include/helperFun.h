#pragma once
#include "base.h"
#include <fcntl.h>
#include <netinet/in.h>

size_t sendAll(int fd, const char *buffer, size_t length);
// 从 fd 精确接收 len 字节到 buffer，处理非阻塞 fd 的 EINTR/EWOULDBLOCK，
// 超时最多 timeoutMs 毫秒。成功返回 len，失败/超时/对端关闭返回 -1。
ssize_t recvAll(int fd, char *buffer, size_t len, unsigned timeoutMs);
// 读取以 CRLF 结束的一行文本，整行共用 timeoutMs。成功时去掉 CRLF、补 NUL，
// 返回正文长度；capacity 限制整行（含 CRLF）的大小。失败返回 -1。
ssize_t recvCRLFLine(int fd, char *buffer, size_t capacity, unsigned timeoutMs);
int connectTo(char* ip, short port);
// 建立带超时的非阻塞 IPv4 TCP 连接，失败返回 -1。
int connectToWithTimeout(const char *ip, short port, int timeoutMs);
// 通过 fd 获取对端 IP/端口（port 为连接源端口，非对端监听端口），成功返回 0
int getPeerAddr(int fd, int *ip, short *port);
// 同上，ip 以点分十进制字符串写入 ipBuf（建议长度 >= INET_ADDRSTRLEN=16）
int getPeerAddrStr(int fd, char *ipBuf, size_t ipBufLen, short *port);
// 获取 fd 的 IPv4 对端地址，成功返回 0，失败返回 -1
int getPeerSockaddrIn(int fd, struct sockaddr_in *addr);

// 在目录中查找数字前缀 + 指定后缀的最大文件名：0 找到，1 没有匹配项，-1 出错。
int findMaxFile(const char *directory, const char *suffix, char *outName,
                size_t outSize);

// 设置默认值并读取配置文件；无法打开文件时保留默认值并写入 warning。
// 返回 -1 表示参数无效或 allocatorMode 配置无效。
int initConfig(Configuration *config, const char *configFile,
               char *warning, size_t warningSize);
void printConfiguration(const char *configFile, const Configuration *config,
                       int jemallocActive);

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