#pragma once
#ifndef __VMLINUX_H__
#include <linux/types.h>
#endif
#define EventSize 8192
#define MaxKeyLen 4096
#define SyncSlaveDevSize 10
#define VALUE_OVERSIZED_FLAG 0xFFFFFFFF

typedef unsigned long size_t;
typedef struct SyncEvent
{
	unsigned long long sqe;
	__u8 type;
	size_t keyLen;
	size_t valueLen;
	// 捕获命令时处于旁路同步状态的从机；0 表示不投递该槽位。
	int targetDevId[SyncSlaveDevSize];
	//key value
}SyncEvent;

typedef struct SyncSlaveDev {
  int devId;
  int fd;//同步进程用于存储和从机间的通信fd
  short port;
  int ip;
  int state;
} SyncSlaveDev;
