#pragma once
#include "../include/syncCommand.h"
#include <signal.h>
#include <stddef.h>
#include <stdatomic.h>

typedef int (*HandleEvent)(void *ctx, void *data, size_t size);

// 提供给同步线程使用的接口
int queyEnableDev(SyncSlaveDev *devs);
int updateDevState(SyncSlaveDev *dev);

int initBPF(const char *processPath, int serverID, const char *pingMapPath, HandleEvent handleEvent);
void destroyBPF();

void doBPFRingPoll(volatile sig_atomic_t *stopFlag, atomic_bool *stop);