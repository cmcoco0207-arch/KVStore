#include "../include/syncCommand.h"
#include <stdatomic.h>
#include <stdlib.h>
#include <sys/resource.h>
#include <unistd.h>

typedef struct SyncCMD {
  __u8 opr;
  size_t keyLen;
  size_t valueLen;
  int targetDevId[SyncSlaveDevSize];
  char *key;
  char *value;
} SyncCMD;

typedef struct SyncCMDQueue {
  size_t capacity;
  size_t mask;
  SyncCMD *buffer;

  _Alignas(64) _Atomic size_t tail;
  _Alignas(64) _Atomic size_t head;
} SyncCMDQueue;

int initSync(atomic_bool *exitFlag, const char *udsPath, int (*queryFun)(SyncSlaveDev *), int (*updateFun)(SyncSlaveDev *));
void destroySync();

int handleEventCB(void *ctx, void *data, size_t size);
