#include "kvlog.h"
#include <bpf/libbpf.h>
#include <errno.h>
#include <sched.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/resource.h>
#include <sys/syscall.h>
#include <unistd.h>

#include "../include/hookCmd.h"
#include "../include/syncPro.skel.h"
#include "syncCommand.h"

typedef struct {
  int devID;
  int index;
} SyncInfor; // 同步设备ID对应的索引

struct syncPro_bpf *skel = NULL;
struct ring_buffer *rb = NULL;
static int g_devPinMap = 0;
HandleEvent handleEvent;
SyncInfor *g_syncInfor = NULL;

static int logBpfMessage(enum libbpf_print_level level, const char *format,
                         va_list args) {
  int logLevel = KVS_LOG_INFO;
  if (level == LIBBPF_WARN)
    logLevel = KVS_LOG_WARN;
  else if (level == LIBBPF_DEBUG)
    logLevel = KVS_LOG_DEBUG;
  kvsLogVWrite(logLevel, __FILE__, __LINE__, format, args);
  return 0;
}

int queyEnableDev(SyncSlaveDev *devs) {
  if (devs == NULL || g_syncInfor == NULL)
    return -1;

  int count = 0;
  memset(devs, 0, sizeof(SyncSlaveDev) * SyncSlaveDevSize);
  memset(g_syncInfor, 0, sizeof(SyncInfor) * SyncSlaveDevSize);

  for (int i = 0; i < SyncSlaveDevSize; i++) {
    SyncSlaveDev info = {};
    union bpf_attr attr = {
        .map_fd = g_devPinMap,
        .key = (uint64_t)(uintptr_t)&i,
        .value = (uint64_t)(uintptr_t)&info,
    };
    if (syscall(SYS_bpf, BPF_MAP_LOOKUP_ELEM, &attr, sizeof(attr)) != 0)
      continue;

    // 固定保持 BPF map 槽位与同步进程数组下标一致。
    // fd 仅属于同步进程，不能使用主服务写入共享 map 的值。
    info.fd = -1;
    g_syncInfor[i].devID = info.devId;
    g_syncInfor[i].index = i;
    memcpy(&devs[i], &info, sizeof(SyncSlaveDev));
    if (info.devId > 0 && info.state == 2)
      count++;
  }
  return count;
}

int updateDevState(SyncSlaveDev *dev) {
  if (dev == NULL || g_syncInfor == NULL)
    return -1;

  int syncIndex = -1;
  for (int i = 0; i < SyncSlaveDevSize; i++) {
    if (g_syncInfor[i].devID == dev->devId) {
      syncIndex = i;
      break;
    }
  }
  if (syncIndex < 0) {
    errno = ENOENT;
    return -1;
  }

  __u32 key = (__u32)g_syncInfor[syncIndex].index;
  SyncSlaveDev emptyDev = {};
  union bpf_attr attr = {
      .map_fd = (__u32)g_devPinMap,
      .key = (uint64_t)(uintptr_t)&key,
      .value = (uint64_t)(uintptr_t)&emptyDev,
      .flags = BPF_ANY,
  };
  int res = (int)syscall(SYS_bpf, BPF_MAP_UPDATE_ELEM, &attr, sizeof(attr));
  if (res == 0) {
    g_syncInfor[syncIndex].devID = 0;
    g_syncInfor[syncIndex].index = 0;
  }
  return res;
}

int initBPF(const char *processPath, int serverID, const char *pingMapPath, HandleEvent eventHandler) {
  libbpf_set_print(logBpfMessage);

  // 初始化pin map
  if (pingMapPath == NULL || processPath == NULL) {
    return -1;
  }
  skel = syncPro_bpf__open();
  if (skel == NULL) {
    LOG_ERROR("syncPro_bpf__open fail");
    return -1;
  }

  int res = bpf_program__set_expected_attach_type(
      skel->progs.KVModOpr,
      BPF_TRACE_UPROBE_MULTI);

  if (res != 0) {
    LOG_ERROR("set KVModOpr attach type failed: %s",
            strerror(-res));
    return -1;
  }

  res = bpf_map__set_pin_path(skel->maps.slave_info, pingMapPath);
  if (res != 0) {
    LOG_ERROR("set pin path fail");
    return -1;
  }

  res = syncPro_bpf__load(skel);
  if (res != 0) {
    LOG_ERROR("syncPro_bpf__load fail");
    return -1;
  }

  g_devPinMap = bpf_map__fd(skel->maps.slave_info);

  handleEvent = eventHandler;
  // struct rlimit rlim_new = {
  //     .rlim_cur = RLIM_INFINITY,
  //     .rlim_max = RLIM_INFINITY,
  // };

  // if (setrlimit(RLIMIT_MEMLOCK, &rlim_new)) {
  //   fprintf(stderr, "WARN: setrlimit RLIMIT_MEMLOCK failed (non-fatal): %s\n",
  //           strerror(errno));
  // }

  // LIBBPF_OPTS(bpf_uprobe_opts, uprobe_opts, .func_name = "kvModOpr",
  //             .retprobe = false, );

  // skel->links.KVModOpr = bpf_program__attach_uprobe_opts(
  //     skel->progs.KVModOpr,
  //     serverID,
  //     processPath,
  //     0,
  //     &uprobe_opts);

  const char *syms[] = {
      "kvModOpr",
  };

  LIBBPF_OPTS(bpf_uprobe_multi_opts, uprobe_opts,
              .syms = syms,
              .cnt = sizeof(syms) / sizeof(syms[0]), );

  // 挂载接口
  skel->links.KVModOpr = bpf_program__attach_uprobe_multi(
      skel->progs.KVModOpr,
      serverID,
      processPath,
      NULL,
      &uprobe_opts);

  long err = libbpf_get_error(skel->links.KVModOpr);
  if (err != 0) {
    skel->links.KVModOpr = NULL;
    LOG_ERROR("attach KVModOpr uprobe failed: %s",
            strerror((int)-err));
    return -1;
  }
  rb = ring_buffer__new(bpf_map__fd(skel->maps.events), handleEvent, NULL, NULL);

  if (!rb) {
    LOG_ERROR("Failed to create ring buffer");
    syncPro_bpf__destroy(skel);
    return -1;
  }
  g_syncInfor = calloc(SyncSlaveDevSize, sizeof(SyncInfor));
  if (g_syncInfor == NULL) {
    LOG_ERROR("Failed to create sync device index");
    syncPro_bpf__destroy(skel);
    skel = NULL;
    return -1;
  }
  LOG_INFO("init succeed");
  return 0;
}

void destroyBPF() {
  if (rb != NULL)
    ring_buffer__free(rb);

  if (skel != NULL) {
    int err = bpf_map__unpin(skel->maps.slave_info, NULL);
    if (err != 0 && err != -ENOENT) {
      LOG_ERROR("Failed to unpin slave_info map: %s",
              strerror(-err));
    }
    syncPro_bpf__destroy(skel);
  }

  if (g_syncInfor != NULL) {
    free(g_syncInfor);
    g_syncInfor = NULL;
  }
}

void doBPFRingPoll(volatile sig_atomic_t *stopFlag, atomic_bool *stop) {
  if (skel == NULL || rb == NULL)
    return;

  int err = 0;
  while (!(*stopFlag)
         && !atomic_load_explicit(stop, memory_order_acquire)) {
    err = ring_buffer__poll(rb, 10);
    if (err < 0
        && err != -EINTR) {
      LOG_ERROR("Loop fail: %d", err);
      break;
    }
  }
}
