#include "../include/vmlinux.h"
#include "../include/syncCommand.h"
#include <bpf/bpf_core_read.h>
#include <bpf/bpf_helpers.h>
#include <bpf/bpf_tracing.h>

#define MAX_EVENT_SIZE 2 * 1024 * 1024

struct
{
  __uint(type, BPF_MAP_TYPE_RINGBUF);
  __uint(max_entries, MAX_EVENT_SIZE); // 2Mb
} events SEC(".maps");

struct
{
  __uint(type, BPF_MAP_TYPE_PERCPU_ARRAY);
  __uint(max_entries, 1);
  __type(key, u32);
  __type(value, char[0x3FFF]); // 2^14 16383
} scratch_map SEC(".maps");

struct {
  __uint(type, BPF_MAP_TYPE_ARRAY);
  __uint(max_entries, SyncSlaveDevSize); // = SlaveDevSize
  __type(key, __u32);
  __type(value, SyncSlaveDev);
} slave_info SEC(".maps") __attribute__((used));

typedef struct CharP {
  char *buffer;
  size_t length;
} CharP;
SEC("uprobe/kvModOpr")
int BPF_UPROBE(KVModOpr, int opr, CharP *key, CharP *value) {
  if (opr != 1 && opr != 3)
    return 0;

  u32 keyE = 0;
  char *dataP = bpf_map_lookup_elem(&scratch_map, &keyE);
  if (dataP == NULL)
    return 0;

  SyncEvent *hdr = (SyncEvent *)dataP;
  hdr->type = opr;

  // 将目标身份固定在事件产生时，避免消费队列期间才看到 state=2 而漏投递。
  int hasTarget = 0;
#pragma unroll
  for (int i = 0; i < SyncSlaveDevSize; i++) {
    __u32 index = i;
    SyncSlaveDev *dev = bpf_map_lookup_elem(&slave_info, &index);
    int devId = dev != NULL && dev->state == 2 ? dev->devId : 0;
    hdr->targetDevId[i] = devId;
    if (devId > 0)
      hasTarget = 1;
  }
  if (!hasTarget)
    return 0;

  // char* dataPEnd = (char*)dataP + EventSize;
  size_t keyLen = 0;
  size_t valueLen = 0;

  if (bpf_probe_read_user(&keyLen, sizeof(keyLen), &key->length))
    return 0;

  if (opr == 1) {
    if (bpf_probe_read_user(&valueLen, sizeof(valueLen), &value->length))
      return 0;
    int usable = 1; // 为0则需要转旁路

    if (keyLen > MaxKeyLen)
      keyLen = MaxKeyLen;

    size_t freeLen = EventSize - sizeof(SyncEvent);

    size_t surplusLen = freeLen - keyLen;
    if (valueLen > surplusLen) {
      usable = 0;
      valueLen = surplusLen;
    }

    // 限制范围
    keyLen &= 0xFFF;
    valueLen &= 0x1FFF;

    hdr->keyLen = keyLen;

    char *keyDes = dataP + sizeof(SyncEvent);
    char *valueDes = keyDes + (keyLen & 0xFFF);

    char *keyBuffer = NULL;
    if (bpf_probe_read_user(&keyBuffer, sizeof(keyBuffer), &key->buffer) == 0 && keyLen > 0)
      bpf_probe_read_user(keyDes, keyLen & 0xFFF, keyBuffer);

    if (usable == 0) {
      hdr->valueLen = VALUE_OVERSIZED_FLAG;
    } else {
      hdr->valueLen = valueLen;
      char *valueBuffer = NULL;
      if (bpf_probe_read_user(&valueBuffer, sizeof(valueBuffer), &value->buffer) == 0 && valueLen > 0)
        bpf_probe_read_user(valueDes, valueLen & 0x1FFF, valueBuffer);
    }

    size_t usedSize = sizeof(SyncEvent) + keyLen;
    if (usable)
      usedSize += valueLen;

    usedSize &= 0x3FFF;

    // 直接将组装好的暂存区数据，按精准大小推入 RingBuffer
    bpf_ringbuf_output(&events, dataP, usedSize, 0);
  } else if (opr == 3) // DEL 操作
  {
    keyLen &= 0xFFF;

    if (keyLen > MaxKeyLen)
      keyLen = MaxKeyLen;

    hdr->keyLen = keyLen;
    hdr->valueLen = 0;

    char *keyDes = dataP + sizeof(SyncEvent);

    char *keyBuffer = NULL;
    if (bpf_probe_read_user(&keyBuffer, sizeof(keyBuffer),
                            &key->buffer)
            == 0
        && keyLen > 0) {
      bpf_probe_read_user(keyDes, keyLen, keyBuffer);
    }

    size_t usedSize = sizeof(SyncEvent) + keyLen;
    bpf_ringbuf_output(&events, dataP, usedSize, 0);
  }

  return 0;
}
char LICENSE[] SEC("license") = "GPL";
