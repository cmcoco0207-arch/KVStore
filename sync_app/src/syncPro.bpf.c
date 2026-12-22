#include "../include/vmlinux.h"
#include "../include/syncCommand.h"
#include <bpf/bpf_helpers.h>
#include <bpf/bpf_tracing.h>

struct {
  __uint(type, BPF_MAP_TYPE_RINGBUF);
  __uint(max_entries, 2 * 1024 * 1024);
} events SEC(".maps");

struct {
  __uint(type, BPF_MAP_TYPE_PERCPU_ARRAY);
  __uint(max_entries, 1);
  __type(key, __u32);
  __type(value, char[16384]);
} scratch_map SEC(".maps");

// 单个实例一条链路。一旦漏掉事件，用户态必须结束本次复制。
int captureFailed;

typedef struct CharP {
  char *buffer;
  unsigned long length;
} CharP;

SEC("uprobe/kvModOpr")
int BPF_UPROBE(KVModOpr, int opr, CharP *key, CharP *value) {
  if (opr != 1 && opr != 3)
    return 0;
  __u32 zero = 0;
  char *data = bpf_map_lookup_elem(&scratch_map, &zero);
  CharP k, v;
  if (!data || bpf_probe_read_user(&k, sizeof(k), key) || k.length > MaxKeyLen)
    goto lost;

  SyncEvent *event = (SyncEvent *)data;
  event->type = opr;
  event->keyLen = k.length;
  event->valueLen = 0;
  unsigned int used = sizeof(*event) + k.length;
  if (k.length && bpf_probe_read_user(data + sizeof(*event), k.length, k.buffer))
    goto lost;
  if (opr == 1) {
    if (bpf_probe_read_user(&v, sizeof(v), value))
      goto lost;
    if (v.length > EventSize - used) {
      event->valueLen = VALUE_OVERSIZED_FLAG;
    } else {
      event->valueLen = v.length;
      if (v.length && bpf_probe_read_user(data + used, v.length & 8191, v.buffer))
        goto lost;
      used += v.length;
    }
  }
  if (bpf_ringbuf_output(&events, data, used & 16383, 0) == 0)
    return 0;
lost:
  captureFailed = 1;
  return 0;
}
char LICENSE[] SEC("license") = "GPL";
