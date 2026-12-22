#include "hookCmd.h"
#include "sync.h"
#include "syncPro.skel.h"
#include "kvlog.h"
#include <errno.h>
#include <stdio.h>

static struct syncPro_bpf *skel;
static struct ring_buffer *ring;

int initBPF(pid_t pid, int (*callback)(void *, void *, size_t)) {
  char path[64];
  snprintf(path, sizeof(path), "/proc/%d/exe", pid);
  skel = syncPro_bpf__open();
  if (!skel || bpf_program__set_expected_attach_type(skel->progs.KVModOpr, BPF_TRACE_UPROBE_MULTI) ||
      syncPro_bpf__load(skel))
    return SYNC_BPF;
  ring = ring_buffer__new(bpf_map__fd(skel->maps.events), callback, NULL, NULL);
  if (!ring)
    return SYNC_BPF;

  const char *symbols[] = {"kvModOpr"};
  LIBBPF_OPTS(bpf_uprobe_multi_opts, opts, .syms = symbols, .cnt = 1);
  skel->links.KVModOpr = bpf_program__attach_uprobe_multi(skel->progs.KVModOpr, pid, path, NULL, &opts);
  long err = libbpf_get_error(skel->links.KVModOpr);
  if (err) {
    skel->links.KVModOpr = NULL;
    LOG_ERROR("attach kvModOpr failed pid=%d error=%ld", pid, err);
    return SYNC_BPF;
  }
  return SYNC_OK;
}

int pollCapture(void) {
  int rc = ring_buffer__poll(ring, 50);
  if (rc == -ENOMEM)
    return SYNC_MEMORY;
  if (__atomic_load_n(&skel->bss->captureFailed, __ATOMIC_ACQUIRE) ||
      (rc < 0 && rc != -EINTR))
    return SYNC_CAPTURE;
  return SYNC_OK;
}

void destroyBPF(void) {
  ring_buffer__free(ring);
  syncPro_bpf__destroy(skel);
}
