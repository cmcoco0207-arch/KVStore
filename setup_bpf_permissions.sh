#!/usr/bin/env bash
set -euo pipefail

project_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
run_user="${SUDO_USER:-$(id -un)}"
sync_bins=()

for build_type in debug release; do
    sync_bin="${project_dir}/bin/${build_type}/kvstore_sync"
    if [[ -x "$sync_bin" ]]; then
        sync_bins+=("$sync_bin")
    fi
done

if (( ${#sync_bins[@]} == 0 )); then
    printf '找不到 Debug 或 Release 版 kvstore_sync，请先编译。\n' >&2
    exit 1
fi

if [[ "$run_user" == root ]]; then
    printf '请用将要运行 KVStore 的普通用户执行此脚本（可由脚本调用 sudo）。\n' >&2
    exit 1
fi

if [[ "$(findmnt -n -o FSTYPE --target /sys/fs/bpf 2>/dev/null || true)" != bpf ]]; then
    printf '/sys/fs/bpf 尚未挂载 bpffs，请先执行 sudo mount -t bpf bpf /sys/fs/bpf。\n' >&2
    exit 1
fi

run_group="$(id -gn "$run_user")"

sudo mkdir -p /sys/fs/bpf/kvstore
sudo chmod 711 /sys/fs/bpf
sudo chown "$run_user:$run_group" /sys/fs/bpf/kvstore

for sync_bin in "${sync_bins[@]}"; do
    sudo setcap cap_bpf,cap_perfmon,cap_sys_ptrace=ep "$sync_bin"
    printf '已为 %s 设置 BPF 权限。\n' "$sync_bin"
done

printf '/sys/fs/bpf/kvstore 归 %s:%s 所有。\n' "$run_user" "$run_group"
