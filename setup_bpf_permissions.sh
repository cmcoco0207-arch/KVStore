#!/usr/bin/env bash
set -euo pipefail

project_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
sync_bins=()

for build_type in debug release; do
    sync_bin="${project_dir}/bin/${build_type}/kvstore_sync"
    if [[ -f "$sync_bin" && -x "$sync_bin" ]]; then
        sync_bins+=("$sync_bin")
    fi
done

if (( ${#sync_bins[@]} == 0 )); then
    printf '找不到 Debug 或 Release 版 kvstore_sync，请先编译。\n' >&2
    exit 1
fi

setcap_cmd=(setcap)
if (( EUID != 0 )); then
    setcap_cmd=(sudo setcap)
fi

for sync_bin in "${sync_bins[@]}"; do
    "${setcap_cmd[@]}" cap_bpf,cap_perfmon,cap_sys_ptrace=ep "$sync_bin"
    printf '已为 %s 设置 BPF 权限。\n' "$sync_bin"
done
