#!/usr/bin/env bash
# Provision a fresh Linux VPS as a Zeno reference benchmark host. Run as root on the server.
#
#   GO_VERSION=1.23.12 ./provision.sh
#
# Installs the pinned Go toolchain under /usr/local/go, the build tools the executor needs,
# and the measurement tools the run script reads. Idempotent: re-running updates nothing that
# already matches. Writes the hardware record to /opt/zeno-bench/hardware.txt.
set -euo pipefail

GO_VERSION="${GO_VERSION:-1.23.12}"     # matches the toolchain the shipped executor binaries use
WORK="${WORK:-/opt/zeno-bench}"
ARCH="$(uname -m)"; case "$ARCH" in x86_64) GOARCH=amd64 ;; aarch64) GOARCH=arm64 ;; *) echo "unsupported arch $ARCH"; exit 1 ;; esac

log() { printf '\n== %s\n' "$*"; }

log "packages"
if command -v apt-get >/dev/null; then
  export DEBIAN_FRONTEND=noninteractive
  apt-get update -qq
  apt-get install -y -qq git curl ca-certificates build-essential rsync sysstat procps util-linux dmidecode python3 >/dev/null
elif command -v dnf >/dev/null; then
  dnf install -y -q git curl ca-certificates gcc make rsync sysstat procps-ng util-linux dmidecode python3
else
  echo "no apt-get or dnf; install git curl gcc make rsync sysstat manually"; exit 1
fi

log "go ${GO_VERSION}"
if [ "$(/usr/local/go/bin/go version 2>/dev/null | awk '{print $3}')" != "go${GO_VERSION}" ]; then
  curl -fsSL "https://go.dev/dl/go${GO_VERSION}.linux-${GOARCH}.tar.gz" -o /tmp/go.tgz
  rm -rf /usr/local/go && tar -C /usr/local -xzf /tmp/go.tgz && rm -f /tmp/go.tgz
fi
grep -q '/usr/local/go/bin' /etc/profile.d/go.sh 2>/dev/null || echo 'export PATH=$PATH:/usr/local/go/bin' > /etc/profile.d/go.sh
export PATH=$PATH:/usr/local/go/bin
go version

log "hardware record"
mkdir -p "$WORK"
{
  echo "date: $(date -u +%FT%TZ)"
  echo "hostname: $(hostname)"
  echo "kernel: $(uname -srmo)"
  . /etc/os-release 2>/dev/null && echo "os: ${PRETTY_NAME:-unknown}"
  echo "vcpus: $(nproc)"
  lscpu | grep -E 'Model name|Vendor ID|CPU MHz|CPU max MHz|Thread\(s\) per core|Core\(s\) per socket|Socket|Hypervisor|Virtualization|L2 cache|L3 cache|Flags' | sed 's/^/lscpu: /' | cut -c1-200
  echo "memory_total_kb: $(awk '/MemTotal/ {print $2}' /proc/meminfo)"
  echo "disk_root: $(df -h / | tail -1 | awk '{print $2" total, "$4" free, "$1}')"
  echo "sys_vendor: $(cat /sys/class/dmi/id/sys_vendor 2>/dev/null || echo n/a)"
  echo "product_name: $(cat /sys/class/dmi/id/product_name 2>/dev/null || echo n/a)"
  echo "cpu_steal_now: $(awk '/^cpu / {print $9}' /proc/stat) jiffies (cumulative)"
  echo "go: $(go version)"
  echo "provider_note: fill in — provider, instance type, dedicated or shared vCPU (ticket E2-29 §1)"
} | tee "$WORK/hardware.txt"

log "done; layout expected by run-reference.sh:"
echo "  $WORK/zeno/zeno-executor          (the executor at the commit to measure)"
echo "  $WORK/zenon-network/go-zenon      (the go-zenon the executor's go.mod replace points at)"
