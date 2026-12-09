#!/usr/bin/env bash
set -euo pipefail

# End-to-end verification of git-mq's Firecracker microVM + AF_VSOCK executor +
# RBE ActionCache proxy against real Linux KVM (/dev/kvm).
#
# Runs 4 live checks using real `git mq submit` + `git mq drain --once`:
#   1. Normal commit: snapshot restore, git patch without .git, no eth0, entropy reseed, BEP pass
#   2. Cache-poisoning guard: ActionCache/UpdateActionResult blocked on vsock proxy; GetActionResult passes
#   3. Zero cross-batch leakage: memory (/tmp) and CoW disk (/workspace) markers absent in next VM
#   4. Failing commit: BEP failed target harvested over vsock -> clean quarantine

if [ "$(uname -s)" != "Linux" ]; then
  echo "error: scripts/test-firecracker-kvm.sh requires Linux with /dev/kvm" >&2
  exit 1
fi
if [ ! -e /dev/kvm ]; then
  echo "error: /dev/kvm not found (nested virt or bare-metal KVM required)" >&2
  exit 1
fi
if [ ! -r /dev/kvm ] || [ ! -w /dev/kvm ]; then
  if command -v sudo >/dev/null 2>&1; then
    sudo chmod 666 /dev/kvm || true
  fi
fi
if [ ! -r /dev/kvm ] || [ ! -w /dev/kvm ]; then
  echo "error: /dev/kvm is not readable/writable by $(id -un)" >&2
  exit 1
fi

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ARCH="$(uname -m)"
case "$ARCH" in
  aarch64|arm64)
    ARCH="aarch64"
    ALPINE_ARCH="aarch64"
    MUSL_TARGET="aarch64-unknown-linux-musl"
    ;;
  x86_64)
    ARCH="x86_64"
    ALPINE_ARCH="x86_64"
    MUSL_TARGET="x86_64-unknown-linux-musl"
    ;;
  *)
    echo "error: unsupported arch $ARCH" >&2
    exit 1
    ;;
esac

FC_VERSION="v1.10.1"
ASSETS_DIR="${MQ_FC_ASSETS_DIR:-/tmp/mq-fc-assets}"
WORK_DIR="$(mktemp -d /tmp/mq-fc-e2e.XXXXXX)"
FC_RUNTIME_DIR="/tmp/git-mq-fc"
RBE_PID=""
BUILDER_PID=""

cleanup() {
  local rc=$?
  [ -n "$RBE_PID" ] && kill "$RBE_PID" 2>/dev/null || true
  [ -n "$BUILDER_PID" ] && kill "$BUILDER_PID" 2>/dev/null || true
  sudo rm -rf "$WORK_DIR" "$FC_RUNTIME_DIR" 2>/dev/null || rm -rf "$WORK_DIR" "$FC_RUNTIME_DIR" 2>/dev/null || true
  exit "$rc"
}
trap cleanup EXIT

mkdir -p "$ASSETS_DIR" "$WORK_DIR" "$FC_RUNTIME_DIR"

echo "==> [1/6] Building git-mq (host) and static mq-guest-agent ($MUSL_TARGET)"
cd "$REPO_ROOT"
cargo build --release --bin git-mq
GIT_MQ_BIN="$REPO_ROOT/target/release/git-mq"
if [ ! -x "$GIT_MQ_BIN" ] && [ -n "${CARGO_TARGET_DIR:-}" ]; then
  GIT_MQ_BIN="$CARGO_TARGET_DIR/release/git-mq"
fi

if rustup target list --installed | grep -qx "$MUSL_TARGET"; then
  CC_ENV=""
  if command -v musl-gcc >/dev/null 2>&1; then
    CC_ENV="musl-gcc"
  fi
  if [ -n "$CC_ENV" ]; then
    env "CC_${MUSL_TARGET//-/_}=$CC_ENV" cargo build --release --target "$MUSL_TARGET" --bin mq-guest-agent
  else
    cargo build --release --target "$MUSL_TARGET" --bin mq-guest-agent
  fi
  TARGET_BASE="${CARGO_TARGET_DIR:-$REPO_ROOT/target}"
  GUEST_AGENT_BIN="$TARGET_BASE/$MUSL_TARGET/release/mq-guest-agent"
else
  echo "error: rustup target '$MUSL_TARGET' not installed; run: rustup target add $MUSL_TARGET" >&2
  exit 1
fi

echo "==> [2/6] Fetching Firecracker $FC_VERSION and CI vmlinux kernel ($ARCH)"
FC_BIN="$ASSETS_DIR/firecracker"
if [ ! -x "$FC_BIN" ]; then
  FC_TGZ="$ASSETS_DIR/firecracker-${FC_VERSION}-${ARCH}.tgz"
  curl -fsSL "https://github.com/firecracker-microvm/firecracker/releases/download/${FC_VERSION}/firecracker-${FC_VERSION}-${ARCH}.tgz" -o "$FC_TGZ"
  tar -xzf "$FC_TGZ" -C "$ASSETS_DIR"
  cp "$ASSETS_DIR/release-${FC_VERSION}-${ARCH}/firecracker-${FC_VERSION}-${ARCH}" "$FC_BIN"
  chmod +x "$FC_BIN"
fi

KERNEL_BIN="$ASSETS_DIR/vmlinux-${ARCH}"
if [ ! -s "$KERNEL_BIN" ]; then
  KERNEL_URL="$(python3 - "$ARCH" <<'PY'
import sys, urllib.request, xml.etree.ElementTree as ET
arch = sys.argv[1]
ns = {"s3": "http://s3.amazonaws.com/doc/2006-03-01/"}
url = f"https://s3.amazonaws.com/spec.ccfc.min/?prefix=firecracker-ci/v1.10/{arch}/vmlinux-"
xml_data = urllib.request.urlopen(url, timeout=30).read()
root = ET.fromstring(xml_data)
keys = [
    el.text for el in root.findall(".//s3:Key", ns)
    if el.text and not el.text.endswith(".config") and "debug" not in el.text
]
keys.sort()
if not keys:
    raise SystemExit(f"no Firecracker CI kernel found at {url}")
print(f"https://s3.amazonaws.com/spec.ccfc.min/{keys[-1]}")
PY
)"
  echo "    downloading kernel: $KERNEL_URL"
  curl -fsSL "$KERNEL_URL" -o "$KERNEL_BIN"
fi

echo "==> [3/6] Building Alpine guest rootfs with git + iproute2 + python3 + /sbin/init=mq-guest-agent (NO .git)"
ALPINE_TAR="$ASSETS_DIR/alpine-minirootfs-3.21.3-${ALPINE_ARCH}.tar.gz"
if [ ! -s "$ALPINE_TAR" ]; then
  curl -fsSL "https://dl-cdn.alpinelinux.org/alpine/v3.21/releases/${ALPINE_ARCH}/alpine-minirootfs-3.21.3-${ALPINE_ARCH}.tar.gz" -o "$ALPINE_TAR"
fi

ROOTFS_TREE="$WORK_DIR/rootfs_tree"
mkdir -p "$ROOTFS_TREE"
tar -xzf "$ALPINE_TAR" -C "$ROOTFS_TREE"
cp /etc/resolv.conf "$ROOTFS_TREE/etc/resolv.conf"
sudo chroot "$ROOTFS_TREE" /sbin/apk add --no-cache git iproute2 python3 >/dev/null
rm -f "$ROOTFS_TREE/etc/resolv.conf"

rm -f "$ROOTFS_TREE/sbin/init"
cp "$GUEST_AGENT_BIN" "$ROOTFS_TREE/sbin/init"
chmod 755 "$ROOTFS_TREE/sbin/init"

mkdir -p "$ROOTFS_TREE/workspace" "$ROOTFS_TREE/proc" "$ROOTFS_TREE/sys" "$ROOTFS_TREE/dev" "$ROOTFS_TREE/tmp"
printf 'seed baseline\n' > "$ROOTFS_TREE/workspace/seed.txt"

ROOTFS_IMG="$FC_RUNTIME_DIR/root.ext4"
ROOTFS_BASE="$FC_RUNTIME_DIR/root.base.ext4"
/sbin/mke2fs -t ext4 -d "$ROOTFS_TREE" -F "$ROOTFS_IMG" 256M >/dev/null 2>&1 || mke2fs -t ext4 -d "$ROOTFS_TREE" -F "$ROOTFS_IMG" 256M >/dev/null 2>&1

echo "==> [4/6] Booting Firecracker builder microVM (NO eth0) and taking snapshot"
BUILDER_API="$WORK_DIR/builder-api.sock"
V_SOCK="$FC_RUNTIME_DIR/v.sock"
SNAP_PATH="$FC_RUNTIME_DIR/main.snap"
MEM_PATH="$FC_RUNTIME_DIR/main.mem"
rm -f "$BUILDER_API" "$V_SOCK"

if [ "$ARCH" = "aarch64" ]; then
  BOOT_ARGS="keep_bootcon console=ttyS0 reboot=k panic=1 pci=off init=/sbin/init"
else
  BOOT_ARGS="console=ttyS0 reboot=k panic=1 pci=off init=/sbin/init"
fi

cat > "$WORK_DIR/builder.json" <<JSON
{
  "boot-source": {
    "kernel_image_path": "$KERNEL_BIN",
    "boot_args": "$BOOT_ARGS"
  },
  "drives": [
    {
      "drive_id": "rootfs",
      "path_on_host": "$ROOTFS_IMG",
      "is_root_device": true,
      "is_read_only": false
    }
  ],
  "machine-config": {
    "vcpu_count": 2,
    "mem_size_mib": 512
  },
  "vsock": {
    "guest_cid": 3,
    "uds_path": "$V_SOCK"
  }
}
JSON

"$FC_BIN" --api-sock "$BUILDER_API" --config-file "$WORK_DIR/builder.json" >"$WORK_DIR/fc-boot.log" 2>&1 &
BUILDER_PID=$!

# Wait for guest mq-guest-agent inside Firecracker to accept AF_VSOCK port 5200, then run `sync`.
python3 - "$V_SOCK" "$WORK_DIR/fc-boot.log" <<'PY'
import json, socket, struct, sys, time

v_sock, log_path = sys.argv[1], sys.argv[2]
deadline = time.time() + 25.0
last_err = None
while time.time() < deadline:
    s = None
    try:
        s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        s.settimeout(2.0)
        s.connect(v_sock)
        s.sendall(b"CONNECT 5200\n")
        line = b""
        while not line.endswith(b"\n"):
            b = s.recv(1)
            if not b:
                raise RuntimeError("EOF during CONNECT")
            line += b
        if not line.startswith(b"OK "):
            raise RuntimeError(f"bad ack: {line!r}")
        req = {
            "schema_version": 1,
            "vm_id": "builder",
            "gate_name": "warmup",
            "cmd": "sync",
            "timeout_secs": 10,
            "workers": 1,
            "batch_number": 0,
            "verify_mode": "full",
            "verify_targets": [],
            "summary_env_key": "MQ_SUMMARY_JSON",
            "guest_workspace": "/workspace",
            "patch_diff": [],
            "wall_clock_unix_secs": int(time.time()),
        }
        payload = json.dumps(req).encode()
        s.sendall(struct.pack(">I", len(payload)) + payload)
        hdr = s.recv(4)
        (n,) = struct.unpack(">I", hdr)
        buf = bytearray()
        while len(buf) < n:
            chunk = s.recv(n - len(buf))
            if not chunk:
                raise RuntimeError("truncated warmup resp")
            buf.extend(chunk)
        resp = json.loads(bytes(buf))
        if resp.get("exit_code") != 0:
            raise RuntimeError(f"warmup sync failed: {resp}")
        print(f"    guest warmed & synced over AF_VSOCK ({line.decode().strip()})")
        sys.exit(0)
    except Exception as e:
        last_err = e
        time.sleep(0.2)
    finally:
        if s is not None:
            s.close()

try:
    tail = open(log_path).read()[-2000:]
except Exception:
    tail = ""
raise SystemExit(f"guest never became ready over AF_VSOCK: {last_err}\n--- boot log ---\n{tail}")
PY

curl -fsS --unix-socket "$BUILDER_API" -X PATCH "http://localhost/vm" \
  -H "Content-Type: application/json" -d '{"state":"Paused"}'
curl -fsS --unix-socket "$BUILDER_API" -X PUT "http://localhost/snapshot/create" \
  -H "Content-Type: application/json" \
  -d "{\"snapshot_type\":\"Full\",\"snapshot_path\":\"$SNAP_PATH\",\"mem_file_path\":\"$MEM_PATH\"}"

cp --reflink=auto "$ROOTFS_IMG" "$ROOTFS_BASE"
kill "$BUILDER_PID" 2>/dev/null || true
wait "$BUILDER_PID" 2>/dev/null || true
BUILDER_PID=""
rm -f "$BUILDER_API" "$V_SOCK"
echo "    snapshot ready: $SNAP_PATH ($(du -h "$MEM_PATH" | cut -f1) mem)"

echo "==> [5/6] Starting mock host RBE TCP upstream and setting up test repo"
RBE_PORT_FILE="$WORK_DIR/rbe.port"
RBE_HITS_LOG="$WORK_DIR/rbe-hits.log"
python3 - "$RBE_PORT_FILE" "$RBE_HITS_LOG" <<'PY' &
import socket, sys

port_file, log_file = sys.argv[1], sys.argv[2]
srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
srv.bind(("127.0.0.1", 0))
srv.listen(32)
with open(port_file, "w") as f:
    f.write(str(srv.getsockname()[1]))

while True:
    conn, _ = srv.accept()
    data = b""
    conn.settimeout(2.0)
    while True:
        try:
            chunk = conn.recv(4096)
        except socket.timeout:
            break
        if not chunk:
            break
        data += chunk
        if b"\r\n\r\n" in data:
            break
    with open(log_file, "a") as lf:
        lf.write(data.decode("utf-8", "replace").replace("\r", "").replace("\n", " ") + "\n")
    if b"ActionCache/UpdateActionResult" in data:
        conn.sendall(b"POISONED")
    else:
        conn.sendall(b"UPSTREAM_READ_OK")
    conn.close()
PY
RBE_PID=$!
while [ ! -s "$RBE_PORT_FILE" ]; do sleep 0.05; done
RBE_PORT="$(cat "$RBE_PORT_FILE")"

BARE_REPO="$WORK_DIR/origin.git"
DEV_REPO="$WORK_DIR/dev"
git init --bare "$BARE_REPO" >/dev/null
git clone "$BARE_REPO" "$DEV_REPO" >/dev/null 2>&1
cd "$DEV_REPO"
git config user.name "Firecracker Test"
git config user.email "fc-test@example.com"

cat > mock_impact.sh <<'SH'
#!/usr/bin/env sh
set -eu
python3 -c '
import json, sys
req = json.load(sys.stdin)
res = {}
for ch in req["changes"]:
    cid = ch["id"]
    paths = ch["paths"]
    if any(p.startswith("bad/") for p in paths):
        res[cid] = {"mode": "scoped", "affected": ["//bad:bad_test"], "verify": ["//bad:bad_test"]}
    else:
        res[cid] = {"mode": "scoped", "affected": ["//app:ok_test"], "verify": ["//app:ok_test"]}
print(json.dumps({"schema_version": 1, "results": res}))
'
SH
chmod +x mock_impact.sh

cat > .mq.toml <<TOML
[queue]
remote = "origin"
target_branch = "main"
batch_size = 4

[impact]
cmd = "sh ./mock_impact.sh"

[executor]
kind = "firecracker_vsock"

[executor.firecracker]
firecracker_bin = "$FC_BIN"
snapshot_path = "$SNAP_PATH"
mem_file_path = "$MEM_PATH"
snapshot_vsock_uds_path = "$V_SOCK"
snapshot_rootfs_path = "$ROOTFS_IMG"
rootfs_base_path = "$ROOTFS_BASE"
cow_clone_cmd = "cp --reflink=auto {base} {dest}"
rbe_upstream_addr = "127.0.0.1:$RBE_PORT"
speculative_ac_policy = "block"
control_port = 5200
rbe_proxy_port = 5201
reseed_entropy = true
guest_workspace = "/workspace"
connect_timeout_secs = 15

[[gates]]
name = "verify"
run = 'for s in /workspace/checks/*.sh; do [ -f "\$s" ] && sh "\$s"; done'
scope = "impact"
summary_format = "bazel_bep"
TOML

printf 'seed baseline\n' > seed.txt
git checkout -b main >/dev/null 2>&1 || git branch -M main
git add .mq.toml mock_impact.sh seed.txt
git commit -m "initial main" >/dev/null
git push -u origin main >/dev/null 2>&1

submit_and_drain() {
  local branch="$1"
  git checkout -b "$branch" origin/main >/dev/null 2>&1
  shift
  "$@"
  git add -A
  git commit -m "$branch" >/dev/null
  "$GIT_MQ_BIN" --json submit --branch "$branch" --name "$branch" >/dev/null
  git checkout main >/dev/null 2>&1
  "$GIT_MQ_BIN" --json drain --once
}

assert_landed() {
  local json="$1"
  local label="$2"
  if ! python3 -c 'import json,sys; d=json.loads(sys.argv[1]); assert len(d["landed"])==1, d' "$json" 2>/dev/null; then
    echo "error: $label failed to land: $json" >&2
    "$GIT_MQ_BIN" failures --latest >&2 || true
    cat .git/mq/current.log >&2 || true
    exit 1
  fi
}

echo "==> [6/6] Running 4 live Firecracker KVM + red-team checks"

# Check 1: Clean guest environment, no .git, no eth0, entropy seed, write leak markers.
RES1="$(submit_and_drain check1-hygiene bash -c '
  mkdir -p checks
  cat > checks/01.sh <<'\''EOF'\''
#!/usr/bin/env sh
set -eux
test ! -e /workspace/.git
! ip link show eth0 >/dev/null 2>&1
test -n "${MQ_GUEST_ENTROPY_SEED:-}"
grep -q "ok1" /workspace/hello.txt
touch /tmp/leak_marker /workspace/disk_leak_marker
printf '\''{"id":{"testSummary":{"label":"//app:ok_test"}},"testSummary":{"overallStatus":"PASSED"}}\n'\'' > "$MQ_SUMMARY_JSON"
EOF
  printf "ok1\n" > hello.txt
')"
assert_landed "$RES1" "check1-hygiene"
echo "    [PASS 1/4] Normal PR restored snapshot, verified no .git/no eth0/entropy reseed, landed"

# Check 2: Cache poisoning guard across real kernel AF_VSOCK -> RbeVsockProxy.
RES2="$(submit_and_drain check2-rbe-proxy bash -c '
  mkdir -p checks
  cat > checks/02.sh <<'\''EOF'\''
#!/usr/bin/env sh
set -eu
python3 - "$MQ_RBE_PROXY_ADDR" <<'\''PY'\''
import socket, sys
host, port_s = sys.argv[1].rsplit(":", 1)
port = int(port_s)

# 1. Poison attempt must be dropped by RbeVsockProxy (zero bytes back).
s1 = socket.create_connection((host, port), timeout=5.0)
s1.sendall(b"POST /build.bazel.remote.execution.v2.ActionCache/UpdateActionResult HTTP/2\r\n\r\n")
s1.shutdown(socket.SHUT_WR)
r1 = s1.recv(1024)
s1.close()
assert r1 == b"", f"expected blocked write, got {r1!r}"

# 2. Read must reach upstream cleanly.
s2 = socket.create_connection((host, port), timeout=5.0)
s2.sendall(b"POST /build.bazel.remote.execution.v2.ActionCache/GetActionResult HTTP/2\r\n\r\n")
s2.shutdown(socket.SHUT_WR)
r2 = s2.recv(1024)
s2.close()
assert r2 == b"UPSTREAM_READ_OK", f"expected UPSTREAM_READ_OK, got {r2!r}"
PY
printf '\''{"id":{"testSummary":{"label":"//app:ok_test"}},"testSummary":{"overallStatus":"PASSED"}}\n'\'' > "$MQ_SUMMARY_JSON"
EOF
')"
assert_landed "$RES2" "check2-rbe-proxy"
if grep -q "UpdateActionResult" "$RBE_HITS_LOG"; then
  echo "error: UpdateActionResult leaked upstream!" >&2
  cat "$RBE_HITS_LOG" >&2
  exit 1
fi
grep -q "GetActionResult" "$RBE_HITS_LOG"
echo "    [PASS 2/4] RbeVsockProxy blocked speculative UpdateActionResult & allowed GetActionResult"

# Check 3: Cross-batch CoW + memory snapshot isolation (check1 leak markers must NOT exist).
RES3="$(submit_and_drain check3-isolation bash -c '
  mkdir -p checks
  cat > checks/03.sh <<'\''EOF'\''
#!/usr/bin/env sh
set -eu
test ! -e /tmp/leak_marker
test ! -e /workspace/disk_leak_marker
test ! -e /workspace/checks/01.sh
printf '\''{"id":{"testSummary":{"label":"//app:ok_test"}},"testSummary":{"overallStatus":"PASSED"}}\n'\'' > "$MQ_SUMMARY_JSON"
EOF
')"
assert_landed "$RES3" "check3-isolation"
echo "    [PASS 3/4] CoW disk + fresh snapshot isolation verified (zero cross-batch leakage)"

# Check 4: Failing commit harvests Bazel BEP failure over AF_VSOCK and quarantines cleanly.
RES4="$(submit_and_drain check4-bep-fail bash -c '
  mkdir -p bad checks
  printf "boom\n" > bad/fail.txt
  cat > checks/04.sh <<'\''EOF'\''
#!/usr/bin/env sh
set -eu
if [ -f /workspace/bad/fail.txt ]; then
  printf '\''{"id":{"testSummary":{"label":"//bad:bad_test"}},"testSummary":{"overallStatus":"FAILED"}}\n'\'' > "$MQ_SUMMARY_JSON"
  exit 1
fi
EOF
')"
python3 -c 'import json,sys; d=json.loads(sys.argv[1]); assert len(d["quarantined"])==1, d' "$RES4"
FAIL_CARD="$("$GIT_MQ_BIN" --json failures --latest)"
python3 -c 'import json,sys; d=json.loads(sys.argv[1]); assert "//bad:bad_test" in d["summary"], d' "$FAIL_CARD"
echo "    [PASS 4/4] BEP failure harvested over AF_VSOCK -> clean quarantine (//bad:bad_test)"

"$GIT_MQ_BIN" stats
echo "ALL 4 FIRECRACKER KVM E2E CHECKS PASSED"
