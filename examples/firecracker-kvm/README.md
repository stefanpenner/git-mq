# Firecracker KVM Sandbox Example (`git-mq-firecracker`)

Reference [`[executor] kind = "cmd"`](../../README.md#sandboxed-execution-executor) integration that runs every `git-mq` speculative batch and bisect split inside a fresh copy-on-write Firecracker MicroVM over host-local `AF_VSOCK`.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../../docs/firecracker-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="../../docs/firecracker-light.svg">
  <img alt="Single Linux KVM merge-queue host running git-mq drain with ephemeral Firecracker MicroVMs and a read-only vsock proxy" src="../../docs/firecracker-light.svg" width="1060">
</picture>

## Layout

| Path | Purpose |
|---|---|
| [`src/config.rs`](src/config.rs) | `FirecrackerConfig` & `AcWritePolicy` TOML parser/validator |
| [`src/protocol.rs`](src/protocol.rs) | Length-prefixed JSON `AF_VSOCK` framing & AC-write inspection |
| [`src/guest.rs`](src/guest.rs) | `.git`-free guest patch apply, `MQ_*` env setup, gate runner |
| [`src/vsock.rs`](src/vsock.rs) | Firecracker UDS `CONNECT <port>` handshake with snapshot retries |
| [`src/proxy.rs`](src/proxy.rs) | Host-side `RbeVsockProxy` blocking speculative `ActionCache/UpdateActionResult` |
| [`src/vm.rs`](src/vm.rs) | Snapshot restore (`/snapshot/load`), `cow_clone_cmd`, RAII VM teardown |
| [`src/executor.rs`](src/executor.rs) | `FirecrackerVsockExecutor` & `ExecutorRequestV1` -> `ExecutorResponseV1` adapter |
| [`src/bin/mq_fc_executor.rs`](src/bin/mq_fc_executor.rs) | Host CLI invoked by `[executor] kind = "cmd"` |
| [`src/bin/mq_guest_agent.rs`](src/bin/mq_guest_agent.rs) | Linux guest `/sbin/init` `AF_VSOCK` daemon + `127.0.0.1` RBE bridge |
| [`firecracker.example.toml`](firecracker.example.toml) | Annotated sample `firecracker.toml` |
| [`scripts/test-firecracker-kvm.sh`](scripts/test-firecracker-kvm.sh) | Live `/dev/kvm` 4-check E2E harness (snapshot, proxy block, isolation, BEP) |

## Usage

1. Copy [`firecracker.example.toml`](firecracker.example.toml) to `firecracker.toml` and point `.mq.toml` at `mq-fc-executor`:

```toml
[executor]
kind = "cmd"
cmd = "mq-fc-executor --config firecracker.toml"
```

2. Run unit and end-to-end mock-vsock integration tests:

```sh
cargo test -p git-mq-firecracker
```

3. On a Linux `/dev/kvm` host (with `musl` target + `mke2fs`), run the live KVM E2E suite:

```sh
./examples/firecracker-kvm/scripts/test-firecracker-kvm.sh
```
