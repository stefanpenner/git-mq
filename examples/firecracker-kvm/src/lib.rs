//! Reference Firecracker microVM + `AF_VSOCK` sandboxed executor for `git-mq`.

pub mod config;
pub mod executor;
pub mod guest;
pub mod protocol;

#[cfg(unix)]
pub mod proxy;
#[cfg(unix)]
pub mod vm;
#[cfg(unix)]
pub mod vsock;

pub use config::{AcWritePolicy, FirecrackerConfig};
pub use executor::{execute_executor_request_v1, FirecrackerVsockExecutor};
pub use guest::execute_guest_control_request;
pub use protocol::{
    payload_contains_ac_update, read_framed_json, write_framed_json, VsockControlRequest,
    VsockControlResponse, MAX_FRAME_BYTES,
};

#[cfg(unix)]
pub use proxy::RbeVsockProxy;
#[cfg(unix)]
pub use vm::{firecracker_put_unix, prepare_vm, FirecrackerVmGuard};
#[cfg(unix)]
pub use vsock::connect_firecracker_vsock;
