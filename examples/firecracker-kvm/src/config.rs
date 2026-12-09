use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use std::fs;
use std::path::Path;

/// Action Cache write policy enforced by the host-side `vsock` proxy on guest RBE traffic.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AcWritePolicy {
    /// Block `ActionCache.UpdateActionResult` from speculative guest VMs.
    #[default]
    Block,
    /// Tag writes with an isolated speculative instance name.
    RewriteInstance,
    /// Allow writes upstream (recommended only for `TrustedMain`).
    Allow,
}

/// Firecracker microVM + UDS-bridged `AF_VSOCK` execution settings.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct FirecrackerConfig {
    pub firecracker_bin: String,
    pub jailer_bin: Option<String>,
    pub snapshot_path: String,
    pub mem_file_path: String,
    /// Exact vsock UDS path recorded inside `snapshot_path` when restoring without `jailer`.
    pub snapshot_vsock_uds_path: Option<String>,
    /// Exact rootfs block path recorded inside `snapshot_path` (destination for `cow_clone_cmd`).
    pub snapshot_rootfs_path: Option<String>,
    pub rootfs_base_path: Option<String>,
    pub cow_clone_cmd: Option<String>,
    pub runtime_dir: String,
    /// Existing Firecracker vsock UDS endpoint (when connecting to a pre-warmed VM/pool).
    pub vsock_uds_path: Option<String>,
    pub control_port: u32,
    pub rbe_proxy_port: u32,
    pub rbe_upstream_addr: Option<String>,
    pub speculative_ac_policy: AcWritePolicy,
    pub speculative_instance_name: String,
    pub reseed_entropy: bool,
    pub guest_workspace: String,
    pub connect_timeout_secs: u64,
}

impl Default for FirecrackerConfig {
    fn default() -> Self {
        Self {
            firecracker_bin: "firecracker".into(),
            jailer_bin: None,
            snapshot_path: String::new(),
            mem_file_path: String::new(),
            snapshot_vsock_uds_path: None,
            snapshot_rootfs_path: None,
            rootfs_base_path: None,
            cow_clone_cmd: None,
            runtime_dir: "/tmp/git-mq-fc".into(),
            vsock_uds_path: None,
            control_port: 5200,
            rbe_proxy_port: 5201,
            rbe_upstream_addr: None,
            speculative_ac_policy: AcWritePolicy::Block,
            speculative_instance_name: "mq-speculative".into(),
            reseed_entropy: true,
            guest_workspace: "/workspace".into(),
            connect_timeout_secs: 15,
        }
    }
}

#[derive(Debug, Deserialize)]
struct WrappedConfig {
    firecracker: FirecrackerConfig,
}

impl FirecrackerConfig {
    /// Load TOML configuration either as a top-level table or nested `[firecracker]`.
    pub fn from_toml_str(raw: &str) -> Result<Self> {
        if raw.contains("[firecracker]") {
            let wrapped: WrappedConfig = toml::from_str(raw)?;
            Ok(wrapped.firecracker)
        } else {
            Ok(toml::from_str(raw)?)
        }
    }

    /// Load and validate configuration from a TOML file on disk.
    pub fn load_from_file(path: &Path) -> Result<Self> {
        let raw = fs::read_to_string(path)
            .with_context(|| format!("failed reading Firecracker config {}", path.display()))?;
        let cfg = Self::from_toml_str(&raw)
            .with_context(|| format!("invalid Firecracker config TOML in {}", path.display()))?;
        cfg.validate()?;
        Ok(cfg)
    }

    /// Ensure either a live vsock UDS endpoint or a snapshot+mem pair is configured.
    pub fn validate(&self) -> Result<()> {
        let has_uds = self
            .vsock_uds_path
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty());
        let has_snapshot =
            !self.snapshot_path.trim().is_empty() && !self.mem_file_path.trim().is_empty();
        if !has_uds && !has_snapshot {
            bail!(
                "Firecracker config requires either `vsock_uds_path` or both `snapshot_path` and `mem_file_path`"
            );
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_firecracker_config_defaults_and_overrides() {
        let cfg = FirecrackerConfig::from_toml_str(
            r#"
snapshot_path = "/var/lib/mq/main.snap"
mem_file_path = "/var/lib/mq/main.mem"
snapshot_vsock_uds_path = "/tmp/git-mq-fc/v.sock"
snapshot_rootfs_path = "/var/lib/mq/root.ext4"
rbe_upstream_addr = "127.0.0.1:8980"
speculative_ac_policy = "block"
control_port = 5200
rbe_proxy_port = 5201
"#,
        )
        .expect("valid firecracker toml");
        cfg.validate().expect("snapshot config validates");
        assert_eq!(cfg.firecracker_bin, "firecracker");
        assert_eq!(cfg.snapshot_path, "/var/lib/mq/main.snap");
        assert_eq!(cfg.mem_file_path, "/var/lib/mq/main.mem");
        assert_eq!(
            cfg.snapshot_vsock_uds_path.as_deref(),
            Some("/tmp/git-mq-fc/v.sock")
        );
        assert_eq!(
            cfg.snapshot_rootfs_path.as_deref(),
            Some("/var/lib/mq/root.ext4")
        );
        assert_eq!(cfg.rbe_upstream_addr.as_deref(), Some("127.0.0.1:8980"));
        assert_eq!(cfg.speculative_ac_policy, AcWritePolicy::Block);
        assert!(cfg.reseed_entropy);
        assert_eq!(cfg.guest_workspace, "/workspace");

        let wrapped = FirecrackerConfig::from_toml_str(
            r#"
[firecracker]
vsock_uds_path = "/tmp/v.sock"
"#,
        )
        .expect("valid wrapped toml");
        wrapped.validate().expect("vsock_uds_path validates");
        assert_eq!(wrapped.vsock_uds_path.as_deref(), Some("/tmp/v.sock"));

        assert!(FirecrackerConfig::default().validate().is_err());
    }
}
