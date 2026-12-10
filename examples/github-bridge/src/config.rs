use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use std::fs;
use std::path::{Path, PathBuf};

/// Configuration for `mq-gh-bridge` loaded from TOML.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BridgeConfig {
    pub owner: String,
    pub repo: String,
    #[serde(default = "default_repo_path")]
    pub repo_path: PathBuf,
    #[serde(default = "default_remote")]
    pub remote: String,
    #[serde(default = "default_target_branch")]
    pub target_branch: String,
    #[serde(default = "default_check_name")]
    pub check_name: String,
    #[serde(default = "default_poll_secs")]
    pub poll_secs: u64,
    #[serde(default = "default_fallback_poll_secs")]
    pub fallback_poll_secs: u64,
    #[serde(default = "default_webhook_listen")]
    pub webhook_listen: String,
    #[serde(default = "default_webhook_path")]
    pub webhook_path: String,
    #[serde(default)]
    pub webhook_secret_env: Option<String>,
    #[serde(default = "default_true")]
    pub cancel_on_disable: bool,
    #[serde(default = "default_true")]
    pub require_auto_merge: bool,
    #[serde(default = "default_true")]
    pub allow_fork_prs: bool,
    #[serde(default)]
    pub allowed_enablers: Vec<String>,
    #[serde(default)]
    pub app_id: Option<u64>,
    #[serde(default)]
    pub installation_id: Option<u64>,
    #[serde(default)]
    pub private_key_path: Option<PathBuf>,
    #[serde(default = "default_api_base")]
    pub api_base: String,
}

fn default_repo_path() -> PathBuf {
    PathBuf::from(".")
}

fn default_remote() -> String {
    "origin".into()
}

fn default_target_branch() -> String {
    "main".into()
}

fn default_check_name() -> String {
    "git-mq".into()
}

fn default_poll_secs() -> u64 {
    5
}

fn default_fallback_poll_secs() -> u64 {
    60
}

fn default_webhook_listen() -> String {
    "127.0.0.1:8787".into()
}

fn default_webhook_path() -> String {
    "/webhook".into()
}

fn default_api_base() -> String {
    "https://api.github.com".into()
}

fn default_true() -> bool {
    true
}

impl Default for BridgeConfig {
    fn default() -> Self {
        Self {
            owner: String::new(),
            repo: String::new(),
            repo_path: default_repo_path(),
            remote: default_remote(),
            target_branch: default_target_branch(),
            check_name: default_check_name(),
            poll_secs: default_poll_secs(),
            fallback_poll_secs: default_fallback_poll_secs(),
            webhook_listen: default_webhook_listen(),
            webhook_path: default_webhook_path(),
            webhook_secret_env: None,
            cancel_on_disable: true,
            require_auto_merge: true,
            allow_fork_prs: true,
            allowed_enablers: Vec::new(),
            app_id: None,
            installation_id: None,
            private_key_path: None,
            api_base: default_api_base(),
        }
    }
}

impl BridgeConfig {
    pub fn from_file(path: &Path) -> Result<Self> {
        let raw = fs::read_to_string(path)
            .with_context(|| format!("failed reading bridge config {}", path.display()))?;
        let cfg: Self = toml::from_str(&raw)
            .with_context(|| format!("failed parsing bridge config {}", path.display()))?;
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn validate(&self) -> Result<()> {
        if self.owner.trim().is_empty() {
            bail!("bridge config requires non-empty `owner`");
        }
        if self.repo.trim().is_empty() {
            bail!("bridge config requires non-empty `repo`");
        }
        if self.check_name.trim().is_empty() {
            bail!("bridge config requires non-empty `check_name`");
        }
        let app_fields = [
            self.app_id.is_some(),
            self.installation_id.is_some(),
            self.private_key_path.is_some(),
        ];
        let set_count = app_fields.iter().filter(|&&b| b).count();
        if set_count != 0 && set_count != 3 {
            bail!("GitHub App auth requires all three of app_id, installation_id, and private_key_path");
        }
        if !self.webhook_path.starts_with('/') {
            bail!("webhook_path must start with '/'");
        }
        Ok(())
    }

    pub fn webhook_secret(&self) -> Option<String> {
        self.webhook_secret_env
            .as_deref()
            .and_then(|k| std::env::var(k).ok())
            .filter(|v| !v.is_empty())
    }
}
