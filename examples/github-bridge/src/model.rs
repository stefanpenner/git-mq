use anyhow::Result;
use git_mq::engine::lock::write_atomic;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ReviewDecision {
    Approved,
    ChangesRequested,
    ReviewRequired,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum AuthorPermission {
    Admin,
    Maintain,
    Write,
    Triage,
    Read,
    None,
}

impl AuthorPermission {
    /// Only maintainers with Write+ repository permission may trigger queue execution.
    pub fn can_enqueue(self) -> bool {
        matches!(self, Self::Admin | Self::Maintain | Self::Write)
    }

    pub fn parse(raw: &str) -> Self {
        match raw.trim().to_ascii_uppercase().as_str() {
            "ADMIN" => Self::Admin,
            "MAINTAIN" => Self::Maintain,
            "WRITE" => Self::Write,
            "TRIAGE" => Self::Triage,
            "READ" => Self::Read,
            _ => Self::None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AutoMergeRequest {
    pub merge_method: String,
    pub enabled_by: String,
    pub enabled_by_permission: AuthorPermission,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PullRequest {
    pub number: u64,
    pub node_id: String,
    pub head_sha: String,
    pub head_ref: String,
    pub base_ref: String,
    pub is_fork: bool,
    pub is_draft: bool,
    pub review_decision: ReviewDecision,
    pub auto_merge: Option<AutoMergeRequest>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CheckState {
    Queued,
    InProgress,
    Success,
    Failure,
}

impl CheckState {
    pub fn gh_status(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::InProgress => "in_progress",
            Self::Success | Self::Failure => "completed",
        }
    }

    pub fn gh_conclusion(self) -> Option<&'static str> {
        match self {
            Self::Queued | Self::InProgress => None,
            Self::Success => Some("success"),
            Self::Failure => Some("failure"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckRunUpdate {
    pub check_name: String,
    pub state: CheckState,
    pub title: String,
    pub summary: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TrackedPr {
    pub pr_number: u64,
    pub node_id: String,
    pub head_sha: String,
    pub head_ref: String,
    pub base_ref: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub item_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_check_state: Option<CheckState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_check_sha: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BridgeState {
    #[serde(default)]
    pub prs: BTreeMap<u64, TrackedPr>,
}

impl BridgeState {
    pub fn load(path: &Path) -> Self {
        let Ok(raw) = fs::read_to_string(path) else {
            return Self::default();
        };
        serde_json::from_str(&raw).unwrap_or_default()
    }

    pub fn save(&self, path: &Path) -> Result<()> {
        let body = serde_json::to_vec_pretty(self)?;
        write_atomic(path, &body)
    }
}
