use anyhow::{anyhow, bail, Context, Result};
use serde_json::json;
use std::collections::HashMap;
use std::fs;
use std::io::Write;
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::config::BridgeConfig;
use crate::model::{AuthorPermission, AutoMergeRequest, CheckRunUpdate, PullRequest, ReviewDecision};
use crate::reconcile::STICKY_COMMENT_MARKER;

/// Narrow GitHub API surface implemented by `GhCliClient` in production and mock clients in tests.
pub trait GitHubClient: Send + Sync {
    fn list_open_prs(&self, owner: &str, repo: &str) -> Result<Vec<PullRequest>>;
    fn upsert_check_run(
        &self,
        owner: &str,
        repo: &str,
        head_sha: &str,
        update: &CheckRunUpdate,
    ) -> Result<()>;
    fn upsert_sticky_comment(&self, owner: &str, repo: &str, pr_number: u64, body: &str) -> Result<()>;
    fn disable_auto_merge(&self, node_id: &str) -> Result<()>;
    fn retarget_pr_base(&self, owner: &str, repo: &str, pr_number: u64, new_base: &str) -> Result<()>;
    /// Optional git HTTP/env token (used when GitHub App credentials are configured).
    fn git_auth_token(&self) -> Result<Option<String>> {
        Ok(None)
    }
}

#[derive(Debug, Clone)]
struct CachedToken {
    token: String,
    expires_at: u64,
}

/// Production GitHub client using `gh api` (with `GH_TOKEN` or minted GitHub App installation token).
pub struct GhCliClient {
    cfg: BridgeConfig,
    token_cache: Mutex<Option<CachedToken>>,
}

impl GhCliClient {
    pub fn new(cfg: BridgeConfig) -> Self {
        Self {
            cfg,
            token_cache: Mutex::new(None),
        }
    }

    fn installation_token(&self) -> Result<Option<String>> {
        let (Some(app_id), Some(inst_id), Some(key_path)) = (
            self.cfg.app_id,
            self.cfg.installation_id,
            self.cfg.private_key_path.as_deref(),
        ) else {
            return Ok(None);
        };
        let now = now_unix();
        if let Ok(guard) = self.token_cache.lock() {
            if let Some(ref c) = *guard {
                if c.expires_at > now + 120 {
                    return Ok(Some(c.token.clone()));
                }
            }
        }
        let jwt = sign_app_jwt(app_id, key_path, now)?;
        let url = format!(
            "{}/app/installations/{inst_id}/access_tokens",
            self.cfg.api_base.trim_end_matches('/')
        );
        let out = Command::new("curl")
            .args([
                "-fsSL",
                "-X",
                "POST",
                "-H",
                "Accept: application/vnd.github+json",
                "-H",
                &format!("Authorization: Bearer {jwt}"),
                "-H",
                "X-GitHub-Api-Version: 2022-11-28",
                &url,
            ])
            .output()
            .context("failed invoking curl to mint GitHub App token")?;
        if !out.status.success() {
            let err = String::from_utf8_lossy(&out.stderr);
            bail!("GitHub App installation token exchange failed: {err}");
        }
        let v: serde_json::Value = serde_json::from_slice(&out.stdout)?;
        let token = v
            .get("token")
            .and_then(|s| s.as_str())
            .ok_or_else(|| anyhow!("missing token in GitHub App access_tokens response"))?
            .to_string();
        if let Ok(mut guard) = self.token_cache.lock() {
            *guard = Some(CachedToken {
                token: token.clone(),
                expires_at: now + 3600,
            });
        }
        Ok(Some(token))
    }

    fn gh_api(&self, args: &[&str], stdin_json: Option<&serde_json::Value>) -> Result<serde_json::Value> {
        let mut cmd = Command::new("gh");
        cmd.arg("api").args(args);
        if let Some(tok) = self.installation_token()? {
            cmd.env("GH_TOKEN", tok);
        }
        if let Some(payload) = stdin_json {
            cmd.args(["--input", "-"]).stdin(Stdio::piped());
            cmd.stdout(Stdio::piped()).stderr(Stdio::piped());
            let mut child = cmd.spawn().context("failed spawning gh api")?;
            if let Some(mut stdin) = child.stdin.take() {
                stdin.write_all(&serde_json::to_vec(payload)?)?;
            }
            let out = child.wait_with_output()?;
            if !out.status.success() {
                bail!("gh api failed: {}", String::from_utf8_lossy(&out.stderr));
            }
            if out.stdout.is_empty() {
                return Ok(json!({}));
            }
            return Ok(serde_json::from_slice(&out.stdout)?);
        }
        let out = cmd.output().context("failed running gh api")?;
        if !out.status.success() {
            bail!("gh api failed: {}", String::from_utf8_lossy(&out.stderr));
        }
        if out.stdout.is_empty() {
            return Ok(json!({}));
        }
        Ok(serde_json::from_slice(&out.stdout)?)
    }
}

impl GitHubClient for GhCliClient {
    fn git_auth_token(&self) -> Result<Option<String>> {
        self.installation_token()
    }

    fn list_open_prs(&self, owner: &str, repo: &str) -> Result<Vec<PullRequest>> {
        let query = r#"
query($owner: String!, $repo: String!) {
  repository(owner: $owner, name: $repo) {
    pullRequests(states: OPEN, first: 50, orderBy: {field: UPDATED_AT, direction: DESC}) {
      nodes {
        number
        id
        headRefOid
        headRefName
        baseRefName
        isCrossRepository
        isDraft
        reviewDecision
        autoMergeRequest {
          mergeMethod
          enabledBy { login }
        }
      }
    }
    collaborators(affiliation: ALL, first: 100) {
      edges {
        permission
        node { login }
      }
    }
  }
}
"#;
        let v = self.gh_api(
            &[
                "graphql",
                "-f",
                &format!("query={query}"),
                "-f",
                &format!("owner={owner}"),
                "-f",
                &format!("repo={repo}"),
            ],
            None,
        )?;
        let repo_obj = v
            .get("data")
            .and_then(|d| d.get("repository"))
            .ok_or_else(|| anyhow!("unexpected GraphQL response from GitHub"))?;

        let mut perms: HashMap<String, AuthorPermission> = HashMap::new();
        if let Some(edges) = repo_obj
            .get("collaborators")
            .and_then(|c| c.get("edges"))
            .and_then(|e| e.as_array())
        {
            for edge in edges {
                if let (Some(login), Some(p)) = (
                    edge.get("node")
                        .and_then(|n| n.get("login"))
                        .and_then(|l| l.as_str()),
                    edge.get("permission").and_then(|s| s.as_str()),
                ) {
                    perms.insert(login.to_ascii_lowercase(), AuthorPermission::parse(p));
                }
            }
        }

        let mut prs = Vec::new();
        if let Some(nodes) = repo_obj
            .get("pullRequests")
            .and_then(|p| p.get("nodes"))
            .and_then(|n| n.as_array())
        {
            for n in nodes {
                let number = n.get("number").and_then(|x| x.as_u64()).unwrap_or(0);
                let node_id = n.get("id").and_then(|x| x.as_str()).unwrap_or("").to_string();
                let head_sha = n
                    .get("headRefOid")
                    .and_then(|x| x.as_str())
                    .unwrap_or("")
                    .to_string();
                let head_ref = n
                    .get("headRefName")
                    .and_then(|x| x.as_str())
                    .unwrap_or("")
                    .to_string();
                let base_ref = n
                    .get("baseRefName")
                    .and_then(|x| x.as_str())
                    .unwrap_or("")
                    .to_string();
                if number == 0 || head_sha.is_empty() {
                    continue;
                }
                let review_decision = match n
                    .get("reviewDecision")
                    .and_then(|x| x.as_str())
                    .unwrap_or("REVIEW_REQUIRED")
                {
                    "APPROVED" => ReviewDecision::Approved,
                    "CHANGES_REQUESTED" => ReviewDecision::ChangesRequested,
                    _ => ReviewDecision::ReviewRequired,
                };
                let auto_merge = n.get("autoMergeRequest").and_then(|am| {
                    if am.is_null() {
                        return None;
                    }
                    let enabled_by = am
                        .get("enabledBy")
                        .and_then(|u| u.get("login"))
                        .and_then(|s| s.as_str())
                        .unwrap_or("")
                        .to_string();
                    let perm = perms
                        .get(&enabled_by.to_ascii_lowercase())
                        .copied()
                        .unwrap_or(AuthorPermission::None);
                    Some(AutoMergeRequest {
                        merge_method: am
                            .get("mergeMethod")
                            .and_then(|s| s.as_str())
                            .unwrap_or("MERGE")
                            .to_string(),
                        enabled_by,
                        enabled_by_permission: perm,
                    })
                });
                prs.push(PullRequest {
                    number,
                    node_id,
                    head_sha,
                    head_ref,
                    base_ref,
                    is_fork: n
                        .get("isCrossRepository")
                        .and_then(|b| b.as_bool())
                        .unwrap_or(false),
                    is_draft: n.get("isDraft").and_then(|b| b.as_bool()).unwrap_or(false),
                    review_decision,
                    auto_merge,
                });
            }
        }
        Ok(prs)
    }

    fn upsert_check_run(
        &self,
        owner: &str,
        repo: &str,
        head_sha: &str,
        update: &CheckRunUpdate,
    ) -> Result<()> {
        let mut body = json!({
            "name": update.check_name,
            "head_sha": head_sha,
            "status": update.state.gh_status(),
            "output": {
                "title": update.title,
                "summary": update.summary,
            }
        });
        if let Some(conclusion) = update.state.gh_conclusion() {
            if let Some(obj) = body.as_object_mut() {
                obj.insert("conclusion".into(), json!(conclusion));
            }
        }
        let endpoint = format!("repos/{owner}/{repo}/check-runs");
        let _ = self.gh_api(&["-X", "POST", &endpoint], Some(&body))?;
        Ok(())
    }

    fn upsert_sticky_comment(&self, owner: &str, repo: &str, pr_number: u64, body: &str) -> Result<()> {
        let list_ep = format!("repos/{owner}/{repo}/issues/{pr_number}/comments?per_page=100");
        let comments = self.gh_api(&[&list_ep], None)?;
        let existing_id = comments.as_array().and_then(|arr| {
            arr.iter().find_map(|c| {
                let txt = c.get("body").and_then(|b| b.as_str())?;
                if txt.contains(STICKY_COMMENT_MARKER) {
                    c.get("id").and_then(|i| i.as_u64())
                } else {
                    None
                }
            })
        });
        let payload = json!({ "body": body });
        if let Some(comment_id) = existing_id {
            let patch_ep = format!("repos/{owner}/{repo}/issues/comments/{comment_id}");
            let _ = self.gh_api(&["-X", "PATCH", &patch_ep], Some(&payload))?;
        } else {
            let post_ep = format!("repos/{owner}/{repo}/issues/{pr_number}/comments");
            let _ = self.gh_api(&["-X", "POST", &post_ep], Some(&payload))?;
        }
        Ok(())
    }

    fn disable_auto_merge(&self, node_id: &str) -> Result<()> {
        let mutation = r#"
mutation($id: ID!) {
  disablePullRequestAutoMerge(input: {pullRequestId: $id}) {
    pullRequest { number }
  }
}
"#;
        let _ = self.gh_api(
            &["graphql", "-f", &format!("query={mutation}"), "-f", &format!("id={node_id}")],
            None,
        )?;
        Ok(())
    }

    fn retarget_pr_base(&self, owner: &str, repo: &str, pr_number: u64, new_base: &str) -> Result<()> {
        let ep = format!("repos/{owner}/{repo}/pulls/{pr_number}");
        let _ = self.gh_api(&["-X", "PATCH", &ep], Some(&json!({ "base": new_base })))?;
        Ok(())
    }
}

fn now_unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// Sign a GitHub App RS256 JWT without pulling extra cryptography crates (`openssl` binary).
fn sign_app_jwt(app_id: u64, pem_path: &Path, now: u64) -> Result<String> {
    if !pem_path.is_file() {
        bail!("GitHub App private key not found at {}", pem_path.display());
    }
    let header = base64url_encode(br#"{"alg":"RS256","typ":"JWT"}"#);
    let claims = json!({
        "iat": now.saturating_sub(60),
        "exp": now + 540,
        "iss": app_id.to_string(),
    });
    let payload = base64url_encode(&serde_json::to_vec(&claims)?);
    let signing_input = format!("{header}.{payload}");
    let mut child = Command::new("openssl")
        .args(["dgst", "-sha256", "-sign"])
        .arg(pem_path)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .context("failed spawning openssl to sign GitHub App JWT")?;
    if let Some(mut stdin) = child.stdin.take() {
        stdin.write_all(signing_input.as_bytes())?;
    }
    let out = child.wait_with_output()?;
    if !out.status.success() {
        bail!(
            "openssl dgst -sha256 -sign failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
    let _ = fs::metadata(pem_path);
    let sig = base64url_encode(&out.stdout);
    Ok(format!("{signing_input}.{sig}"))
}

pub fn base64url_encode(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::with_capacity((input.len() * 4).div_ceil(3));
    for chunk in input.chunks(3) {
        let b0 = chunk[0] as usize;
        let b1 = *chunk.get(1).unwrap_or(&0) as usize;
        let b2 = *chunk.get(2).unwrap_or(&0) as usize;
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[(n >> 18) & 63] as char);
        out.push(TABLE[(n >> 12) & 63] as char);
        if chunk.len() > 1 {
            out.push(TABLE[(n >> 6) & 63] as char);
        }
        if chunk.len() > 2 {
            out.push(TABLE[n & 63] as char);
        }
    }
    out
}
