use anyhow::{anyhow, bail, Context, Result};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

pub(super) const QUEUE_AUTHOR_TAG: &str = "tag git-mq-author-v1";

/// Result of applying a single queued item onto the candidate HEAD.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ApplyResult {
    Applied { head_sha: String, skipped_already_landed: bool },
    Conflict { files: Vec<String>, stderr: String },
}

/// Result of pure-Git in-memory `git merge-tree --write-tree` conflict preflight.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PreflightResult {
    Clean,
    Conflict { files: Vec<String> },
    Skipped,
}

/// Outcome of `git mq sync` rebasing the current worktree onto the target tip.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RebaseOutcome {
    Synced { head_sha: String },
    Conflict { files: Vec<String>, stderr: String },
}

/// Outcome of the atomic CAS target push + queue-ref deletion transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PushOutcome {
    Pushed,
    StaleLease(String),
}

/// Entry parsed from `git worktree list --porcelain`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LinkedWorktreeInfo {
    pub path: PathBuf,
    pub head: String,
    pub branch: Option<String>,
    pub prunable: bool,
}

/// Typed wrapper around the `git` binary scoped to a single repository.
#[derive(Debug, Clone)]
pub struct GitRepo {
    root: PathBuf,
    common_dir: PathBuf,
}

impl GitRepo {
    pub fn discover(start_dir: &Path) -> Result<Self> {
        let top = GitRepo::run_git(start_dir, &["rev-parse", "--show-toplevel"])
            .context("not inside a git repository")?;
        let common = GitRepo::run_git(start_dir, &["rev-parse", "--git-common-dir"])?;
        let root = PathBuf::from(top.trim());
        let common_path = PathBuf::from(common.trim());
        let common_dir = if common_path.is_absolute() {
            common_path
        } else {
            start_dir.join(common_path)
        };
        let common_dir = std::fs::canonicalize(&common_dir).unwrap_or(common_dir);
        let root = std::fs::canonicalize(&root).unwrap_or(root);
        Ok(Self { root, common_dir })
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn common_dir(&self) -> &Path {
        &self.common_dir
    }

    /// Return the main (root) repository working tree path, even when invoked inside a linked worktree.
    pub fn main_root(&self) -> PathBuf {
        if self.common_dir.file_name().and_then(|s| s.to_str()) == Some(".git") {
            if let Some(parent) = self.common_dir.parent() {
                return std::fs::canonicalize(parent).unwrap_or_else(|_| parent.to_path_buf());
            }
        }
        self.root.clone()
    }

    pub fn repo_name(&self) -> String {
        // Resolve from `common_dir` so linked worktrees (e.g. `.worktrees/repo/feat-x`)
        // always report the canonical repository name rather than the temporary worktree folder.
        if self.common_dir.file_name().and_then(|s| s.to_str()) == Some(".git") {
            if let Some(name) = self
                .common_dir
                .parent()
                .and_then(|p| p.file_name())
                .and_then(|s| s.to_str())
            {
                if !name.is_empty() {
                    return name.to_string();
                }
            }
        } else if let Some(raw) = self.common_dir.file_name().and_then(|s| s.to_str()) {
            let stripped = raw.strip_suffix(".git").unwrap_or(raw);
            if !stripped.is_empty() {
                return stripped.to_string();
            }
        }
        self.root
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("repo")
            .to_string()
    }

    pub fn has_remote(&self, remote: &str) -> bool {
        Command::new("git")
            .current_dir(&self.root)
            .args(["remote", "get-url", remote])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .map(|s| s.success())
            .unwrap_or(false)
    }

    pub fn current_branch(&self) -> Result<String> {
        let out = GitRepo::run_git(&self.root, &["rev-parse", "--abbrev-ref", "HEAD"])?;
        Ok(out.trim().to_string())
    }

    pub fn is_worktree_clean(&self) -> Result<bool> {
        let out = GitRepo::run_git(&self.root, &["status", "--porcelain"])?;
        Ok(out.trim().is_empty())
    }

    pub fn rev_parse(&self, spec: &str) -> Result<String> {
        let out = GitRepo::run_git(&self.root, &["rev-parse", "--verify", spec])?;
        Ok(out.trim().to_string())
    }

    pub fn rev_parse_opt(&self, spec: &str) -> Option<String> {
        self.rev_parse(spec).ok()
    }

    pub fn is_ancestor(&self, ancestor: &str, descendant: &str) -> bool {
        GitRepo::is_ancestor_in(&self.root, ancestor, descendant)
    }

    pub fn has_merge_commits(&self, base: &str, head: &str) -> Result<bool> {
        let range = format!("{base}..{head}");
        let out = GitRepo::run_git(&self.root, &["rev-list", "--merges", &range])?;
        Ok(!out.trim().is_empty())
    }

    pub fn merge_base(&self, a: &str, b: &str) -> Option<String> {
        GitRepo::run_git(&self.root, &["merge-base", a, b])
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
    }

    pub fn update_local_ref(&self, ref_name: &str, sha: &str) -> Result<()> {
        GitRepo::run_git(&self.root, &["update-ref", ref_name, sha])?;
        Ok(())
    }

    pub fn delete_local_ref(&self, ref_name: &str) {
        let _ = GitRepo::run_git(&self.root, &["update-ref", "-d", ref_name]);
    }

    /// Pure-Git in-memory conflict preflight using `git merge-tree --write-tree`.
    /// Zero worktree mutation (~50 ms). Returns `PreflightResult::Skipped` cleanly if the
    /// installed Git version lacks `merge-tree --write-tree` / `--merge-base`.
    pub fn preflight_merge_clean(
        &self,
        target_ref: &str,
        head_sha: &str,
        base_sha: Option<&str>,
    ) -> Result<PreflightResult> {
        let mut args: Vec<&str> = vec!["merge-tree", "--write-tree", "--name-only", "-z"];
        if let Some(base) = base_sha {
            args.push("--merge-base");
            args.push(base);
        }
        args.push(target_ref);
        args.push(head_sha);

        let out = Command::new("git")
            .current_dir(&self.root)
            .args(&args)
            .output()
            .context("failed to execute git merge-tree")?;

        if out.status.success() {
            return Ok(PreflightResult::Clean);
        }

        // Exit code 1 means merge conflict; exit code 129 (or usage/unknown option) means older git.
        if out.status.code() != Some(1) {
            return Ok(PreflightResult::Skipped);
        }

        let files = parse_merge_tree_conflicts_z(&out.stdout);
        if files.is_empty() {
            let stderr = String::from_utf8_lossy(&out.stderr);
            if stderr.contains("unknown option") || stderr.contains("usage:") {
                return Ok(PreflightResult::Skipped);
            }
        }
        Ok(PreflightResult::Conflict { files })
    }

    /// Create a clean local merge commit combining 2+ parent commits in the object database
    /// (without modifying any worktree). Fails cleanly on conflict.
    pub fn create_diamond_merge_base(&self, parents: &[String], label: &str) -> Result<String> {
        if parents.is_empty() {
            bail!("diamond merge base requires at least one parent");
        }
        let mut acc = parents[0].clone();
        for next in &parents[1..] {
            if acc == *next || self.is_ancestor(next, &acc) {
                continue;
            }
            if self.is_ancestor(&acc, next) {
                acc = next.clone();
                continue;
            }
            let out = Command::new("git")
                .current_dir(&self.root)
                .args(["merge-tree", "--write-tree", "--name-only", &acc, next])
                .output()
                .context("failed to execute git merge-tree")?;
            let stdout = String::from_utf8_lossy(&out.stdout);
            if !out.status.success() {
                let stderr = String::from_utf8_lossy(&out.stderr);
                let detail = stdout
                    .lines()
                    .skip(1)
                    .filter(|l| !l.trim().is_empty())
                    .take(6)
                    .collect::<Vec<_>>()
                    .join("; ");
                let msg = if detail.is_empty() {
                    stderr.trim().to_string()
                } else {
                    detail
                };
                bail!("conflict creating diamond merge base for '{label}': {msg}");
            }
            let tree_sha = stdout
                .lines()
                .next()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| anyhow!("git merge-tree returned empty tree sha"))?;
            let commit_msg = format!("git-mq: diamond base for {label}");
            let commit_out = Command::new("git")
                .current_dir(&self.root)
                .env("GIT_AUTHOR_NAME", "git-mq")
                .env("GIT_AUTHOR_EMAIL", "git-mq@local")
                .env("GIT_COMMITTER_NAME", "git-mq")
                .env("GIT_COMMITTER_EMAIL", "git-mq@local")
                .args([
                    "-c",
                    "commit.gpgsign=false",
                    "commit-tree",
                    tree_sha,
                    "-p",
                    &acc,
                    "-p",
                    next,
                    "-m",
                    &commit_msg,
                ])
                .output()
                .context("failed to execute git commit-tree for diamond base")?;
            if !commit_out.status.success() {
                bail!(
                    "git commit-tree failed for diamond base: {}",
                    String::from_utf8_lossy(&commit_out.stderr).trim()
                );
            }
            acc = String::from_utf8_lossy(&commit_out.stdout).trim().to_string();
        }
        Ok(acc)
    }

    /// Parse `git worktree list --porcelain` into structured records.
    pub fn list_worktrees(&self) -> Result<Vec<LinkedWorktreeInfo>> {
        let out = GitRepo::run_git(&self.root, &["worktree", "list", "--porcelain"])?;
        let mut list = Vec::new();
        let mut cur_path: Option<PathBuf> = None;
        let mut cur_head = String::new();
        let mut cur_branch: Option<String> = None;
        let mut cur_prunable = false;

        let flush = |list: &mut Vec<LinkedWorktreeInfo>,
                     path: &mut Option<PathBuf>,
                     head: &mut String,
                     branch: &mut Option<String>,
                     prunable: &mut bool| {
            if let Some(p) = path.take() {
                list.push(LinkedWorktreeInfo {
                    path: p,
                    head: std::mem::take(head),
                    branch: branch.take(),
                    prunable: *prunable,
                });
                *prunable = false;
            }
        };

        for line in out.lines() {
            if line.trim().is_empty() {
                flush(&mut list, &mut cur_path, &mut cur_head, &mut cur_branch, &mut cur_prunable);
                continue;
            }
            if let Some(rest) = line.strip_prefix("worktree ") {
                flush(&mut list, &mut cur_path, &mut cur_head, &mut cur_branch, &mut cur_prunable);
                cur_path = Some(PathBuf::from(rest.trim()));
            } else if let Some(rest) = line.strip_prefix("HEAD ") {
                cur_head = rest.trim().to_string();
            } else if let Some(rest) = line.strip_prefix("branch ") {
                let raw = rest.trim();
                cur_branch = Some(raw.strip_prefix("refs/heads/").unwrap_or(raw).to_string());
            } else if line.starts_with("prunable") {
                cur_prunable = true;
            }
        }
        flush(&mut list, &mut cur_path, &mut cur_head, &mut cur_branch, &mut cur_prunable);
        Ok(list)
    }

    /// Atomically create a lossless Git snapshot commit (including staged, unstaged, and untracked
    /// files) using an isolated temporary `GIT_INDEX_FILE`, and pin it to `ref_name`.
    pub fn create_archive_snapshot(
        &self,
        wt_path: &Path,
        tmp_index: &Path,
        ref_name: &str,
        lease_name: &str,
    ) -> Result<String> {
        if let Some(parent) = tmp_index.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let _ = std::fs::remove_file(tmp_index);

        let result = (|| -> Result<String> {
            let head_opt = GitRepo::run_git(wt_path, &["rev-parse", "--verify", "HEAD"])
                .ok()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty());

            if let Some(ref head) = head_opt {
                let out = Command::new("git")
                    .current_dir(wt_path)
                    .env("GIT_INDEX_FILE", tmp_index)
                    .args(["read-tree", head])
                    .output()
                    .context("failed to run git read-tree for archive")?;
                if !out.status.success() {
                    bail!(
                        "git read-tree failed: {}",
                        String::from_utf8_lossy(&out.stderr).trim()
                    );
                }
            }

            let add_out = Command::new("git")
                .current_dir(wt_path)
                .env("GIT_INDEX_FILE", tmp_index)
                .args(["add", "-A"])
                .output()
                .context("failed to run git add -A for archive")?;
            if !add_out.status.success() {
                bail!(
                    "git add -A failed: {}",
                    String::from_utf8_lossy(&add_out.stderr).trim()
                );
            }

            let tree_out = Command::new("git")
                .current_dir(wt_path)
                .env("GIT_INDEX_FILE", tmp_index)
                .args(["write-tree"])
                .output()
                .context("failed to run git write-tree for archive")?;
            if !tree_out.status.success() {
                bail!(
                    "git write-tree failed: {}",
                    String::from_utf8_lossy(&tree_out.stderr).trim()
                );
            }
            let tree_sha = String::from_utf8_lossy(&tree_out.stdout).trim().to_string();

            let msg = format!("git-mq archive snapshot for lease {lease_name}");
            let mut commit_cmd = Command::new("git");
            commit_cmd
                .current_dir(wt_path)
                .env("GIT_AUTHOR_NAME", "git-mq")
                .env("GIT_AUTHOR_EMAIL", "git-mq@local")
                .env("GIT_COMMITTER_NAME", "git-mq")
                .env("GIT_COMMITTER_EMAIL", "git-mq@local")
                .args(["-c", "commit.gpgsign=false", "commit-tree", &tree_sha]);
            if let Some(ref head) = head_opt {
                commit_cmd.args(["-p", head]);
            }
            commit_cmd.args(["-m", &msg]);
            let commit_out = commit_cmd
                .output()
                .context("failed to run git commit-tree for archive")?;
            if !commit_out.status.success() {
                bail!(
                    "git commit-tree failed: {}",
                    String::from_utf8_lossy(&commit_out.stderr).trim()
                );
            }
            let snap_sha = String::from_utf8_lossy(&commit_out.stdout).trim().to_string();
            GitRepo::run_git(&self.root, &["update-ref", ref_name, &snap_sha])?;
            Ok(snap_sha)
        })();

        let _ = std::fs::remove_file(tmp_index);
        result
    }

    /// Read a file directly from a specific git commit (`<rev>:<path>`) without touching the worktree.
    pub fn show_file(&self, rev: &str, path: &str) -> Result<Option<String>> {
        let spec = format!("{rev}:{path}");
        let output = Command::new("git")
            .current_dir(&self.root)
            .args(["show", &spec])
            .output()
            .context("failed to execute git show")?;
        if output.status.success() {
            Ok(Some(String::from_utf8_lossy(&output.stdout).into_owned()))
        } else {
            Ok(None)
        }
    }

    /// Detect the target branch (`main` / `master` / remote HEAD / current branch).
    pub fn detect_target_branch(&self, remote: Option<&str>, configured: &str) -> Result<String> {
        if configured != "auto" && !configured.trim().is_empty() {
            return Ok(configured.trim().to_string());
        }
        if let Some(rem) = remote {
            let sym = format!("refs/remotes/{rem}/HEAD");
            if let Ok(out) = GitRepo::run_git(&self.root, &["symbolic-ref", "--short", &sym]) {
                let s = out.trim();
                let prefix = format!("{rem}/");
                if let Some(branch) = s.strip_prefix(&prefix) {
                    return Ok(branch.to_string());
                }
            }
            for cand in ["main", "master"] {
                if self.rev_parse_opt(&format!("refs/remotes/{rem}/{cand}")).is_some() {
                    return Ok(cand.to_string());
                }
            }
        }
        for cand in ["main", "master"] {
            if self.rev_parse_opt(&format!("refs/heads/{cand}")).is_some() {
                return Ok(cand.to_string());
            }
        }
        self.current_branch()
    }

    /// Fetch the target branch from `remote`, and optionally sync `refs/mq/*` when `sync_queue_refs` is true.
    pub fn fetch_queue_and_target(
        &self,
        remote: &str,
        target_branch: &str,
        ref_prefix: &str,
        sync_queue_refs: bool,
    ) -> Result<String> {
        let target_spec = format!("+refs/heads/{target_branch}:refs/remotes/{remote}/{target_branch}");
        let _ = GitRepo::run_git(&self.root, &["fetch", "--prune", remote, &target_spec]);
        if sync_queue_refs {
            let mq_spec = format!("+{ref_prefix}*:{ref_prefix}*");
            // Fetch mq queue refs (may not exist yet on fresh remote; tolerate empty match).
            let _ = Command::new("git")
                .current_dir(&self.root)
                .args(["fetch", "--prune", remote, &mq_spec])
                .output();
        }
        self.rev_parse(&format!("refs/remotes/{remote}/{target_branch}"))
            .or_else(|_| self.rev_parse(&format!("refs/heads/{target_branch}")))
    }

    /// Resolve the current tip SHA of the target branch (remote if active, else local).
    pub fn resolve_target_sha(&self, remote: Option<&str>, target_branch: &str) -> Result<String> {
        if let Some(rem) = remote {
            self.fetch_queue_and_target(rem, target_branch, "refs/mq/queue/", false)
        } else {
            self.rev_parse(&format!("refs/heads/{target_branch}"))
        }
    }

    /// Bind metadata to the exact commit in one remote ref. No refs/tags entry is created.
    pub(super) fn create_queue_tag(&self, sha: &str, metadata: &str) -> Result<String> {
        let mut child = Command::new("git")
            .current_dir(&self.root)
            .arg("mktag")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()?;
        let mut input = child.stdin.take().context("missing git mktag stdin")?;
        let write = writeln!(
            input,
            "object {sha}\ntype commit\n{QUEUE_AUTHOR_TAG}\ntagger git-mq <git-mq@local> 0 +0000\n\n{metadata}"
        );
        drop(input);
        let oid = git_stdout(child.wait_with_output()?, &["mktag"])?;
        write?;
        Ok(oid.trim().to_string())
    }

    /// Create or update a local ref (`refs/mq/queue/<id>`) and optionally push it to `remote`.
    pub fn publish_queue_ref(
        &self,
        remote: Option<&str>,
        ref_name: &str,
        sha: &str,
    ) -> Result<()> {
        GitRepo::run_git(&self.root, &["update-ref", ref_name, sha])?;
        if let Some(rem) = remote {
            let spec = format!("{sha}:{ref_name}");
            GitRepo::run_git(&self.root, &["push", rem, &spec])
                .with_context(|| format!("failed to push queue ref {ref_name} to {rem}"))?;
        }
        Ok(())
    }

    /// List all refs matching `prefix` as `(full_ref_name, sha)`.
    pub fn list_refs(&self, prefix: &str) -> Result<Vec<(String, String)>> {
        let out = GitRepo::run_git(
            &self.root,
            &["for-each-ref", "--format=%(refname) %(objectname)", prefix],
        )?;
        let mut refs = Vec::new();
        for line in out.lines() {
            let mut parts = line.split_whitespace();
            if let (Some(name), Some(sha)) = (parts.next(), parts.next()) {
                refs.push((name.to_string(), sha.to_string()));
            }
        }
        Ok(refs)
    }

    /// Move a queue ref to `refs/mq/failed/<id>` and remove the active queue ref.
    pub fn move_to_failed_ref(
        &self,
        remote: Option<&str>,
        queue_ref: &str,
        failed_ref: &str,
        sha: &str,
    ) -> Result<()> {
        let _ = GitRepo::run_git(&self.root, &["update-ref", failed_ref, sha]);
        let _ = GitRepo::run_git(&self.root, &["update-ref", "-d", queue_ref]);
        if let Some(rem) = remote {
            let add = format!("{sha}:{failed_ref}");
            let del = format!(":{queue_ref}");
            let _ = Command::new("git")
                .current_dir(&self.root)
                .args(["push", rem, &add, &del])
                .output();
        }
        Ok(())
    }

    /// Delete a queue or failed ref locally and on `remote`.
    pub fn delete_ref(&self, remote: Option<&str>, ref_name: &str) -> Result<()> {
        let _ = GitRepo::run_git(&self.root, &["update-ref", "-d", ref_name]);
        if let Some(rem) = remote {
            let del = format!(":{ref_name}");
            let _ = Command::new("git")
                .current_dir(&self.root)
                .args(["push", rem, &del])
                .output();
        }
        Ok(())
    }

    /// Ensure the persistent warm detached worktree exists and is cleanly reset to `base_sha`.
    pub fn prepare_warm_worktree(
        &self,
        wt_path: &Path,
        base_sha: &str,
        backend: crate::engine::config::WorktreeBackend,
    ) -> Result<()> {
        if !wt_path.join(".git").exists() {
            if let Some(parent) = wt_path.parent() {
                std::fs::create_dir_all(parent)?;
            }
            if wt_path.exists() {
                std::fs::remove_dir_all(wt_path)?;
            }
            let _ = Command::new("git")
                .current_dir(&self.root)
                .args(["worktree", "prune"])
                .output();
            let wt_str = wt_path.to_str().ok_or_else(|| anyhow!("non-utf8 worktree path"))?;
            GitRepo::add_worktree_with_backend(
                &self.root,
                backend,
                None,
                wt_str,
                base_sha,
            )?;
        } else {
            let _ = Command::new("git")
                .current_dir(wt_path)
                .args(["cherry-pick", "--abort"])
                .output();
            let _ = Command::new("git")
                .current_dir(wt_path)
                .args(["rebase", "--abort"])
                .output();
            GitRepo::run_git(wt_path, &["checkout", "--detach", "--force", base_sha])?;
            GitRepo::run_git(wt_path, &["reset", "--hard", base_sha])?;
            // Clean untracked files while preserving gitignored build caches (target/, node_modules/).
            GitRepo::run_git(wt_path, &["clean", "-fd"])?;
        }
        Ok(())
    }

    /// Apply commits unique to `item_sha` (relative to `base_sha` cut-point when provided, or
    /// merge-base otherwise) onto the worktree HEAD.
    /// Uses `git cherry` for patch-id idempotency so already-landed commits are never double-applied.
    pub fn apply_item(
        &self,
        wt_path: &Path,
        item_sha: &str,
        base_sha: Option<&str>,
        strategy: &str,
    ) -> Result<ApplyResult> {
        let head_sha = GitRepo::run_git(wt_path, &["rev-parse", "HEAD"])?.trim().to_string();

        // When a stacked commit cut-point `base_sha` is set, verify ancestry and restrict
        // `git cherry` strictly to `base_sha..item_sha` so amended/reset parents never replay.
        let cherry_out = if let Some(base) = base_sha {
            if !GitRepo::is_ancestor_in(wt_path, base, item_sha) {
                return Ok(ApplyResult::Conflict {
                    files: Vec::new(),
                    stderr: format!(
                        "stale base_sha: {base} is not an ancestor of {item_sha}"
                    ),
                });
            }
            GitRepo::run_git(wt_path, &["cherry", &head_sha, item_sha, base])?
        } else {
            GitRepo::run_git(wt_path, &["cherry", &head_sha, item_sha])?
        };
        let mut to_apply: Vec<String> = Vec::new();
        for line in cherry_out.lines() {
            let mut parts = line.split_whitespace();
            if let (Some(sign), Some(sha)) = (parts.next(), parts.next()) {
                if sign == "+" {
                    to_apply.push(sha.to_string());
                }
            }
        }

        if to_apply.is_empty() {
            return Ok(ApplyResult::Applied {
                head_sha,
                skipped_already_landed: true,
            });
        }

        if strategy == "ff-only" {
            let out = Command::new("git")
                .current_dir(wt_path)
                .args(["merge", "--ff-only", item_sha])
                .output()?;
            if out.status.success() {
                let new_head = GitRepo::run_git(wt_path, &["rev-parse", "HEAD"])?.trim().to_string();
                return Ok(ApplyResult::Applied {
                    head_sha: new_head,
                    skipped_already_landed: false,
                });
            }
            return Ok(ApplyResult::Conflict {
                files: Vec::new(),
                stderr: String::from_utf8_lossy(&out.stderr).into_owned(),
            });
        }

        if strategy == "merge" {
            let out = Command::new("git")
                .current_dir(wt_path)
                .args(["merge", "--no-ff", "--no-edit", item_sha])
                .output()
                .context("failed to run git merge --no-ff")?;
            if out.status.success() {
                let new_head = GitRepo::run_git(wt_path, &["rev-parse", "HEAD"])?.trim().to_string();
                return Ok(ApplyResult::Applied {
                    head_sha: new_head,
                    skipped_already_landed: false,
                });
            }
            let files = conflicted_files(wt_path);
            let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
            let _ = Command::new("git")
                .current_dir(wt_path)
                .args(["merge", "--abort"])
                .output();
            let _ = GitRepo::run_git(wt_path, &["reset", "--hard", &head_sha]);
            return Ok(ApplyResult::Conflict { files, stderr });
        }

        let mut args: Vec<&str> = vec!["cherry-pick"];
        if strategy == "squash" {
            args.push("--no-commit");
        }
        for sha in &to_apply {
            args.push(sha.as_str());
        }

        let out = Command::new("git")
            .current_dir(wt_path)
            .args(&args)
            .output()
            .context("failed to run git cherry-pick")?;

        if !out.status.success() {
            let files = conflicted_files(wt_path);
            let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
            let _ = Command::new("git")
                .current_dir(wt_path)
                .args(["cherry-pick", "--abort"])
                .output();
            let _ = GitRepo::run_git(wt_path, &["reset", "--hard", &head_sha]);
            return Ok(ApplyResult::Conflict { files, stderr });
        }

        if strategy == "squash" {
            let subject = GitRepo::run_git(wt_path, &["log", "-1", "--format=%s", item_sha])?
                .trim()
                .to_string();
            GitRepo::run_git(wt_path, &["commit", "-m", &subject])?;
        }

        let new_head = GitRepo::run_git(wt_path, &["rev-parse", "HEAD"])?.trim().to_string();
        Ok(ApplyResult::Applied {
            head_sha: new_head,
            skipped_already_landed: false,
        })
    }

    /// List files changed between `base_sha` and `head_sha` inside `wt_path`.
    pub fn changed_paths(&self, wt_path: &Path, base_sha: &str, head_sha: &str) -> Result<Vec<String>> {
        let range = format!("{base_sha}..{head_sha}");
        let out = GitRepo::run_git(wt_path, &["diff", "--name-only", &range])?;
        Ok(out
            .lines()
            .map(str::trim)
            .filter(|l| !l.is_empty())
            .map(ToOwned::to_owned)
            .collect())
    }

    /// Single atomic CAS linearization point:
    /// `git push --atomic --force-with-lease=refs/heads/<target>:<base_sha> <remote> <new_sha>:refs/heads/<target> [:<ref1> ...]`
    ///
    /// Runs `git push` from `wt_path` with `GIT_MQ_INTERNAL_PUSH=1` while the caller holds
    /// `DrainLock`, authorizing the push cleanly through the installed `pre-push` guard hook.
    #[allow(clippy::too_many_arguments)]
    pub fn atomic_push_and_cleanup(
        &self,
        wt_path: &Path,
        remote: Option<&str>,
        target_branch: &str,
        expected_base_sha: &str,
        candidate_sha: &str,
        delete_queue_refs: &[String],
        sync_queue_refs: bool,
    ) -> Result<PushOutcome> {
        let target_ref = format!("refs/heads/{target_branch}");

        if let Some(rem) = remote {
            let lease = format!("--force-with-lease={target_ref}:{expected_base_sha}");
            let target_push = format!("{candidate_sha}:{target_ref}");
            let mut args = vec!["push", "--atomic", &lease, rem, &target_push];
            let del_specs: Vec<String> = if sync_queue_refs {
                delete_queue_refs.iter().map(|r| format!(":{r}")).collect()
            } else {
                Vec::new()
            };
            for d in &del_specs {
                args.push(d.as_str());
            }

            let out = Command::new("git")
                .current_dir(wt_path)
                .env("GIT_MQ_INTERNAL_PUSH", "1")
                .args(&args)
                .output()
                .context("failed to run git push --atomic")?;

            if out.status.success() {
                // Mirror ref cleanup locally as well.
                for r in delete_queue_refs {
                    let _ = GitRepo::run_git(&self.root, &["update-ref", "-d", r]);
                }
                let _ = GitRepo::run_git(
                    &self.root,
                    &["update-ref", &format!("refs/remotes/{rem}/{target_branch}"), candidate_sha],
                );
                return Ok(PushOutcome::Pushed);
            }

            let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
            // Fallback for older remotes without --atomic support.
            if stderr.contains("does not support atomic") {
                let fb = Command::new("git")
                    .current_dir(wt_path)
                    .env("GIT_MQ_INTERNAL_PUSH", "1")
                    .args(["push", &lease, rem, &target_push])
                    .output()?;
                if !fb.status.success() {
                    let fb_err = String::from_utf8_lossy(&fb.stderr).into_owned();
                    if is_lease_or_race_error(&fb_err) {
                        return Ok(PushOutcome::StaleLease(fb_err));
                    }
                    bail!("git push failed: {fb_err}");
                }
                let del_rem = if sync_queue_refs { Some(rem) } else { None };
                for r in delete_queue_refs {
                    let _ = self.delete_ref(del_rem, r);
                }
                let _ = GitRepo::run_git(
                    &self.root,
                    &["update-ref", &format!("refs/remotes/{rem}/{target_branch}"), candidate_sha],
                );
                return Ok(PushOutcome::Pushed);
            }

            if is_lease_or_race_error(&stderr) {
                return Ok(PushOutcome::StaleLease(stderr));
            }
            bail!("git push --atomic failed: {stderr}");
        }

        // Local-only mode: single atomic `git update-ref --stdin` transaction with CAS check!
        let mut child = Command::new("git")
            .current_dir(&self.root)
            .args(["update-ref", "--stdin"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .context("failed to spawn git update-ref --stdin")?;

        {
            let stdin = child.stdin.as_mut().ok_or_else(|| anyhow!("missing stdin"))?;
            writeln!(stdin, "start")?;
            writeln!(stdin, "update {target_ref} {candidate_sha} {expected_base_sha}")?;
            for r in delete_queue_refs {
                writeln!(stdin, "delete {r}")?;
            }
            writeln!(stdin, "commit")?;
        }
        let out = child.wait_with_output()?;
        if out.status.success() {
            Ok(PushOutcome::Pushed)
        } else {
            let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
            if stderr.contains("is at") || stderr.contains("but expected") || stderr.contains("cannot lock") {
                Ok(PushOutcome::StaleLease(stderr))
            } else {
                bail!("local atomic update-ref failed: {stderr}");
            }
        }
    }

    /// Count how many commits `HEAD` is behind `target_rev`.
    pub fn commits_behind(&self, target_rev: &str) -> usize {
        if target_rev.is_empty() {
            return 0;
        }
        let range = format!("HEAD..{target_rev}");
        GitRepo::run_git(&self.root, &["rev-list", "--count", &range])
            .ok()
            .and_then(|s| s.trim().parse::<usize>().ok())
            .unwrap_or(0)
    }

    /// Rebase the current worktree's `HEAD` onto `target_rev`, aborting cleanly on conflict.
    pub fn rebase_onto(&self, target_rev: &str) -> Result<RebaseOutcome> {
        let out = Command::new("git")
            .current_dir(&self.root)
            .args(["rebase", target_rev])
            .output()
            .context("failed to execute git rebase")?;
        if out.status.success() {
            let head_sha = self.rev_parse("HEAD")?;
            return Ok(RebaseOutcome::Synced { head_sha });
        }
        let files = conflicted_files(&self.root);
        let stderr = String::from_utf8_lossy(&out.stderr).trim().to_string();
        let _ = GitRepo::run_git(&self.root, &["rebase", "--abort"]);
        Ok(RebaseOutcome::Conflict { files, stderr })
    }

    /// Rebase the current branch's commits strictly after `old_base` onto `new_base`
    /// (`git rebase --onto <new_base> <old_base>`), aborting cleanly on conflict.
    pub fn rebase_onto_cutpoint(&self, new_base: &str, old_base: &str) -> Result<RebaseOutcome> {
        let out = Command::new("git")
            .current_dir(&self.root)
            .args(["rebase", "--onto", new_base, old_base])
            .output()
            .context("failed to execute git rebase --onto")?;
        if out.status.success() {
            let head_sha = self.rev_parse("HEAD")?;
            return Ok(RebaseOutcome::Synced { head_sha });
        }
        let files = conflicted_files(&self.root);
        let stderr = String::from_utf8_lossy(&out.stderr).trim().to_string();
        let _ = GitRepo::run_git(&self.root, &["rebase", "--abort"]);
        Ok(RebaseOutcome::Conflict { files, stderr })
    }

    /// Create a tiny orphan empty-tree commit carrying `payload` as its commit message.
    /// Valid on every Git server (unlike pushing bare blob SHAs to refs).
    pub fn create_lease_commit(&self, payload: &str) -> Result<String> {
        let mut tree_child = Command::new("git")
            .current_dir(&self.root)
            .args(["hash-object", "-t", "tree", "-w", "--stdin"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .context("spawn git hash-object -t tree")?;
        drop(tree_child.stdin.take());
        let tree_out = tree_child.wait_with_output()?;
        if !tree_out.status.success() {
            bail!(
                "git hash-object -t tree failed: {}",
                String::from_utf8_lossy(&tree_out.stderr).trim()
            );
        }
        let empty_tree = String::from_utf8_lossy(&tree_out.stdout).trim().to_string();

        let out = Command::new("git")
            .current_dir(&self.root)
            .env("GIT_AUTHOR_NAME", "git-mq")
            .env("GIT_AUTHOR_EMAIL", "git-mq@local")
            .env("GIT_COMMITTER_NAME", "git-mq")
            .env("GIT_COMMITTER_EMAIL", "git-mq@local")
            .args(["-c", "commit.gpgsign=false", "commit-tree", &empty_tree, "-m", payload])
            .output()
            .context("spawn git commit-tree")?;
        if !out.status.success() {
            bail!(
                "git commit-tree failed: {}",
                String::from_utf8_lossy(&out.stderr).trim()
            );
        }
        Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
    }

    /// Fetch refs under `prefix` from `remote` into local mirror refs (best-effort).
    pub fn fetch_ref_prefix(&self, remote: &str, prefix: &str) {
        let spec = format!("+{prefix}*:{prefix}*");
        let _ = Command::new("git")
            .current_dir(&self.root)
            .args(["fetch", "--prune", "--no-tags", remote, &spec])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }

    /// Read the raw commit message body stored on a lease ref, returning `(sha, body)`.
    pub fn read_lease_ref(&self, ref_name: &str) -> Option<(String, String)> {
        let sha = self.rev_parse_opt(ref_name)?;
        let body = GitRepo::run_git(&self.root, &["log", "-1", "--format=%B", &sha]).ok()?;
        Some((sha, body.trim().to_string()))
    }

    /// Atomic compare-and-swap on a ref (`expected_old == None` requires ref not to exist).
    /// Returns `Ok(true)` iff this caller won the CAS.
    pub fn cas_update_ref(
        &self,
        remote: Option<&str>,
        ref_name: &str,
        new_sha: &str,
        expected_old: Option<&str>,
    ) -> Result<bool> {
        if let Some(rem) = remote {
            let lease_arg = match expected_old {
                Some(old) => format!("--force-with-lease={ref_name}:{old}"),
                None => format!("--force-with-lease={ref_name}:"),
            };
            let refspec = format!("{new_sha}:{ref_name}");
            let out = Command::new("git")
                .current_dir(&self.root)
                .args(["push", "--atomic", &lease_arg, rem, &refspec])
                .output()
                .context("spawn git push --force-with-lease for claim")?;
            if out.status.success() {
                let _ = GitRepo::run_git(&self.root, &["update-ref", ref_name, new_sha]);
                return Ok(true);
            }
            let stderr = String::from_utf8_lossy(&out.stderr);
            if is_lease_or_race_error(&stderr) || stderr.contains("already exists") {
                return Ok(false);
            }
            bail!("git push claim CAS failed: {}", stderr.trim());
        }

        let old_arg = expected_old.unwrap_or("0000000000000000000000000000000000000000");
        let out = Command::new("git")
            .current_dir(&self.root)
            .args(["update-ref", ref_name, new_sha, old_arg])
            .output()
            .context("spawn git update-ref CAS")?;
        if out.status.success() {
            return Ok(true);
        }
        let stderr = String::from_utf8_lossy(&out.stderr);
        if is_lease_or_race_error(&stderr)
            || stderr.contains("is at")
            || stderr.contains("but expected")
            || stderr.contains("already exists")
        {
            return Ok(false);
        }
        bail!("git update-ref claim CAS failed: {}", stderr.trim());
    }

    /// Return a compact commit diff preview for `sha` (used by TUI `[Enter]`).
    pub fn show_diff_summary(&self, sha: &str) -> Result<String> {
        GitRepo::run_git(
            &self.root,
            &["--no-optional-locks", "show", "--stat", "--patch", "-n", "1", sha],
        )
    }

    /// Return changed file paths between `base_sha` and `head_sha` (or within `head_sha` alone).
    pub fn changed_files_between(&self, base_sha: Option<&str>, head_sha: &str) -> Vec<String> {
        let out = match base_sha.map(str::trim).filter(|s| !s.is_empty()) {
            Some(base) => GitRepo::run_git(&self.root, &["diff", "--name-only", &format!("{base}..{head_sha}")])
                .or_else(|_| GitRepo::run_git(&self.root, &["diff-tree", "--no-commit-id", "--name-only", "-r", head_sha])),
            None => GitRepo::run_git(&self.root, &["diff-tree", "--no-commit-id", "--name-only", "-r", head_sha]),
        };
        out.map(|s| {
            s.lines()
                .map(str::trim)
                .filter(|l| !l.is_empty())
                .map(ToOwned::to_owned)
                .collect()
        })
        .unwrap_or_default()
    }

    pub fn commit_title_and_body(&self, rev: &str) -> (Option<String>, String) {
        let Ok(raw) = GitRepo::run_git(
            &self.root,
            &["--no-optional-locks", "log", "-1", "--format=%s%x00%b", rev],
        ) else {
            return (None, String::new());
        };
        let (title, body) = raw.split_once('\0').unwrap_or((raw.as_str(), ""));
        let title = title.trim();
        (
            (!title.is_empty()).then(|| title.to_string()),
            body.trim().to_string(),
        )
    }
    pub fn is_ancestor_in(dir: &Path, ancestor: &str, descendant: &str) -> bool {
        Command::new("git")
            .current_dir(dir)
            .args(["merge-base", "--is-ancestor", ancestor, descendant])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .map(|s| s.success())
            .unwrap_or(false)
    }

    pub fn is_worktree_clean_at(wt_path: &Path) -> Result<bool> {
        let out = Self::run_git(wt_path, &["status", "--porcelain"])?;
        Ok(out.trim().is_empty())
    }

    pub fn has_unlanded_commits_at(wt_path: &Path, target_sha: &str) -> bool {
        if target_sha.is_empty() {
            return false;
        }
        let Ok(head) = Self::run_git(wt_path, &["rev-parse", "--verify", "HEAD"]) else {
            return false;
        };
        let head = head.trim();
        if Self::is_ancestor_in(wt_path, head, target_sha) {
            return false;
        }
        let Ok(cherry) = Self::run_git(wt_path, &["cherry", target_sha, head]) else {
            return true;
        };
        cherry.lines().any(|line| line.starts_with("+ "))
    }

    /// Build arguments for `git-twig` (`new -b <branch> <dest> <base>` or `new --detach <dest> <base>`).
    pub fn build_twig_add_args(branch: Option<&str>, wt_path: &str, base_sha: &str) -> Vec<String> {
        match branch {
            Some(b) => vec![
                "new".into(),
                "-b".into(),
                b.into(),
                wt_path.into(),
                base_sha.into(),
            ],
            None => vec![
                "new".into(),
                "--detach".into(),
                wt_path.into(),
                base_sha.into(),
            ],
        }
    }

    /// Locate `git-twig` on `PATH`, if installed.
    pub fn find_git_twig_bin() -> Option<PathBuf> {
        let path_var = std::env::var_os("PATH")?;
        for dir in std::env::split_paths(&path_var) {
            for name in ["git-twig", "git-twig.exe"] {
                let cand = dir.join(name);
                if cand.is_file() {
                    return Some(cand);
                }
            }
        }
        None
    }

    /// Materialize a linked worktree using the configured backend (`git` default, or opt-in
    /// `twig` / `auto`), falling back cleanly to `git worktree add` if `git-twig` is unavailable
    /// or fails on the target filesystem.
    pub fn add_worktree_with_backend(
        repo_root: &Path,
        backend: crate::engine::config::WorktreeBackend,
        branch: Option<&str>,
        wt_path: &str,
        base_sha: &str,
    ) -> Result<()> {
        use crate::engine::config::WorktreeBackend;
        let eff = backend.effective();
        if matches!(eff, WorktreeBackend::Twig | WorktreeBackend::Auto) {
            if let Some(twig) = Self::find_git_twig_bin() {
                let args = Self::build_twig_add_args(branch, wt_path, base_sha);
                if let Ok(out) = Command::new(&twig).current_dir(repo_root).args(&args).output() {
                    if out.status.success() {
                        return Ok(());
                    }
                }
            }
        }
        match branch {
            Some(b) => {
                Self::run_git(repo_root, &["worktree", "add", "-B", b, wt_path, base_sha])?;
            }
            None => {
                Self::run_git(
                    repo_root,
                    &["worktree", "add", "--detach", "--force", wt_path, base_sha],
                )?;
            }
        }
        Ok(())
    }

    pub fn run_git(dir: &Path, args: &[&str]) -> Result<String> {
        let out = Command::new("git")
            .current_dir(dir)
            .args(args)
            .output()
            .with_context(|| format!("failed to spawn git {}", args.join(" ")))?;
        git_stdout(out, args)
    }
}

fn git_stdout(out: std::process::Output, args: &[&str]) -> Result<String> {
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr);
        bail!("git {} failed: {}", args.join(" "), stderr.trim());
    }
    Ok(String::from_utf8_lossy(&out.stdout).into_owned())
}

fn conflicted_files(wt_path: &Path) -> Vec<String> {
    let Ok(out) = Command::new("git")
        .current_dir(wt_path)
        .args(["diff", "--name-only", "--diff-filter=U", "-z"])
        .output()
    else {
        return Vec::new();
    };
    if !out.status.success() {
        return Vec::new();
    }
    parse_nul_paths(&out.stdout)
}

/// Parse NUL-delimited file paths from `git ... -z` output without trimming whitespace in filenames.
fn parse_nul_paths(raw: &[u8]) -> Vec<String> {
    let mut files = Vec::new();
    for part in raw.split(|&b| b == 0) {
        if part.is_empty() {
            continue;
        }
        let path = String::from_utf8_lossy(part).into_owned();
        if !files.iter().any(|f| f == &path) {
            files.push(path);
        }
    }
    files
}

/// Parse conflicted file paths from `git merge-tree --write-tree --name-only -z` stdout.
/// Format: NUL-separated fields where field 0 is the tree OID, fields 1..empty are exact
/// conflicted file paths, followed by an empty field and informational messages.
fn parse_merge_tree_conflicts_z(raw: &[u8]) -> Vec<String> {
    let mut files = Vec::new();
    for part in raw.split(|&b| b == 0).skip(1) {
        if part.is_empty() {
            break;
        }
        let path = String::from_utf8_lossy(part).into_owned();
        if !files.iter().any(|f| f == &path) {
            files.push(path);
        }
    }
    files
}

fn is_lease_or_race_error(stderr: &str) -> bool {
    let lower = stderr.to_ascii_lowercase();
    lower.contains("stale info")
        || lower.contains("non-fast-forward")
        || lower.contains("fetch first")
        || lower.contains("rejected")
        || lower.contains("cannot lock ref")
}


#[cfg(test)]
mod conflict_parse_tests {
    use super::{parse_merge_tree_conflicts_z, parse_nul_paths};

    #[test]
    fn parse_nul_paths_preserves_spaces_and_deduplicates() {
        let raw = b"src/a b.rs\0  leading.rs\0src/a b.rs\0\0";
        assert_eq!(parse_nul_paths(raw), vec!["src/a b.rs", "  leading.rs"]);
    }

    #[test]
    fn parse_merge_tree_conflicts_z_stops_at_empty_separator() {
        let raw = b"deadbeef0000\0src/file one.rs\0src/two.rs\0\0Auto-merging src/two.rs\0";
        assert_eq!(
            parse_merge_tree_conflicts_z(raw),
            vec!["src/file one.rs", "src/two.rs"]
        );
    }
}

#[cfg(test)]
mod twig_backend_tests {
    use super::GitRepo;
    use crate::engine::config::{MqConfig, WorktreeBackend};

    #[test]
    fn parses_worktree_backend_defaults_and_opt_in() {
        let def: MqConfig = toml::from_str("").unwrap();
        assert_eq!(def.worktrees.backend, WorktreeBackend::Git);
        for (raw, exp) in [
            ("git", WorktreeBackend::Git),
            ("twig", WorktreeBackend::Twig),
            ("auto", WorktreeBackend::Auto),
        ] {
            let c: MqConfig = toml::from_str(&format!("[worktrees]\nbackend = \"{raw}\"\n")).unwrap();
            assert_eq!(c.worktrees.backend, exp);
        }
    }

    #[test]
    fn twig_add_args_constructs_branch_and_detached_forms() {
        assert_eq!(
            GitRepo::build_twig_add_args(Some("wt/feat"), "/tmp/w", "abc123"),
            vec!["new", "-b", "wt/feat", "/tmp/w", "abc123"]
        );
        assert_eq!(
            GitRepo::build_twig_add_args(None, "/tmp/w", "abc123"),
            vec!["new", "--detach", "/tmp/w", "abc123"]
        );
    }

    #[test]
    fn add_worktree_with_twig_backend_falls_back_cleanly_to_git() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("repo");
        std::fs::create_dir_all(&repo).unwrap();
        GitRepo::run_git(&repo, &["init", "-b", "main"]).unwrap();
        GitRepo::run_git(&repo, &["config", "user.email", "test@example.com"]).unwrap();
        GitRepo::run_git(&repo, &["config", "user.name", "Test"]).unwrap();
        std::fs::write(repo.join("a.txt"), "hi\n").unwrap();
        GitRepo::run_git(&repo, &["add", "a.txt"]).unwrap();
        GitRepo::run_git(&repo, &["config", "commit.gpgsign", "false"]).unwrap();
        GitRepo::run_git(&repo, &["commit", "-m", "init"]).unwrap();
        let sha = GitRepo::run_git(&repo, &["rev-parse", "HEAD"]).unwrap();
        let wt = tmp.path().join("wt1");
        GitRepo::add_worktree_with_backend(
            &repo,
            WorktreeBackend::Twig,
            Some("wt/fallback"),
            wt.to_str().unwrap(),
            sha.trim(),
        )
        .unwrap();
        assert!(wt.join("a.txt").exists());
    }
}
