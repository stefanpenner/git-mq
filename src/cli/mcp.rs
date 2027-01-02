use anyhow::Result;
use serde::Deserialize;
use serde_json::{json, Value};
use std::io::{self, Write};

use crate::core::state::Priority;
use crate::engine::app::{
    build_impact_json, build_status_json, submit_with_side_effects, watch_item, WatchOutcome,
};
use crate::engine::claim::claim_failure;
use crate::engine::config::load_trusted_config;
use crate::engine::git::GitRepo;
use crate::engine::lock::MqPaths;
use crate::engine::queue::{cancel_item, retry_item, SubmitOptions};
use crate::engine::store::{load_failures, load_state};
use crate::engine::sync::sync_worktree;
use crate::engine::wt::{self, wt_dag, wt_new, wt_renew, wt_rm, WtNewOptions};
use std::path::PathBuf;

/// Thin stdio JSON-RPC 2.0 MCP server exposing git-mq tools directly to coding agents.
pub fn serve_stdio(repo: &GitRepo, paths: &MqPaths) -> Result<()> {
    let stdin = io::stdin();
    let stdout = io::stdout();
    let mut line = String::new();
    loop {
        line.clear();
        if stdin.read_line(&mut line)? == 0 {
            break;
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let req: Value = match serde_json::from_str(trimmed) {
            Ok(v) => v,
            Err(e) => {
                let err = json!({
                    "jsonrpc": "2.0",
                    "id": Value::Null,
                    "error": { "code": -32700, "message": format!("parse error: {e}") }
                });
                write_response(&stdout, &err)?;
                continue;
            }
        };

        let id = req.get("id").cloned();
        let method = req.get("method").and_then(|m| m.as_str()).unwrap_or("");
        let params = req.get("params").cloned().unwrap_or(json!({}));

        // Notifications have no `id` and expect no reply.
        let Some(req_id) = id else {
            continue;
        };
        if method.starts_with("notifications/") {
            continue;
        }

        let response = match method {
            "initialize" => json!({
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "protocolVersion": "2024-11-05",
                    "capabilities": { "tools": {} },
                    "serverInfo": {
                        "name": "git-mq",
                        "version": env!("CARGO_PKG_VERSION")
                    }
                }
            }),
            "ping" => json!({ "jsonrpc": "2.0", "id": req_id, "result": {} }),
            "tools/list" => json!({
                "jsonrpc": "2.0",
                "id": req_id,
                "result": { "tools": tool_definitions() }
            }),
            "tools/call" => {
                let name = params.get("name").and_then(|v| v.as_str()).unwrap_or("");
                let args = params.get("arguments").cloned().unwrap_or(json!({}));
                match dispatch_tool(repo, paths, name, &args) {
                    Ok(payload) => json!({
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {
                            "content": [{
                                "type": "text",
                                "text": serde_json::to_string(&payload).unwrap_or_default()
                            }]
                        }
                    }),
                    Err(e) => json!({
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {
                            "isError": true,
                            "content": [{ "type": "text", "text": e.to_string() }]
                        }
                    }),
                }
            }
            _ => json!({
                "jsonrpc": "2.0",
                "id": req_id,
                "error": { "code": -32601, "message": format!("method not found: {method}") }
            }),
        };

        write_response(&stdout, &response)?;
    }
    Ok(())
}

fn write_response(stdout: &io::Stdout, response: &Value) -> Result<()> {
    let mut bytes = serde_json::to_vec(response)?;
    bytes.push(b'\n');
    let mut out = stdout.lock();
    out.write_all(&bytes)?;
    out.flush()?;
    Ok(())
}

fn tool_definitions() -> Value {
    json!([
        {
            "name": "mq_submit",
            "description": "Pin a commit (default HEAD) and enqueue it in git-mq. Prefer `wait: true` (directly or via a watcher subagent/agent) to block passively until landed or receive the <=2 KB failure card; for stacked submits, pass `wait: false` and follow up with `git mq watch <id>`.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "branch": { "type": "string" },
                    "name": { "type": "string" },
                    "priority": { "type": "string", "enum": ["low", "normal", "high", "urgent"] },
                    "after": { "type": "array", "items": { "type": "string" } },
                    "replaces": { "type": "string" },
                    "author_family": { "type": "string", "enum": ["anthropic", "openai", "google"] },
                    "author_model": { "type": "string" },
                    "group": { "type": "string" },
                    "task_id": { "type": "string" },
                    "owner": { "type": "string" },
                    "session": { "type": "string" },
                    "local_only": { "type": "boolean" },
                    "allow_dirty": { "type": "boolean" },
                    "no_preflight": { "type": "boolean" },
                    "drain": { "type": "boolean" },
                    "wait": { "type": "boolean" },
                    "poll_ms": { "type": "integer" }
                }
            }
        },
        {
            "name": "mq_status",
            "description": "Return compact queue status, active batch, and next_action.",
            "inputSchema": { "type": "object", "properties": {} }
        },
        {
            "name": "mq_failures",
            "description": "Return <=2 KB failure cards for quarantined items.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "latest": { "type": "boolean" },
                    "id": { "type": "string" }
                }
            }
        },
        {
            "name": "mq_stats",
            "description": "Return queue latency, failure rate, conflict rate, and throughput.",
            "inputSchema": { "type": "object", "properties": {} }
        },
        {
            "name": "mq_retry",
            "description": "Re-enqueue a quarantined item by id.",
            "inputSchema": {
                "type": "object",
                "required": ["id"],
                "properties": {
                    "id": { "type": "string" },
                    "local_only": { "type": "boolean" }
                }
            }
        },
        {
            "name": "mq_claim",
            "description": "Atomically claim one quarantined failure or abandoned worktree via Git CAS lease so only one agent fixes it.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "id": { "type": "string" },
                    "owner": { "type": "string" },
                    "session": { "type": "string" },
                    "ttl": { "type": "integer" },
                    "local_only": { "type": "boolean" }
                }
            }
        },
        {
            "name": "mq_sync",
            "description": "Rebase the current clean worktree onto the latest target branch tip.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "local_only": { "type": "boolean" }
                }
            }
        },
        {
            "name": "mq_who",
            "description": "Look up which queue item, group, and agent session produced a landed commit.",
            "inputSchema": {
                "type": "object",
                "required": ["rev"],
                "properties": {
                    "rev": { "type": "string" }
                }
            }
        },
        {
            "name": "mq_cancel",
            "description": "Cancel a queued item by id.",
            "inputSchema": {
                "type": "object",
                "required": ["id"],
                "properties": {
                    "id": { "type": "string" },
                    "local_only": { "type": "boolean" }
                }
            }
        },
        {
            "name": "mq_wt_new",
            "description": "Create a leased linked worktree branched from target or parent lease(s).",
            "inputSchema": {
                "type": "object",
                "required": ["name"],
                "properties": {
                    "name": { "type": "string" },
                    "group": { "type": "string" },
                    "kind": { "type": "string", "enum": ["feature", "repair"] },
                    "locks": { "type": "array", "items": { "type": "string" } },
                    "from": { "type": "array", "items": { "type": "string" } },
                    "after": { "type": "array", "items": { "type": "string" } },
                    "path": { "type": "string" },
                    "ttl": { "type": "integer" },
                    "owner": { "type": "string" },
                    "session": { "type": "string" },
                    "pid": { "type": "integer" }
                }
            }
        },
        {
            "name": "mq_wt_renew",
            "description": "Extend TTL on an active worktree lease.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "name": { "type": "string" },
                    "ttl": { "type": "integer" }
                }
            }
        },
        {
            "name": "mq_wt_dag",
            "description": "Return the live worktree and queue dependency DAG.",
            "inputSchema": { "type": "object", "properties": {} }
        },
        {
            "name": "mq_wt_rm",
            "description": "Remove a leased worktree (set archive=true to snapshot uncommitted/unlanded work to refs/mq/archived/<name> first).",
            "inputSchema": {
                "type": "object",
                "required": ["name"],
                "properties": {
                    "name": { "type": "string" },
                    "archive": { "type": "boolean" },
                    "force": { "type": "boolean" }
                }
            }
        },
        {
            "name": "mq_impact",
            "description": "Analyze build-graph impact (`affected` and `verify` targets) and pairwise independence for one or two refs.",
            "inputSchema": {
                "type": "object",
                "required": ["ref_a"],
                "properties": {
                    "ref_a": { "type": "string" },
                    "ref_b": { "type": "string" },
                    "local_only": { "type": "boolean" }
                }
            }
        }
    ])
}

fn dispatch_tool(repo: &GitRepo, paths: &MqPaths, name: &str, args: &Value) -> Result<Value> {
    match name {
        "mq_submit" => {
            let prio = args
                .get("priority")
                .and_then(|v| v.as_str())
                .and_then(Priority::parse_str)
                .unwrap_or(Priority::Normal);
            let after: Vec<String> = args
                .get("after")
                .and_then(|v| v.as_array())
                .map(|arr| {
                    arr.iter()
                        .filter_map(|v| v.as_str().map(ToOwned::to_owned))
                        .collect()
                })
                .unwrap_or_default();
            let local_only = args.get("local_only").and_then(|v| v.as_bool()).unwrap_or(false);
            let force_drain = args.get("drain").and_then(|v| v.as_bool()).unwrap_or(false);
            let wait = args.get("wait").and_then(|v| v.as_bool()).unwrap_or(false);
            let poll_ms = args.get("poll_ms").and_then(|v| v.as_u64()).unwrap_or(250);
            let res = submit_with_side_effects(
                repo,
                paths,
                &SubmitOptions {
                    branch: args.get("branch").and_then(|v| v.as_str()).map(ToOwned::to_owned),
                    name: args.get("name").and_then(|v| v.as_str()).map(ToOwned::to_owned),
                    priority: prio,
                    after,
                    replaces: args.get("replaces").and_then(|v| v.as_str()).map(ToOwned::to_owned),
                    owner: args
                        .get("owner")
                        .and_then(|v| v.as_str())
                        .map(ToOwned::to_owned)
                        .or_else(|| std::env::var("MQ_OWNER").ok().filter(|v| !v.trim().is_empty())),
                    session: args
                        .get("session")
                        .and_then(|v| v.as_str())
                        .map(ToOwned::to_owned)
                        .or_else(|| {
                            std::env::var("MQ_SESSION")
                                .ok()
                                .filter(|v| !v.trim().is_empty())
                        }),
                    group: args
                        .get("group")
                        .and_then(|v| v.as_str())
                        .map(ToOwned::to_owned),
                    task_id: args
                        .get("task_id")
                        .and_then(|v| v.as_str())
                        .map(ToOwned::to_owned),
                    local_only,
                    allow_dirty: args.get("allow_dirty").and_then(|v| v.as_bool()).unwrap_or(false),
                    no_preflight: args
                        .get("no_preflight")
                        .and_then(|v| v.as_bool())
                        .unwrap_or(false),
                    author_family: args.get("author_family").map(Deserialize::deserialize).transpose()?,
                    author_model: args.get("author_model").map(Deserialize::deserialize).transpose()?,
                    register_watcher_pid: wait.then(std::process::id),
                },
                force_drain,
            )?;
            if let Some(guard) = res.watch_guard {
                match watch_item(
                    repo,
                    paths,
                    &res.item.id,
                    poll_ms,
                    guard,
                    |_, _, _| {},
                )? {
                    WatchOutcome::Landed(item) => return Ok(serde_json::to_value(&*item)?),
                    WatchOutcome::Quarantined {
                        item,
                        failure_card_json,
                    } => {
                        if let Some(raw) = failure_card_json {
                            if let Ok(card) = serde_json::from_str::<Value>(&raw) {
                                return Ok(card);
                            }
                        }
                        return Ok(serde_json::to_value(&*item)?);
                    }
                }
            }
            let mut val = serde_json::to_value(&res.item)?;
            if let Some(obj) = val.as_object_mut() {
                obj.insert(
                    "next_action".into(),
                    json!(format!(
                        "Watch `{id}` with `git mq watch {id}` (directly or via a watcher subagent/agent); on exit 1 (quarantined), fix the failure card and run `git mq submit --replaces {id} --wait` (or `git mq cancel {id}`).",
                        id = res.item.id
                    )),
                );
                if res.auto_drain_spawned {
                    obj.insert("auto_drain_spawned".into(), json!(true));
                }
                if !res.overlaps.is_empty() {
                    obj.insert("overlaps".into(), json!(res.overlaps));
                }
            }
            Ok(val)
        }
        "mq_status" => build_status_json(repo, paths),
        "mq_failures" => {
            let mut list = load_failures(paths)?;
            if let Some(id) = args.get("id").and_then(|v| v.as_str()) {
                list.retain(|r| wt::matches_card_or_lease(&r.item_id, r.lease_id.as_deref(), id));
            } else if args.get("latest").and_then(|v| v.as_bool()).unwrap_or(false) {
                list.truncate(1);
            }
            Ok(serde_json::to_value(list)?)
        }
        "mq_stats" => {
            let (cfg, _) = load_trusted_config(repo, None, None, None)?;
            let target_branch = repo.detect_target_branch(None, &cfg.queue.target_branch)?;
            let state = load_state(paths, repo, &target_branch, "", cfg.queue.batch_size);
            Ok(serde_json::to_value(state.compute_stats())?)
        }
        "mq_retry" => {
            let id = args
                .get("id")
                .and_then(|v| v.as_str())
                .ok_or_else(|| anyhow::anyhow!("missing required argument 'id'"))?;
            let local_only = args.get("local_only").and_then(|v| v.as_bool()).unwrap_or(false);
            Ok(serde_json::to_value(retry_item(repo, paths, id, local_only)?)?)
        }
        "mq_claim" => {
            let id = args.get("id").and_then(|v| v.as_str());
            let owner = args.get("owner").and_then(|v| v.as_str()).unwrap_or("agent");
            let session = args
                .get("session")
                .and_then(|v| v.as_str())
                .map(ToOwned::to_owned)
                .or_else(|| std::env::var("MQ_SESSION").ok().filter(|v| !v.trim().is_empty()));
            let ttl = args.get("ttl").and_then(|v| v.as_u64()).unwrap_or(1800);
            let local_only = args.get("local_only").and_then(|v| v.as_bool()).unwrap_or(false);
            Ok(serde_json::to_value(claim_failure(
                repo,
                paths,
                id,
                owner,
                session.as_deref(),
                ttl,
                local_only,
            )?)?)
        }
        "mq_sync" => {
            let local_only = args.get("local_only").and_then(|v| v.as_bool()).unwrap_or(false);
            Ok(serde_json::to_value(sync_worktree(repo, local_only)?)?)
        }
        "mq_cancel" => {
            let id = args
                .get("id")
                .and_then(|v| v.as_str())
                .ok_or_else(|| anyhow::anyhow!("missing required argument 'id'"))?;
            let local_only = args.get("local_only").and_then(|v| v.as_bool()).unwrap_or(false);
            let (item, cascaded) = cancel_item(repo, paths, id, local_only)?;
            let mut payload = serde_json::to_value(&item)?;
            payload["cascaded"] = json!(cascaded);
            Ok(payload)
        }
        "mq_who" => {
            let rev = args
                .get("rev")
                .and_then(|v| v.as_str())
                .ok_or_else(|| anyhow::anyhow!("missing required argument 'rev'"))?;
            let rep = crate::engine::queue::lookup_who(repo, paths, rev)?;
            Ok(serde_json::to_value(&rep)?)
        }
        "mq_wt_new" => {
            let wt_name = args
                .get("name")
                .and_then(|v| v.as_str())
                .ok_or_else(|| anyhow::anyhow!("missing required argument 'name'"))?
                .to_string();
            let from = args
                .get("from")
                .and_then(|v| v.as_array())
                .map(|arr| {
                    arr.iter()
                        .filter_map(|v| v.as_str().map(ToOwned::to_owned))
                        .collect()
                })
                .unwrap_or_default();
            let after = args
                .get("after")
                .and_then(|v| v.as_array())
                .map(|arr| {
                    arr.iter()
                        .filter_map(|v| v.as_str().map(ToOwned::to_owned))
                        .collect()
                })
                .unwrap_or_default();
            let path = args.get("path").and_then(|v| v.as_str()).map(PathBuf::from);
            let ttl = args.get("ttl").and_then(|v| v.as_u64());
            let owner = args.get("owner").and_then(|v| v.as_str()).map(ToOwned::to_owned);
            let session = args.get("session").and_then(|v| v.as_str()).map(ToOwned::to_owned);
            let pid = args.get("pid").and_then(|v| v.as_u64()).map(|p| p as u32);
            let locks = args
                .get("locks")
                .and_then(|v| v.as_array())
                .map(|arr| {
                    arr.iter()
                        .filter_map(|x| x.as_str().map(ToOwned::to_owned))
                        .collect()
                })
                .unwrap_or_default();
            let rep = wt_new(
                repo,
                paths,
                &WtNewOptions {
                    kind: args.get("kind")
                        .map(Deserialize::deserialize)
                        .transpose()?
                        .unwrap_or_default(),
                    name: wt_name,
                    from,
                    after,
                    locks,
                    path,
                    ttl,
                    owner,
                    session,
                    pid,
                    meta: wt::LeaseMeta {
                        group: args
                            .get("group")
                            .and_then(|v| v.as_str())
                            .map(ToOwned::to_owned),
                        ..Default::default()
                    },
                },
            )?;
            Ok(serde_json::to_value(rep)?)
        }
        "mq_wt_renew" => {
            let wt_name = args.get("name").and_then(|v| v.as_str());
            let ttl = args.get("ttl").and_then(|v| v.as_u64());
            Ok(serde_json::to_value(wt_renew(repo, paths, wt_name, ttl)?)?)
        }
        "mq_wt_dag" => Ok(serde_json::to_value(wt_dag(repo, paths)?)?),
        "mq_wt_rm" => {
            let wt_name = args
                .get("name")
                .and_then(|v| v.as_str())
                .ok_or_else(|| anyhow::anyhow!("missing required argument 'name'"))?;
            let archive = args.get("archive").and_then(|v| v.as_bool()).unwrap_or(false);
            let force = args.get("force").and_then(|v| v.as_bool()).unwrap_or(false);
            Ok(serde_json::to_value(wt_rm(repo, paths, wt_name, archive, force)?)?)
        }
        "mq_impact" => {
            let ref_a = args
                .get("ref_a")
                .and_then(|v| v.as_str())
                .ok_or_else(|| anyhow::anyhow!("missing required argument 'ref_a'"))?;
            let ref_b = args.get("ref_b").and_then(|v| v.as_str());
            let local_only = args.get("local_only").and_then(|v| v.as_bool()).unwrap_or(false);
            Ok(build_impact_json(repo, paths, ref_a, ref_b, local_only)?)
        }
        _ => anyhow::bail!("unknown tool '{name}'"),
    }
}
