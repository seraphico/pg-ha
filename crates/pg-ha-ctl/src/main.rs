//! pg-ha-ctl: CLI tool for managing pg-ha clusters
//!
//! Communicates exclusively via the REST API.

mod credentials;
mod tls;

use clap::{Parser, Subcommand};
use credentials::{CredentialError, apply_basic_auth, format_http_result, resolve_credentials};
use serde_json::Value;
use tls::{TlsPathError, build_client, resolve_tls_paths};

/// pg-ha-ctl: Command-line tool for managing pg-ha clusters
#[derive(Parser)]
#[command(name = "pg-ha-ctl", version, about)]
struct Cli {
    /// REST API endpoint of a cluster member
    #[arg(short, long, default_value = "http://127.0.0.1:8008")]
    endpoint: String,

    /// REST username. Overrides the PG_HA_USERNAME environment variable.
    #[arg(long)]
    username: Option<String>,

    /// REST password. Overrides the PG_HA_PASSWORD environment variable.
    #[arg(long)]
    password: Option<String>,

    /// CA certificate for the REST server. Overrides PG_HA_CACERT.
    /// Required when the server certificate is signed by a private CA.
    #[arg(long)]
    cacert: Option<String>,

    /// Client certificate for REST mTLS. Overrides PG_HA_CERT.
    #[arg(long)]
    cert: Option<String>,

    /// Client private key for REST mTLS. Overrides PG_HA_KEY.
    #[arg(long)]
    key: Option<String>,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Show cluster members and their status
    List,
    /// Trigger a switchover to a specified candidate
    Switchover {
        #[arg(long)]
        leader: Option<String>,
        #[arg(long)]
        candidate: Option<String>,
    },
    /// Trigger a manual failover
    Failover {
        #[arg(long)]
        candidate: Option<String>,
    },
    /// Restart PostgreSQL on this node. With --pending: restart every node
    /// that has a pending restart, one at a time in an order PostgreSQL
    /// accepts, checking the cluster after each, and stop at the first problem.
    /// Exit codes with --pending: 0 done or nothing to restart, 1 refused,
    /// stopped or interrupted (run it again to continue).
    Restart {
        /// Restart the cluster's pending nodes instead of this node.
        #[arg(long)]
        pending: bool,
        /// With --pending: print the plan and change nothing.
        #[arg(long, requires = "pending")]
        dry_run: bool,
    },
    /// Reinitialize a node (wipe data and re-clone)
    Reinitialize,
    /// Pause automatic failover
    Pause,
    /// Resume automatic failover
    Resume,
    /// Raft membership: show it, add a node, promote it, cancel a promote
    Member {
        #[command(subcommand)]
        command: MemberCommand,
    },
    /// Quorum recovery for voters that are gone for good. Without flags it
    /// only explains (reads, never writes). Exit codes: 0 done or nothing to
    /// do, 1 error, 2 usage, 3 will heal by itself, 4 refused or needs
    /// acceptance.
    Recover {
        /// Voters declared lost for good (comma separated), exactly as the
        /// explain lists them. Needs --digest.
        #[arg(
            long,
            value_delimiter = ',',
            requires = "digest",
            conflicts_with = "cancel"
        )]
        lost: Option<Vec<String>>,
        /// The digest the explain printed.
        #[arg(long, requires = "lost", conflicts_with = "cancel")]
        digest: Option<String>,
        /// Delete an unused grant.
        #[arg(long)]
        cancel: bool,
        /// After the apply, do not wait for the candidate to become primary.
        #[arg(long, requires = "lost")]
        no_wait: bool,
    },
}

#[derive(Subcommand)]
enum MemberCommand {
    /// Show the Raft membership
    List,
    /// Add a node as a learner. The node must already run with an empty Raft
    /// directory; its node id is in its "Raft node identity" startup log line.
    Add {
        /// Name of the new node (its `name` setting)
        #[arg(long)]
        name: String,
        /// Raft address of the new node, host:port
        #[arg(long)]
        addr: String,
        /// Node id of the new node (16 hex digits)
        #[arg(long)]
        node_id: String,
    },
    /// Make a caught-up learner a voting member. Repeating it completes a
    /// promote that stopped half way.
    Promote {
        /// The learner's name (as `member list` shows it) or node id (16 hex digits)
        target: String,
    },
    /// Remove a node from the cluster. Repeating it continues a removal that
    /// stopped half way; a finished one answers `already_removed`.
    Remove {
        /// The node's name (as `member list` shows it) or node id (16 hex digits)
        target: String,
        /// The node's name, for a target given as a node id that `member list`
        /// shows without one
        #[arg(long)]
        name: Option<String>,
        /// Repeat the command until the removal is finished (at most 10
        /// minutes), as long as the cluster answers "still draining", "the
        /// new leader is finishing" or "temporarily unavailable". Without
        /// it an unfinished removal exits with code 3
        #[arg(long)]
        wait: bool,
    },
    /// Roll an unfinished promote (a joint configuration) back: the node is a
    /// learner again. Also cancels a removal that is still waiting to drain
    /// (before the node is recorded as removed); after that it is refused.
    Cancel,
}
/// How long `recover --lost` waits for the candidate to become primary.
const RECOVER_WAIT: std::time::Duration = std::time::Duration::from_secs(60);
/// Pause between two reads of `restart_plan` while `restart --pending` follows a plan.
const RESTART_POLL: std::time::Duration = std::time::Duration::from_secs(2);
/// Failed reads in a row after which `restart --pending` stops following.
const RESTART_POLL_FAILURES: u32 = 60;

/// How long `member remove --wait` keeps repeating the command.
const REMOVE_WAIT: std::time::Duration = std::time::Duration::from_secs(600);
/// Pause between the repeats of `member remove --wait`.
const REMOVE_RETRY: std::time::Duration = std::time::Duration::from_secs(5);
/// What `member remove --wait` does with an answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WaitDecision {
    /// The removal is finished.
    Done,
    /// Repeat the command.
    Retry,
    /// Show the answer and give up.
    Stop,
}
/// `--wait`: 200 is done; 202 (draining, finishing), the 503s that a repeat
/// cures (`raft_unavailable`, `no_raft_leader`, `membership_joint`) and the
/// 409 `sync_not_settled` retry. Anything
/// else, `node_removed` included, stops: a repeat against the same node
/// would get the same answer. No answer at all (the Raft leader that was
/// removed went away mid-call) is retried by the caller.
fn wait_decision(status: Option<reqwest::StatusCode>, body: &Value) -> WaitDecision {
    let Some(status) = status else {
        return WaitDecision::Retry;
    };
    if status == reqwest::StatusCode::ACCEPTED {
        return WaitDecision::Retry;
    }
    if status.is_success() {
        return WaitDecision::Done;
    }
    match (body["code"].as_str(), body["details"]["reason"].as_str()) {
        (Some("raft_unavailable" | "no_raft_leader" | "membership_joint"), _) => {
            WaitDecision::Retry
        }
        // The primary publishes `quorum_settled` one HA cycle after the
        // state settles; the refusal clears by itself.
        (Some("member_change_refused"), Some("sync_not_settled")) => WaitDecision::Retry,
        _ => WaitDecision::Stop,
    }
}
/// The first line of the explain, from the `GET /recovery` assessment.
fn explain_headline(a: &Value) -> String {
    let reason = a["reason"].as_str().unwrap_or("");
    match a["outcome"].as_str() {
        Some("nothing_to_do") => format!("nothing to do: {reason}"),
        Some("blocked") => format!("refused: {reason}"),
        Some("will_heal") => format!("will heal by itself: {reason}"),
        Some("needs_acceptance") if a["risk"]["named_online"].as_bool() == Some(true) => format!(
            "needs acceptance: every voter answers and the vote can never pass; promoting {} gives up no commit a voter holds",
            a["candidate"].as_str().unwrap_or("?")
        ),
        Some("needs_acceptance") => format!(
            "needs acceptance: promoting {} gives up the commits that only {} may hold",
            a["candidate"].as_str().unwrap_or("?"),
            join(&a["lost"])
        ),
        other => format!("unknown outcome {other:?}"),
    }
}

/// Exit code of an explain answer (`outcome` of the `GET /recovery` body).
fn explain_exit_code(assessment: &Value) -> i32 {
    match assessment["outcome"].as_str() {
        Some("nothing_to_do") => 0,
        Some("will_heal") => 3,
        Some("blocked") | Some("needs_acceptance") => 4,
        _ => 1,
    }
}

/// The explain as text, with the exact apply command when acceptance is
/// needed.
fn render_explain(endpoint: &str, message: &str, a: &Value) -> String {
    let mut out = format!("Quorum recovery: {message}\n");
    if let Some(q) = a["quorum"].as_u64() {
        out.push_str(&format!("  /sync q={q}\n"));
    }
    if let Some(voters) = a["voters"].as_array().filter(|v| !v.is_empty()) {
        out.push_str(&format!(
            "  {:<12} {:>8} {:>14}  {}\n",
            "voter", "timeline", "lsn", "status"
        ));
        for v in voters {
            let timeline = v["timeline"]
                .as_u64()
                .map_or("-".to_string(), |n| n.to_string());
            out.push_str(&format!(
                "  {:<12} {:>8} {:>14}  {}\n",
                v["name"].as_str().unwrap_or("?"),
                timeline,
                v["lsn"].as_str().unwrap_or("-"),
                v["status"].as_str().unwrap_or("")
            ));
        }
    }
    if let Some(g) = a.get("grant").filter(|g| g.is_object()) {
        out.push_str(&format!(
            "  grant: candidate {}, lost {}, expires in {} s{}\n",
            g["candidate"].as_str().unwrap_or("?"),
            join(&g["lost"]),
            g["expires_in_ms"].as_u64().unwrap_or(0) / 1000,
            if g["current"].as_bool() == Some(false) {
                " (stale: the state changed, it is ignored)"
            } else {
                ""
            }
        ));
    }
    if a["outcome"] == "needs_acceptance" {
        let risk = &a["risk"];
        let yes = |k: &str| {
            if risk[k].as_bool() == Some(true) {
                "yes"
            } else {
                "no"
            }
        };
        if risk["named_online"].as_bool() == Some(true) {
            out.push_str(&format!(
                "  every voter answers and q >= the number of voters: the vote can never pass, only the dead leader could relax q\n  online voter given up: {} (it holds nothing the candidate lacks; the vote refuses if it is ahead; it is left out of the first synchronous set and follows the new primary, a rewind if its WAL diverged)\n",
                join(&a["lost"])
            ));
        }
        out.push_str(&format!(
            "  candidate: {}\n  lost: {}\n  commits only the lost voters hold may be lost: {}\n  everything acknowledged before the current timeline began is on the candidate: {}\n  newer timeline history abandoned: {}\n",
            a["candidate"].as_str().unwrap_or("?"),
            join(&a["lost"]),
            if risk["named_online"].as_bool() == Some(true) {
                "no, while it is not ahead (the vote checks again)"
            } else {
                yes("possible")
            },
            yes("pre_timeline_safe"),
            yes("timeline_loss"),
        ));
        out.push_str(&format!(
            "To accept this loss, run:\n  pg-ha-ctl --endpoint {endpoint} recover --lost {} --digest {}\n",
            join(&a["lost"]),
            a["digest"].as_str().unwrap_or("?")
        ));
    }
    out
}

fn join(names: &Value) -> String {
    names
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(Value::as_str)
                .collect::<Vec<_>>()
                .join(",")
        })
        .unwrap_or_default()
}

/// Does `GET /cluster` show `candidate` as the primary?
fn shows_primary(cluster: &Value, candidate: &str) -> bool {
    cluster["members"].as_array().is_some_and(|m| {
        m.iter().any(|n| {
            n["name"]
                .as_str()
                .is_some_and(|x| x.eq_ignore_ascii_case(candidate))
                && n["role"] == "primary"
        })
    })
}

#[tokio::main]
async fn main() {
    if let Err(code) = run().await {
        std::process::exit(code);
    }
}

async fn run() -> Result<(), i32> {
    let cli = Cli::parse();
    let env_username = std::env::var("PG_HA_USERNAME").ok();
    let env_password = std::env::var("PG_HA_PASSWORD").ok();
    let creds = match resolve_credentials(
        cli.username.as_deref(),
        cli.password.as_deref(),
        env_username.as_deref(),
        env_password.as_deref(),
    ) {
        Ok(creds) => creds,
        Err(CredentialError::MissingUsername) => {
            eprintln!(
                "username is required when a password is set; pass --username or set PG_HA_USERNAME"
            );
            return Err(2);
        }
        Err(CredentialError::MissingPassword) => {
            eprintln!(
                "password is required when a username is set; pass --password or set PG_HA_PASSWORD"
            );
            return Err(2);
        }
    };

    let env_cacert = std::env::var("PG_HA_CACERT").ok();
    let env_cert = std::env::var("PG_HA_CERT").ok();
    let env_key = std::env::var("PG_HA_KEY").ok();
    let tls = match resolve_tls_paths(
        cli.cacert.as_deref(),
        cli.cert.as_deref(),
        cli.key.as_deref(),
        env_cacert.as_deref(),
        env_cert.as_deref(),
        env_key.as_deref(),
    ) {
        Ok(tls) => tls,
        Err(TlsPathError::MissingCert) => {
            eprintln!(
                "client certificate is required when a client key is set; pass --cert or set PG_HA_CERT"
            );
            return Err(2);
        }
        Err(TlsPathError::MissingKey) => {
            eprintln!(
                "client key is required when a client certificate is set; pass --key or set PG_HA_KEY"
            );
            return Err(2);
        }
    };
    let client = match build_client(&tls) {
        Ok(client) => client,
        Err(err) => {
            eprintln!("{err}");
            return Err(1);
        }
    };
    let sent_auth = creds.is_some();

    match cli.command {
        Commands::List => {
            let body = send_json(
                apply_basic_auth(client.get(format!("{}/node", cli.endpoint)), creds.as_ref()),
                sent_auth,
            )
            .await?;
            println!("{}", render_list(&body));
        }
        Commands::Member { command } => match command {
            MemberCommand::List => {
                let body = send_json(
                    apply_basic_auth(
                        client.get(format!("{}/cluster", cli.endpoint)),
                        creds.as_ref(),
                    ),
                    sent_auth,
                )
                .await?;
                match render_member_list(&body) {
                    Some(text) => println!("{text}"),
                    None => {
                        println!("{MEMBERSHIP_UNAVAILABLE}");
                        return Err(1);
                    }
                }
            }
            MemberCommand::Add {
                name,
                addr,
                node_id,
            } => {
                let payload = serde_json::json!({ "name": name, "addr": addr, "node_id": node_id });
                let (status, body) = read_body(apply_basic_auth(
                    client
                        .post(format!("{}/member", cli.endpoint))
                        .json(&payload),
                    creds.as_ref(),
                ))
                .await?;
                match render_member_add(status, &body, sent_auth) {
                    Ok(text) => println!("{text}"),
                    Err(text) => {
                        eprintln!("{text}");
                        return Err(1);
                    }
                }
            }
            MemberCommand::Promote { target } => {
                let node_id = if is_node_id(&target) {
                    target.to_ascii_lowercase()
                } else {
                    let cluster = send_json(
                        apply_basic_auth(
                            client.get(format!("{}/cluster", cli.endpoint)),
                            creds.as_ref(),
                        ),
                        sent_auth,
                    )
                    .await?;
                    match resolve_member(&cluster, &target) {
                        Ok((id, _)) => id,
                        Err(text) => {
                            eprintln!("{text}");
                            return Err(2);
                        }
                    }
                };
                let (status, body) = read_body(apply_basic_auth(
                    client.post(format!("{}/member/{node_id}/promote", cli.endpoint)),
                    creds.as_ref(),
                ))
                .await?;
                match render_member_add(status, &body, sent_auth) {
                    Ok(text) => println!("{text}"),
                    Err(text) => {
                        eprintln!("{text}");
                        return Err(1);
                    }
                }
            }
            MemberCommand::Remove { target, name, wait } => {
                let (node_id, name) = if is_node_id(&target) && name.is_some() {
                    (target.to_ascii_lowercase(), name.unwrap_or_default())
                } else {
                    let cluster = send_json(
                        apply_basic_auth(
                            client.get(format!("{}/cluster", cli.endpoint)),
                            creds.as_ref(),
                        ),
                        sent_auth,
                    )
                    .await?;
                    let resolved = if is_node_id(&target) {
                        resolve_node_id(&cluster, &target)
                    } else {
                        resolve_member(&cluster, &target)
                    };
                    match resolved {
                        Ok((id, Some(found))) => (id, name.unwrap_or(found)),
                        Ok((_, None)) => {
                            eprintln!(
                                "node {target} has no name in `member list`; pass it with --name"
                            );
                            return Err(2);
                        }
                        Err(text) => {
                            eprintln!("{text}");
                            return Err(2);
                        }
                    }
                };
                let started = std::time::Instant::now();
                loop {
                    let request = apply_basic_auth(
                        client
                            .delete(format!("{}/member/{node_id}", cli.endpoint))
                            .query(&[("name", name.as_str())]),
                        creds.as_ref(),
                    );
                    let reply = match request.send().await {
                        Ok(response) => {
                            let status = response.status();
                            let text = response.text().await.unwrap_or_default();
                            Some((status, serde_json::from_str(&text).unwrap_or(Value::Null)))
                        }
                        Err(err) => {
                            eprintln!("{err}");
                            None
                        }
                    };
                    let decision = match &reply {
                        Some((status, body)) => wait_decision(Some(*status), body),
                        None => wait_decision(None, &Value::Null),
                    };
                    let retry =
                        wait && decision == WaitDecision::Retry && started.elapsed() < REMOVE_WAIT;
                    let Some((status, body)) = reply else {
                        if retry {
                            tokio::time::sleep(REMOVE_RETRY).await;
                            continue;
                        }
                        return Err(1);
                    };
                    if retry {
                        eprintln!(
                            "{}",
                            body["message"]
                                .as_str()
                                .unwrap_or("waiting for the cluster")
                        );
                        tokio::time::sleep(REMOVE_RETRY).await;
                        continue;
                    }
                    match render_member_add(status, &body, sent_auth) {
                        Ok(mut text) => {
                            let unfinished = match body["code"].as_str() {
                                Some("drain_in_progress") => Some(
                                    "\nNOT FINISHED: repeat the command, or pass --wait, to continue \
                                     once synchronous replication stops counting the node",
                                ),
                                Some("removal_finishing") => Some(
                                    "\nNOT FINISHED: the removed node was the Raft leader; repeat the \
                                     command against another node (--endpoint), or pass --wait, until \
                                     it answers already_removed",
                                ),
                                _ => None,
                            };
                            if let Some(hint) = unfinished {
                                text.push_str(hint);
                                println!("{text}");
                                // A 202 is not a finished removal.
                                return Err(3);
                            }
                            println!("{text}");
                            break;
                        }
                        Err(mut text) => {
                            if body["code"].as_str() == Some("node_removed") {
                                text.push_str(
                                    "\nrepeat the command against another node (--endpoint)",
                                );
                            }
                            eprintln!("{text}");
                            return Err(1);
                        }
                    }
                }
            }
            MemberCommand::Cancel => {
                let (status, body) = read_body(apply_basic_auth(
                    client.delete(format!("{}/membership/change", cli.endpoint)),
                    creds.as_ref(),
                ))
                .await?;
                match render_member_add(status, &body, sent_auth) {
                    Ok(text) => println!("{text}"),
                    Err(text) => {
                        eprintln!("{text}");
                        return Err(1);
                    }
                }
            }
        },
        Commands::Switchover { leader, candidate } => {
            let payload = serde_json::json!({ "leader": leader, "candidate": candidate });
            let line = send_line(
                apply_basic_auth(
                    client
                        .post(format!("{}/switchover", cli.endpoint))
                        .json(&payload),
                    creds.as_ref(),
                ),
                sent_auth,
            )
            .await?;
            println!("{line}");
        }
        Commands::Failover { candidate } => {
            let payload = serde_json::json!({ "candidate": candidate });
            let line = send_line(
                apply_basic_auth(
                    client
                        .post(format!("{}/failover", cli.endpoint))
                        .json(&payload),
                    creds.as_ref(),
                ),
                sent_auth,
            )
            .await?;
            println!("{line}");
        }
        Commands::Restart {
            pending: true,
            dry_run,
        } => {
            let payload = serde_json::json!({ "dry_run": dry_run });
            let body = send_json(
                apply_basic_auth(
                    client
                        .post(format!("{}/cluster/restart", cli.endpoint))
                        .json(&payload),
                    creds.as_ref(),
                ),
                sent_auth,
            )
            .await?;
            print!("{}", render_plan_start(&body));
            let plan_id = body["plan"]["id"].as_str().map(str::to_string);
            let (false, Some(plan_id)) = (dry_run, plan_id) else {
                return Ok(());
            };
            let mut shown = std::collections::HashMap::new();
            let mut failures = 0;
            loop {
                tokio::time::sleep(RESTART_POLL).await;
                let cluster = match read_body(apply_basic_auth(
                    client.get(format!("{}/cluster", cli.endpoint)),
                    creds.as_ref(),
                ))
                .await
                {
                    Ok((status, cluster)) if status.is_success() => cluster,
                    _ => {
                        failures += 1;
                        if failures >= RESTART_POLL_FAILURES {
                            eprintln!(
                                "{} cannot be read any more; the plan keeps running. Follow it with GET {}/cluster (restart_plan).",
                                cli.endpoint, cli.endpoint
                            );
                            return Err(1);
                        }
                        continue;
                    }
                };
                failures = 0;
                let plan = &cluster["restart_plan"];
                if plan["id"].as_str() != Some(plan_id.as_str()) {
                    // Another run replaced the record.
                    eprintln!("The plan was replaced by another rolling restart.");
                    return Err(1);
                }
                for line in plan_changes(&mut shown, plan) {
                    println!("{line}");
                }
                match plan_outcome(plan) {
                    Some(Ok(line)) => {
                        println!("{line}");
                        return Ok(());
                    }
                    Some(Err(text)) => {
                        eprintln!("{text}");
                        return Err(1);
                    }
                    None => {}
                }
            }
        }
        Commands::Restart { .. } => {
            let line = send_line(
                apply_basic_auth(
                    client.post(format!("{}/restart", cli.endpoint)),
                    creds.as_ref(),
                ),
                sent_auth,
            )
            .await?;
            println!("{line}");
        }
        Commands::Reinitialize => {
            let line = send_line(
                apply_basic_auth(
                    client.post(format!("{}/reinitialize", cli.endpoint)),
                    creds.as_ref(),
                ),
                sent_auth,
            )
            .await?;
            println!("{line}");
        }
        Commands::Pause => {
            let payload = serde_json::json!({ "pause": true });
            let line = send_line(
                apply_basic_auth(
                    client
                        .patch(format!("{}/config", cli.endpoint))
                        .json(&payload),
                    creds.as_ref(),
                ),
                sent_auth,
            )
            .await?;
            println!("{}", with_fallback(line, "Pause requested"));
        }
        Commands::Resume => {
            let payload = serde_json::json!({ "pause": false });
            let line = send_line(
                apply_basic_auth(
                    client
                        .patch(format!("{}/config", cli.endpoint))
                        .json(&payload),
                    creds.as_ref(),
                ),
                sent_auth,
            )
            .await?;
            println!("{}", with_fallback(line, "Resume requested"));
        }
        Commands::Recover {
            lost,
            digest,
            cancel,
            no_wait,
        } => {
            let url = format!("{}/recovery", cli.endpoint);
            if cancel {
                let line = send_line(
                    apply_basic_auth(client.delete(&url), creds.as_ref()),
                    sent_auth,
                )
                .await?;
                println!("{line}");
                return Ok(());
            }
            let (Some(lost), Some(digest)) = (lost, digest) else {
                // Explain: read-only.
                let (status, body) =
                    read_body(apply_basic_auth(client.get(&url), creds.as_ref())).await?;
                if let Err(line) = format_http_result(status, &body, sent_auth) {
                    eprintln!("{line}");
                    return Err(1);
                }
                // The body is the assessment itself.
                print!(
                    "{}",
                    render_explain(&cli.endpoint, &explain_headline(&body), &body)
                );
                return match explain_exit_code(&body) {
                    0 => Ok(()),
                    code => Err(code),
                };
            };
            let payload = serde_json::json!({ "lost": lost, "digest": digest });
            let (status, body) = read_body(apply_basic_auth(
                client.post(&url).json(&payload),
                creds.as_ref(),
            ))
            .await?;
            match format_http_result(status, &body, sent_auth) {
                Ok(line) => println!("{line}"),
                Err(line) => {
                    eprintln!("{line}");
                    // 409: refused (state changed, digest, existing grant).
                    return Err(if status.as_u16() == 409 { 4 } else { 1 });
                }
            }
            if no_wait {
                return Ok(());
            }
            let candidate = body["candidate"].as_str().unwrap_or_default().to_string();
            let started = std::time::Instant::now();
            while started.elapsed() < RECOVER_WAIT {
                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                let Ok((status, cluster)) = read_body(apply_basic_auth(
                    client.get(format!("{}/cluster", cli.endpoint)),
                    creds.as_ref(),
                ))
                .await
                else {
                    continue;
                };
                if status.is_success() && shows_primary(&cluster, &candidate) {
                    println!(
                        "{candidate} is the primary ({} s after the grant)",
                        started.elapsed().as_secs()
                    );
                    return Ok(());
                }
            }
            eprintln!(
                "{candidate} did not become primary within {} s; run pg-ha-ctl recover to see the state",
                RECOVER_WAIT.as_secs()
            );
            return Err(1);
        }
    }
    Ok(())
}

fn with_fallback(line: String, fallback: &str) -> String {
    if line.contains("] ") {
        line
    } else {
        format!("{line} {fallback}")
    }
}

async fn read_body(builder: reqwest::RequestBuilder) -> Result<(reqwest::StatusCode, Value), i32> {
    let response = match builder.send().await {
        Ok(response) => response,
        Err(err) => {
            eprintln!("{err}");
            return Err(1);
        }
    };
    let status = response.status();
    let text = match response.text().await {
        Ok(text) => text,
        Err(err) => {
            eprintln!("{err}");
            return Err(1);
        }
    };
    let body = serde_json::from_str(&text).unwrap_or(Value::Null);
    Ok((status, body))
}

async fn send_line(builder: reqwest::RequestBuilder, sent_auth: bool) -> Result<String, i32> {
    let (status, body) = read_body(builder).await?;
    match format_http_result(status, &body, sent_auth) {
        Ok(line) => Ok(line),
        Err(line) => {
            eprintln!("{line}");
            Err(1)
        }
    }
}

async fn send_json(builder: reqwest::RequestBuilder, sent_auth: bool) -> Result<Value, i32> {
    let (status, body) = read_body(builder).await?;
    if let Err(line) = format_http_result(status, &body, sent_auth) {
        eprintln!("{line}");
        return Err(1);
    }
    Ok(body)
}

/// What a step is for, in words.
fn phase_text(phase: &str) -> &str {
    match phase {
        "standby" => "standby",
        "primary" => "primary, restarted in place",
        "standby_again" => "standby, second restart after the primary",
        other => other,
    }
}
/// The answer of `POST /cluster/restart`: the plan, one line per step.
fn render_plan_start(body: &Value) -> String {
    let steps = body["plan"]["steps"]
        .as_array()
        .map_or(&[][..], Vec::as_slice);
    if steps.is_empty() {
        return format!(
            "{}\n",
            body["message"].as_str().unwrap_or("Nothing to restart.")
        );
    }
    let mut out = if body["dry_run"].as_bool() == Some(true) {
        String::from("Plan (dry run, nothing was restarted):\n")
    } else {
        String::from(
            "Rolling restart started. It runs on the cluster, so Ctrl-C ends only this command.\n",
        )
    };
    for (i, s) in steps.iter().enumerate() {
        out.push_str(&format!(
            "  {}. {} ({})\n",
            i + 1,
            s["node"].as_str().unwrap_or("?"),
            phase_text(s["phase"].as_str().unwrap_or("?"))
        ));
    }
    if let Some(note) = body["note"].as_str() {
        out.push_str(&format!("{note}\n"));
    }
    out
}
/// Lines for the steps whose state changed since the last call; `shown`
/// keeps the last state printed per step number.
fn plan_changes(shown: &mut std::collections::HashMap<usize, String>, plan: &Value) -> Vec<String> {
    let mut lines = Vec::new();
    for (i, s) in plan["steps"].as_array().into_iter().flatten().enumerate() {
        let state = s["state"].as_str().unwrap_or("?");
        if shown.get(&i).map(String::as_str) == Some(state) {
            continue;
        }
        shown.insert(i, state.to_string());
        let what = match state {
            "running" => "restarting",
            "pending" => continue,
            other => other,
        };
        lines.push(format!(
            "  {}. {} ({}): {what}",
            i + 1,
            s["node"].as_str().unwrap_or("?"),
            phase_text(s["phase"].as_str().unwrap_or("?"))
        ));
    }
    lines
}
/// The end of a plan as `Ok(line)` (done) or `Err(text)` (stopped); `None`
/// while it runs.
fn plan_outcome(plan: &Value) -> Option<Result<String, String>> {
    let restarted = plan["steps"]
        .as_array()
        .map_or(0, |s| s.iter().filter(|s| s["state"] == "done").count());
    match plan["state"].as_str()? {
        "running" => None,
        "done" => Some(Ok(format!(
            "Rolling restart finished: {restarted} restart(s) done."
        ))),
        "failed" => Some(Err(format!(
            "Rolling restart stopped: {}\nNothing was rolled back. Fix the problem and run the command again to continue with the nodes that still need it.",
            plan["last_error"].as_str().unwrap_or("unknown error")
        ))),
        "interrupted" => Some(Err(format!(
            "The rolling restart stopped without a result: the node running it ({}) has not written the plan for 30 s.\nRun the command again to continue with the nodes that still need it.",
            plan["coordinator"].as_str().unwrap_or("?")
        ))),
        _ => None,
    }
}
/// The `list` table, from a `GET /node` body. Values are printed as the API sends them.
fn render_list(body: &Value) -> String {
    format!(
        "+ Cluster: {}\n  {:<10} {:<10} {:<10} {}\n  {:<10} {:<10} {:<10} {}",
        body["scope"].as_str().unwrap_or("?"),
        "Name",
        "Role",
        "State",
        "Node ID",
        body["name"].as_str().unwrap_or("?"),
        body["role"].as_str().unwrap_or("?"),
        body["state"].as_str().unwrap_or("?"),
        // null on a node without identity (older version, non-Raft DCS)
        body["node_id"].as_str().unwrap_or("-"),
    )
}
/// Printed by `member list` when the node reports no membership.
const MEMBERSHIP_UNAVAILABLE: &str = "no Raft membership reported by this node";
/// The `member list` table, from a `GET /cluster` body; `None` when the
/// `membership` key is null or missing.
fn render_member_list(cluster: &Value) -> Option<String> {
    let m = cluster["membership"].as_object()?;
    let mut out = format!(
        "  {:<14} {:<18} {:<24} {:<8} {:<10} {}\n",
        "Name", "Node ID", "Addr", "Role", "Caught up", "Lag"
    );
    for n in m
        .get("nodes")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        let caught_up = match n["caught_up"].as_bool() {
            Some(true) => "yes",
            Some(false) => "no",
            None => "-",
        };
        let lag = n["lag_entries"]
            .as_u64()
            .map_or_else(|| "-".to_string(), |l| l.to_string());
        out.push_str(&format!(
            "  {:<14} {:<18} {:<24} {:<8} {:<10} {}\n",
            n["name"].as_str().unwrap_or("-"),
            n["node_id"].as_str().unwrap_or("?"),
            n["addr"].as_str().unwrap_or("?"),
            n["role"].as_str().unwrap_or("?"),
            caught_up,
            lag
        ));
    }
    match m.get("change").filter(|c| !c.is_null()) {
        Some(c) => out.push_str(&format!("Change: {c}")),
        None => out.push_str("Change: none"),
    }
    Some(out)
}
/// True for a node id as printed in the startup log: 16 hex digits.
fn is_node_id(s: &str) -> bool {
    s.len() == 16 && s.bytes().all(|b| b.is_ascii_hexdigit())
}
/// The node id and name of the member called `name` in a `GET /cluster`
/// body; an unknown or ambiguous name is an error text.
fn resolve_member(cluster: &Value, name: &str) -> Result<(String, Option<String>), String> {
    let ids: Vec<&str> = cluster["membership"]["nodes"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|n| n["name"].as_str() == Some(name))
        .filter_map(|n| n["node_id"].as_str())
        .collect();
    match ids.as_slice() {
        [id] => Ok(((*id).to_string(), Some(name.to_string()))),
        [] => Err(format!(
            "no member named {name}; pass its node id (see `member list`)"
        )),
        _ => Err(format!(
            "several members are named {name}; pass the node id (see `member list`)"
        )),
    }
}
/// The node id (as given) and the name `member list` shows for it, when the
/// membership has the node.
fn resolve_node_id(cluster: &Value, id: &str) -> Result<(String, Option<String>), String> {
    let id = id.to_ascii_lowercase();
    cluster["membership"]["nodes"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|n| n["node_id"].as_str() == Some(id.as_str()))
        .map(|n| (id.clone(), n["name"].as_str().map(str::to_string)))
        .ok_or_else(|| {
            format!("node {id} is not in the membership; if it is gone, repeat with --name")
        })
}
/// The `member add` answer: the message and every notice on success; the
/// status line, then the error code and reason, on failure.
fn render_member_add(
    status: reqwest::StatusCode,
    body: &Value,
    sent_auth: bool,
) -> Result<String, String> {
    match format_http_result(status, body, sent_auth) {
        Ok(mut out) => {
            for notice in body["notices"].as_array().into_iter().flatten() {
                if let Some(n) = notice.as_str() {
                    out.push_str(&format!("\nnotice: {n}"));
                }
            }
            Ok(out)
        }
        Err(mut out) => {
            if let Some(code) = body["code"].as_str() {
                out.push_str(&format!("\ncode: {code}"));
                if let Some(reason) = body["details"]["reason"].as_str() {
                    out.push_str(&format!(" (reason: {reason})"));
                }
            }
            Err(out)
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;

    fn member(args: &[&str]) -> Result<Commands, clap::Error> {
        let mut all = vec!["pg-ha-ctl", "member"];
        all.extend_from_slice(args);
        Cli::try_parse_from(all).map(|c| c.command)
    }

    #[test]
    fn member_add_takes_three_required_flags() {
        let ok = member(&[
            "add",
            "--name",
            "node4",
            "--addr",
            "node4:2380",
            "--node-id",
            "00000000000000a1",
        ])
        .unwrap();
        match ok {
            Commands::Member {
                command:
                    MemberCommand::Add {
                        name,
                        addr,
                        node_id,
                    },
            } => {
                assert_eq!(name, "node4");
                assert_eq!(addr, "node4:2380");
                assert_eq!(node_id, "00000000000000a1");
            }
            _ => panic!("not member add"),
        }
        assert!(matches!(
            member(&["list"]).unwrap(),
            Commands::Member {
                command: MemberCommand::List
            }
        ));
    }

    #[test]
    fn member_usage_errors_exit_2() {
        for args in [
            &["add"][..],
            &["add", "--name", "n", "--addr", "h:1"],
            &["add", "--name", "n", "--node-id", "00000000000000a1"],
            &["add", "--addr", "h:1", "--node-id", "00000000000000a1"],
            &[],
            &["remove"],
        ] {
            let e = match member(args) {
                Err(e) => e,
                Ok(_) => panic!("{args:?} accepted"),
            };
            assert_eq!(e.exit_code(), 2, "{args:?}");
        }
    }

    #[test]
    fn member_list_renders_voter_learner_and_unknown_progress() {
        let cluster = serde_json::json!({"membership": {
            "change": null,
            "nodes": [
                {"node_id": "00000000000000a1", "addr": "node1:2380", "name": "node1",
                 "role": "voter", "caught_up": true, "lag_entries": 0},
                {"node_id": "00000000000000a4", "addr": "node4:2380", "name": null,
                 "role": "learner", "caught_up": false, "lag_entries": 130},
                {"node_id": "00000000000000a5", "addr": "node5:2380", "name": "node5",
                 "role": "learner", "caught_up": null, "lag_entries": null},
            ],
        }});
        let text = render_member_list(&cluster).unwrap();
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines.len(), 5, "{text}");
        for h in ["Name", "Node ID", "Addr", "Role", "Caught up", "Lag"] {
            assert!(lines[0].contains(h), "{text}");
        }
        let cells = |l: &str| l.split_whitespace().map(str::to_string).collect::<Vec<_>>();
        assert_eq!(
            cells(lines[1]),
            [
                "node1",
                "00000000000000a1",
                "node1:2380",
                "voter",
                "yes",
                "0"
            ]
        );
        assert_eq!(
            cells(lines[2]),
            [
                "-",
                "00000000000000a4",
                "node4:2380",
                "learner",
                "no",
                "130"
            ]
        );
        assert_eq!(
            cells(lines[3]),
            [
                "node5",
                "00000000000000a5",
                "node5:2380",
                "learner",
                "-",
                "-"
            ]
        );
        assert_eq!(lines[4], "Change: none");
    }

    #[test]
    fn member_list_without_membership_is_none() {
        assert!(render_member_list(&serde_json::json!({"membership": null})).is_none());
        assert!(render_member_list(&serde_json::json!({})).is_none());
    }

    #[test]
    fn member_promote_and_cancel_parse() {
        match member(&["promote", "node4"]).unwrap() {
            Commands::Member {
                command: MemberCommand::Promote { target },
            } => assert_eq!(target, "node4"),
            _ => panic!("not member promote"),
        }
        assert!(matches!(
            member(&["cancel"]).unwrap(),
            Commands::Member {
                command: MemberCommand::Cancel
            }
        ));
        for args in [&["promote"][..], &["cancel", "x"], &["promote", "a", "b"]] {
            let e = match member(args) {
                Err(e) => e,
                Ok(_) => panic!("{args:?} accepted"),
            };
            assert_eq!(e.exit_code(), 2, "{args:?}");
        }
    }
    #[test]
    fn member_target_is_an_id_or_a_unique_name() {
        assert!(is_node_id("00000000000000a1"));
        assert!(!is_node_id("node4"));
        assert!(!is_node_id("00000000000000a"));
        assert!(!is_node_id("00000000000000g1"));
        let c = serde_json::json!({"membership": {"nodes": [
            {"name": "node1", "node_id": "0000000000000001"},
            {"name": "node4", "node_id": "00000000000000a4"},
            {"name": "dup", "node_id": "00000000000000b1"},
            {"name": "dup", "node_id": "00000000000000b2"},
        ]}});
        assert_eq!(
            resolve_member(&c, "node4").unwrap(),
            ("00000000000000a4".to_string(), Some("node4".to_string()))
        );
        assert!(
            resolve_member(&c, "node9")
                .unwrap_err()
                .contains("no member named node9")
        );
        assert!(
            resolve_member(&c, "dup")
                .unwrap_err()
                .contains("several members")
        );
        assert!(resolve_member(&serde_json::json!({}), "node4").is_err());
    }
    #[test]
    fn member_promote_prints_the_notice_and_the_joint_error() {
        let body = serde_json::json!({
            "code": "member_promoted", "message": "node4 is a voter",
            "notices": ["even_voter_count"],
        });
        assert_eq!(
            render_member_add(reqwest::StatusCode::OK, &body, true).unwrap(),
            "[200] node4 is a voter\nnotice: even_voter_count"
        );
        let body = serde_json::json!({
            "code": "membership_joint", "message": "stopped half way", "details": null,
        });
        let err =
            render_member_add(reqwest::StatusCode::SERVICE_UNAVAILABLE, &body, true).unwrap_err();
        assert_eq!(err, "[503] stopped half way\ncode: membership_joint");
    }
    #[test]
    fn member_add_prints_message_and_every_notice() {
        let body = serde_json::json!({
            "code": "member_added", "message": "node4 joined as a learner",
            "notices": ["even_voter_count", "second"],
        });
        let text = render_member_add(reqwest::StatusCode::OK, &body, true).unwrap();
        assert_eq!(
            text,
            "[200] node4 joined as a learner\nnotice: even_voter_count\nnotice: second"
        );
    }

    #[test]
    fn member_add_error_prints_code_and_reason() {
        let body = serde_json::json!({
            "code": "member_change_refused", "message": "no primary",
            "details": {"reason": "no_primary"},
        });
        let err = render_member_add(reqwest::StatusCode::CONFLICT, &body, true).unwrap_err();
        assert_eq!(
            err,
            "[409] no primary\ncode: member_change_refused (reason: no_primary)"
        );
        let body = serde_json::json!({"code": "raft_unavailable", "message": "m", "details": null});
        let err =
            render_member_add(reqwest::StatusCode::SERVICE_UNAVAILABLE, &body, true).unwrap_err();
        assert_eq!(err, "[503] m\ncode: raft_unavailable");
    }
    fn restart(args: &[&str]) -> Result<Commands, clap::Error> {
        let mut all = vec!["pg-ha-ctl", "restart"];
        all.extend_from_slice(args);
        Cli::try_parse_from(all).map(|c| c.command)
    }
    #[test]
    fn plain_restart_is_unchanged_and_pending_is_opt_in() {
        assert!(matches!(
            restart(&[]).unwrap(),
            Commands::Restart {
                pending: false,
                dry_run: false
            }
        ));
        assert!(matches!(
            restart(&["--pending"]).unwrap(),
            Commands::Restart {
                pending: true,
                dry_run: false
            }
        ));
        assert!(matches!(
            restart(&["--pending", "--dry-run"]).unwrap(),
            Commands::Restart {
                pending: true,
                dry_run: true
            }
        ));
    }
    #[test]
    fn dry_run_without_pending_is_a_usage_error() {
        let e = match restart(&["--dry-run"]) {
            Err(e) => e,
            Ok(_) => panic!("accepted"),
        };
        assert_eq!(e.exit_code(), 2);
    }
    fn plan_body(state: &str, steps: &[(&str, &str, &str)]) -> Value {
        serde_json::json!({
            "state": state,
            "coordinator": "node3",
            "last_error": "restart of node3 failed: boom",
            "steps": steps.iter().map(|(n, p, s)| serde_json::json!({"node": n, "phase": p, "state": s})).collect::<Vec<_>>(),
        })
    }
    #[test]
    fn the_plan_is_printed_one_line_per_step() {
        let body = serde_json::json!({
            "dry_run": false,
            "plan": plan_body("running", &[("node2", "standby", "pending"), ("node1", "primary", "pending")]),
        });
        let text = render_plan_start(&body);
        assert!(text.starts_with("Rolling restart started."), "{text}");
        assert!(text.contains("Ctrl-C ends only this command"), "{text}");
        assert!(text.contains("  1. node2 (standby)\n"), "{text}");
        assert!(
            text.contains("  2. node1 (primary, restarted in place)\n"),
            "{text}"
        );
        let dry = serde_json::json!({"dry_run": true, "note": "N", "plan": body["plan"].clone()});
        let text = render_plan_start(&dry);
        assert!(
            text.starts_with("Plan (dry run, nothing was restarted):"),
            "{text}"
        );
        assert!(text.ends_with("N\n"), "{text}");
    }
    #[test]
    fn nothing_to_restart_prints_the_message() {
        let body = serde_json::json!({"message": "Nothing to restart: no node has pending_restart.", "plan": {"steps": []}});
        assert_eq!(
            render_plan_start(&body),
            "Nothing to restart: no node has pending_restart.\n"
        );
    }
    #[test]
    fn progress_prints_each_change_once() {
        let mut shown = std::collections::HashMap::new();
        let first = plan_body(
            "running",
            &[
                ("node2", "standby", "running"),
                ("node1", "primary", "pending"),
            ],
        );
        assert_eq!(
            plan_changes(&mut shown, &first),
            ["  1. node2 (standby): restarting"]
        );
        assert!(plan_changes(&mut shown, &first).is_empty());
        let next = plan_body(
            "running",
            &[
                ("node2", "standby", "done"),
                ("node1", "primary", "running"),
            ],
        );
        assert_eq!(
            plan_changes(&mut shown, &next),
            [
                "  1. node2 (standby): done",
                "  2. node1 (primary, restarted in place): restarting"
            ]
        );
    }
    #[test]
    fn the_end_of_a_plan_is_done_failed_or_interrupted() {
        let steps = [("node2", "standby", "done"), ("node1", "primary", "done")];
        assert!(plan_outcome(&plan_body("running", &steps)).is_none());
        let done = plan_outcome(&plan_body("done", &steps)).unwrap().unwrap();
        assert_eq!(done, "Rolling restart finished: 2 restart(s) done.");
        let failed = plan_outcome(&plan_body("failed", &steps))
            .unwrap()
            .unwrap_err();
        assert!(
            failed.contains("restart of node3 failed: boom")
                && failed.contains("Nothing was rolled back")
                && failed.contains("run the command again"),
            "{failed}"
        );
        let cut = plan_outcome(&plan_body("interrupted", &steps))
            .unwrap()
            .unwrap_err();
        assert!(
            cut.contains("(node3)") && cut.contains("30 s") && cut.contains("again"),
            "{cut}"
        );
    }
    fn recover(args: &[&str]) -> Result<Commands, clap::Error> {
        let mut all = vec!["pg-ha-ctl", "recover"];
        all.extend_from_slice(args);
        Cli::try_parse_from(all).map(|c| c.command)
    }
    #[test]
    fn recover_without_flags_is_the_explain() {
        match recover(&[]).unwrap() {
            Commands::Recover {
                lost: None,
                digest: None,
                cancel: false,
                no_wait: false,
            } => {}
            _ => panic!("not an explain"),
        }
    }
    #[test]
    fn recover_apply_takes_the_list_and_the_digest_unchanged() {
        match recover(&["--lost", "node1,node5", "--digest", "AbC123"]).unwrap() {
            Commands::Recover {
                lost: Some(lost),
                digest: Some(digest),
                ..
            } => {
                assert_eq!(lost, ["node1", "node5"]);
                assert_eq!(digest, "AbC123");
            }
            _ => panic!("not an apply"),
        }
    }
    #[test]
    fn recover_usage_errors_exit_2() {
        for args in [
            &["--lost", "node1"][..],
            &["--digest", "ab"],
            &["--cancel", "--lost", "node1", "--digest", "ab"],
            &["--no-wait"],
            &["--force"],
        ] {
            let e = match recover(args) {
                Err(e) => e,
                Ok(_) => panic!("{args:?} accepted"),
            };
            assert_eq!(e.exit_code(), 2, "{args:?}");
        }
        assert!(recover(&["--cancel"]).is_ok());
    }
    #[test]
    fn explain_exit_codes() {
        for (outcome, code) in [
            ("nothing_to_do", 0),
            ("will_heal", 3),
            ("blocked", 4),
            ("needs_acceptance", 4),
            ("something_else", 1),
        ] {
            assert_eq!(
                explain_exit_code(&serde_json::json!({ "outcome": outcome })),
                code,
                "{outcome}"
            );
        }
        assert_eq!(explain_exit_code(&Value::Null), 1);
    }
    #[test]
    fn explain_prints_the_exact_apply_command() {
        let a = serde_json::json!({
            "outcome": "needs_acceptance",
            "candidate": "node2",
            "lost": ["node1", "node5"],
            "risk": {"possible": true, "pre_timeline_safe": true, "timeline_loss": false},
            "digest": "ab".repeat(32),
            "quorum": 2,
            "voters": [
                {"name": "node1", "timeline": null, "lsn": null, "status": "unreachable: timed out"},
                {"name": "node2", "timeline": 2, "lsn": "0/64", "status": "candidate"},
            ],
        });
        let text = render_explain("http://n2:8008", "needs acceptance", &a);
        assert!(
            text.contains(&format!(
                "pg-ha-ctl --endpoint http://n2:8008 recover --lost node1,node5 --digest {}",
                "ab".repeat(32)
            )),
            "{text}"
        );
        assert!(text.contains("unreachable: timed out"), "{text}");
        assert!(text.contains("may be lost: yes"), "{text}");
        assert!(text.contains("0/64"), "LSN string shown as sent: {text}");
        let healed = serde_json::json!({"outcome": "will_heal", "voters": []});
        assert!(!render_explain("e", "m", &healed).contains("--digest"));
    }
    #[test]
    fn explain_headline_and_grant_from_the_fixed_shape() {
        let a = serde_json::json!({
            "outcome": "will_heal", "candidate": "node2", "lost": null, "risk": null,
            "digest": null, "reason": "node2 can win the vote", "voters": [], "quorum": 2,
            "grant": {"candidate": "node2", "lost": ["node1"], "expires_in_ms": 12_900, "current": true},
        });
        assert_eq!(
            explain_headline(&a),
            "will heal by itself: node2 can win the vote"
        );
        let text = render_explain("e", &explain_headline(&a), &a);
        assert!(
            text.contains("grant: candidate node2, lost node1, expires in 12 s\n"),
            "{text}"
        );
        let a = serde_json::json!({
            "outcome": "needs_acceptance", "candidate": "node2", "lost": ["node1"],
            "risk": {"possible": true, "pre_timeline_safe": true, "timeline_loss": false, "named_online": false},
            "digest": "ab".repeat(32), "reason": null, "voters": [], "quorum": 2, "grant": null,
        });
        assert_eq!(
            explain_headline(&a),
            "needs acceptance: promoting node2 gives up the commits that only node1 may hold"
        );
        assert!(!render_explain("e", "m", &a).contains("grant:"));
    }

    #[test]
    fn explain_names_the_online_voter_that_is_given_up() {
        let a = serde_json::json!({
            "outcome": "needs_acceptance",
            "candidate": "node2",
            "lost": ["node4"],
            "risk": {"possible": true, "pre_timeline_safe": true, "timeline_loss": false, "named_online": true},
            "digest": "cd".repeat(32),
            "quorum": 3,
            "voters": [
                {"name": "node2", "timeline": 2, "lsn": "0/64", "status": "candidate"},
                {"name": "node4", "timeline": 2, "lsn": "0/5A", "status": "counted; named as given up while online"},
            ],
        });
        let text = render_explain("http://n2:8008", "needs acceptance", &a);
        assert!(text.contains("online voter given up: node4"), "{text}");
        assert!(text.contains("can never pass"), "{text}");
        assert!(
            text.contains("may be lost: no, while it is not ahead"),
            "{text}"
        );
        assert!(text.contains("recover --lost node4 --digest"), "{text}");
    }
    /// `list` shows the lowercase values of `/node` and does not re-case them.
    #[test]
    fn list_prints_the_lowercase_api_values() {
        let body = serde_json::json!({
            "scope": "c1", "name": "node1", "role": "standby_leader", "state": "running",
            "node_id": "00ab12cd34ef5678", "cluster_id": null
        });
        let text = render_list(&body);
        let row = text.lines().last().unwrap();
        assert_eq!(
            row.split_whitespace().collect::<Vec<_>>(),
            ["node1", "standby_leader", "running", "00ab12cd34ef5678"]
        );
        assert!(text.contains("+ Cluster: c1"), "{text}");
        assert!(text.lines().nth(1).unwrap().ends_with("Node ID"), "{text}");
        // A node without identity prints a dash.
        let body = serde_json::json!({"scope": "c1", "name": "n", "node_id": null});
        assert!(render_list(&body).ends_with(" -"));
    }
    #[test]
    fn waiting_reads_the_primary_from_the_cluster() {
        let c = serde_json::json!({"members": [
            {"name": "node2", "role": "replica"},
            {"name": "node3", "role": "primary"},
        ]});
        assert!(shows_primary(&c, "node3"));
        assert!(!shows_primary(&c, "node2"));
        let c = serde_json::json!({"members": [
            {"name": "node2", "role": "replica", "upstream": "node3", "replicatefrom": null},
            {"name": "node3", "role": "primary", "upstream": null, "replicatefrom": null},
        ]});
        assert!(shows_primary(&c, "node3"));
        assert!(!shows_primary(&c, "node2"));
        assert!(!shows_primary(&Value::Null, "node3"));
    }

    #[test]
    fn root_flags_parse_on_list() {
        let cli = Cli::try_parse_from([
            "pg-ha-ctl",
            "--username",
            "alice",
            "--password",
            "secret",
            "list",
        ])
        .unwrap();
        assert_eq!(cli.username.as_deref(), Some("alice"));
        assert_eq!(cli.password.as_deref(), Some("secret"));
        assert_eq!(cli.cacert.as_deref(), None);
    }

    #[test]
    fn tls_flags_parse_on_list() {
        let cli = Cli::try_parse_from([
            "pg-ha-ctl",
            "--cacert",
            "ca.crt",
            "--cert",
            "client.crt",
            "--key",
            "client.key",
            "list",
        ])
        .unwrap();
        assert_eq!(cli.cacert.as_deref(), Some("ca.crt"));
        assert_eq!(cli.cert.as_deref(), Some("client.crt"));
        assert_eq!(cli.key.as_deref(), Some("client.key"));
    }
    #[test]
    fn member_remove_parses_target_name_and_wait() {
        match member(&["remove", "node4"]).unwrap() {
            Commands::Member {
                command: MemberCommand::Remove { target, name, wait },
            } => {
                assert_eq!(target, "node4");
                assert_eq!(name, None);
                assert!(!wait);
            }
            _ => panic!("not member remove"),
        }
        match member(&["remove", "00000000000000a4", "--name", "node4", "--wait"]).unwrap() {
            Commands::Member {
                command: MemberCommand::Remove { target, name, wait },
            } => {
                assert_eq!(target, "00000000000000a4");
                assert_eq!(name.as_deref(), Some("node4"));
                assert!(wait);
            }
            _ => panic!("not member remove"),
        }
        assert_eq!(member(&["remove"]).err().unwrap().exit_code(), 2);
    }
    #[test]
    fn resolve_node_id_finds_the_name_or_none() {
        let c = serde_json::json!({"membership": {"nodes": [
            {"node_id": "00000000000000a4", "name": "node4"},
            {"node_id": "00000000000000a5", "name": null},
        ]}});
        assert_eq!(
            resolve_node_id(&c, "00000000000000A4").unwrap(),
            ("00000000000000a4".to_string(), Some("node4".to_string()))
        );
        assert_eq!(
            resolve_node_id(&c, "00000000000000a5").unwrap(),
            ("00000000000000a5".to_string(), None)
        );
        assert!(resolve_node_id(&c, "00000000000000a9").is_err());
    }
    #[test]
    fn wait_decision_retries_only_what_a_repeat_cures() {
        use reqwest::StatusCode as S;
        let body = |code: &str| serde_json::json!({ "code": code });
        assert_eq!(
            wait_decision(Some(S::OK), &body("member_removed")),
            WaitDecision::Done
        );
        assert_eq!(
            wait_decision(Some(S::OK), &body("already_removed")),
            WaitDecision::Done
        );
        for code in ["drain_in_progress", "removal_finishing"] {
            assert_eq!(
                wait_decision(Some(S::ACCEPTED), &body(code)),
                WaitDecision::Retry,
                "{code}"
            );
        }
        for code in ["raft_unavailable", "no_raft_leader", "membership_joint"] {
            assert_eq!(
                wait_decision(Some(S::SERVICE_UNAVAILABLE), &body(code)),
                WaitDecision::Retry,
                "{code}"
            );
        }
        assert_eq!(wait_decision(None, &Value::Null), WaitDecision::Retry);
        let settling = serde_json::json!({
            "code": "member_change_refused", "details": {"reason": "sync_not_settled"},
        });
        assert_eq!(
            wait_decision(Some(S::CONFLICT), &settling),
            WaitDecision::Retry
        );
        let lock = serde_json::json!({
            "code": "member_change_refused", "details": {"reason": "target_holds_leader_lock"},
        });
        assert_eq!(wait_decision(Some(S::CONFLICT), &lock), WaitDecision::Stop);
        for (status, code) in [
            (S::CONFLICT, "node_removed"),
            (S::CONFLICT, "member_change_refused"),
            (S::CONFLICT, "change_past_point_of_no_return"),
            (S::NOT_FOUND, "member_not_found"),
            (S::BAD_REQUEST, "invalid_request"),
        ] {
            assert_eq!(
                wait_decision(Some(status), &body(code)),
                WaitDecision::Stop,
                "{code}"
            );
        }
    }
    #[test]
    fn member_remove_answers_render_with_notices_and_codes() {
        let ok = serde_json::json!({
            "code": "member_removed", "message": "node node4 was removed",
            "notices": ["removal_finishing"],
        });
        let text = render_member_add(reqwest::StatusCode::OK, &ok, false).unwrap();
        assert!(text.contains("node node4 was removed"), "{text}");
        assert!(text.contains("notice: removal_finishing"), "{text}");
        let again =
            serde_json::json!({"code": "already_removed", "message": "gone", "notices": []});
        assert!(render_member_add(reqwest::StatusCode::OK, &again, false).is_ok());
        let drain =
            serde_json::json!({"code": "drain_in_progress", "message": "waiting", "notices": []});
        assert!(render_member_add(reqwest::StatusCode::ACCEPTED, &drain, false).is_ok());
        let past = serde_json::json!({
            "code": "change_past_point_of_no_return", "message": "too late",
            "details": {"reason": "removed_node_involved"},
        });
        let err = render_member_add(reqwest::StatusCode::CONFLICT, &past, false).unwrap_err();
        assert!(err.contains("change_past_point_of_no_return"), "{err}");
        assert!(err.contains("removed_node_involved"), "{err}");
    }
}
