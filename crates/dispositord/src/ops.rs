//! Local operator CLI. No mutation endpoints on the daemon HTTP listener.
use dispositor::{
    Options, Sdk,
    ops::{DuplicateRisk, InspectionLedger, InspectionQuery, ResumeTicket},
};
use serde_json::json;

const USAGE: &str = "usage: dispositord ops inspect|dead-letters DB [--run RUN] [--after JOB] [--limit N]; ops cancel DB JOB --offline; ops resume DB JOB REVISION INCARNATION CYCLE --offline --ack-duplicates; ops replay-webhook DB ROOT REVISION REQUEST_KEY --offline --ack-duplicates";
type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

fn open(db: &str) -> Result<Sdk> {
    // A typo should not create a new database. Do not print paths or raw DB errors.
    if !std::fs::metadata(db).is_ok_and(|m| m.is_file()) {
        return Err("operator database must be an existing regular file".into());
    }
    Sdk::open(db, Options::default()).map_err(|_| "operator ledger unavailable".into())
}

pub(super) async fn legacy_inspect(args: &[String]) -> Result<()> {
    let [db] = args else {
        return Err("usage: dispositord inspect DB".into());
    };
    print_view(db, InspectionQuery::default()).await
}

async fn print_view(db: &str, query: InspectionQuery<'_>) -> Result<()> {
    let view = InspectionLedger::open(db)?.inspect_ops(query).await?;
    println!("{}", serde_json::to_string_pretty(&view)?);
    Ok(())
}

fn positive(raw: &str) -> Result<u64> {
    raw.parse()
        .ok()
        .filter(|n| *n != 0)
        .ok_or_else(|| "invalid operator number".into())
}

pub(super) async fn cli(args: &[String]) -> Result<()> {
    let [command, db, rest @ ..] = args else {
        return Err(USAGE.into());
    };
    match command.as_str() {
        "inspect" | "dead-letters" => {
            let mut query = InspectionQuery {
                dead_letters_only: command == "dead-letters",
                ..Default::default()
            };
            let mut limit = None;
            let mut flags = rest.chunks_exact(2);
            for pair in flags.by_ref() {
                let (flag, value) = (&pair[0], &pair[1]);
                match flag.as_str() {
                    "--run" if query.run.is_none() => query.run = Some(value),
                    "--after" if query.after.is_none() => query.after = Some(value),
                    "--limit" if limit.is_none() => {
                        limit = Some(usize::try_from(positive(value)?)?)
                    }
                    _ => return Err(USAGE.into()),
                }
            }
            if !flags.remainder().is_empty() {
                return Err(USAGE.into());
            }
            if let Some(limit) = limit {
                query.limit = limit;
            }
            print_view(db, query).await
        }
        "cancel" => {
            let [id, offline] = rest else {
                return Err(USAGE.into());
            };
            if offline != "--offline" {
                return Err(USAGE.into());
            }
            let canceled = open(db)?.cancel_job(id).await?;
            println!("{}", json!({"job_id": id, "canceled": canceled}));
            Ok(())
        }
        "resume" => {
            let [id, revision, incarnation, cycle, offline, duplicate_risk] = rest else {
                return Err(USAGE.into());
            };
            if offline != "--offline" || duplicate_risk != "--ack-duplicates" {
                return Err(USAGE.into());
            }
            let ticket = ResumeTicket {
                job_id: id,
                revision,
                incarnation: positive(incarnation)?,
                terminal_cycle: positive(cycle)?,
            };
            open(db)?
                .resume_dead_letter(ticket, DuplicateRisk::Acknowledge)
                .await?;
            println!(
                "{}",
                json!({"job_id": id, "revision": revision, "resumed": true})
            );
            Ok(())
        }
        "replay-webhook" => {
            let [source, revision, request_key, offline, duplicate_risk] = rest else {
                return Err(USAGE.into());
            };
            if offline != "--offline" || duplicate_risk != "--ack-duplicates" {
                return Err(USAGE.into());
            }
            let run = open(db)?
                .replay_webhook_root(source, revision, request_key, DuplicateRisk::Acknowledge)
                .await?;
            println!(
                "{}",
                json!({"run": run, "source": source, "revision": revision})
            );
            Ok(())
        }
        _ => Err(USAGE.into()),
    }
}
