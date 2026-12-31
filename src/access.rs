//! Trusted operator CLI. Never expose this interface or its DB credentials
//! through the Git transports. An actor is an assertion by the operator.
use crate::{
    Result, auth, database, invalid,
    metadata::{sql, text},
    metrics::{self, Dependency, Metric},
    process::{self, Operation},
    protocol::{hex, unhex},
    receive_io::PollOutput,
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    io::{BufWriter, Read, Write},
};

pub(crate) const ANONYMOUS: &str = "anonymous:";
const MAX_PATCH: u64 = 1024 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Patch {
    version: u8,
    revision: i64,
    changes: Vec<Change>,
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "lowercase", deny_unknown_fields)]
enum Change {
    Subject {
        subject: String,
        kind: String,
        enabled: bool,
    },
    Member {
        subject: String,
        principal: String,
        present: bool,
    },
    Grant {
        subject: String,
        role: String,
        prefix: String,
    },
    Revoke {
        subject: String,
        #[serde(default, deserialize_with = "provided")]
        prefix: Option<String>,
        #[serde(default, deserialize_with = "provided")]
        prefix_hex: Option<String>,
    },
    Anonymous {
        enabled: bool,
    },
}

// Missing is distinct from an explicit null in the versioned patch format.
fn provided<'de, D: serde::Deserializer<'de>>(
    input: D,
) -> std::result::Result<Option<String>, D::Error> {
    String::deserialize(input).map(Some)
}

fn group(id: &str) -> Result<()> {
    auth::principal(
        id.strip_prefix("group:")
            .ok_or_else(|| invalid("expected group:NAME"))?,
    )?;
    Ok(())
}

fn assignment(op: &str, subject: &str, role: &str, prefix: &[u8]) -> Result<Value> {
    if subject.starts_with("group:") {
        group(subject)?;
    } else {
        auth::principal(subject)?;
    }
    if !prefix.starts_with(b"refs/") || !prefix.ends_with(b"/") {
        return Err(invalid("invalid grant"));
    }
    // Historical prefixes can be too long or invalid as Git refs. They must
    // remain revocable, but never create another such assignment.
    if op == "grant" || role != "none" {
        if !matches!(role, "reader" | "writer" | "maintainer" | "owner") {
            return Err(invalid("invalid grant role"));
        }
        if op == "grant" && matches!(role, "owner" | "reader") && prefix != b"refs/" {
            return Err(invalid("reader and owner require refs/"));
        }
        crate::repository::ref_name(&[prefix, b"x"].concat())?;
    }
    Ok(json!({"op":op,"subject":subject,"role":role,"prefix_hex":hex(prefix)}))
}

impl Change {
    fn normalize(self, repository: bool) -> Result<Value> {
        match self {
            Self::Subject {
                subject,
                kind,
                enabled,
            } if !repository => {
                match kind.as_str() {
                    "user" | "service" => {
                        auth::principal(&subject)?;
                    }
                    "group" => group(&subject)?,
                    _ => return Err(invalid("expected user, service or group")),
                }
                Ok(json!({"op":"subject","subject":subject,"kind":kind,"enabled":enabled}))
            }
            Self::Member {
                subject,
                principal,
                present,
            } if !repository => {
                group(&subject)?;
                auth::principal(&principal)?;
                Ok(json!({"op":"member","subject":subject,"principal":principal,"present":present}))
            }
            Self::Grant {
                subject,
                role,
                prefix,
            } if repository => assignment("grant", &subject, &role, prefix.as_bytes()),
            Self::Revoke {
                subject,
                prefix,
                prefix_hex,
            } if repository => {
                let bytes = match (prefix, prefix_hex) {
                    (Some(name), None) => name.into_bytes(),
                    (None, Some(encoded)) => unhex(encoded.as_bytes())?,
                    _ => {
                        return Err(invalid(
                            "revoke requires exactly one of prefix or prefix_hex",
                        ));
                    }
                };
                assignment("revoke", &subject, "none", &bytes)
            }
            Self::Anonymous { enabled } if repository => Ok(json!({
                "op":if enabled {"grant"} else {"revoke"}, "subject":ANONYMOUS,
                "role":"reader", "prefix_hex":hex(b"refs/")
            })),
            _ => Err(invalid("change does not belong to this scope")),
        }
    }
}

type Scope<'a> = Option<(&'a str, &'a str)>;

fn execute(
    scope: Scope<'_>,
    revision: Option<i64>,
    changes: &[Value],
    dry_run: bool,
) -> Result<Value> {
    let (repo, actor) = match scope {
        Some((repo, actor)) => (text(auth::repository(repo)?), text(auth::principal(actor)?)),
        None => ("NULL".into(), "NULL".into()),
    };
    let rev = revision.map_or_else(|| "NULL".into(), |n| n.to_string());
    let data = text(&serde_json::to_string(changes)?);
    let finish = if dry_run { "ROLLBACK" } else { "COMMIT" };
    let response = sql(&format!(
        "BEGIN; SET LOCAL synchronous_commit=on;
        SELECT acl_apply({repo},{actor},{rev},{data}::jsonb); {finish};"
    ))?;
    let mut value: Value = serde_json::from_str(&response)?;
    value["dry_run"] = json!(dry_run);
    Ok(value)
}

pub(crate) fn replace(
    repo: &str,
    actor: &str,
    subject: &str,
    role: &str,
    prefix: &[u8],
) -> Result<()> {
    auth::principal(subject)?;
    execute(
        Some((repo, actor)),
        None,
        &[assignment("replace", subject, role, prefix)?],
        false,
    )?;
    Ok(())
}

fn patch(scope: Scope<'_>, input: impl Read, dry_run: bool) -> Result<Value> {
    let mut data = Vec::new();
    input.take(MAX_PATCH + 1).read_to_end(&mut data)?;
    if data.len() as u64 > MAX_PATCH {
        return Err(invalid("access patch exceeds 1 MiB"));
    }
    let patch: Patch =
        serde_json::from_slice(&data).map_err(|_| invalid("invalid access patch"))?;
    if patch.version != 1 || patch.revision < 0 || !(1..=1000).contains(&patch.changes.len()) {
        return Err(invalid(
            "expected version 1, nonnegative revision and 1..1000 changes",
        ));
    }
    let mut seen = BTreeSet::new();
    let mut changes = Vec::new();
    for change in patch.changes {
        let row = change.normalize(scope.is_some())?;
        let key = ["subject", "principal", "prefix_hex"]
            .map(|field| row[field].as_str().unwrap_or_default().to_owned());
        if !seen.insert(key) {
            return Err(invalid("duplicate access patch target"));
        }
        changes.push(row);
    }
    execute(scope, Some(patch.revision), &changes, dry_run)
}

// A single read-only snapshot, streamed rather than accumulated in sql() or
// json_agg. Leave the document incomplete on a failed read or transaction.
fn list(repo: Option<&str>, principal: Option<&str>, output: &mut impl Write) -> Result<()> {
    let rows = if let Some(repo) = repo {
        let slug = text(auth::repository(repo)?);
        let (table, via, filter) = if let Some(id) = principal {
            if id != ANONYMOUS {
                auth::principal(id)?;
            }
            (
                "permissions",
                "via",
                format!(" AND g.principal={}", text(id)),
            )
        } else {
            ("acl_grants", "g.principal", String::new())
        };
        // Historical prefixes can exceed the normal 8 KiB wire row. Keep
        // even binary ones exact and order fragments within each assignment.
        format!("SELECT 'revision',revision FROM acl_state WHERE EXISTS(SELECT FROM repositories WHERE slug={slug});
            SELECT 'grant',{via},role,pos,octet_length(write_prefix),
                   encode(substring(write_prefix FROM pos FOR 3072),'hex')
            FROM {table} g JOIN repositories r ON r.id=g.repo_id
            CROSS JOIN LATERAL generate_series(1,greatest(1,octet_length(write_prefix)),3072) AS chunk(pos)
            WHERE r.slug={slug}{filter} ORDER BY {via} COLLATE \"C\",write_prefix,role,pos;")
    } else {
        "SELECT 'revision',revision FROM acl_state;
         SELECT 'item',json_build_object('subject',id,'kind',kind,'enabled',enabled) FROM acl_subjects ORDER BY id;
         SELECT 'members';
         SELECT 'item',json_build_object('subject',group_id,'principal',principal) FROM acl_members ORDER BY group_id,principal;".into()
    };
    let query = format!("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; {rows} COMMIT;");
    let mut started = false;
    let mut separator = "";
    let mut prefix = Vec::new();
    let mut offset = 0;
    metrics::measure(Metric::Dependency(Dependency::Sql), || {
        database::session_rows(&[(&query, None)], None, |row| {
            match row.split('\t').collect::<Vec<_>>().as_slice() {
                ["revision", revision] if !started => {
                    write!(
                        output,
                        "{{\"version\":1,\"revision\":{},",
                        revision.parse::<i64>()?
                    )?;
                    if let Some(repo) = repo {
                        write!(output, "\"repository\":{},", json!(repo))?;
                        if let Some(id) = principal {
                            write!(output, "\"principal\":{},", json!(id))?;
                        }
                        output.write_all(b"\"grants\":[")?;
                    } else {
                        output.write_all(b"\"subjects\":[")?;
                    }
                    started = true;
                }
                ["members"] if started && repo.is_none() => {
                    output.write_all(b"],\"members\":[")?;
                    separator = "";
                }
                ["item", item] if started && repo.is_none() => {
                    write!(output, "{separator}{item}")?;
                    separator = ",";
                }
                ["grant", id, role, pos, len, data] if started && repo.is_some() => {
                    let len = len.parse::<usize>()?;
                    if pos.parse::<usize>()? != offset + 1 {
                        return Err(invalid("invalid prefix fragment"));
                    }
                    if offset == 0 {
                        write!(
                            output,
                            "{separator}{{\"subject\":{},\"role\":{},\"prefix_hex\":\"",
                            json!(id),
                            json!(role)
                        )?;
                    }
                    output.write_all(data.as_bytes())?;
                    offset += data.len() / 2;
                    // The optional human-readable copy is bounded independently
                    // of both the number of grants and any oversized legacy row.
                    if len <= MAX_PATCH as usize {
                        prefix.extend(unhex(data.as_bytes())?);
                    }
                    if offset == len {
                        output.write_all(b"\"")?;
                        if prefix.len() == len
                            && let Ok(name) = std::str::from_utf8(&prefix)
                        {
                            output.write_all(b",\"prefix\":")?;
                            serde_json::to_writer(&mut *output, name)?;
                        }
                        output.write_all(b"}")?;
                        prefix.clear();
                        offset = 0;
                        separator = ",";
                    }
                }
                _ => return Err(invalid("invalid access response")),
            }
            Ok(())
        })
    })?;
    if !started || offset != 0 {
        return Err(invalid("repository or access snapshot unavailable"));
    }
    writeln!(output, "]}}")?;
    Ok(())
}

fn one(scope: Scope<'_>, change: Change) -> Result<Value> {
    execute(scope, None, &[change.normalize(scope.is_some())?], false)
}

/// Print exactly one JSON document on success. Batch edits use stdin only.
pub fn run(args: &[String]) -> Result<()> {
    if matches!(args.first().map(String::as_str), Some("list" | "explain")) {
        let operation = Operation::current().unwrap_or_else(|| Operation::new(process::DEADLINE));
        if let Some(sink) = PollOutput::stdout(operation.clone())? {
            // The checkout and every pipe/socket write, including the final
            // buffered tail after COMMIT, share one absolute deadline.
            return operation.enter(|| {
                let mut output = BufWriter::with_capacity(4096, sink);
                run_with_io(args, std::io::empty(), &mut output)?;
                output.flush()?;
                Ok(())
            });
        }
    }
    let mut output = BufWriter::new(std::io::stdout().lock());
    run_with_io(args, std::io::stdin().lock(), &mut output)?;
    output.flush()?;
    Ok(())
}

/// Trusted operator entry point with caller-provided patch and result streams.
/// Snapshot rows are streamed while holding a checkout. Custom writers must
/// not block indefinitely; use `run` for an exclusive stdout pipe or socket.
pub fn run_with_io(args: &[String], input: impl Read, mut output: impl Write) -> Result<()> {
    let args = args.iter().map(String::as_str).collect::<Vec<_>>();
    let result = match args.as_slice() {
        ["list"] => return list(None, None, &mut output),
        ["list", repo] => return list(Some(repo), None, &mut output),
        ["explain", repo, id] => return list(Some(repo), Some(id), &mut output),
        ["subject", kind, id, state @ ("enabled" | "disabled")] => one(
            None,
            Change::Subject {
                subject: (*id).into(),
                kind: (*kind).into(),
                enabled: *state == "enabled",
            },
        ),
        ["member", group, id, state @ ("add" | "remove")] => one(
            None,
            Change::Member {
                subject: (*group).into(),
                principal: (*id).into(),
                present: *state == "add",
            },
        ),
        ["grant", repo, actor, id, role, prefix] => one(
            Some((repo, actor)),
            Change::Grant {
                subject: (*id).into(),
                role: (*role).into(),
                prefix: (*prefix).into(),
            },
        ),
        ["revoke", repo, actor, id, prefix] => one(
            Some((repo, actor)),
            Change::Revoke {
                subject: (*id).into(),
                prefix: Some((*prefix).into()),
                prefix_hex: None,
            },
        ),
        ["anonymous", repo, actor, state @ ("on" | "off")] => one(
            Some((repo, actor)),
            Change::Anonymous {
                enabled: *state == "on",
            },
        ),
        ["apply"] | ["apply", "--dry-run"] => patch(None, input, args.len() == 2),
        ["apply", "--repo", repo, "--actor", actor]
        | ["apply", "--repo", repo, "--actor", actor, "--dry-run"] => {
            patch(Some((repo, actor)), input, args.len() == 6)
        }
        ["apply", repo, actor] | ["apply", repo, actor, "--dry-run"]
            if *actor != "--dry-run" && *repo != "--dry-run" =>
        {
            patch(Some((repo, actor)), input, args.len() == 4)
        }
        _ => {
            return Err(invalid(
                "usage: git-rs access list [REPO] | explain REPO ID | subject KIND ID enabled|disabled | member group:NAME ID add|remove | grant REPO ACTOR ID ROLE PREFIX | revoke REPO ACTOR ID PREFIX | anonymous REPO ACTOR on|off | apply [REPO ACTOR | --repo REPO --actor ACTOR] [--dry-run]",
            ));
        }
    }?;
    writeln!(output, "{result}")?;
    Ok(())
}
