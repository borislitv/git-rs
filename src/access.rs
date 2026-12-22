//! Trusted operator CLI. Never expose this interface or its DB credentials
//! through the Git transports. An actor is an assertion by the operator.
use crate::{
    Result, auth, invalid,
    metadata::{sql, text},
    protocol::{hex, unhex},
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{collections::BTreeSet, io::Read};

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
        prefix: String,
    },
    Anonymous {
        enabled: bool,
    },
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
        if matches!(role, "owner" | "reader") && prefix != b"refs/" {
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
            Self::Revoke { subject, prefix } if repository => {
                assignment("revoke", &subject, "none", prefix.as_bytes())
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

// One bounded row per item, not an unbounded JSON aggregate on the server.
fn list(repo: Option<&str>, principal: Option<&str>) -> Result<Value> {
    let mut query = String::from(
        "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; SELECT revision FROM acl_state;",
    );
    let mut result = json!({"version":1});
    if let Some(repo) = repo {
        result["repository"] = json!(auth::repository(repo)?);
        let slug = text(repo);
        query.push_str(&format!(
            "SELECT 'found' FROM repositories WHERE slug={slug};"
        ));
        let (table, via, filter) = if let Some(id) = principal {
            if id != ANONYMOUS {
                auth::principal(id)?;
            }
            result["principal"] = json!(id);
            (
                "permissions",
                "via",
                format!(" AND g.principal={}", text(id)),
            )
        } else {
            ("acl_grants", "g.principal", String::new())
        };
        result["grants"] = json!([]);
        query.push_str(&format!(
            "SELECT 'grant',{via},role,encode(write_prefix,'hex')
          FROM {table} g JOIN repositories r ON r.id=g.repo_id WHERE r.slug={slug}{filter}
          ORDER BY 2,4,3;"
        ));
    } else {
        result["subjects"] = json!([]);
        result["members"] = json!([]);
        query.push_str(
            "SELECT 'subject',id,kind,enabled FROM acl_subjects ORDER BY id;
            SELECT 'member',group_id,principal FROM acl_members ORDER BY group_id,principal;",
        );
    }
    query.push_str("COMMIT;");
    let data = sql(&query)?;
    let mut rows = data.lines();
    result["revision"] = json!(
        rows.next()
            .ok_or_else(|| invalid("missing access revision"))?
            .parse::<i64>()?
    );
    if repo.is_some() && rows.next() != Some("found") {
        return Err(invalid("repository unavailable"));
    }
    for row in rows {
        let (field, value) = match row.split('\t').collect::<Vec<_>>().as_slice() {
            ["subject", id, kind, enabled] => (
                "subjects",
                json!({"subject":id,"kind":kind,"enabled":*enabled=="t"}),
            ),
            ["member", team, id] => ("members", json!({"subject":team,"principal":id})),
            ["grant", id, role, encoded] => {
                let mut grant = json!({"subject":id,"role":role,"prefix_hex":encoded});
                if let Ok(prefix) = String::from_utf8(unhex(encoded.as_bytes())?) {
                    grant["prefix"] = json!(prefix);
                }
                ("grants", grant)
            }
            _ => return Err(invalid("invalid access response")),
        };
        result[field]
            .as_array_mut()
            .ok_or_else(|| invalid("unexpected access row"))?
            .push(value);
    }
    Ok(result)
}

fn one(scope: Scope<'_>, change: Change) -> Result<Value> {
    execute(scope, None, &[change.normalize(scope.is_some())?], false)
}

/// Print exactly one JSON document on success. Batch edits use stdin only.
pub fn run(args: &[String]) -> Result<()> {
    let args = args.iter().map(String::as_str).collect::<Vec<_>>();
    let result = match args.as_slice() {
        ["list"] => list(None, None),
        ["list", repo] => list(Some(repo), None),
        ["explain", repo, id] => list(Some(repo), Some(id)),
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
                prefix: (*prefix).into(),
            },
        ),
        ["anonymous", repo, actor, state @ ("on" | "off")] => one(
            Some((repo, actor)),
            Change::Anonymous {
                enabled: *state == "on",
            },
        ),
        ["apply"] | ["apply", "--dry-run"] => patch(None, std::io::stdin().lock(), args.len() == 2),
        ["apply", repo, actor] | ["apply", repo, actor, "--dry-run"]
            if *actor != "--dry-run" && *repo != "--dry-run" =>
        {
            patch(
                Some((repo, actor)),
                std::io::stdin().lock(),
                args.len() == 4,
            )
        }
        _ => {
            return Err(invalid(
                "usage: git-rs access list [REPO] | explain REPO ID | subject KIND ID enabled|disabled | member group:NAME ID add|remove | grant REPO ACTOR ID ROLE PREFIX | revoke REPO ACTOR ID PREFIX | anonymous REPO ACTOR on|off | apply [REPO ACTOR] [--dry-run]",
            ));
        }
    }?;
    println!("{result}");
    Ok(())
}
