//! The worker uses only the warm source API. The DB binds the login to a scope
//! and copies the exact target into the hold.
use super::{Barrier, Snapshot, bytes, lease_seconds, read_snapshot, sql, text};
use crate::protocol::{Oid, unhex};
use crate::{Result, auth, invalid, metrics::Stage, process, repository, scratch};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Head {
    pub repo: String,
    pub principal: String,
    pub epoch: u64,
    pub branch: Vec<u8>,
    pub tip: Oid,
}

pub(crate) fn repositories(after: Option<&str>) -> Result<Vec<String>> {
    let cursor = after.map_or_else(|| "NULL".to_owned(), text);
    let query = format!("SELECT git_rs.warm_repository_page({cursor}::uuid);");
    let mut repos = Vec::<String>::new();
    super::snapshot_rows(&[(&query, None)], |repo| {
        let last = repos.last().map(String::as_str).or(after);
        if repos.len() >= 128 || last.is_some_and(|id| id >= repo) {
            return Err(invalid("invalid repository discovery page"));
        }
        repos.push(repo.to_owned());
        Ok(())
    })?;
    Ok(repos)
}

pub(crate) fn heads(repository: &str) -> Result<Vec<Head>> {
    let query = format!("SELECT git_rs.warm_heads_for({}::uuid);", text(repository));
    let mut heads = Vec::new();
    super::snapshot_rows(&[(&query, None)], |row| {
        let fields: Vec<_> = row.split('\t').collect();
        let [repo, principal, epoch, branch, tip] = fields.as_slice() else {
            return Err(invalid("invalid repository warm head"));
        };
        if heads.len() >= git_rs_core::MAX_REFS {
            return Err(invalid("too many repository warm heads"));
        }
        let branch = unhex(branch.as_bytes())?;
        repository::ref_name(&branch)?;
        auth::principal(principal)?;
        let head = Head {
            repo: repo.to_string(),
            principal: principal.to_string(),
            epoch: epoch.parse()?,
            branch,
            tip: Oid::parse(tip.as_bytes())?,
        };
        if head.repo != repository
            || heads.last().is_some_and(|last: &Head| {
                last.principal != head.principal
                    || last.epoch != head.epoch
                    || last.branch >= head.branch
            })
        {
            return Err(invalid("inconsistent repository warm scope"));
        }
        heads.push(head);
        Ok(())
    })?;
    Ok(heads)
}

#[derive(Clone, Copy)]
pub(crate) enum Target<'a> {
    Slot(u8),
    Head(&'a Head, &'a [u8]),
}

pub(crate) fn slots() -> Result<Vec<u8>> {
    let mut slots = Vec::new();
    for row in sql("SELECT git_rs.warm_slots() ORDER BY 1;")?.lines() {
        let slot = row.parse()?;
        if !(1..=64).contains(&slot) || slots.last().is_some_and(|last| *last >= slot) {
            return Err(invalid("invalid warm slot listing"));
        }
        slots.push(slot);
    }
    Ok(slots)
}

pub(crate) struct HeldTarget {
    pub snapshot: Snapshot,
    pub lease: Barrier,
    pub principal: String,
    pub path: Vec<u8>,
}

pub(crate) fn acquire(target: Target<'_>) -> Result<Option<HeldTarget>> {
    // Create the cleanup guard even before a possibly ambiguous implicit
    // commit. A failed release remains safe until the DB-clock expiry.
    let mut lease = Barrier {
        id: scratch::identifier()?,
        repo: String::new(),
        scoped_warm: true,
    };
    let seconds = lease_seconds(process::remaining()?)?;
    let id = format!("{}::uuid", text(&lease.id));
    let query = match target {
        Target::Slot(slot) => format!("SELECT git_rs.warm_acquire({slot},{id},{seconds});"),
        Target::Head(head, path) => format!(
            "SELECT git_rs.warm_acquire_head({}::uuid,{},{},{},{},{},{id},{seconds});",
            text(&head.repo),
            text(&head.principal),
            head.epoch,
            bytes(&head.branch),
            bytes(&head.tip.0),
            bytes(path)
        ),
    };
    let acquired = sql(&query)?;
    if acquired.trim().is_empty() {
        // NULL means the statement confirmed no hold was created.
        lease.id.clear();
        return Ok(None);
    }
    lease.repo = acquired.trim().to_owned();
    let identity = sql(&format!("SELECT * FROM git_rs.warm_identity({id});"))?;
    let Some((principal, path)) = identity.trim_end_matches('\n').split_once('\t') else {
        return Ok(None); // target or ACL changed after acquire
    };
    auth::principal(principal)?;
    let path = openssl::base64::decode_block(path)?;
    let query = format!("SELECT git_rs.warm_snapshot({id});");
    let Some(snapshot) = read_snapshot(&[(&query, Some(Stage::CatalogRead))], None, &mut None)?
    else {
        return Ok(None);
    };
    if snapshot.id != lease.repo || snapshot.refs.len() != 1 {
        return Err(invalid("warm repository lease mismatch"));
    }
    repository::ref_name(&snapshot.default_ref)?;
    if let Target::Head(head, requested) = target
        && (snapshot.id != head.repo
            || snapshot.storage_epoch != head.epoch
            || principal != head.principal
            || path != requested
            || snapshot.default_ref != head.branch
            || snapshot.refs.get(&head.branch) != Some(&head.tip))
    {
        return Err(invalid("repository warm scope changed"));
    }
    Ok(Some(HeldTarget {
        snapshot,
        lease,
        principal: principal.to_owned(),
        path,
    }))
}

pub(super) fn release(id: &str) -> Result<String> {
    sql(&format!("SELECT git_rs.warm_release({}::uuid);", text(id)))
}

/// None selects the normal serving authority check, not a scoped fallback.
pub(crate) fn check(lease: &Barrier, snapshot: &Snapshot) -> Option<Result<()>> {
    lease.scoped_warm.then(|| {
        let tip = snapshot
            .refs
            .get(&snapshot.default_ref)
            .ok_or_else(|| invalid("missing scoped warm tip"))?;
        let found = sql(&format!(
            "SELECT git_rs.warm_check({}::uuid,{}::uuid,{},{},{});",
            text(&lease.id),
            text(&snapshot.id),
            snapshot.generation,
            snapshot.storage_epoch,
            bytes(&tip.0),
        ))?;
        if found.trim() != "t" {
            return Err(invalid("warm source authority changed"));
        }
        Ok(())
    })
}
