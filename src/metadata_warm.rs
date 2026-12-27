//! The worker uses only the warm source API. The DB binds the login to a scope
//! and copies the exact target into the hold.
use super::{Barrier, Snapshot, bytes, lease_seconds, read_snapshot, sql, text};
use crate::protocol::{Oid, unhex};
use crate::{Result, auth, invalid, metrics::Stage, process, repository, scratch};

pub(crate) struct Claim {
    pub repo: String,
    token: String,
}

impl Claim {
    pub fn next() -> Result<Option<Self>> {
        let token = scratch::identifier()?;
        let repo = sql(&format!(
            "SELECT git_rs.warm_claim({}::uuid);",
            text(&token)
        ))?;
        let repo = repo.trim();
        if repo.is_empty() {
            return Ok(None);
        }
        Ok(Some(Self {
            repo: repo.to_owned(),
            token,
        }))
    }
    pub fn renew(&self) -> Result<()> {
        renew(&self.repo, &self.token)
    }
    pub fn finish(&self, delay: u64) -> Result<()> {
        let finished = sql(&format!(
            "SELECT git_rs.warm_finish({}::uuid,{}::uuid,{delay});",
            text(&self.repo),
            text(&self.token)
        ))?;
        if finished.trim() != "t" {
            return Err(invalid("lost warm queue claim"));
        }
        Ok(())
    }
    pub fn heads(&self) -> Result<Vec<Head>> {
        let mut list = heads(&self.repo)?;
        for head in &mut list {
            head.claim = Some(self.token.clone());
        }
        Ok(list)
    }
}

fn renew(repo: &str, token: &str) -> Result<()> {
    let renewed = sql(&format!(
        "SELECT git_rs.warm_renew({}::uuid,{}::uuid);",
        text(repo),
        text(token)
    ))?;
    if renewed.trim() != "t" {
        return Err(invalid("warm generation changed or queue claim lost"));
    }
    Ok(())
}

pub(crate) fn pending() -> Result<bool> {
    Ok(sql("SELECT git_rs.warm_pending();")?.trim() == "t")
}

// Unlike paged discovery, warm_heads never exposes a wildcard binding.
pub(crate) fn single_repository() -> Result<bool> {
    let query = "SELECT EXISTS (SELECT FROM git_rs.warm_heads())
        AND has_function_privilege(
            'git_rs.warm_acquire_lane(uuid,text,bigint,bytea,bytea,bytea,uuid,integer,uuid,integer)',
            'EXECUTE');";
    Ok(sql(query)?.trim() == "t")
}

#[derive(Clone, Debug)]
pub(crate) struct Head {
    pub repo: String,
    pub principal: String,
    pub epoch: u64,
    pub branch: Vec<u8>,
    pub tip: Oid,
    claim: Option<String>,
}

// Scheduling tokens rotate on every delivery; they are not branch identity.
impl PartialEq for Head {
    fn eq(&self, other: &Self) -> bool {
        self.repo == other.repo
            && self.principal == other.principal
            && self.epoch == other.epoch
            && self.branch == other.branch
            && self.tip == other.tip
    }
}
impl Eq for Head {}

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
            claim: None,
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
    Lane(&'a Head, &'a [u8], u8),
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
    if let Target::Head(head, _) = target
        && let Some(token) = &head.claim
    {
        renew(&head.repo, token)?;
    }
    let seconds = lease_seconds(process::remaining()?)?;
    let lease_id = scratch::identifier()?;
    let id = format!("{}::uuid", text(&lease_id));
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
        Target::Lane(head, path, lane) => {
            if !(1..=64).contains(&lane) {
                return Err(invalid("invalid warm lane"));
            }
            let token = head
                .claim
                .as_deref()
                .ok_or_else(|| invalid("warm lane requires a queue claim"))?;
            // Renewal and the hold are committed together for claimed lanes.
            format!(
                "SELECT git_rs.warm_acquire_lane({}::uuid,{},{},{},{},{},{}::uuid,{lane},{id},{seconds});",
                text(&head.repo),
                text(&head.principal),
                head.epoch,
                bytes(&head.branch),
                bytes(&head.tip.0),
                bytes(path),
                text(token)
            )
        }
    };
    // Create the cleanup guard even before a possibly ambiguous implicit
    // commit. A failed release remains safe until the DB-clock expiry.
    let mut lease = Barrier {
        id: lease_id,
        repo: String::new(),
        scoped_warm: true,
    };
    let acquired = sql(&query)?;
    if acquired.trim().is_empty() {
        // NULL means the statement confirmed no hold was created.
        lease.id.clear();
        if let Target::Lane(head, _, _) = target
            && let Some(token) = &head.claim
        {
            // Distinguish SKIP LOCKED from a lost delivery before backing
            // off under the shared lane enrollment lock.
            renew(&head.repo, token)?;
        }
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
    let Some(snapshot) =
        read_snapshot(&[(&query, Some(Stage::CatalogRead))], None, &mut None, None)?
    else {
        return Ok(None);
    };
    if snapshot.id != lease.repo || snapshot.refs.len() != 1 {
        return Err(invalid("warm repository lease mismatch"));
    }
    repository::ref_name(&snapshot.default_ref)?;
    if let Target::Head(head, requested) | Target::Lane(head, requested, _) = target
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
