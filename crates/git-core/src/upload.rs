//! Authorized Git upload server built from maintained packet/object/pack codecs.
//! Transport ownership, authentication and the catalog lease stay in the adapter.

use crate::{
    CapacityBuffer, MAX_REF_BYTES, MAX_REFS, SnapshotSession, VerifiedObjectProvider,
    graph::{Seen, TagPeeler},
    objects::{Result, invalid},
    storage::{ChargedVec, Map, Set, sort_controlled},
    write_pack::PackWriteLimits,
};
use gix_hash::ObjectId;
use gix_object::Kind;
use gix_packetline::{Channel, PacketLineRef, blocking_io::encode};
use std::io::{Read, Write};

mod shallow;

const MAX_REQUEST_BYTES: usize = 16 * 1024 * 1024;
const MAX_ROUNDS: usize = 256;

/// Negotiated protocol version, never inferred from request body bytes.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Version {
    V0,
    V1,
    V2,
}

impl Version {
    pub fn parse(header: &str) -> Result<Self> {
        match header {
            "" | "version=0" => Ok(Self::V0),
            "version=1" => Ok(Self::V1),
            "version=2" => Ok(Self::V2),
            _ => Err(invalid("unsupported Git upload protocol version")),
        }
    }
}

struct VisibleRef<'a> {
    name: &'a [u8],
    id: ObjectId,
    peeled: Option<ObjectId>,
    target_kind: Kind,
}

impl VisibleRef<'_> {
    fn target(&self) -> ObjectId {
        self.peeled.unwrap_or(self.id)
    }
}

/// A pinned authorized ref view. Arbitrary physical catalog objects do not become
/// legal wants. Have acknowledgments are restricted to its reachable commits.
/// Names borrow the caller's immutable authorized catalog; its owner must outlive
/// this session instead of allocating a second complete set of long ref names.
pub struct UploadSession<'a, P> {
    snapshot: SnapshotSession<P>,
    refs: ChargedVec<VisibleRef<'a>>,
    // Only ref tips and final peeled IDs, never unadvertised intermediate tags.
    advertised: Map<ObjectId, usize>,
    default_ref: CapacityBuffer,
    version: Version,
    pack_limits: PackWriteLimits,
    visible_commits: Option<Seen>,
}

impl<'a, P: VerifiedObjectProvider> UploadSession<'a, P> {
    pub fn new(
        snapshot: SnapshotSession<P>,
        refs: impl IntoIterator<Item = (&'a [u8], ObjectId)>,
        default_ref: &[u8],
        version: Version,
    ) -> Result<Self> {
        if snapshot.identity().object_hash != gix_hash::Kind::Sha1 {
            return Err(invalid("upload server requires SHA-1 object format"));
        }
        validate_ref(default_ref)?;
        let mut visible = ChargedVec::<VisibleRef<'a>>::new(snapshot.capacity.clone(), MAX_REFS)?;
        let mut advertised = Map::<ObjectId, usize>::new(
            snapshot.capacity.clone(),
            snapshot.limits.max_graph_objects,
        )?;
        let mut peeler = TagPeeler::new(&snapshot, SnapshotSession::transfer_header)?;
        let mut previous: Option<&[u8]> = None;
        for (name, id) in refs {
            snapshot.control.check()?;
            validate_ref(name)?;
            if previous.is_some_and(|previous| previous >= name) {
                return Err(invalid("upload refs must have unique byte-sorted names"));
            }
            let prior = advertised.get(&id).map(|&index| &visible.as_slice()[index]);
            if name.starts_with(b"refs/heads/")
                && !prior.is_some_and(|reference| {
                    reference.id == id && reference.name.starts_with(b"refs/heads/")
                })
                && peeler
                    .admit(|| snapshot.header(&id))?
                    .is_none_or(|header| header.kind != Kind::Commit)
            {
                return Err(invalid("upload branch target must be a physical commit"));
            }
            let (target, target_kind) = match prior {
                Some(reference) => (reference.target(), reference.target_kind),
                None => {
                    let result = peeler.peel(id)?;
                    let index = visible.as_slice().len();
                    peeler.admit(|| advertised.insert(id, index, &snapshot.control))?;
                    if result.0 != id && advertised.get(&result.0).is_none() {
                        peeler.admit(|| advertised.insert(result.0, index, &snapshot.control))?;
                    }
                    result
                }
            };
            previous = Some(name);
            peeler.admit(|| {
                visible.push(
                    VisibleRef {
                        name,
                        id,
                        peeled: (target != id).then_some(target),
                        target_kind,
                    },
                    &snapshot.control,
                )
            })?;
        }
        drop(peeler);
        let default_ref = copy(&snapshot, default_ref)?;
        Ok(Self {
            snapshot,
            refs: visible,
            advertised,
            default_ref,
            version,
            pack_limits: PackWriteLimits::default(),
            visible_commits: None,
        })
    }

    /// Limit the complete pack including its checksum, before wire framing.
    pub fn with_pack_limits(mut self, limits: PackWriteLimits) -> Result<Self> {
        if !(32..=2 << 40).contains(&limits.max_output_bytes) {
            return Err(invalid("invalid upload pack output byte limit"));
        }
        self.pack_limits = limits;
        Ok(self)
    }

    pub fn advertise(&self, smart_http: bool, output: &mut impl Write) -> Result<()> {
        self.snapshot.control.check()?;
        if self.version == Version::V2 {
            for line in [
                b"version 2\n".as_slice(),
                b"agent=git-rs\n",
                b"ls-refs=unborn\n",
                b"fetch=shallow wait-for-done\n",
                b"object-format=sha1\n",
            ] {
                encode::data_to_write(line, &mut *output)?;
            }
        } else {
            if smart_http {
                encode::data_to_write(b"# service=git-upload-pack\n", &mut *output)?;
                encode::flush_to_write(&mut *output)?;
            }
            if self.version == Version::V1 {
                encode::data_to_write(b"version 1\n", &mut *output)?;
            }
            let mut first = true;
            if let Some(head) = self.head() {
                self.advertise_ref(b"HEAD", head.id, &mut first, output)?;
            }
            for reference in self.refs.as_slice() {
                self.snapshot.control.check()?;
                self.advertise_ref(reference.name, reference.id, &mut first, output)?;
                if let Some(peeled) = reference.peeled {
                    let mut name = [0u8; MAX_REF_BYTES + 3];
                    let len = reference.name.len();
                    name[..len].copy_from_slice(reference.name);
                    name[len..len + 3].copy_from_slice(b"^{}");
                    self.advertise_ref(&name[..len + 3], peeled, &mut first, output)?;
                }
            }
            if first {
                self.advertise_ref(
                    b"capabilities^{}",
                    ObjectId::null(self.snapshot.identity().object_hash),
                    &mut first,
                    output,
                )?;
            }
        }
        encode::flush_to_write(&mut *output)?;
        output.flush()?;
        self.snapshot.control.check()?;
        Ok(())
    }

    fn advertise_ref(
        &self,
        name: &[u8],
        id: ObjectId,
        first: &mut bool,
        output: &mut impl Write,
    ) -> Result<()> {
        let mut line = [0u8; 4096];
        let mut cursor = std::io::Cursor::new(line.as_mut_slice());
        write!(cursor, "{id} ")?;
        cursor.write_all(name)?;
        if *first {
            cursor.write_all(b"\0multi_ack multi_ack_detailed thin-pack side-band side-band-64k ofs-delta shallow deepen-relative deepen-since deepen-not no-progress include-tag object-format=sha1 agent=git-rs symref=HEAD:")?;
            cursor.write_all(self.default_ref.as_slice())?;
            *first = false;
        }
        cursor.write_all(b"\n")?;
        let len = cursor.position() as usize;
        encode::data_to_write(&line[..len], output)?;
        Ok(())
    }

    /// A stateless HTTP call consumes exactly one bounded request. SSH retains
    /// interactive negotiation and v2 command reuse; it never drains stdin EOF
    /// after sending a complete pack or receiving an explicit empty request.
    pub fn run(
        &mut self,
        input: &mut impl Read,
        output: &mut impl Write,
        stateless: bool,
    ) -> Result<()> {
        let mut wire = Wire {
            bytes: self.snapshot.capacity.buffer(65_520)?,
            consumed: 0,
        };
        if self.version == Version::V2 {
            for _ in 0..MAX_ROUNDS {
                if !self.run_v2(&mut wire, input, output, stateless)? {
                    return Ok(());
                }
                if stateless {
                    return Ok(());
                }
            }
            Err(invalid("upload command-round limit exceeded"))
        } else {
            self.run_v1(&mut wire, input, output, stateless)
        }
    }

    fn run_v2(
        &mut self,
        wire: &mut Wire,
        input: &mut impl Read,
        output: &mut impl Write,
        stateless: bool,
    ) -> Result<bool> {
        let Some(packet) = wire.next(&self.snapshot, input)? else {
            return Ok(false);
        };
        if packet == PacketLineRef::Flush {
            if stateless {
                require_end(input)?;
            }
            return Ok(false);
        }
        let command = match text(packet)? {
            b"command=ls-refs" => false,
            b"command=fetch" => true,
            _ => return Err(invalid("unsupported upload v2 command")),
        };
        let mut caps = 0u8;
        loop {
            let packet = wire.required(&self.snapshot, input)?;
            if packet == PacketLineRef::Delimiter {
                break;
            }
            let line = text(packet)?;
            let bit = if line == b"object-format=sha1" {
                1
            } else if line.starts_with(b"agent=") && valid_agent(&line[6..]) {
                2
            } else {
                return Err(invalid("unadvertised upload v2 capability"));
            };
            if caps & bit != 0 {
                return Err(invalid("duplicate upload v2 capability"));
            }
            caps |= bit;
        }
        let mut complete = false;
        if !command {
            self.ls_refs(wire, input, output, stateless)?;
        } else {
            let mut request = Request::new(&self.snapshot)?;
            loop {
                let packet = wire.required(&self.snapshot, input)?;
                if packet == PacketLineRef::Flush {
                    break;
                }
                request.argument(self, text(packet)?, true)?;
            }
            if stateless {
                require_end(input)?;
            }
            self.authorize(&request)?;
            let common = self.common(&request)?;
            if !request.done {
                encode::data_to_write(b"acknowledgments\n", &mut *output)?;
                if common.as_slice().is_empty() {
                    encode::data_to_write(b"NAK\n", &mut *output)?;
                } else {
                    for id in common.as_slice() {
                        self.ack(*id, b"", output)?;
                    }
                }
                encode::flush_to_write(&mut *output)?;
            } else {
                let boundaries = shallow::compute(self, &request)?;
                if boundaries.changed() {
                    encode::data_to_write(b"shallow-info\n", &mut *output)?;
                    boundaries.write(self, output)?;
                    encode::delim_to_write(&mut *output)?;
                }
                encode::data_to_write(b"packfile\n", &mut *output)?;
                self.send_pack(&request, common.as_slice(), &boundaries, 65_515, output)?;
                complete = true;
            }
        }
        // Server responses terminate at their flush. The stateless remote-curl
        // helper supplies response-end to its caller; it is not an HTTP body packet.
        output.flush()?;
        Ok(!complete)
    }

    fn ls_refs(
        &self,
        wire: &mut Wire,
        input: &mut impl Read,
        output: &mut impl Write,
        stateless: bool,
    ) -> Result<()> {
        let mut symrefs = false;
        let mut peel_tags = false;
        let mut unborn = false;
        let mut prefixes = ChargedVec::new(self.snapshot.capacity.clone(), MAX_REFS)?;
        loop {
            let packet = wire.required(&self.snapshot, input)?;
            if packet == PacketLineRef::Flush {
                break;
            }
            match text(packet)? {
                b"symrefs" if !symrefs => symrefs = true,
                b"peel" if !peel_tags => peel_tags = true,
                b"unborn" if !unborn => unborn = true,
                prefix if prefix.starts_with(b"ref-prefix ") && prefix.len() <= 1035 => {
                    prefixes.push(copy(&self.snapshot, &prefix[11..])?, &self.snapshot.control)?;
                }
                _ => return Err(invalid("invalid ls-refs argument")),
            }
        }
        if stateless {
            require_end(input)?;
        }
        let mut sorted = ChargedVec::new(self.snapshot.capacity.clone(), MAX_REFS)?;
        for prefix in prefixes.as_slice() {
            sorted.push(prefix.as_slice(), &self.snapshot.control)?;
        }
        sort_controlled(
            sorted.as_mut_slice(),
            &self.snapshot.capacity,
            &self.snapshot.control,
            Ord::cmp,
        )?;
        // HEAD precedes every refs/ name. Retain a matching prefix until we
        // leave its interval; duplicates and nested prefixes then expire too.
        let mut remaining = sorted.as_slice();
        let mut matches = |name: &[u8]| -> Result<bool> {
            while let Some((&prefix, rest)) = remaining.split_first() {
                if name.starts_with(prefix) {
                    return Ok(true);
                }
                if prefix > name {
                    return Ok(false);
                }
                self.snapshot.control.check()?;
                remaining = rest;
            }
            Ok(sorted.as_slice().is_empty())
        };
        if matches(b"HEAD")? {
            if let Some(head) = self.head() {
                self.ls_ref(
                    b"HEAD",
                    Some(head.id),
                    symrefs,
                    if peel_tags { head.peeled } else { None },
                    output,
                )?;
            } else if unborn {
                self.ls_ref(b"HEAD", None, true, None, output)?;
            }
        }
        for reference in self.refs.as_slice() {
            self.snapshot.control.check()?;
            if matches(reference.name)? {
                self.ls_ref(
                    reference.name,
                    Some(reference.id),
                    false,
                    if peel_tags { reference.peeled } else { None },
                    output,
                )?;
            }
        }
        encode::flush_to_write(output)?;
        Ok(())
    }

    fn ls_ref(
        &self,
        name: &[u8],
        id: Option<ObjectId>,
        symref: bool,
        peeled: Option<ObjectId>,
        output: &mut impl Write,
    ) -> Result<()> {
        let mut bytes = [0u8; 4096];
        let mut line = std::io::Cursor::new(bytes.as_mut_slice());
        if let Some(id) = id {
            write!(line, "{id} ")?;
        } else {
            line.write_all(b"unborn ")?;
        }
        line.write_all(name)?;
        if symref {
            line.write_all(b" symref-target:")?;
            line.write_all(self.default_ref.as_slice())?;
        }
        if let Some(id) = peeled {
            write!(line, " peeled:{id}")?;
        }
        line.write_all(b"\n")?;
        let len = line.position() as usize;
        encode::data_to_write(&bytes[..len], output)?;
        Ok(())
    }

    fn run_v1(
        &mut self,
        wire: &mut Wire,
        input: &mut impl Read,
        output: &mut impl Write,
        stateless: bool,
    ) -> Result<()> {
        let mut request = Request::new(&self.snapshot)?;
        loop {
            let Some(packet) = wire.next(&self.snapshot, input)? else {
                if !request.wants.as_slice().is_empty() {
                    return Err(invalid("truncated upload want list"));
                }
                return Ok(());
            };
            if packet == PacketLineRef::Flush {
                break;
            }
            let line = text(packet)?;
            if request.wants.as_slice().is_empty() {
                let want = line.strip_prefix(b"want ").ok_or_else(|| {
                    invalid("upload first request must want an advertised object")
                })?;
                let (id, capabilities) = want
                    .split_at_checked(40)
                    .ok_or_else(|| invalid("invalid upload want length"))?;
                request.wants.push(parse_id(id)?, &self.snapshot.control)?;
                if !capabilities.is_empty() {
                    let capabilities = capabilities
                        .strip_prefix(b" ")
                        .ok_or_else(|| invalid("invalid upload capabilities separator"))?;
                    request.capabilities(capabilities)?;
                }
            } else {
                request.argument(self, line, false)?;
            }
        }
        if request.wants.as_slice().is_empty() {
            if stateless {
                require_end(input)?;
            }
            return Ok(());
        }
        self.authorize(&request)?;
        let boundaries = shallow::compute(self, &request)?;
        if request.deepening() {
            boundaries.write(self, output)?;
            encode::flush_to_write(&mut *output)?;
            output.flush()?;
        }
        let mut first_ack = None;
        let mut rounds = 0;
        // A stateless depth-info-only RPC ends after its shallow-update flush.
        // Once any negotiation packet arrives, ordinary termination is required.
        let mut allow_depth_info_eof = stateless && request.deepening();
        loop {
            let packet = match wire.next(&self.snapshot, input)? {
                Some(packet) => packet,
                None if allow_depth_info_eof => return Ok(()),
                None => return Err(invalid("truncated upload request")),
            };
            allow_depth_info_eof = false;
            if packet == PacketLineRef::Flush {
                rounds += 1;
                if rounds > MAX_ROUNDS {
                    return Err(invalid("upload negotiation-round limit exceeded"));
                }
                if stateless {
                    require_end(input)?;
                }
                if request.ack != Ack::Single || first_ack.is_none() {
                    encode::data_to_write(b"NAK\n", &mut *output)?;
                }
                output.flush()?;
                if stateless {
                    return Ok(());
                }
                continue;
            }
            let line = text(packet)?;
            if line == b"done" {
                if stateless {
                    require_end(input)?;
                }
                let common = self.common(&request)?;
                if let Some(id) = common.as_slice().last() {
                    if request.ack != Ack::Single || first_ack.is_none() {
                        self.ack(*id, b"", output)?;
                    }
                } else {
                    encode::data_to_write(b"NAK\n", &mut *output)?;
                }
                return self.send_pack(
                    &request,
                    common.as_slice(),
                    &boundaries,
                    request.sideband,
                    output,
                );
            }
            let have = line
                .strip_prefix(b"have ")
                .ok_or_else(|| invalid("expected upload have or done"))?;
            let id = parse_id(have)?;
            request.haves.push(id, &self.snapshot.control)?;
            if self.is_common(&id)? {
                match request.ack {
                    Ack::Detailed => self.ack(id, b" common", output)?,
                    Ack::Multi => self.ack(id, b" continue", output)?,
                    Ack::Single if first_ack.is_none() => self.ack(id, b"", output)?,
                    Ack::Single => {}
                }
                first_ack = Some(id);
                output.flush()?;
            }
        }
    }

    fn authorize(&self, request: &Request) -> Result<()> {
        if request.wants.as_slice().is_empty() {
            // A v2 --negotiate-only round requests ACKs, never a pack. Its
            // haves still pass through common() against the visible graph.
            if request.wait_for_done && !request.done && !request.haves.as_slice().is_empty() {
                return Ok(());
            }
            return Err(invalid("fetch requires at least one want"));
        }
        for id in request.wants.as_slice() {
            self.snapshot.control.check()?;
            if self.advertised.get(id).is_none() {
                return Err(invalid("want was not an authorized advertised object"));
            }
        }
        Ok(())
    }

    fn is_common(&mut self, id: &ObjectId) -> Result<bool> {
        if self.visible_commits.is_none() {
            // A transfer header alone cannot prove a valid commit or its
            // parents. Keep the exhaustive walk, but reuse the verified peel.
            if self.refs.as_slice().len() > self.snapshot.limits.max_graph_objects {
                return Err(invalid("ref count limit exceeded"));
            }
            let mut roots = Set::new(self.snapshot.capacity.clone(), MAX_REFS)?;
            for reference in self.refs.as_slice() {
                self.snapshot.control.check()?;
                if reference.target_kind == Kind::Commit {
                    roots.insert(reference.target(), &self.snapshot.control)?;
                }
            }
            self.visible_commits = Some(self.snapshot.reachable_commits(roots.iter().copied())?);
        }
        self.snapshot.control.check()?;
        Ok(self
            .visible_commits
            .as_ref()
            .is_some_and(|visible| visible.contains(id)))
    }

    fn common(&mut self, request: &Request) -> Result<ChargedVec<ObjectId>> {
        let mut seen = Set::new(
            self.snapshot.capacity.clone(),
            self.snapshot.limits.max_graph_objects,
        )?;
        let mut common = ChargedVec::new(
            self.snapshot.capacity.clone(),
            self.snapshot.limits.max_graph_objects,
        )?;
        for id in request.haves.as_slice() {
            if self.is_common(id)? && seen.insert(*id, &self.snapshot.control)? {
                common.push(*id, &self.snapshot.control)?;
            }
        }
        Ok(common)
    }

    fn send_pack(
        &self,
        request: &Request,
        common: &[ObjectId],
        boundaries: &shallow::Boundaries,
        sideband: usize,
        output: &mut impl Write,
    ) -> Result<()> {
        // A newly shallow merge cuts off *all* parents, including an old
        // frontier that we just told the client to remove. Walk those commits
        // explicitly so their missing ancestors also reach the output pack.
        let roots = request
            .wants
            .as_slice()
            .iter()
            .chain(boundaries.unshallow())
            .copied();
        let tags = if request.include_tag {
            self.refs.as_slice()
        } else {
            &[]
        };
        let selection = self.snapshot.select_upload(
            roots,
            common,
            request.shallow.as_slice(),
            boundaries.boundaries(),
            tags.iter()
                .map(|reference| (reference.id, reference.peeled)),
        )?;
        if sideband == 0 {
            self.snapshot
                .write_transfer_with_limits(&selection, output, self.pack_limits)?;
        } else {
            let mut bands = Sideband {
                output: &mut *output,
                max: sideband,
            };
            self.snapshot
                .write_transfer_with_limits(&selection, &mut bands, self.pack_limits)?;
            encode::flush_to_write(&mut *bands.output)?;
        }
        output.flush()?;
        Ok(())
    }

    fn ack(&self, id: ObjectId, suffix: &[u8], output: &mut impl Write) -> Result<()> {
        self.snapshot.control.check()?;
        let mut data = [0u8; 80];
        let mut line = std::io::Cursor::new(data.as_mut_slice());
        write!(line, "ACK {id}")?;
        line.write_all(suffix)?;
        line.write_all(b"\n")?;
        let len = line.position() as usize;
        encode::data_to_write(&data[..len], output)?;
        Ok(())
    }

    fn find_ref(&self, name: &[u8]) -> Option<&VisibleRef<'a>> {
        let refs = self.refs.as_slice();
        let index = refs
            .binary_search_by(|reference| reference.name.cmp(name))
            .ok()?;
        Some(&refs[index])
    }

    fn head(&self) -> Option<&VisibleRef<'a>> {
        self.find_ref(self.default_ref.as_slice())
    }

    fn deepen_not(&self, name: &[u8]) -> Result<ObjectId> {
        let mut found = self.find_ref(name);
        let mut full = [0; MAX_REF_BYTES];
        for prefix in [b"refs/heads/".as_slice(), b"refs/tags/"] {
            let len = prefix.len() + name.len();
            if len > full.len() {
                continue;
            }
            full[..prefix.len()].copy_from_slice(prefix);
            full[prefix.len()..len].copy_from_slice(name);
            if let Some(reference) = self.find_ref(&full[..len])
                && found.replace(reference).is_some()
            {
                return Err(invalid("ambiguous deepen-not ref"));
            }
        }
        if name == b"HEAD"
            && let Some(head) = self.head()
        {
            // HEAD and a short name can match the very same catalog entry.
            if found.is_some_and(|reference| reference.name != head.name) {
                return Err(invalid("ambiguous deepen-not ref"));
            }
            found = Some(head);
        }
        let reference = found.ok_or_else(|| invalid("deepen-not ref is not advertised"))?;
        Ok(reference.target())
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum Ack {
    Single,
    Multi,
    Detailed,
}

struct Request {
    wants: ChargedVec<ObjectId>,
    haves: ChargedVec<ObjectId>,
    shallow: ChargedVec<ObjectId>,
    deepen_not: ChargedVec<ObjectId>,
    depth: Option<usize>,
    since: Option<i64>,
    relative: bool,
    include_tag: bool,
    wait_for_done: bool,
    done: bool,
    sideband: usize,
    ack: Ack,
}

impl Request {
    fn new<P: VerifiedObjectProvider>(snapshot: &SnapshotSession<P>) -> Result<Self> {
        Ok(Self {
            // Native clients can request every catalog ref and the separately
            // advertised HEAD without deduplicating identical object IDs.
            wants: ChargedVec::new(snapshot.capacity.clone(), MAX_REFS + 1)?,
            haves: ChargedVec::new(snapshot.capacity.clone(), snapshot.limits.max_graph_objects)?,
            shallow: ChargedVec::new(snapshot.capacity.clone(), snapshot.limits.max_graph_objects)?,
            deepen_not: ChargedVec::new(snapshot.capacity.clone(), MAX_REFS)?,
            depth: None,
            since: None,
            relative: false,
            include_tag: false,
            wait_for_done: false,
            done: false,
            sideband: 0,
            ack: Ack::Single,
        })
    }

    fn argument<P: VerifiedObjectProvider>(
        &mut self,
        session: &UploadSession<'_, P>,
        line: &[u8],
        v2: bool,
    ) -> Result<()> {
        let control = &session.snapshot.control;
        if let Some(id) = line.strip_prefix(b"want ") {
            self.wants.push(parse_id(id)?, control)?;
        } else if v2 && line.starts_with(b"have ") {
            self.haves.push(parse_id(&line[5..])?, control)?;
        } else if let Some(id) = line.strip_prefix(b"shallow ") {
            self.shallow.push(parse_id(id)?, control)?;
        } else if let Some(depth) = line.strip_prefix(b"deepen ") {
            if self.depth.is_some()
                || self.since.is_some()
                || !self.deepen_not.as_slice().is_empty()
            {
                return Err(invalid("incompatible or duplicate deepen requests"));
            }
            self.depth = Some(usize::try_from(number(depth, i32::MAX.into())?)?);
        } else if let Some(since) = line.strip_prefix(b"deepen-since ") {
            if self.depth.is_some() || self.since.is_some() {
                return Err(invalid("incompatible or duplicate deepen-since request"));
            }
            self.since = Some(number(since, i64::MAX)?);
        } else if let Some(name) = line.strip_prefix(b"deepen-not ") {
            if self.depth.is_some() {
                return Err(invalid("deepen-not cannot be combined with deepen"));
            }
            self.deepen_not.push(session.deepen_not(name)?, control)?;
        } else {
            match line {
                b"deepen-relative" if !self.relative => self.relative = true,
                b"include-tag" if v2 && !self.include_tag => self.include_tag = true,
                b"done" if v2 && !self.done => self.done = true,
                b"wait-for-done" if v2 && !self.wait_for_done => self.wait_for_done = true,
                b"thin-pack" | b"ofs-delta" | b"no-progress" if v2 => {}
                _ => return Err(invalid("unsupported or misplaced upload argument")),
            }
        }
        Ok(())
    }

    fn capabilities(&mut self, bytes: &[u8]) -> Result<()> {
        if bytes.len() > 4096 {
            return Err(invalid("upload capability byte limit exceeded"));
        }
        let mut seen = 0u32;
        for capability in bytes.split(|byte| *byte == b' ') {
            let (bit, ack, band) = match capability {
                b"multi_ack" => (1, Some(Ack::Multi), 0),
                b"multi_ack_detailed" => (2, Some(Ack::Detailed), 0),
                b"side-band" => (4, None, 995),
                b"side-band-64k" => (8, None, 65_515),
                b"thin-pack" => (16, None, 0),
                b"ofs-delta" => (32, None, 0),
                b"shallow" => (64, None, 0),
                b"deepen-relative" => (128, None, 0),
                b"deepen-since" => (256, None, 0),
                b"deepen-not" => (512, None, 0),
                b"no-progress" => (1024, None, 0),
                b"include-tag" => (2048, None, 0),
                b"object-format=sha1" => (4096, None, 0),
                agent if agent.starts_with(b"agent=") && valid_agent(&agent[6..]) => {
                    (8192, None, 0)
                }
                _ => return Err(invalid("unadvertised upload capability")),
            };
            if seen & bit != 0 {
                return Err(invalid("duplicate upload capability"));
            }
            seen |= bit;
            if let Some(ack) = ack {
                if self.ack != Ack::Single {
                    return Err(invalid("conflicting upload ACK capabilities"));
                }
                self.ack = ack;
            }
            if band != 0 {
                if self.sideband != 0 {
                    return Err(invalid("conflicting upload sideband capabilities"));
                }
                self.sideband = band;
            }
            if capability == b"include-tag" {
                self.include_tag = true;
            }
            if capability == b"deepen-relative" {
                self.relative = true;
            }
        }
        Ok(())
    }

    fn deepening(&self) -> bool {
        self.depth.is_some() || self.since.is_some() || !self.deepen_not.as_slice().is_empty()
    }
}

struct Wire {
    bytes: CapacityBuffer,
    consumed: usize,
}

impl Wire {
    fn next<'a, P: VerifiedObjectProvider>(
        &'a mut self,
        snapshot: &SnapshotSession<P>,
        input: &mut impl Read,
    ) -> Result<Option<PacketLineRef<'a>>> {
        snapshot.control.check()?;
        self.bytes.resize(4, 0)?;
        if input.read(&mut self.bytes.as_mut_slice()[..1])? == 0 {
            return Ok(None);
        }
        input.read_exact(&mut self.bytes.as_mut_slice()[1..4])?;
        let length = match gix_packetline::decode::hex_prefix(self.bytes.as_slice())? {
            gix_packetline::decode::PacketLineOrWantedSize::Line(_) => 0,
            gix_packetline::decode::PacketLineOrWantedSize::Wanted(length) => usize::from(length),
        };
        if length > 65_516 {
            return Err(invalid("oversized upload packet"));
        }
        self.consumed = self
            .consumed
            .checked_add(length + 4)
            .filter(|total| *total <= MAX_REQUEST_BYTES)
            .ok_or_else(|| invalid("upload request byte limit exceeded"))?;
        self.bytes.resize(length + 4, 0)?;
        for chunk in self.bytes.as_mut_slice()[4..].chunks_mut(32 * 1024) {
            snapshot.control.check()?;
            input.read_exact(chunk)?;
        }
        snapshot.control.check()?;
        Ok(Some(gix_packetline::decode(self.bytes.as_slice())?))
    }
    fn required<'a, P: VerifiedObjectProvider>(
        &'a mut self,
        snapshot: &SnapshotSession<P>,
        input: &mut impl Read,
    ) -> Result<PacketLineRef<'a>> {
        self.next(snapshot, input)?
            .ok_or_else(|| invalid("truncated upload request"))
    }
}

struct Sideband<'a, W> {
    output: &'a mut W,
    max: usize,
}
impl<W: Write> Write for Sideband<'_, W> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if bytes.is_empty() {
            return Ok(0);
        }
        let len = bytes.len().min(self.max);
        encode::band_to_write(Channel::Data, &bytes[..len], &mut *self.output)?;
        Ok(len)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        self.output.flush()
    }
}

fn text(packet: PacketLineRef<'_>) -> Result<&[u8]> {
    let PacketLineRef::Data(line) = packet else {
        return Err(invalid("unexpected upload packet delimiter"));
    };
    let line = line.strip_suffix(b"\n").unwrap_or(line);
    if line.iter().any(|byte| *byte < 32 || *byte == 127) {
        return Err(invalid("control byte in upload argument"));
    }
    Ok(line)
}
fn require_end(input: &mut impl Read) -> Result<()> {
    if input.read(&mut [0u8; 1])? != 0 {
        return Err(invalid("trailing upload HTTP request data"));
    }
    Ok(())
}
fn parse_id(bytes: &[u8]) -> Result<ObjectId> {
    let id = ObjectId::from_hex(bytes)?;
    if id.is_null() || id.kind() != gix_hash::Kind::Sha1 {
        return Err(invalid("invalid upload SHA-1 object ID"));
    }
    Ok(id)
}
fn number(bytes: &[u8], max: i64) -> Result<i64> {
    if bytes.is_empty() || !bytes.iter().all(u8::is_ascii_digit) {
        return Err(invalid("invalid upload depth/timestamp"));
    }
    let value = std::str::from_utf8(bytes)?.parse::<i64>()?;
    if value == 0 || value > max {
        return Err(invalid("upload depth/timestamp out of range"));
    }
    Ok(value)
}
fn valid_agent(bytes: &[u8]) -> bool {
    !bytes.is_empty() && bytes.len() <= 128 && bytes.iter().all(|byte| (33..127).contains(byte))
}
fn validate_ref(name: &[u8]) -> Result<()> {
    if name.len() > MAX_REF_BYTES || !name.starts_with(b"refs/") {
        return Err(invalid("invalid upload ref namespace"));
    }
    gix_validate::reference::name(name.into())?;
    Ok(())
}
fn copy<P: VerifiedObjectProvider>(
    snapshot: &SnapshotSession<P>,
    bytes: &[u8],
) -> Result<CapacityBuffer> {
    let mut output = snapshot.capacity.buffer(bytes.len())?;
    output.extend_controlled(bytes, bytes.len(), &snapshot.control)?;
    Ok(output)
}
