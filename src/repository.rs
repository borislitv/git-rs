//! Byte-preserving ref validation and the authorized source adapter.

use crate::{Result, invalid, protocol::MAX_REF};
use gix_object::bstr::ByteSlice;

#[path = "blame_source.rs"]
pub(crate) mod blame_source;

pub(crate) fn ref_name(name: &[u8]) -> Result<gix_ref::FullName> {
    if name.len() > MAX_REF || !name.starts_with(b"refs/") {
        return Err(invalid("invalid ref namespace"));
    }
    Ok(gix_ref::FullName::try_from(name.as_bstr())?)
}
