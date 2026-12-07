//! Durable peer licensing state for the starter's Raft group.

use std::collections::BTreeSet;
use std::io;
use std::path::Path;

use rafter::{LogIndex, NodeId};
use rafter_service::{CurrentCommittedState, PeerControlPlaneCheckpoint};
use rafter_storage::crc32;

use crate::durable_file::{read_bounded, write_atomic};

const MAGIC: &[u8; 8] = b"RAFTPCP1";
const MAX_CHECKPOINT_BYTES: usize = 64 * 1024;

pub(crate) fn load(
    path: &Path,
    group: &str,
    allow_missing: bool,
) -> io::Result<PeerControlPlaneCheckpoint<String>> {
    let bytes = match read_bounded(path, MAX_CHECKPOINT_BYTES) {
        Ok(bytes) => bytes,
        Err(err) if allow_missing && err.kind() == io::ErrorKind::NotFound => {
            return Ok(PeerControlPlaneCheckpoint::empty(group.to_owned()));
        }
        Err(err) => return Err(at_path(path, err)),
    };
    decode(&bytes, group).map_err(|err| at_path(path, err))
}

pub(crate) fn save(path: &Path, checkpoint: &PeerControlPlaneCheckpoint<String>) -> io::Result<()> {
    encode(checkpoint)
        .and_then(|bytes| write_atomic(path, &bytes))
        .map_err(|err| at_path(path, err))
}

// The group length and member count are u16. Positions and identities are u64.
// Integers are little endian, and a one-byte flag precedes each optional field.
fn encode(checkpoint: &PeerControlPlaneCheckpoint<String>) -> io::Result<Vec<u8>> {
    validate(checkpoint)?;
    let group = checkpoint.group.as_bytes();
    let group_len = u16::try_from(group.len()).map_err(|_| invalid("group name too long"))?;
    let mut bytes = Vec::new();
    bytes.extend_from_slice(MAGIC);
    bytes.extend_from_slice(&group_len.to_le_bytes());
    bytes.extend_from_slice(group);
    put_optional_number(
        &mut bytes,
        checkpoint.committed_id_high_water.map(|id| id.0),
    );
    bytes.push(u8::from(checkpoint.current_committed.is_some()));
    if let Some(current) = &checkpoint.current_committed {
        let count = u16::try_from(current.membership.len())
            .map_err(|_| invalid("too many live members"))?;
        bytes.extend_from_slice(&current.through.0.to_le_bytes());
        bytes.extend_from_slice(&count.to_le_bytes());
        for member in &current.membership {
            bytes.extend_from_slice(&member.0.to_le_bytes());
        }
    }
    put_optional_number(&mut bytes, checkpoint.contradicted_at.map(|index| index.0));
    bytes.extend_from_slice(&crc32(&bytes).to_le_bytes());
    if bytes.len() > MAX_CHECKPOINT_BYTES {
        return Err(invalid("checkpoint exceeds size limit"));
    }
    Ok(bytes)
}

fn decode(bytes: &[u8], group: &str) -> io::Result<PeerControlPlaneCheckpoint<String>> {
    let (body, checksum) = bytes
        .split_last_chunk()
        .ok_or_else(|| invalid("short checkpoint"))?;
    if crc32(body) != u32::from_le_bytes(*checksum) {
        return Err(invalid("checkpoint checksum mismatch"));
    }
    let mut input = Input(body);
    if input.take(MAGIC.len())? != MAGIC {
        return Err(invalid("unrecognized checkpoint version"));
    }
    let group_len = usize::from(u16::from_le_bytes(input.array()?));
    if input.take(group_len)? != group.as_bytes() {
        return Err(invalid("checkpoint belongs to a different group"));
    }
    let mut checkpoint = PeerControlPlaneCheckpoint::empty(group.to_owned());
    if input.present()? {
        checkpoint.committed_id_high_water = Some(NodeId(u64::from_le_bytes(input.array()?)));
    }
    if input.present()? {
        let through = LogIndex(u64::from_le_bytes(input.array()?));
        let count = u16::from_le_bytes(input.array()?);
        let mut membership = BTreeSet::new();
        for _ in 0..count {
            let member = NodeId(u64::from_le_bytes(input.array()?));
            if membership.last().is_some_and(|last| *last >= member) {
                return Err(invalid("checkpoint members are out of order"));
            }
            membership.insert(member);
        }
        checkpoint.current_committed = Some(CurrentCommittedState::new(through, membership));
    }
    if input.present()? {
        checkpoint.contradicted_at = Some(LogIndex(u64::from_le_bytes(input.array()?)));
    }
    if !input.0.is_empty() {
        return Err(invalid("trailing checkpoint bytes"));
    }
    validate(&checkpoint)?;
    Ok(checkpoint)
}

fn validate(checkpoint: &PeerControlPlaneCheckpoint<String>) -> io::Result<()> {
    match (
        checkpoint.committed_id_high_water,
        &checkpoint.current_committed,
    ) {
        (Some(mark), Some(current)) => {
            if current
                .membership
                .last()
                .is_some_and(|member| *member > mark)
            {
                return Err(invalid("live member exceeds checkpoint high-water mark"));
            }
            if checkpoint
                .contradicted_at
                .is_some_and(|at| at < current.through)
            {
                return Err(invalid(
                    "checkpoint contradiction predates committed position",
                ));
            }
        }
        (None, None) if checkpoint.contradicted_at.is_none() => {}
        _ => return Err(invalid("inconsistent checkpoint fields")),
    }
    Ok(())
}

fn put_optional_number(bytes: &mut Vec<u8>, number: Option<u64>) {
    bytes.push(u8::from(number.is_some()));
    if let Some(number) = number {
        bytes.extend_from_slice(&number.to_le_bytes());
    }
}

struct Input<'a>(&'a [u8]);

impl<'a> Input<'a> {
    fn take(&mut self, len: usize) -> io::Result<&'a [u8]> {
        let (field, remaining) = self
            .0
            .split_at_checked(len)
            .ok_or_else(|| invalid("short checkpoint field"))?;
        self.0 = remaining;
        Ok(field)
    }

    fn array<const N: usize>(&mut self) -> io::Result<[u8; N]> {
        self.take(N)?
            .try_into()
            .map_err(|_| invalid("short checkpoint field"))
    }

    fn present(&mut self) -> io::Result<bool> {
        match self.array()? {
            [0] => Ok(false),
            [1] => Ok(true),
            _ => Err(invalid("invalid checkpoint field flag")),
        }
    }
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

fn at_path(path: &Path, error: io::Error) -> io::Error {
    io::Error::new(error.kind(), format!("{}: {error}", path.display()))
}

#[cfg(test)]
mod tests;
