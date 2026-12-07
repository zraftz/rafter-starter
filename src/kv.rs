//! Durable key-value state and its application snapshot format.

use std::collections::{btree_map::Entry, BTreeMap};
use std::io::{self, Cursor, Read};
use std::path::PathBuf;

use rafter::{LogIndex, RaftSnapshot, SnapshotChunkRequest};
use rafter_app::state_machine::{
    ApplicationSnapshot, ApplicationSnapshotError, ApplyBatch, ApplyResult, ReadBarrier,
    ReplicatedStateMachine, SnapshotSupport,
};
use rafter_storage::crc32;

use crate::durable_file::{read_bounded, write_atomic};
use crate::snapshots::Snapshots;
use crate::GROUP_ID;

pub(crate) const MAX_TOKEN_BYTES: usize = 1024;
pub(crate) const MAX_KEYS: usize = 4096;
pub(crate) const SNAPSHOT_KIND: &str = "kv";
pub(crate) const SNAPSHOT_VERSION: u16 = 1;

const STATE_MAGIC: [u8; 4] = *b"RKVS";
const STATE_HEADER_BYTES: usize = STATE_MAGIC.len() + 2 + 8 + 4;
const CHECKSUM_BYTES: usize = 4;
const MAX_STATE_BYTES: usize =
    STATE_HEADER_BYTES + MAX_KEYS * 2 * (2 + MAX_TOKEN_BYTES) + CHECKSUM_BYTES;

pub(crate) struct Kv {
    path: PathBuf,
    snapshots: Snapshots,
    state: State,
}

impl Kv {
    pub(crate) fn open(path: PathBuf, snapshots: Snapshots) -> io::Result<Self> {
        let state = match read_bounded(&path, MAX_STATE_BYTES) {
            Ok(bytes) => State::decode(&bytes)?,
            Err(error) if error.kind() == io::ErrorKind::NotFound => State {
                applied: LogIndex::ZERO,
                values: BTreeMap::new(),
            },
            Err(error) => return Err(error),
        };
        Ok(Self {
            path,
            snapshots,
            state,
        })
    }

    fn persist(&mut self, state: State) -> io::Result<()> {
        write_atomic(&self.path, &state.encode()?)?;
        self.state = state;
        Ok(())
    }

    fn installed_payload(&self, snapshot: &RaftSnapshot) -> io::Result<Vec<u8>> {
        let len = u32::try_from(snapshot.application_payload_len)
            .map_err(|_| invalid_data("KV snapshot exceeds its size limit"))?;
        if u64::from(len) > MAX_STATE_BYTES as u64 {
            return Err(invalid_data("KV snapshot exceeds its size limit"));
        }
        self.snapshots
            .read_installed(SnapshotChunkRequest {
                transfer_id: snapshot.transfer_id(),
                metadata: &snapshot.metadata,
                total_payload_len: snapshot.application_payload_len,
                application_payload_crc32: snapshot.application_payload_crc32,
                offset: 0,
                len,
            })
            .ok_or_else(|| invalid_data("selected KV snapshot payload is unavailable"))
    }
}

impl ReplicatedStateMachine for Kv {
    type Command = (String, String);
    type CommandResult = bool;
    type Query = String;
    type QueryResult = Option<String>;
    type Error = io::Error;

    const SNAPSHOT_SUPPORT: SnapshotSupport = SnapshotSupport::Supported;

    fn applied_index(&self) -> io::Result<LogIndex> {
        Ok(self.state.applied)
    }

    fn encode_command(&self, (key, value): &Self::Command) -> io::Result<Vec<u8>> {
        validate_token(key)?;
        validate_token(value)?;
        let mut bytes = Vec::with_capacity(4 + key.len() + value.len());
        encode_token(&mut bytes, key)?;
        encode_token(&mut bytes, value)?;
        Ok(bytes)
    }

    fn decode_command(&self, payload: &[u8]) -> io::Result<Self::Command> {
        let mut bytes = Cursor::new(payload);
        let key = decode_token(&mut bytes)?;
        let value = decode_token(&mut bytes)?;
        require_end(&bytes)?;
        Ok((key, value))
    }

    fn apply_batch(
        &mut self,
        batch: ApplyBatch<Self::Command>,
    ) -> io::Result<Vec<ApplyResult<Self::CommandResult>>> {
        if batch.entries.is_empty() {
            return Ok(Vec::new());
        }

        let mut state = self.state.clone();
        let mut results = Vec::with_capacity(batch.entries.len());
        for entry in batch.entries {
            if entry.index <= state.applied {
                return Err(invalid_data("KV apply indices must increase"));
            }
            let (key, value) = entry.command;
            validate_token(&key)?;
            validate_token(&value)?;

            let result = state.set(key, value);
            state.applied = entry.index;
            results.push(ApplyResult {
                index: entry.index,
                term: entry.term,
                result,
                local_proposal_id: entry.local_proposal_id,
            });
        }

        self.persist(state)?;
        Ok(results)
    }

    fn read(&self, query: Self::Query, barrier: ReadBarrier) -> io::Result<Self::QueryResult> {
        validate_token(&query)?;
        if self.state.applied < barrier.required_applied_index {
            return Err(invalid_data("KV state is below the read barrier"));
        }
        Ok(self.state.values.get(&query).cloned())
    }

    fn build_snapshot(
        &mut self,
        at: LogIndex,
    ) -> Result<ApplicationSnapshot, ApplicationSnapshotError<Self::Error>> {
        if at != self.state.applied || at == LogIndex::ZERO {
            return Err(
                invalid_data("KV snapshot requires the current nonzero applied index").into(),
            );
        }
        Ok(ApplicationSnapshot {
            applied_index: at,
            payload: self.state.encode()?,
            raft_snapshot: None,
        })
    }

    fn install_snapshot(
        &mut self,
        snapshot: ApplicationSnapshot,
    ) -> Result<(), ApplicationSnapshotError<Self::Error>> {
        let mut payload = snapshot.payload;
        if let Some(descriptor) = snapshot.raft_snapshot {
            let metadata = &descriptor.metadata;
            if metadata.last_included_index != snapshot.applied_index
                || metadata.group_id.as_str() != GROUP_ID
                || metadata.application.kind.as_str() != SNAPSHOT_KIND
                || metadata.application.version.get() != SNAPSHOT_VERSION
            {
                return Err(invalid_data("incompatible KV snapshot metadata").into());
            }
            if payload.is_empty() {
                payload = self.installed_payload(&descriptor)?;
            }
            if payload.len() > MAX_STATE_BYTES
                || descriptor != RaftSnapshot::from_payload(metadata.clone(), &payload)
            {
                return Err(
                    invalid_data("KV snapshot payload does not match its descriptor").into(),
                );
            }
        }

        let state = State::decode(&payload)?;
        if state.applied == LogIndex::ZERO || state.applied != snapshot.applied_index {
            return Err(invalid_data("KV snapshot payload has the wrong applied index").into());
        }
        if state.applied < self.state.applied {
            return Err(invalid_data("KV snapshot would regress the applied index").into());
        }
        if state.applied == self.state.applied {
            if state == self.state {
                return Ok(());
            }
            return Err(invalid_data("KV snapshot conflicts with current applied state").into());
        }

        self.persist(state)?;
        Ok(())
    }
}

#[derive(Clone, Eq, PartialEq)]
struct State {
    applied: LogIndex,
    values: BTreeMap<String, String>,
}

impl State {
    fn set(&mut self, key: String, value: String) -> bool {
        let has_capacity = self.values.len() < MAX_KEYS;
        match self.values.entry(key) {
            Entry::Occupied(mut entry) => {
                entry.insert(value);
                true
            }
            Entry::Vacant(entry) if has_capacity => {
                entry.insert(value);
                true
            }
            Entry::Vacant(_) => false,
        }
    }

    fn encode(&self) -> io::Result<Vec<u8>> {
        let entry_count = u32::try_from(self.values.len())
            .map_err(|_| invalid_data("too many keys for the KV state format"))?;
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&STATE_MAGIC);
        bytes.extend_from_slice(&SNAPSHOT_VERSION.to_be_bytes());
        bytes.extend_from_slice(&self.applied.0.to_be_bytes());
        bytes.extend_from_slice(&entry_count.to_be_bytes());
        for (key, value) in &self.values {
            encode_token(&mut bytes, key)?;
            encode_token(&mut bytes, value)?;
        }
        let checksum = crc32(&bytes);
        bytes.extend_from_slice(&checksum.to_be_bytes());
        Ok(bytes)
    }

    fn decode(payload: &[u8]) -> io::Result<Self> {
        if payload.len() < STATE_HEADER_BYTES + CHECKSUM_BYTES {
            return Err(invalid_data("incomplete KV state record"));
        }
        if payload.len() > MAX_STATE_BYTES {
            return Err(invalid_data("KV state exceeds its size limit"));
        }
        let (body, checksum) = payload.split_at(payload.len() - CHECKSUM_BYTES);
        if checksum != crc32(body).to_be_bytes() {
            return Err(invalid_data("KV state checksum mismatch"));
        }
        let mut bytes = Cursor::new(body);
        if read_array::<4>(&mut bytes)? != STATE_MAGIC
            || u16::from_be_bytes(read_array(&mut bytes)?) != SNAPSHOT_VERSION
        {
            return Err(invalid_data("unrecognized KV state format"));
        }
        let applied = LogIndex(u64::from_be_bytes(read_array(&mut bytes)?));
        let entry_count = u32::from_be_bytes(read_array(&mut bytes)?) as usize;
        if entry_count > MAX_KEYS || (applied == LogIndex::ZERO && entry_count != 0) {
            return Err(invalid_data("invalid KV state entry count"));
        }

        let mut values = BTreeMap::new();
        for _ in 0..entry_count {
            let key = decode_token(&mut bytes)?;
            let value = decode_token(&mut bytes)?;
            if values.insert(key, value).is_some() {
                return Err(invalid_data("duplicate key in KV state"));
            }
        }
        require_end(&bytes)?;
        Ok(Self { applied, values })
    }
}

pub(crate) fn validate_token(token: &str) -> io::Result<()> {
    if token.is_empty()
        || token.len() > MAX_TOKEN_BYTES
        || token.bytes().any(|byte| byte.is_ascii_whitespace())
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "keys and values must be nonempty, at most 1024 bytes, and contain no ASCII whitespace",
        ));
    }
    Ok(())
}

fn encode_token(bytes: &mut Vec<u8>, token: &str) -> io::Result<()> {
    let len = u16::try_from(token.len()).map_err(|_| invalid_data("KV token is too long"))?;
    bytes.extend_from_slice(&len.to_be_bytes());
    bytes.extend_from_slice(token.as_bytes());
    Ok(())
}

fn decode_token(bytes: &mut Cursor<&[u8]>) -> io::Result<String> {
    let len = usize::from(u16::from_be_bytes(read_array(bytes)?));
    if len == 0 || len > MAX_TOKEN_BYTES {
        return Err(invalid_data("KV token has an invalid length"));
    }
    let mut token = vec![0; len];
    bytes.read_exact(&mut token)?;
    let token = String::from_utf8(token).map_err(|_| invalid_data("KV token is not UTF-8"))?;
    validate_token(&token).map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
    Ok(token)
}

fn read_array<const N: usize>(bytes: &mut impl Read) -> io::Result<[u8; N]> {
    let mut array = [0; N];
    bytes.read_exact(&mut array)?;
    Ok(array)
}

fn require_end(bytes: &Cursor<&[u8]>) -> io::Result<()> {
    if bytes.position() == bytes.get_ref().len() as u64 {
        Ok(())
    } else {
        Err(invalid_data("trailing bytes in KV record"))
    }
}

fn invalid_data(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}
