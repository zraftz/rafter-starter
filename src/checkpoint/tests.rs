//! Checkpoint round-trip and rejection checks.

use std::io;

use super::{decode, encode};
use super::{BTreeSet, CurrentCommittedState, LogIndex, NodeId, PeerControlPlaneCheckpoint};

#[test]
fn preserves_live_members_and_retirement_across_restart() -> io::Result<()> {
    let mut checkpoint = PeerControlPlaneCheckpoint::empty("group".to_owned());
    checkpoint.committed_id_high_water = Some(NodeId(9));
    checkpoint.current_committed = Some(CurrentCommittedState::new(
        LogIndex(4),
        BTreeSet::from([NodeId(0), NodeId(2)]),
    ));
    checkpoint.contradicted_at = Some(LogIndex(5));

    let mut bytes = encode(&checkpoint)?;
    assert_eq!(decode(&bytes, "group")?, checkpoint);
    assert!(decode(&bytes, "other").is_err());
    bytes[0] ^= 1;
    assert!(decode(&bytes, "group").is_err());
    Ok(())
}
