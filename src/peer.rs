//! Fixed membership, certificate identities, and connection state for the demo.

use std::{
    error::Error,
    fmt,
    fs::File,
    io::{self, Read},
    path::{Path, PathBuf},
};

use rafter::NodeId;
use rafter_transport_tls::{
    CertificateDirectory, ClusterId, CreateTransportSessionStoreError, EndpointBook,
    FileTransportSessionStore, GroupIdCodec, PeerEndpoint, PeerId, SnapshotChunkSourceResolver,
    TlsIdentity, TlsPeerDirectory, TlsPeerTransport, TlsServerName, TransportConfig,
    TransportLimits, TransportTimeouts,
};

use crate::{node_directory, peer_address, snapshots::Snapshots, Result, GROUP_ID, NODE_IDS};

pub(crate) type PeerTransport = TlsPeerTransport<String, GroupCodec>;

pub(crate) struct GroupCodec;

#[derive(Debug)]
pub(crate) struct UnknownGroup;

impl fmt::Display for UnknownGroup {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("the starter serves only its configured Raft group")
    }
}

impl Error for UnknownGroup {}

impl GroupIdCodec<String> for GroupCodec {
    type Error = UnknownGroup;

    fn max_encoded_len(&self) -> usize {
        GROUP_ID.len()
    }

    fn max_decoded_heap_bytes(&self) -> usize {
        GROUP_ID.len()
    }

    fn encode(
        &self,
        group_id: &String,
        output: &mut Vec<u8>,
    ) -> std::result::Result<(), UnknownGroup> {
        output.clear();
        if group_id != GROUP_ID {
            return Err(UnknownGroup);
        }
        output.extend_from_slice(GROUP_ID.as_bytes());
        Ok(())
    }

    fn decode(&self, input: &[u8]) -> std::result::Result<String, UnknownGroup> {
        if input == GROUP_ID.as_bytes() {
            Ok(GROUP_ID.to_owned())
        } else {
            Err(UnknownGroup)
        }
    }
}

pub(crate) fn provision(root: &Path, node_id: NodeId) -> Result<()> {
    let local_peer = peer_id(node_id)?;
    let cluster = cluster_id(root)?;
    let path = session_path(root, node_id);
    match FileTransportSessionStore::create_new(
        &path,
        cluster.clone(),
        local_peer.clone(),
        TransportLimits::default().sessions(),
    ) {
        Ok(_) => {}
        Err(CreateTransportSessionStoreError::AlreadyExists { .. }) => {
            FileTransportSessionStore::open_existing(&path, &cluster, &local_peer)?;
        }
        Err(error) => return Err(error.into()),
    }
    Ok(())
}

pub(crate) fn bind(
    root: &Path,
    node_id: NodeId,
    peer_base: u16,
    snapshots: Snapshots,
) -> Result<(PeerTransport, TlsPeerDirectory<String>)> {
    let local_peer = peer_id(node_id)?;
    let cluster = cluster_id(root)?;
    let tls = root.join("tls");
    let identity = TlsIdentity::from_pem_files(
        tls.join(format!("{local_peer}.pem")),
        tls.join(format!("{local_peer}-key.pem")),
        tls.join("ca.pem"),
    )?;
    let limits = TransportLimits::default();
    let endpoints = EndpointBook::new(limits.endpoints());
    let directory = TlsPeerDirectory::new(limits.directory());
    let server_name = TlsServerName::new("localhost")?;
    let mut certificates = CertificateDirectory::builder();
    for node in NODE_IDS {
        let peer = peer_id(node)?;
        certificates =
            certificates.map_pem_certificate_file(tls.join(format!("{peer}.pem")), peer.clone())?;
        directory.bind(GROUP_ID.to_owned(), node, peer.clone())?;
        if node != node_id {
            endpoints.replace(
                peer,
                vec![PeerEndpoint::new(
                    peer_address(peer_base, node),
                    server_name.clone(),
                )],
            )?;
        }
    }

    let sessions = FileTransportSessionStore::open_existing(
        session_path(root, node_id),
        &cluster,
        &local_peer,
    )?;
    let config = TransportConfig::new(
        cluster,
        local_peer,
        peer_address(peer_base, node_id),
        limits,
        TransportTimeouts::default(),
    );
    // The managed driver publishes group authorization before workers begin.
    let transport = TlsPeerTransport::builder(config, GroupCodec)
        .identity(identity)
        .certificates(certificates.build())
        .directory(directory.clone())
        .endpoints(endpoints)
        .session_store(sessions)
        .snapshot_resolver(SnapshotChunkSourceResolver::new(snapshots))
        .bind_paused()?;
    Ok((transport, directory))
}

fn cluster_id(root: &Path) -> Result<ClusterId> {
    let path = root.join("tls/cluster-id");
    let mut contents = String::new();
    File::open(&path)
        .and_then(|file| file.take(34).read_to_string(&mut contents))
        .map_err(|error| io::Error::new(error.kind(), format!("{}: {error}", path.display())))?;
    let id = contents.strip_suffix('\n').unwrap_or(&contents);
    if id.len() != 32 || !id.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("{} must contain a 32-digit hexadecimal ID", path.display()),
        )
        .into());
    }
    Ok(ClusterId::new(&format!("rafter-starter-{id}"))?)
}

pub(crate) fn peer_id(node_id: NodeId) -> Result<PeerId> {
    if !NODE_IDS.contains(&node_id) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("node {} is outside the starter cluster", node_id.0),
        )
        .into());
    }
    Ok(PeerId::new(&format!("node-{}", node_id.0))?)
}

fn session_path(root: &Path, node_id: NodeId) -> PathBuf {
    node_directory(root, node_id).join("transport-sessions")
}
