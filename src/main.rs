//! Entry point and fixed three-node cluster addresses.

mod checkpoint;
mod control;
mod durable_file;
mod kv;
mod peer;
mod replica;
mod snapshots;

use std::{
    env,
    error::Error,
    io,
    net::SocketAddr,
    path::{Path, PathBuf},
};

use rafter::NodeId;

type Result<T> = std::result::Result<T, Box<dyn Error + Send + Sync>>;

const GROUP_ID: &str = "starter-kv";
const NODE_IDS: [NodeId; 3] = [NodeId(1), NodeId(2), NodeId(3)];

const USAGE: &str = "usage: rafter-starter serve ROOT NODE BASE_PORT\n       rafter-starter client NODE BASE_PORT status|diagnostics|drain|drain-status|resume|transfer NODE|put KEY VALUE|get KEY|compact|stop";

fn main() -> Result<()> {
    let args: Vec<String> = env::args().skip(1).collect();
    match args.as_slice() {
        [command, root, node, base] if command == "serve" => {
            let (node, base) = parse_address(node, base)?;
            control::serve(Path::new(root), node, base)
        }
        [command, node, base, request @ ..] if command == "client" && !request.is_empty() => {
            let (node, base) = parse_address(node, base)?;
            control::client(node, base, request)
        }
        [help] if help == "--help" || help == "-h" => {
            println!("{USAGE}");
            Ok(())
        }
        _ => Err(io::Error::new(io::ErrorKind::InvalidInput, USAGE).into()),
    }
}

fn parse_address(node: &str, base: &str) -> Result<(NodeId, u16)> {
    let node = NodeId(node.parse()?);
    let base = base.parse()?;
    if !NODE_IDS.contains(&node) || !(1024..=65530).contains(&base) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "NODE must be 1, 2, or 3 and BASE_PORT must be in 1024..=65530",
        )
        .into());
    }
    Ok((node, base))
}

fn node_directory(root: &Path, id: NodeId) -> PathBuf {
    root.join(format!("node-{}", id.0))
}

fn peer_address(base: u16, id: NodeId) -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], base + (id.0 as u16 - 1)))
}

fn client_address(base: u16, id: NodeId) -> SocketAddr {
    peer_address(base + 3, id)
}
