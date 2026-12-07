# Rafter Starter

Run a durable key-value store as a single Raft group across three local
processes. Each node keeps its own Raft log, snapshots, applied KV state, peer
authorization checkpoint, and TLS session state on disk. Raft peers use
mutual TLS. The demo client uses a separate loopback-only port on each node.

## Run the walkthrough

Use macOS or Linux with Rust 1.88 or newer, Bash, and OpenSSL.

```sh
cargo build --locked
./scripts/demo.sh
```

The script elects a leader, writes a value, and reads it through a
linearizable read barrier. After all three nodes apply the write, it kills
the leader. The two remaining nodes elect a replacement, write a new
value, and compact the log through that write. The script restarts the
old leader from its original data directory and waits for its status to
show that it installed the snapshot and applied through the new write.
It then reads the new value from the leader and stops all three nodes.
The script prints the path to the retained data and logs.

## Check a rolling upgrade and rollback

Use Python 3.11+ and two built starter executables. Build each revision with
`cargo build --locked` in a separate checkout or target directory so you keep
both binaries.

```sh
./scripts/rolling.py /path/to/baseline/rafter-starter /path/to/candidate/rafter-starter
```

The harness starts three baseline nodes, replaces them one at a time with
the candidate, then rolls all three back using the same node IDs, data
directories, and TLS identities. Each direction starts by replacing the
leader. While each node is down, the surviving quorum must commit a write.
The restarted node must catch up before the next swap. The first swap in
each direction checks snapshot installation across versions. The remaining
swaps exercise log catch-up. Linearizable reads check every acknowledged write
throughout the run.

The harness prints both binary hashes and keeps the node logs and state. Use
`--run-dir PATH` to choose a new directory, `--base-port PORT` to change the
six consecutive loopback ports, or `--crash` to use SIGKILL at each swap.

## Run the nodes yourself

```sh
./scripts/init-tls.sh .starter/tls
target/debug/rafter-starter serve .starter 1 7100
```

Start two more processes in separate terminals with node IDs `2` and
`3`. Keep the same data directory and base port. Use `client NODE 7100
status` to find the current leader and replace `NODE` below with its ID.

```sh
target/debug/rafter-starter client NODE 7100 put example hello
target/debug/rafter-starter client NODE 7100 get example
target/debug/rafter-starter client NODE 7100 compact
```

Use `client NODE 7100 stop` to stop a node cleanly. To restart it, repeat
its original `serve` command with the existing data and TLS files.
Keys and values are UTF-8 tokens of up to 1,024 bytes with no ASCII
whitespace. The command port is an unauthenticated local demo interface.

The starter pins the kernel, runtime, application, and transport to Git
revisions. Run `zcheck` for formatting, architecture checks, lints, and
tests.

[Apache-2.0 license](LICENSE)
