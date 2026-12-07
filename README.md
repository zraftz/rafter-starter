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

Build the pinned kernel pair from a committed starter checkout using Python
3.11+ and the four sibling component Git clones. Both builds share the same
starter, runtime, application, and transport revisions. The helper uses
Cargo's locked graph and records each build's source revisions, lockfile
digest, and binary digest.

```sh
./scripts/build-rolling.py /path/to/builds
./scripts/rolling.py --build-dir /path/to/builds --run-dir /path/to/new-run
```

Use `--baseline-kernel COMMIT --candidate-kernel COMMIT` to qualify another
pair of full kernel commit SHAs. `--fetch-missing` fetches missing exact
commits from the public zraftz repos, so CI can start with a fresh directory.
The companion revisions stay pinned for both builds.

The harness starts three baseline nodes, replaces them one at a time with
the candidate, then rolls all three back using the same node IDs, data
directories, and TLS identities. Each direction starts by replacing the
leader, so the two survivors must elect and commit a write. The first swap
in each direction forces the returning replica to install a snapshot from
the other build. The remaining swaps exercise log catch-up.

A background writer and reader share a KV key through the upgrade and
rollback. The harness checks the observed values and reports the longest
gaps between successful reads and writes. `history.jsonl` records each attempt,
including writes with unknown outcomes, and the node replacement phases.

Follow the live run with `tail -F /path/to/new-run/rolling.log`. The directory
also retains both build receipts, replica logs, and data. Pending snapshot
catch-up saves a `diagnostics-*.json` capture after four seconds and again if
it times out. Each capture includes the live replicas' Raft, snapshot, and
per-peer TLS state.

Pass `--crash` to use SIGKILL at each swap or `--base-port` to change the
six consecutive loopback ports. For an existing pair of executables, pass
the two paths in place of `--build-dir`. Those builds can supply transport
diagnostics if they implement the starter's `diagnostics` command.

Use `--planned` to drain admission before each stop. A leadership transfer
must complete with a fresh write on the requested target. After restart the
replica must apply through the committed application index recorded while
it was offline before the rollout can continue.

Pass `--baseline-manifest` and `--candidate-manifest` to the build helper to
pin each complete stack independently. For release qualification run
`rolling.py --planned --fixtures-dir /path/to/new-fixtures` with that build
pair. The harness saves one stopped directory per replica and version for
isolated recovery tests. It also starts the baseline against a copy of a
candidate fixture with a future snapshot manifest and a torn log tail and
checks that every file stays byte-for-byte unchanged when startup refuses.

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
