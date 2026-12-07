#!/usr/bin/env bash
set -euo pipefail

if (( $# > 3 )); then
    printf 'Usage: %s [BINARY [NEW_DATA_DIRECTORY [BASE_PORT]]]\n' "$0" >&2
    exit 2
fi

project=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
binary=${1:-"$project/target/debug/rafter-starter"}
base=${3:-7100}
if [[ ! -x "$binary" ]]; then
    printf 'Starter binary is missing or not executable: %s\n' "$binary" >&2
    exit 1
fi
if [[ ! "$base" =~ ^[1-9][0-9]{3,4}$ ]] || (( base < 1024 || base > 65530 )); then
    printf 'BASE_PORT must be in 1024..=65530\n' >&2
    exit 2
fi
if [[ -n ${2:-} ]]; then
    root=$2
    mkdir -- "$root"
else
    root=$(mktemp -d "${TMPDIR:-/tmp}/rafter-starter.XXXXXXXX")
fi

pids=(0 0 0 0)
cleanup() {
    local node pid
    for node in 1 2 3; do
        pid=${pids[$node]}
        if (( pid != 0 )); then
            kill "$pid" 2>/dev/null || true
            wait "$pid" 2>/dev/null || true
        fi
    done
    printf 'Replica logs and state are in %s\n' "$root" >&2
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

start() {
    local node=$1
    "$binary" serve "$root" "$node" "$base" >>"$root/node-$node.log" 2>&1 &
    pids[$node]=$!
}

client() {
    local node=$1
    shift
    "$binary" client "$node" "$base" "$@"
}

leader() {
    local node status found=
    for node in "$@"; do
        status=$(client "$node" status 2>/dev/null) || continue
        if [[ "$status" == "OK status role=Leader "* ]]; then
            [[ -z "$found" ]] || return 1
            found=$node
        fi
    done
    [[ -n "$found" ]] || return 1
    printf '%s\n' "$found"
}

at_floor() {
    local node=$1 snapshot_floor=$2 applied_floor=$3
    local status pattern=' applied=([0-9]+) snapshot=([0-9]+)$'
    status=$(client "$node" status 2>/dev/null) || return 1
    [[ "$status" =~ $pattern ]] || return 1
    (( BASH_REMATCH[1] >= applied_floor && BASH_REMATCH[2] >= snapshot_floor ))
}

wait_for() {
    local deadline=$((SECONDS + 25))
    until "$@"; do
        if (( SECONDS >= deadline )); then
            printf 'Timed out waiting for %s\n' "$*" >&2
            return 1
        fi
        sleep 0.1
    done
}

expect_value() {
    local result
    result=$(client "$1" get example)
    if [[ "$result" != "OK value $2" ]]; then
        printf 'Node %s returned %s, expected value %s\n' "$1" "$result" "$2" >&2
        return 1
    fi
    printf 'Node %s returned %s from a linearizable read\n' "$1" "$2"
}

"$project/scripts/init-tls.sh" "$root/tls"
for node in 1 2 3; do
    start "$node"
done

original=$(wait_for leader 1 2 3)
printf 'Initial leader is node %s\n' "$original"
receipt=$(client "$original" put example before)
[[ "$receipt" =~ ^OK\ put\ index=([0-9]+)$ ]]
first_index=${BASH_REMATCH[1]}
expect_value "$original" before
for node in 1 2 3; do
    wait_for at_floor "$node" 0 "$first_index"
done

printf 'Crashing node %s after all three replicas applied index %s\n' "$original" "$first_index"
kill -KILL "${pids[$original]}"
wait "${pids[$original]}" 2>/dev/null || true
pids[$original]=0
survivors=()
for node in 1 2 3; do
    if [[ "$node" != "$original" ]]; then
        survivors+=("$node")
    fi
done

replacement=$(wait_for leader "${survivors[@]}")
printf 'New leader is node %s\n' "$replacement"
receipt=$(client "$replacement" put example after)
[[ "$receipt" =~ ^OK\ put\ index=([0-9]+)$ ]]
last_index=${BASH_REMATCH[1]}
expect_value "$replacement" after
compaction=$(client "$replacement" compact)
[[ "$compaction" =~ ^OK\ compact\ snapshot=([0-9]+)$ ]]
snapshot_index=${BASH_REMATCH[1]}
(( snapshot_index >= last_index ))
printf 'Node %s compacted through index %s\n' "$replacement" "$snapshot_index"

start "$original"
wait_for at_floor "$original" "$snapshot_index" "$last_index"
printf 'Restarted node %s installed the snapshot and caught up\n' "$original"
client "$original" status
current=$(wait_for leader 1 2 3)
expect_value "$current" after

for node in 1 2 3; do
    client "$node" stop >/dev/null
    wait "${pids[$node]}"
    pids[$node]=0
done
