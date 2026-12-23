#!/usr/bin/env bash
# Build the two cfx-minimal-execution tools the self test drives, with the
# local changes in patches/:
#
#   build_tools.sh <cfx-minimal-execution checkout at 298f054> <out dir>
#
# - out/extractor: cfx-replay-data-extractor reading the blockchain_data this
#   tree's node writes (its conflux crates and RocksDB, extractor.patch).
# - out/oracle: the minimal-mpt replay executor of the conflux-rust branch
#   minimal-execution-oracle (6a52081), which writes the checkpoints, with
#   the PoS genesis of a test chain (oracle.patch) and the collect_files fix
#   (cfxpack-collect-files.patch).
set -euo pipefail

SRC=$(realpath "$1")
OUT=$(realpath -m "$2")
HERE=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
TREE=$(cd -- "$HERE/../../.." && pwd)
export CXXFLAGS="${CXXFLAGS:--include cstdint}"

[[ ! -e $OUT ]] || { echo "$OUT exists" >&2; exit 1; }
[[ $(git -C "$SRC" rev-parse --short=7 HEAD) == 298f054 ]] \
    || { echo "$SRC is not at 298f054" >&2; exit 1; }
mkdir -p "$OUT"

# A copy without the git metadata, any build output and the oracle checkout.
copy() {
    mkdir -p "$2"
    tar -C "$1" --exclude=.git --exclude=target --exclude=./oracle -cf - . \
        | tar -C "$2" -xf -
}

copy "$SRC" "$OUT/extractor"
sed "s#@TREE@#$TREE#g" "$HERE/patches/extractor.patch" \
    | patch -d "$OUT/extractor" -p1 --quiet
cp "$TREE/rust-toolchain.toml" "$OUT/extractor/"
rm -f "$OUT/extractor/Cargo.lock"
(cd "$OUT/extractor" && cargo build --release -p cfx-replay-data-extractor)

copy "$SRC" "$OUT/oracle"
patch -d "$OUT/oracle" -p1 --quiet < "$HERE/patches/cfxpack-collect-files.patch"
git clone -q --depth 1 --branch minimal-execution-oracle \
    https://github.com/Conflux-Chain/conflux-rust.git \
    "$OUT/oracle/oracle/conflux-rust"
[[ $(git -C "$OUT/oracle/oracle/conflux-rust" rev-parse --short=7 HEAD) == 6a52081 ]] \
    || echo "warning: minimal-execution-oracle has moved past 6a52081" >&2
patch -d "$OUT/oracle/oracle/conflux-rust" -p1 --quiet < "$HERE/patches/oracle.patch"
(cd "$OUT/oracle/oracle/conflux-rust/crates/replay-data-executor" \
    && cargo build --release --no-default-features --features backend-minimal-mpt)

echo "extractor: $OUT/extractor/target/release/cfx-replay-data-extractor"
echo "oracle:    $OUT/oracle/oracle/conflux-rust/target/release/cfx-replay-exec"
