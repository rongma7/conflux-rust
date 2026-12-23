#!/usr/bin/env bash
# Build a local chain, extract it to .cfxpack, replay it on the state engine,
# and check that a replay under altered consensus rules is caught.
#
#   run_selftest.sh <out dir> <cfx-replay-data-extractor binary> [epochs]
#
# The node binary is target/release/conflux of this tree, the replay binary
# tools/replay/target/release/cfx-replay-exec; build both first.
set -euo pipefail

OUT=$(realpath -m "$1")
EXTRACTOR=$2
EPOCHS=${3:-3000}
HERE=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
ROOT=$(cd -- "$HERE/../../.." && pwd)
NODE=$ROOT/target/release/conflux
REPLAY=$ROOT/tools/replay/target/release/cfx-replay-exec

[[ ! -e $OUT ]] || { echo "$OUT exists" >&2; exit 1; }
mkdir -p "$OUT"

python3 "$HERE/make_chain.py" --epochs "$EPOCHS" --nocleanup \
    --tmpdir "$OUT/chain" --conflux-binary "$NODE" > "$OUT/make_chain.log" 2>&1

# The executed block set of an epoch is persisted a few epochs behind the
# execution, so stay clear of the tip.
EXECUTED=$(grep -o 'executed to [0-9]*' "$OUT/make_chain.log" | grep -o '[0-9]*$')
COUNT=$((EXECUTED - 10))

# The chain parameters the extractor needs to decode headers and PoS fields;
# they follow the conf parameters make_chain.py pins.
cat > "$OUT/chain.toml" <<TOML
evm_transaction_block_ratio = 1
pos_reference_enable_height = 0
cip112_transition_height = 9223372036854775807
TOML
"$EXTRACTOR" extract-packed --data-dir "$OUT/chain/node0" --start-epoch 1 \
    --epoch-count "$COUNT" --output-dir "$OUT/pack" --config "$OUT/chain.toml" \
    --jobs 4 > "$OUT/extract.log" 2>&1

cp "$OUT/chain/node0/conflux.conf" "$OUT/replay.toml"
for lag in 100 6; do
    "$REPLAY" --input "$OUT/pack" --config "$OUT/replay.toml" \
        --confirm-lag "$lag" --state-dir "$OUT/state-lag$lag" \
        > "$OUT/replay-lag$lag.log" 2>&1
    tail -1 "$OUT/replay-lag$lag.log"
done

# With CIP-1559 moved past the chain no base fee is burnt, so the same blocks
# must give different roots: the comparison is not vacuous.
cp "$OUT/replay.toml" "$OUT/replay-altered.toml"
echo "cip1559_transition_height=100000000" >> "$OUT/replay-altered.toml"
if "$REPLAY" --input "$OUT/pack" --config "$OUT/replay-altered.toml" \
    > "$OUT/replay-altered.log" 2>&1; then
    echo "a replay under altered rules passed" >&2
    exit 1
fi
tail -1 "$OUT/replay-altered.log"
echo "self test passed: $COUNT epochs"
