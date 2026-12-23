#!/usr/bin/env bash
# Build local chains, extract them to .cfxpack, replay them on the state
# engine, and check that a replay under altered consensus rules is caught.
#
#   run_selftest.sh <out dir> <extractor binary> [<oracle binary>]
#
# The extractor and the oracle come from build_tools.sh. The node binary is
# target/release/conflux of this tree, the replay binary
# tools/replay/target/release/cfx-replay-exec; build both first.
#
# 1. A 3000-epoch chain with a snapshot period of 20: replayed from genesis
#    with confirmation lags of 100 and 6, and under altered rules.
# 2. With the oracle: a 12000-epoch chain with the mainnet period of 2000.
#    The oracle replays it with minimal-mpt to a checkpoint at 6000, and the
#    replay starts from that checkpoint, with lags of 100 and 6; the same
#    checkpoint with one bit of its snapshot flipped must be refused.
set -euo pipefail

OUT=$(realpath -m "$1")
EXTRACTOR=$2
ORACLE=${3:-}
HERE=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
ROOT=$(cd -- "$HERE/../../.." && pwd)
NODE=$ROOT/target/release/conflux
REPLAY=$ROOT/tools/replay/target/release/cfx-replay-exec

[[ ! -e $OUT ]] || { echo "$OUT exists" >&2; exit 1; }
mkdir -p "$OUT"

# make_chain <dir> <epochs> <snapshot period> <era>: mine, extract, and
# leave dir/pack, dir/replay.toml and dir/count.
make_chain() {
    local dir=$1
    mkdir -p "$dir"
    python3 "$HERE/make_chain.py" --epochs "$2" --snapshot-epochs "$3" \
        --era-epochs "$4" --nocleanup --tmpdir "$dir/chain" \
        --conflux-binary "$NODE" > "$dir/make_chain.log" 2>&1
    # The executed block set of an epoch is persisted a few epochs behind
    # the execution, so stay clear of the tip.
    local executed
    executed=$(grep -o 'executed to [0-9]*' "$dir/make_chain.log" | grep -o '[0-9]*$')
    echo $((executed - 10)) > "$dir/count"
    # The chain parameters the extractor needs to decode headers and PoS
    # fields; they follow the conf parameters make_chain.py pins.
    cat > "$dir/chain.toml" <<TOML
evm_transaction_block_ratio = 1
pos_reference_enable_height = 0
cip112_transition_height = 9223372036854775807
TOML
    "$EXTRACTOR" extract-packed --data-dir "$dir/chain/node0" --start-epoch 1 \
        --epoch-count "$(cat "$dir/count")" --output-dir "$dir/pack" \
        --config "$dir/chain.toml" --jobs 4 > "$dir/extract.log" 2>&1
    cp "$dir/chain/node0/conflux.conf" "$dir/replay.toml"
}

make_chain "$OUT/short" 3000 20 200
for lag in 100 6; do
    "$REPLAY" --input "$OUT/short/pack" --config "$OUT/short/replay.toml" \
        --confirm-lag "$lag" --state-dir "$OUT/short/state-lag$lag" \
        > "$OUT/short/replay-lag$lag.log" 2>&1
    tail -1 "$OUT/short/replay-lag$lag.log"
done

# With CIP-1559 moved past the chain no base fee is burnt, so the same blocks
# must give different roots: the comparison is not vacuous.
cp "$OUT/short/replay.toml" "$OUT/short/replay-altered.toml"
echo "cip1559_transition_height=100000000" >> "$OUT/short/replay-altered.toml"
if "$REPLAY" --input "$OUT/short/pack" --config "$OUT/short/replay-altered.toml" \
    > "$OUT/short/replay-altered.log" 2>&1; then
    echo "a replay under altered rules passed" >&2
    exit 1
fi
tail -1 "$OUT/short/replay-altered.log"
echo "part 1 passed: $(cat "$OUT/short/count") epochs"

[[ -n $ORACLE ]] || exit 0
make_chain "$OUT/long" 12000 2000 4000
"$ORACLE" --input "$OUT/long/pack" --config "$OUT/long/replay.toml" \
    --checkpoint "$OUT/long/ckpt_6000.bin" --checkpoint-every-groups 3 \
    --stop-after-checkpoint > "$OUT/long/oracle.log" 2>&1
grep -q 'wrote checkpoint at height 6000' "$OUT/long/oracle.log"
for lag in 100 6; do
    "$REPLAY" --input "$OUT/long/pack" --config "$OUT/long/replay.toml" \
        --checkpoint "$OUT/long/ckpt_6000.bin" --confirm-lag "$lag" \
        --state-dir "$OUT/long/state-lag$lag" > "$OUT/long/replay-lag$lag.log" 2>&1
    grep '^imported' "$OUT/long/replay-lag$lag.log"
    tail -1 "$OUT/long/replay-lag$lag.log"
done
# A checkpoint whose snapshot differs in one bit must not be taken: the
# snapshot it builds no longer gives the padding the checkpoint moved to.
python3 - "$OUT/long/ckpt_6000.bin" "$OUT/long/ckpt_bad.bin" <<'PY'
import sys
b = bytearray(open(sys.argv[1], "rb").read())
# version u32, height u64, entry count u64, then the first key and value,
# each a u64 length and its bytes: flip the first byte of that value.
off = 4 + 8 + 8
off += 8 + int.from_bytes(b[off:off + 8], "little") + 8
b[off] ^= 1
open(sys.argv[2], "wb").write(b)
PY
if "$REPLAY" --input "$OUT/long/pack" --config "$OUT/long/replay.toml" \
    --checkpoint "$OUT/long/ckpt_bad.bin" > "$OUT/long/replay-bad.log" 2>&1; then
    echo "a corrupted checkpoint was taken" >&2
    exit 1
fi
tail -1 "$OUT/long/replay-bad.log"
echo "part 2 passed: epochs 6001..$(cat "$OUT/long/count") from the checkpoint"
