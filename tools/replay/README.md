# replay

Offline replay of mainnet history on this tree's state engine: read epochs
from `.cfxpack` containers, execute them, and compare every epoch's state,
receipts and logs-bloom roots with the deferred roots the chain committed.

## Where the code comes from

- `cfxpack/` is the `.cfxpack` format crate of cfx-minimal-execution
  (commit `298f054`, `crates/cfxpack`), library only. Its `Cargo.toml` points
  `cfx-types` and `primitives` at this tree, and `container::collect_files`
  is fixed to pick up a plain `.cfxpack` file, which it skipped when no other
  file shared its start epoch.
- `src/` starts from the replay executor `crates/replay-data-executor` on the
  conflux-rust branch `minimal-execution-oracle` (commit `6a52081`).

The `.cfxpack` files are produced by `cfx-replay-data-extractor` of
cfx-minimal-execution from a full node's `blockchain_data`.

## Build and run

    cargo build --release        # in tools/replay; CXXFLAGS="-include cstdint" on new compilers
    target/release/cfx-replay-exec --input <dir of .cfxpack> --config <node toml> \
        [--state-dir <empty dir>] [--confirm-lag 100] [--checkpoint <ckpt_H.bin>]

The configuration is the node's own toml: it fixes the chain parameters and
the genesis (in test and dev mode `genesis_secrets` as the node reads it, and
the PoS initial nodes when PoS starts at genesis). The run starts from genesis,
opens the state engine as a full node opens it, commits every epoch on top of
the one before, and tells the engine each epoch that the chain has confirmed
the state `--confirm-lag` epochs below, so it merges snapshots and reclaims old
states the way a node does. An epoch's roots are checked against the 4-byte
prefixes of the deferred roots of the pivot block five epochs later.

With `--checkpoint` the run starts instead at the boundary epoch H a
cfx-minimal-execution checkpoint was written at (`src/checkpoint.rs` reads
its format). The engine takes the checkpoint's layers through
`StateEngine::import_boundary`: the full state of H - 2000 becomes the snapshot
of the next period and the flat store at H - 2000, and the changes of the
period ending at H become H's delta trie and the flat store at H. Before the
replay goes on, the roots are checked against the checkpoint: the delta trie
against H's delta root, the snapshot against the padding the checkpoint uses
for the next period, and H's root against the commitment it recorded. The
containers up to H are skipped.

## Self test

    selftest/run_selftest.sh <out dir> <cfx-replay-data-extractor binary> [epochs]

builds a local chain with `make_chain.py` (transfers, mapping writes and
deletions, cross-space transfers, two-block epochs; snapshot period 20, era
200), extracts it, replays it with two confirmation lags, and checks that a
replay under altered consensus rules fails. On the local chain the node runs
the same state engine, so this checks the replay tool, not the engine: the
engine is checked against mainnet data, which the old engine produced.
