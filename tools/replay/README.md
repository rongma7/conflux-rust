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

    selftest/build_tools.sh <cfx-minimal-execution checkout at 298f054> <tools dir>
    selftest/run_selftest.sh <out dir> <tools dir>/extractor/target/release/cfx-replay-data-extractor \
        [<tools dir>/oracle/oracle/conflux-rust/target/release/cfx-replay-exec]

`build_tools.sh` builds the extractor and cfx-minimal-execution's minimal-mpt
replay (the oracle, which writes checkpoints) with the local changes in
`selftest/patches/`. The extractor reads the blockchain_data this tree's
node writes. The oracle gets the PoS genesis of a test chain and the
collect_files fix.

`run_selftest.sh` builds local chains with `make_chain.py`: transfers,
mapping writes and deletions, cross-space transfers, and two-block epochs.
It extracts them and checks two things.

- A 3000-epoch chain with snapshot period 20 replays from genesis with two
  confirmation lags, and a replay under altered consensus rules fails.
- With the oracle, a 12000-epoch chain with the mainnet period 2000 replays
  from the oracle's checkpoint at 6000 to the end, and the same checkpoint
  with one bit flipped is refused.

On a local chain the node runs the same state engine, so part 1 checks the
replay tool, not the engine. Part 2 checks the import against minimal-mpt's
layers. The engine itself is checked against mainnet data, which the old
engine produced.

## Checking a running node

`live-check/` checks the state a running node serves against a public node of
the same chain. It only reads.

    cargo build --release -p cfx-live-check
    target/release/sample-keys --checkpoint <ckpt_H.bin> > keys.txt
    python3 live-check/verify_live.py --keys keys.txt \
        --probe target/release/light-probe --log <node log>

`sample-keys` draws random keys of every kind and space from a checkpoint.
`light-probe` connects to the node's P2P port as a light client and checks the
proof of each key against the state roots in the headers of the public node.
`verify_live.py` runs the probe, then reads the core space keys over RPC from
both nodes and compares the answers. The exit code is 0 only if every proof
holds and every answer is the same.
