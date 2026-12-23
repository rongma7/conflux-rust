# replay

Offline replay of mainnet history on this tree's state engine: read epochs
from `.cfxpack` containers, execute them, and compare every epoch's state,
receipts and logs-bloom roots with the deferred roots the chain committed.

## Where the code comes from

- `cfxpack/` is the `.cfxpack` format crate of cfx-minimal-execution
  (commit `298f054`, `crates/cfxpack`), library only, copied unchanged except
  for its `Cargo.toml`, which points `cfx-types` and `primitives` at this tree.
- `src/` starts from the replay executor `crates/replay-data-executor` on the
  conflux-rust branch `minimal-execution-oracle` (commit `6a52081`).

The `.cfxpack` files are produced by `cfx-replay-data-extractor` of
cfx-minimal-execution from a full node's `blockchain_data`.
