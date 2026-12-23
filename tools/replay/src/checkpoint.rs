//! Reading the replay checkpoints of cfx-minimal-execution.
//!
//! A checkpoint is what its minimal-mpt replay keeps at a boundary epoch,
//! written with bincode 1.x (little endian, fixed-width integers), version 2
//! (`crates/replay-checkpoint` and `crates/minimal-mpt/src/persist/format.rs`
//! of cfx-minimal-execution `298f054`):
//!
//! ```text
//! u32 version, u64 height,
//! minimal-mpt state:
//!   snapshot      u64 count, then count x (bytes key, bytes value)
//!   intermediate  map bytes -> MptValue
//!   delta         map bytes -> MptValue
//!   [u8; 32] intermediate padding, [u8; 32] delta padding,
//!   u64 height, u32 snapshot epoch count, Option<CommitRoot> last root,
//! H256 previous epoch hash, StateRootWithAuxInfo previous state root,
//! Option<u64> pos view, Option<u64> finalized epoch,
//! seq (u64, EpochCommitment) commitments,
//! seq (u64, ExecutedEpoch) executed epochs
//! ```
//!
//! where bytes is a u64 length and the bytes, a map or seq a u64 count and
//! the entries, an MptValue a u32 tag, 0 followed by bytes or 1 for a removed
//! key, the hashes of the last root 32 bytes and every other H256 a 66-byte
//! hex string. The state is the one after the boundary's rotation: the snapshot
//! is the full state one period below the boundary, the intermediate map the
//! delta trie of the period the boundary closes, and the delta map empty.
//!
//! The snapshot holds the whole state, so it is not read into memory: `open`
//! skips over it to read what follows, and `snapshot` streams it.

use anyhow::{anyhow, bail, ensure, Context, Result};
use cfx_types::H256;
use primitives::receipt::BlockReceipts;
use serde::Deserialize;
use std::{
    collections::BTreeMap,
    fs::File,
    io::{BufReader, Read, Seek, SeekFrom},
    path::{Path, PathBuf},
    sync::Arc,
};

const VERSION: u32 = 2;
/// The largest key or value the reader accepts, as the writer's reader.
const MAX_BYTES: u64 = 128 * 1024 * 1024;

/// The hashes are minimal-mpt's own type, 32 bytes as they are; the
/// `cfx_types::H256` elsewhere goes through its human readable form, which
/// bincode 1.x asks for: a 66-character hex string.
#[derive(Deserialize)]
struct RawCommitRoot {
    snapshot_root: [u8; 32],
    intermediate_delta_root: [u8; 32],
    delta_root: [u8; 32],
    state_root_hash: [u8; 32],
    delta_mpt_key_padding: [u8; 32],
}

pub struct CommitRoot {
    pub snapshot_root: H256,
    pub intermediate_delta_root: H256,
    pub delta_root: H256,
    pub state_root_hash: H256,
    pub delta_mpt_key_padding: [u8; 32],
}

/// `StateRootWithAuxInfo` as the checkpoint writer's tree defines it.
#[derive(Deserialize)]
pub struct PreviousStateRoot {
    pub snapshot_root: H256,
    pub intermediate_delta_root: H256,
    pub delta_root: H256,
    pub snapshot_epoch_id: H256,
    pub intermediate_epoch_id: H256,
    pub maybe_intermediate_mpt_key_padding: Option<[u8; 32]>,
    pub delta_mpt_key_padding: [u8; 32],
    pub state_root_hash: H256,
}

#[derive(Debug, Clone, Copy, Deserialize)]
pub struct Commitment {
    pub state_root: H256,
    pub receipts_root: H256,
    pub logs_bloom_hash: H256,
}

#[derive(Deserialize)]
struct RawExecutedEpoch {
    blocks: Vec<cfxpack::packet::Block>,
    receipts: Vec<Vec<u8>>,
}

pub struct ExecutedEpoch {
    pub blocks: Vec<cfxpack::packet::Block>,
    pub receipts: Vec<Arc<BlockReceipts>>,
}

/// An `MptValue`: `None` for a removed key.
#[derive(Deserialize)]
enum MptValue {
    Some(Box<[u8]>),
    Tombstone,
}

/// Everything in a checkpoint but its snapshot.
pub struct Checkpoint {
    path: PathBuf,
    /// Where the snapshot entries start, and how many there are.
    snapshot_offset: u64,
    pub snapshot_count: u64,
    pub height: u64,
    /// The delta trie of the boundary epoch, by its padded keys.
    pub intermediate: Vec<(Vec<u8>, Option<Box<[u8]>>)>,
    pub intermediate_padding: [u8; 32],
    pub delta_padding: [u8; 32],
    pub snapshot_epoch_count: u32,
    pub last_root: CommitRoot,
    pub previous_epoch_hash: H256,
    pub previous_state_root: PreviousStateRoot,
    pub previous_epoch_pos_view: Option<u64>,
    pub previous_epoch_finalized_epoch: Option<u64>,
    pub commitments: BTreeMap<u64, Commitment>,
    pub executed_epochs: BTreeMap<u64, ExecutedEpoch>,
}

fn read_u64(r: &mut impl Read) -> Result<u64> {
    let mut b = [0u8; 8];
    r.read_exact(&mut b)?;
    Ok(u64::from_le_bytes(b))
}

fn read_bytes(r: &mut impl Read) -> Result<Vec<u8>> {
    let len = read_u64(r)?;
    ensure!(len <= MAX_BYTES, "checkpoint field of {len} bytes");
    let mut b = vec![0u8; len as usize];
    r.read_exact(&mut b)?;
    Ok(b)
}

fn de<T: serde::de::DeserializeOwned>(
    r: &mut impl Read, what: &str,
) -> Result<T> {
    bincode::deserialize_from(r).with_context(|| format!("checkpoint: {what}"))
}

impl Checkpoint {
    pub fn open(path: &Path) -> Result<Self> {
        let file = File::open(path)
            .with_context(|| format!("open checkpoint {}", path.display()))?;
        let mut r = BufReader::with_capacity(1 << 20, file);
        let version: u32 = de(&mut r, "version")?;
        ensure!(
            version == VERSION,
            "checkpoint version {version}, not {VERSION}"
        );
        let height: u64 = de(&mut r, "height")?;
        let snapshot_count = read_u64(&mut r)?;
        let snapshot_offset = r.stream_position()?;
        for _ in 0..snapshot_count {
            for _ in 0..2 {
                let len = read_u64(&mut r)?;
                ensure!(len <= MAX_BYTES, "checkpoint field of {len} bytes");
                r.seek_relative(len as i64)?;
            }
        }
        let read_map = |r: &mut BufReader<File>, what: &str| -> Result<_> {
            let map: Vec<(Vec<u8>, MptValue)> = de(r, what)?;
            Ok(map
                .into_iter()
                .map(|(k, v)| match v {
                    MptValue::Some(v) => (k, Some(v)),
                    MptValue::Tombstone => (k, None),
                })
                .collect::<Vec<_>>())
        };
        let intermediate = read_map(&mut r, "intermediate")?;
        let delta = read_map(&mut r, "delta")?;
        ensure!(
            delta.is_empty(),
            "checkpoint: the delta layer holds {} keys; only a checkpoint \
             right after a boundary can be imported",
            delta.len()
        );
        let intermediate_padding: [u8; 32] =
            de(&mut r, "intermediate padding")?;
        let delta_padding: [u8; 32] = de(&mut r, "delta padding")?;
        let state_height: u64 = de(&mut r, "state height")?;
        ensure!(
            state_height == height,
            "checkpoint at {height} holds a state at {state_height}"
        );
        let snapshot_epoch_count: u32 = de(&mut r, "snapshot epoch count")?;
        let last_root: Option<RawCommitRoot> = de(&mut r, "last root")?;
        let last_root = last_root
            .ok_or_else(|| anyhow!("checkpoint without a last root"))?;
        let last_root = CommitRoot {
            snapshot_root: H256(last_root.snapshot_root),
            intermediate_delta_root: H256(last_root.intermediate_delta_root),
            delta_root: H256(last_root.delta_root),
            state_root_hash: H256(last_root.state_root_hash),
            delta_mpt_key_padding: last_root.delta_mpt_key_padding,
        };
        let previous_epoch_hash: H256 = de(&mut r, "previous epoch hash")?;
        let previous_state_root: PreviousStateRoot =
            de(&mut r, "previous state root")?;
        let previous_epoch_pos_view: Option<u64> = de(&mut r, "pos view")?;
        let previous_epoch_finalized_epoch: Option<u64> =
            de(&mut r, "finalized epoch")?;
        let commitments: Vec<(u64, Commitment)> = de(&mut r, "commitments")?;
        let executed: Vec<(u64, RawExecutedEpoch)> =
            de(&mut r, "executed epochs")?;
        let mut rest = [0u8; 1];
        ensure!(
            r.read(&mut rest)? == 0,
            "checkpoint: trailing bytes after the executed epochs"
        );
        let executed_epochs = executed
            .into_iter()
            .map(|(h, e)| {
                let receipts = e
                    .receipts
                    .iter()
                    .map(|b| rlp::decode::<BlockReceipts>(b).map(Arc::new))
                    .collect::<Result<Vec<_>, _>>()
                    .with_context(|| format!("checkpoint: receipts of {h}"))?;
                Ok((
                    h,
                    ExecutedEpoch {
                        blocks: e.blocks,
                        receipts,
                    },
                ))
            })
            .collect::<Result<BTreeMap<_, _>>>()?;
        Ok(Checkpoint {
            path: path.to_path_buf(),
            snapshot_offset,
            snapshot_count,
            height,
            intermediate,
            intermediate_padding,
            delta_padding,
            snapshot_epoch_count,
            last_root,
            previous_epoch_hash,
            previous_state_root,
            previous_epoch_pos_view,
            previous_epoch_finalized_epoch,
            commitments: commitments.into_iter().collect(),
            executed_epochs,
        })
    }

    /// The snapshot entries, in the order of the file, which is the key
    /// order.
    pub fn snapshot(&self) -> Result<SnapshotEntries> {
        let file = File::open(&self.path)?;
        let mut r = BufReader::with_capacity(4 << 20, file);
        r.seek(SeekFrom::Start(self.snapshot_offset))?;
        Ok(SnapshotEntries {
            r,
            left: self.snapshot_count,
        })
    }
}

pub struct SnapshotEntries {
    r: BufReader<File>,
    left: u64,
}

impl Iterator for SnapshotEntries {
    type Item = Result<(Vec<u8>, Box<[u8]>)>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.left == 0 {
            return None;
        }
        self.left -= 1;
        let entry = (|| {
            let k = read_bytes(&mut self.r)?;
            let v = read_bytes(&mut self.r)?;
            if v.is_empty() {
                bail!("checkpoint: an empty value in the snapshot");
            }
            Ok((k, v.into_boxed_slice()))
        })();
        if entry.is_err() {
            self.left = 0;
        }
        Some(entry)
    }
}
