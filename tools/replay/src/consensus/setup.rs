//! Construction: parse the chain configuration, open the state engine, and
//! commit genesis the way the node does; or start from a checkpoint.

use super::{Config, EpochCommitment, ExecutedEpoch, Replayer};
use crate::checkpoint::Checkpoint;
use anyhow::{anyhow, bail, ensure, Context, Result};
use cfx_config::Configuration;
use cfx_executor::machine::{Machine, VmFactory};
use cfx_parameters::genesis::GENESIS_ACCOUNT_ADDRESS;
use cfx_state_engine::{BoundaryEpoch, StateEngine};
use cfx_state_trie::delta_key::{
    delta_mpt_padding, storage_key_from_delta_mpt_key,
};
use cfx_storage::StorageEngine;
use cfx_types::{Space, H256, U256};
use cfxcore::{
    consensus::pos_handler::read_initial_nodes_from_file,
    genesis_block::{self, genesis_block},
    NodeType,
};
use clap::{Arg, ArgAction, Command};
use keccak_hash::keccak;
use primitives::{StateRoot, NULL_EPOCH};
use secret_store::SecretStore;
use std::{collections::BTreeMap, sync::Arc};

impl Replayer {
    pub fn new(config: Config) -> Result<Self> {
        let config_path = config
            .config_path
            .to_str()
            .ok_or_else(|| anyhow!("config path is not valid UTF-8"))?;
        let mut conf = parse_configuration(config_path)
            .map_err(|e| anyhow!("load config: {e}"))?;

        let temp_dir = match &config.state_dir {
            Some(dir) => {
                // A run always starts from genesis, so it must not pick up
                // the state of an earlier run.
                if dir.exists() && std::fs::read_dir(dir)?.next().is_some() {
                    bail!("state dir {} is not empty", dir.display());
                }
                std::fs::create_dir_all(dir).with_context(|| {
                    format!("create state dir {}", dir.display())
                })?;
                conf.raw_conf.conflux_data_dir =
                    dir.to_string_lossy().into_owned();
                None
            }
            None => {
                let dir = tempfile::tempdir()
                    .context("create replay temp state dir")?;
                conf.raw_conf.conflux_data_dir =
                    dir.path().to_string_lossy().into_owned();
                Some(dir)
            }
        };

        let vm = VmFactory::new(1024 * 32);
        let machine =
            Arc::new(Machine::new_with_builtin(conf.common_params(), vm));
        // A full node, not an archive one: the engine keeps only what a full
        // node keeps, so the run reclaims state the way the node does.
        let engine =
            StateEngine::open(conf.state_engine_config(&NodeType::Full))
                .map_err(|e| anyhow!("open the state engine: {e}"))?;

        let genesis_accounts = load_genesis_accounts(&conf)?;
        let initial_nodes = if conf.raw_conf.pos_reference_enable_height == 0 {
            Some(
                read_initial_nodes_from_file(
                    conf.raw_conf.pos_initial_nodes_path.as_str(),
                )
                .map_err(|e| anyhow!("read PoS initial nodes: {e}"))?,
            )
        } else {
            None
        };
        let genesis = genesis_block(
            &(engine.clone() as Arc<dyn StorageEngine>),
            genesis_accounts,
            GENESIS_ACCOUNT_ADDRESS,
            U256::zero(),
            machine.clone(),
            conf.raw_conf.execute_genesis,
            conf.raw_conf.chain_id,
            &initial_nodes,
        );
        let previous_epoch_hash = genesis.hash();
        let genesis_commitment = EpochCommitment {
            state_root: *genesis.block_header.deferred_state_root(),
            receipts_root: *genesis.block_header.deferred_receipts_root(),
            logs_bloom_hash: *genesis.block_header.deferred_logs_bloom_hash(),
        };
        eprintln!("genesis {:?}", previous_epoch_hash);

        let snapshot_epoch_count = conf
            .state_engine_config(&NodeType::Full)
            .snapshot_epoch_count;
        Ok(Self {
            era_epoch_count: conf.raw_conf.era_epoch_count,
            snapshot_epoch_count,
            confirm_lag: config.confirm_lag,
            conf,
            engine,
            machine,
            pivot_hashes: BTreeMap::from([(0, previous_epoch_hash)]),
            previous_epoch_hash,
            previous_epoch_pos_view: None,
            previous_epoch_finalized_epoch: None,
            commitments_by_height: BTreeMap::from([(0, genesis_commitment)]),
            executed_epochs_by_height: BTreeMap::new(),
            last_verified_ok_height: Some(0),
            _temp_dir: temp_dir,
        })
    }

    /// Start at the boundary epoch a cfx-minimal-execution checkpoint was
    /// written at: the engine takes the checkpoint's layers as they are, and
    /// the replay picks up the commitments and executed epochs it carries.
    /// Returns the replayer and the boundary height.
    pub fn from_checkpoint(
        config: Config, path: &std::path::Path,
    ) -> Result<(Self, u64)> {
        let mut replayer = Self::new(config)?;
        let started = std::time::Instant::now();
        let ck = Checkpoint::open(path)?;
        let height = ck.height;
        let n = replayer.snapshot_epoch_count as u64;
        ensure!(
            ck.snapshot_epoch_count as u64 == n,
            "the checkpoint has a snapshot period of {}, the chain {}",
            ck.snapshot_epoch_count,
            n
        );
        ensure!(
            height >= 2 * n && height % n == 0,
            "height {height} is not a boundary past the second period"
        );

        let lr = &ck.last_root;
        let state_root = StateRoot {
            snapshot_root: lr.snapshot_root,
            intermediate_delta_root: lr.intermediate_delta_root,
            delta_root: lr.delta_root,
        };
        let root_hash = state_root.compute_state_root_hash();
        ensure!(
            root_hash == lr.state_root_hash,
            "the last root does not hash to its state root"
        );
        ensure!(
            root_hash == ck.previous_state_root.state_root_hash,
            "the last root is not the previous state root"
        );
        ensure!(
            ck.commitments.get(&height).map(|c| c.state_root)
                == Some(root_hash),
            "the commitment at {height} is not the last root"
        );
        ensure!(
            ck.intermediate_padding == lr.delta_mpt_key_padding,
            "the intermediate layer is not in the padding of the boundary"
        );

        let mut delta = cfx_storage::Changeset::new();
        for (raw, v) in &ck.intermediate {
            let key = storage_key_from_delta_mpt_key(raw).to_key_bytes();
            delta.insert(key, v.clone().filter(|v| !v.is_empty()));
        }
        ensure!(
            delta.len() == ck.intermediate.len(),
            "two padded keys decode to one key"
        );

        // The boundaries below may come with the previous state root; where
        // the writer left them out (zero, or the null epoch minimal-mpt puts
        // there) they get ids of their own, used consistently below. Below
        // the second period the snapshot layer is the empty one.
        let id_or = |id: H256, h: u64| {
            if h == 0 {
                NULL_EPOCH
            } else if id.is_zero() || id == NULL_EPOCH {
                keccak(format!("replay checkpoint boundary {h}").as_bytes())
            } else {
                id
            }
        };
        let intermediate_id =
            id_or(ck.previous_state_root.intermediate_epoch_id, height - n);
        let snapshot_id =
            id_or(ck.previous_state_root.snapshot_epoch_id, height - 2 * n);
        let epoch = ck.previous_epoch_hash;
        let mut entries = ck
            .snapshot()?
            .map(|e| e.map_err(|e| cfx_storage::Error::Msg(e.to_string())));
        let snapshot_root = replayer
            .engine
            .import_boundary(
                BoundaryEpoch {
                    epoch,
                    height,
                    state_root,
                    snapshot_id,
                    intermediate_id,
                },
                &mut entries,
                delta,
            )
            .map_err(|e| anyhow!("import the checkpoint: {e}"))?;
        // The padding of the next period, which the checkpoint has already
        // moved to, is derived from the snapshot root the import built.
        ensure!(
            *delta_mpt_padding(&snapshot_root, &lr.delta_root)
                == ck.delta_padding,
            "the imported snapshot has root {:?}, not the one the checkpoint \
             pads the next period with",
            snapshot_root
        );
        eprintln!(
            "imported checkpoint {} at height {}: {} snapshot keys, {} delta \
             keys, in {:.1?}",
            path.display(),
            height,
            ck.snapshot_count,
            ck.intermediate.len(),
            started.elapsed()
        );

        replayer.previous_epoch_hash = epoch;
        replayer.previous_epoch_pos_view = ck.previous_epoch_pos_view;
        replayer.previous_epoch_finalized_epoch =
            ck.previous_epoch_finalized_epoch;
        replayer.commitments_by_height = ck
            .commitments
            .iter()
            .map(|(h, c)| {
                (
                    *h,
                    EpochCommitment {
                        state_root: c.state_root,
                        receipts_root: c.receipts_root,
                        logs_bloom_hash: c.logs_bloom_hash,
                    },
                )
            })
            .collect();
        replayer.executed_epochs_by_height = ck
            .executed_epochs
            .into_iter()
            .map(|(h, e)| {
                (
                    h,
                    ExecutedEpoch {
                        blocks: e.blocks,
                        receipts: e.receipts,
                    },
                )
            })
            .collect();
        // A checkpoint is only written at a verified epoch.
        replayer.last_verified_ok_height = Some(height);
        replayer.pivot_hashes = BTreeMap::from([
            (height - 2 * n, snapshot_id),
            (height - n, intermediate_id),
            (height, epoch),
        ]);
        Ok((replayer, height))
    }
}

/// The genesis accounts, chosen as the node chooses them for the same
/// configuration (`client::common::initialize_common_modules`).
fn load_genesis_accounts(
    conf: &Configuration,
) -> Result<std::collections::HashMap<cfx_types::AddressWithSpace, U256>> {
    if !conf.is_test_or_dev_mode() {
        if conf.raw_conf.genesis_accounts.is_some() {
            bail!("genesis_accounts files are not supported by the replay");
        }
        return Ok(genesis_block::default(false));
    }
    let secret_store = SecretStore::new();
    let mut accounts = std::collections::HashMap::new();
    let (core, evm) = (
        &conf.raw_conf.genesis_secrets,
        &conf.raw_conf.genesis_evm_secrets,
    );
    if core.is_none() && evm.is_none() {
        return Ok(genesis_block::default(true));
    }
    if let Some(file) = core {
        accounts.extend(
            genesis_block::load_secrets_file(
                file,
                &secret_store,
                Space::Native,
            )
            .map_err(|e| anyhow!("load genesis secrets: {e}"))?,
        );
    }
    if let Some(file) = evm {
        accounts.extend(
            genesis_block::load_secrets_file(
                file,
                &secret_store,
                Space::Ethereum,
            )
            .map_err(|e| anyhow!("load genesis evm secrets: {e}"))?,
        );
    }
    Ok(accounts)
}

fn parse_configuration(config_path: &str) -> Result<Configuration, String> {
    let matches = Command::new("cfx-replay-exec-config")
        .arg(Arg::new("config").long("config").num_args(1))
        .arg(
            Arg::new("archive")
                .long("archive")
                .action(ArgAction::SetTrue),
        )
        .arg(Arg::new("full").long("full").action(ArgAction::SetTrue))
        .arg(Arg::new("light").long("light").action(ArgAction::SetTrue))
        .try_get_matches_from([
            "cfx-replay-exec-config",
            "--config",
            config_path,
        ])
        .map_err(|e| e.to_string())?;
    Configuration::parse(&matches)
}
