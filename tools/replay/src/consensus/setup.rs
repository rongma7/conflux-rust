//! Construction: parse the chain configuration, open the state engine, and
//! commit genesis the way the node does.

use super::{Config, EpochCommitment, Replayer};
use anyhow::{anyhow, bail, Context, Result};
use cfx_config::Configuration;
use cfx_executor::machine::{Machine, VmFactory};
use cfx_parameters::genesis::GENESIS_ACCOUNT_ADDRESS;
use cfx_state_engine::StateEngine;
use cfx_storage::StorageEngine;
use cfx_types::{Space, U256};
use cfxcore::{
    consensus::pos_handler::read_initial_nodes_from_file,
    genesis_block::{self, genesis_block},
    NodeType,
};
use clap::{Arg, ArgAction, Command};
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
        let initial_nodes = if conf.raw_conf.pos_reference_enable_height == 0
        {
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

        Ok(Self {
            era_epoch_count: conf.raw_conf.era_epoch_count,
            confirm_lag: config.confirm_lag,
            conf,
            _temp_dir: temp_dir,
            engine,
            machine,
            pivot_hashes: BTreeMap::from([(0, previous_epoch_hash)]),
            previous_epoch_hash,
            previous_epoch_pos_view: None,
            previous_epoch_finalized_epoch: None,
            commitments_by_height: BTreeMap::from([(0, genesis_commitment)]),
            executed_epochs_by_height: BTreeMap::new(),
            last_verified_ok_height: Some(0),
        })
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
            genesis_block::load_secrets_file(file, &secret_store, Space::Native)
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
