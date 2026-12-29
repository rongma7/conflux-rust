//! Connect to a running full node as a light client, ask it for state
//! entries with their proofs, and check every proof the way the light node
//! does, against state roots that did not come from that node.
//!
//! `--roots` holds "epoch root" lines, taken from the headers a trusted
//! public node serves; an epoch E is probed when both E and E - period are
//! listed. `--keys` holds the lines `sample-keys` writes; the fourth field
//! is the key.
//!
//! Every accepted proof is also checked with the value altered, which must be
//! refused, so that a check that accepts anything does not pass.

use anyhow::{anyhow, bail, ensure, Context, Result};
use cfx_internal_common::ChainIdParamsDeprecated;
use cfx_storage::{delta_mpt_padding, StateProof};
use cfx_types::H256;
use cfxcore::{message::decode_msg, NodeType};
use clap::Parser;
use diem_crypto::{PrivateKey, Uniform};
use diem_types::validator_config::{
    ConsensusPrivateKey, ConsensusPublicKey, ConsensusVRFPrivateKey,
    ConsensusVRFPublicKey,
};
use network::{
    node_table::NodeId, service::ProtocolVersion, DiscoveryConfiguration,
    HandlerWorkType, NetworkConfiguration, NetworkContext,
    NetworkProtocolHandler, NetworkService, ProtocolId, TimerToken,
};
use parking_lot::Mutex;
use primitives::StateRoot;
use priority_send_queue::SendQueuePriority;
use rlp::Encodable;
use rlp_derive::{RlpDecodable, RlpEncodable};
use std::{
    collections::{BTreeMap, HashMap},
    fs,
    path::PathBuf,
    sync::{
        mpsc::{channel, Receiver, Sender},
        Arc,
    },
    time::{Duration, Instant},
};

#[derive(Parser)]
struct Args {
    /// host:port of the node's P2P port.
    #[arg(long, default_value = "127.0.0.1:32323")]
    node: String,
    /// The node id, 0x and 128 hex digits.
    #[arg(long)]
    id: String,
    #[arg(long)]
    genesis: H256,
    #[arg(long)]
    keys: PathBuf,
    #[arg(long)]
    roots: PathBuf,
    #[arg(long, default_value_t = 2000)]
    period: u64,
    #[arg(long, default_value_t = 1029)]
    network_id: u64,
    #[arg(long, default_value_t = 1029)]
    chain_id: u32,
    /// The node runs in test mode, with unencrypted sessions.
    #[arg(long)]
    test_mode: bool,
    #[arg(long, default_value_t = 20)]
    batch: usize,
}

const LIGHT: ProtocolId = *b"clp";
const V2: ProtocolVersion = ProtocolVersion(2);
const GET_STATE_ENTRIES: u16 = 0x03;
const STATE_ENTRIES: u16 = 0x04;
const STATUS_PING_V2: u16 = 0x18;
const STATUS_PONG_V2: u16 = 0x19;

// The messages of `light_protocol::message`, which cfxcore keeps private.
#[derive(RlpEncodable, RlpDecodable)]
struct StatusPing {
    chain_id: ChainIdParamsDeprecated,
    genesis_hash: H256,
    node_type: NodeType,
}
#[derive(RlpEncodable, RlpDecodable)]
struct StatusPong {
    best_epoch: u64,
    chain_id: ChainIdParamsDeprecated,
    genesis_hash: H256,
    node_type: NodeType,
    terminals: Vec<H256>,
}
#[derive(Clone, PartialEq, Eq, Hash, RlpEncodable, RlpDecodable)]
struct StateKey {
    epoch: u64,
    key: Vec<u8>,
}
#[derive(RlpEncodable, RlpDecodable)]
struct GetStateEntries {
    request_id: u64,
    keys: Vec<StateKey>,
}
#[derive(RlpEncodable, RlpDecodable)]
struct StateEntryProof {
    state_proof: StateProof,
    state_root: StateRoot,
    prev_snapshot_state_root: Option<StateRoot>,
}
#[derive(RlpEncodable, RlpDecodable)]
struct StateEntryWithKey {
    key: StateKey,
    entry: Option<Vec<u8>>,
    proof: StateEntryProof,
}
#[derive(RlpEncodable, RlpDecodable)]
struct StateEntries {
    request_id: u64,
    entries: Vec<StateEntryWithKey>,
}

enum Event {
    Connected(NodeId),
    Disconnected,
    Message(Vec<u8>),
}

struct Probe {
    events: Mutex<Sender<Event>>,
}

impl NetworkProtocolHandler for Probe {
    fn minimum_supported_version(&self) -> ProtocolVersion { V2 }

    fn initialize(&self, _io: &dyn NetworkContext) {}

    fn on_message(&self, _io: &dyn NetworkContext, _id: &NodeId, data: &[u8]) {
        let _ = self.events.lock().send(Event::Message(data.to_vec()));
    }

    fn on_peer_connected(
        &self, _io: &dyn NetworkContext, id: &NodeId, _v: ProtocolVersion,
        _pos: Option<(ConsensusPublicKey, ConsensusVRFPublicKey)>,
    ) {
        let _ = self.events.lock().send(Event::Connected(*id));
    }

    fn on_peer_disconnected(&self, _io: &dyn NetworkContext, _id: &NodeId) {
        let _ = self.events.lock().send(Event::Disconnected);
    }

    fn on_timeout(&self, _io: &dyn NetworkContext, _t: TimerToken) {}

    fn send_local_message(&self, _io: &dyn NetworkContext, _m: Vec<u8>) {}

    fn on_work_dispatch(&self, _io: &dyn NetworkContext, _w: HandlerWorkType) {}
}

struct Client {
    network: NetworkService,
    probe: Arc<Probe>,
    events: Receiver<Event>,
    peer: NodeId,
}

impl Client {
    fn send(&self, id: u16, msg: &impl Encodable) -> Result<()> {
        let mut data = rlp::encode(msg).to_vec();
        data.push(id as u8);
        self.network
            .with_context(self.probe.clone(), LIGHT, |io| {
                io.send(&self.peer, data, V2, V2, SendQueuePriority::High)
            })
            .map_err(|e| anyhow!(e))?
            .map_err(|e| anyhow!("send: {e:?}"))
    }

    /// The next message of the given kind; others are skipped.
    fn receive(&self, id: u16, timeout: Duration) -> Result<Vec<u8>> {
        let deadline = Instant::now() + timeout;
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            match self.events.recv_timeout(left) {
                Ok(Event::Message(data)) => {
                    let (got, rlp) = decode_msg(&data)
                        .ok_or_else(|| anyhow!("undecodable message"))?;
                    if got == id {
                        return Ok(rlp.as_raw().to_vec());
                    }
                    if got >= 0xfe {
                        bail!("the node answered with message {got:#x}");
                    }
                }
                Ok(Event::Disconnected) => bail!("the node disconnected"),
                Ok(Event::Connected(_)) => {}
                Err(_) => bail!("no answer within {timeout:?}"),
            }
        }
    }
}

fn connect(args: &Args) -> Result<Client> {
    let mut config = NetworkConfiguration::new(
        args.network_id,
        DiscoveryConfiguration::default(),
    );
    config.config_path = None;
    config.listen_address = Some("127.0.0.1:0".parse()?);
    config.public_address = Some("127.0.0.1:1".parse()?);
    config.nat_enabled = false;
    config.max_outgoing_peers = 1;
    config.max_handshakes = 4;
    config.test_mode = args.test_mode;
    config.boot_nodes = vec![];
    let id = args.id.trim_start_matches("0x");
    config.reserved_nodes = vec![format!("cfxnode://{id}@{}", args.node)];

    let mut rng = rand_08::rngs::OsRng;
    let pos_keys = (
        ConsensusPrivateKey::generate(&mut rng).public_key(),
        ConsensusVRFPrivateKey::generate(&mut rng).public_key(),
    );
    let mut network = NetworkService::new(config);
    network
        .initialize(pos_keys)
        .map_err(|e| anyhow!("network: {e:?}"))?;
    let (tx, events) = channel();
    let probe = Arc::new(Probe {
        events: Mutex::new(tx),
    });
    network
        .register_protocol(probe.clone(), LIGHT, V2)
        .map_err(|e| anyhow!("network: {e:?}"))?;
    network.start();

    let peer = match events.recv_timeout(Duration::from_secs(30)) {
        Ok(Event::Connected(peer)) => peer,
        _ => bail!("could not connect to {} within 30 s", args.node),
    };
    let client = Client {
        network,
        probe,
        events,
        peer,
    };
    client.send(
        STATUS_PING_V2,
        &StatusPing {
            chain_id: ChainIdParamsDeprecated {
                chain_id: args.chain_id,
            },
            genesis_hash: args.genesis,
            node_type: NodeType::Light,
        },
    )?;
    let pong: StatusPong =
        rlp::decode(&client.receive(STATUS_PONG_V2, Duration::from_secs(30))?)?;
    ensure!(pong.genesis_hash == args.genesis, "another genesis");
    println!(
        "connected as a light client, node at epoch {}",
        pong.best_epoch
    );
    Ok(client)
}

/// The value with one bit changed, or some value where there is none.
fn altered(value: &Option<Vec<u8>>) -> Vec<u8> {
    match value {
        Some(v) if !v.is_empty() => {
            let mut v = v.clone();
            v[0] ^= 1;
            v
        }
        _ => vec![1],
    }
}

/// Which layer of the state answered.
fn layer(p: &StateProof) -> &'static str {
    if p.snapshot_proof.is_some() {
        "snapshot"
    } else if p.intermediate_proof.is_some() {
        "intermediate"
    } else {
        "delta"
    }
}

fn check(
    e: &StateEntryWithKey, roots: &HashMap<u64, H256>, period: u64,
) -> Result<()> {
    let StateEntryProof {
        state_proof,
        state_root,
        prev_snapshot_state_root,
    } = &e.proof;
    let epoch = e.key.epoch;
    ensure!(
        state_root.compute_state_root_hash() == roots[&epoch],
        "state root of {epoch} is not the one in the chain"
    );
    let prev = prev_snapshot_state_root
        .as_ref()
        .context("no previous state root")?;
    ensure!(
        prev.compute_state_root_hash() == roots[&(epoch - period)],
        "state root of {} is not the one in the chain",
        epoch - period
    );
    let padding =
        delta_mpt_padding(&prev.snapshot_root, &prev.intermediate_delta_root);
    let valid = |value: Option<&[u8]>| {
        state_proof.is_valid_kv(
            &e.key.key,
            value,
            state_root.clone(),
            Some(padding.clone()),
        )
    };
    ensure!(valid(e.entry.as_deref()), "the proof does not hold");
    ensure!(
        !valid(Some(&altered(&e.entry))),
        "the proof also holds for an altered value"
    );
    Ok(())
}

fn main() -> Result<()> {
    env_logger::init();
    let args = Args::parse();
    let mut roots = HashMap::new();
    for line in fs::read_to_string(&args.roots)?.lines() {
        let (epoch, root) = line.split_once(' ').context("bad roots line")?;
        let root: H256 = root
            .trim()
            .parse()
            .map_err(|e| anyhow!("bad root {root}: {e:?}"))?;
        roots.insert(epoch.parse::<u64>()?, root);
    }
    let mut epochs: Vec<u64> = roots
        .keys()
        .copied()
        .filter(|e| *e > args.period && roots.contains_key(&(e - args.period)))
        .collect();
    epochs.sort_unstable();
    ensure!(!epochs.is_empty(), "no epoch with both roots");

    let mut keys: Vec<(String, Vec<u8>)> = vec![];
    for line in fs::read_to_string(&args.keys)?.lines() {
        let f: Vec<&str> = line.split(' ').collect();
        ensure!(f.len() >= 4, "bad keys line: {line}");
        keys.push((format!("{} {} {}", f[0], f[1], f[2]), hex::decode(f[3])?));
    }

    let client = connect(&args)?;
    // Per kind: proven with a value, proven absent, failed.
    let mut result: BTreeMap<String, [u64; 3]> = BTreeMap::new();
    let mut layers: BTreeMap<&str, u64> = BTreeMap::new();
    let (mut proven, mut failed) = (0u64, 0u64);
    for (request_id, batch) in keys.chunks(args.batch).enumerate() {
        let request_id = request_id as u64 + 1;
        // Each key is asked at one epoch, the epochs taking turns.
        let epoch = epochs[request_id as usize % epochs.len()];
        let mut wanted: HashMap<StateKey, &str> = batch
            .iter()
            .map(|(kind, key)| {
                (
                    StateKey {
                        epoch,
                        key: key.clone(),
                    },
                    kind.as_str(),
                )
            })
            .collect();
        client.send(
            GET_STATE_ENTRIES,
            &GetStateEntries {
                request_id,
                keys: wanted.keys().cloned().collect(),
            },
        )?;
        let answer: StateEntries = rlp::decode(
            &client.receive(STATE_ENTRIES, Duration::from_secs(60))?,
        )?;
        ensure!(answer.request_id == request_id, "answer to another request");
        for e in &answer.entries {
            let Some(kind) = wanted.remove(&e.key) else {
                bail!("the node answered a key it was not asked");
            };
            let row = result.entry(kind.to_string()).or_default();
            match check(e, &roots, args.period) {
                Ok(()) => {
                    proven += 1;
                    row[e.entry.is_none() as usize] += 1;
                    *layers.entry(layer(&e.proof.state_proof)).or_default() +=
                        1;
                }
                Err(err) => {
                    failed += 1;
                    row[2] += 1;
                    println!(
                        "FAILED {kind} {} at {epoch}: {err}",
                        hex::encode(&e.key.key)
                    );
                }
            }
        }
        // The node leaves out what it could not read.
        for (key, kind) in wanted {
            failed += 1;
            result.entry(kind.to_string()).or_default()[2] += 1;
            println!("NO ANSWER {kind} {} at {epoch}", hex::encode(&key.key));
        }
    }

    println!("{:<24}{:>9}{:>9}{:>9}", "kind", "value", "absent", "failed");
    for (kind, r) in &result {
        println!("{kind:<24}{:>9}{:>9}{:>9}", r[0], r[1], r[2]);
    }
    println!("answered from: {layers:?}; epochs: {epochs:?}");
    println!("proofs that hold against the chain: {proven}, failed: {failed}");
    if failed > 0 {
        std::process::exit(1);
    }
    Ok(())
}
