// Copyright (c) The Diem Core Contributors
// SPDX-License-Identifier: Apache-2.0

// Copyright 2021 Conflux Foundation. All rights reserved.
// Conflux is free software and distributed under GNU General Public License.
// See http://www.gnu.org/licenses/

use crate::pos::consensus::{
    block_storage::{BlockReader, BlockStore},
    logging::{LogEvent, LogSchema},
    network::{ConsensusMsg, ConsensusNetworkSender},
};
use anyhow::{bail, format_err};
use consensus_types::{
    block::Block,
    block_retrieval::{BlockRetrievalRequest, BlockRetrievalStatus},
    common::Author,
    quorum_cert::QuorumCert,
};
use diem_crypto::HashValue;
use diem_logger::prelude::*;
use diem_types::{
    account_address::AccountAddress, epoch_change::EpochChangeProof,
    epoch_state::EpochState, ledger_info::LedgerInfoWithSignatures,
};
use rand::{prelude::*, rng};
use std::{
    clone::Clone,
    collections::{HashMap, VecDeque},
    time::Duration,
};
use tokio::task::JoinHandle;

pub const BLOCK_FETCH_BATCH_MAX_SIZE: u64 = 60;

/// The number of epochs whose blocks are retrieved ahead of the epoch being
/// executed. A peer keeps only one pending retrieval for each requester, so
/// this should stay below the usual number of peers.
const EPOCH_PREFETCH_WINDOW: usize = 4;

#[derive(Debug, PartialEq)]
/// Whether we need to do block retrieval if we want to insert a Quorum Cert.
pub enum NeedFetchResult {
    QCRoundBeforeRoot,
    QCAlreadyExist,
    QCBlockExist,
    NeedFetch,
}

impl BlockStore {
    /// Checks if quorum certificate can be inserted in block store without RPC
    /// Returns the enum to indicate the detailed status.
    pub fn need_fetch_for_quorum_cert(
        &self, qc: &QuorumCert,
    ) -> NeedFetchResult {
        if qc.certified_block().round() < self.root().round() {
            return NeedFetchResult::QCRoundBeforeRoot;
        }
        if self
            .get_quorum_cert_for_block(qc.certified_block().id())
            .is_some()
        {
            return NeedFetchResult::QCAlreadyExist;
        }
        if self.block_exists(qc.certified_block().id()) {
            return NeedFetchResult::QCBlockExist;
        }
        NeedFetchResult::NeedFetch
    }

    pub async fn insert_quorum_cert(
        &self, qc: &QuorumCert, retriever: &mut BlockRetriever,
    ) -> anyhow::Result<()> {
        match self.need_fetch_for_quorum_cert(&qc) {
            NeedFetchResult::NeedFetch => {
                self.fetch_quorum_cert(qc.clone(), retriever).await?
            }
            NeedFetchResult::QCBlockExist => {
                self.insert_single_quorum_cert(qc.clone())?
            }
            _ => (),
        }
        if self.root().round() < qc.commit_info().round() {
            let finality_proof = qc.ledger_info();
            self.commit(finality_proof.clone()).await?;
            if qc.ends_epoch() {
                retriever
                    .network
                    .broadcast(
                        ConsensusMsg::EpochChangeProof(Box::new(
                            EpochChangeProof::new(
                                vec![finality_proof.clone()],
                                /* more = */ false,
                            ),
                        )),
                        vec![],
                    )
                    .await;
            }
            // Wait for PoW to process fetched PoS references.
            // We wait after commit `qc`, so PoW can process its pivot decision
            // correctly.
            // This is not needed for correctness/liveness, but we still add the
            // waiting here to make the syncing more predictable and
            // avoid unnecessarily message processing.
            self.pow_handler
                .wait_for_initialization(
                    finality_proof
                        .ledger_info()
                        .pivot_decision()
                        .clone()
                        .unwrap()
                        .block_hash,
                )
                .await;
        }
        Ok(())
    }

    /// Insert the quorum certificate separately from the block, used to split
    /// the processing of updating the consensus state(with qc) and deciding
    /// whether to vote(with block) The missing ancestors are going to be
    /// retrieved from the given peer. If a given peer fails to provide the
    /// missing ancestors, the qc is not going to be added.
    async fn fetch_quorum_cert(
        &self, qc: QuorumCert, retriever: &mut BlockRetriever,
    ) -> anyhow::Result<()> {
        debug!("fetch_quorum_cert: qc={:?}", qc);
        let mut pending = vec![];
        let mut retrieve_qc = qc.clone();
        loop {
            // round 0 blocks is the genesis of every epoch.
            if self.block_exists(retrieve_qc.certified_block().id())
                || retrieve_qc.certified_block().round() <= self.root().round()
            {
                break;
            }
            // This will not underflow because of the check above.
            let round_gap =
                retrieve_qc.certified_block().round() - self.root().round();
            let mut blocks = retriever
                .retrieve_block_for_qc(
                    &retrieve_qc,
                    round_gap.min(BLOCK_FETCH_BATCH_MAX_SIZE),
                )
                .await?;
            // retriever ensures that the blocks are chained.
            retrieve_qc = blocks
                .last()
                .expect("checked by retriever")
                .quorum_cert()
                .clone();
            pending.append(&mut blocks);
        }

        if !pending.is_empty() {
            // Execute the blocks in catch_up mode.
            while let Some(block) = pending.pop() {
                // We may receive more blocks than needed in a batch, so check
                // again here.
                if self.block_exists(block.id())
                    || block.round() <= self.root().round()
                {
                    continue;
                }

                let block_qc = block.quorum_cert().clone();
                self.insert_single_quorum_cert(block_qc.clone())?;
                self.execute_and_insert_block(
                    block, true, /* catch_up_mode */
                    true, /* force_recompute */
                )?;
                if block_qc.commit_info().round() > self.root().round() {
                    if let Err(e) =
                        self.commit(block_qc.ledger_info().clone()).await
                    {
                        // TODO(lpl): Blocks not committed before crash
                        // should be committed
                        // here? Make sure
                        // they are recovered to
                        // BlockStore during start.
                        diem_warn!("fetch_quorum_cert: commit error={:?}", e);
                    }
                } else {
                    diem_debug!(
                        "skip commit, qc_round={} root_root={}",
                        block_qc.commit_info().round(),
                        self.root().round()
                    );
                }
            }
        }

        self.insert_single_quorum_cert(qc)
    }
}

/// BlockRetriever is used internally to retrieve blocks
pub struct BlockRetriever {
    network: ConsensusNetworkSender,
    preferred_peer: Author,
    /// Blocks which have been retrieved and verified in advance, by id.
    prefetched: HashMap<HashValue, Block>,
}

impl BlockRetriever {
    pub fn new(
        network: ConsensusNetworkSender, preferred_peer: Author,
    ) -> Self {
        Self {
            network,
            preferred_peer,
            prefetched: HashMap::new(),
        }
    }

    /// Serve requests from `prefetched` before asking any peer. The blocks must
    /// have been verified with the validators of the epoch being synced.
    pub fn with_prefetched(
        mut self, prefetched: HashMap<HashValue, Block>,
    ) -> Self {
        self.prefetched = prefetched;
        self
    }

    /// Retrieve `last_block` and its ancestors back to the first block of its
    /// epoch. If the peers fail to provide all of them, the blocks retrieved so
    /// far are returned.
    async fn retrieve_epoch_blocks(
        &mut self, last_block: HashValue,
    ) -> HashMap<HashValue, Block> {
        let mut epoch_blocks = HashMap::new();
        let mut next_id = last_block;
        loop {
            let blocks = match self
                .request_block(BLOCK_FETCH_BATCH_MAX_SIZE, next_id)
                .await
            {
                Ok(blocks) => blocks,
                Err(e) => {
                    diem_debug!("retrieve_epoch_blocks: error={:?}", e);
                    break;
                }
            };
            let earliest = blocks.last().expect("checked by retriever");
            next_id = earliest.parent_id();
            // The parent of the first block is the virtual genesis block of the
            // epoch, which is not retrieved.
            let finished =
                earliest.quorum_cert().certified_block().round() == 0;
            epoch_blocks.extend(blocks.into_iter().map(|b| (b.id(), b)));
            if finished {
                break;
            }
        }
        epoch_blocks
    }

    /// Retrieve chain of n blocks for given QC
    ///
    /// Returns Result with Vec that has a size of `[1, num_blocks]`.
    /// This guarantee is based on BlockRetrievalResponse::verify that ensures
    /// that number of blocks in response is within the range.
    ///
    /// The first attempt of block retrieval will always be sent to
    /// preferred_peer to allow the leader to drive quorum certificate
    /// creation The other peers from the quorum certificate
    /// will be randomly tried next.  If all members of the quorum certificate
    /// are exhausted, an error is returned
    pub async fn retrieve_block_for_qc<'a>(
        &'a mut self, qc: &'a QuorumCert, num_blocks: u64,
    ) -> anyhow::Result<Vec<Block>> {
        let block_id = qc.certified_block().id();
        self.request_block(num_blocks, block_id).await
    }

    pub async fn retrieve_block_for_ledger_info(
        &mut self, ledger_info: &LedgerInfoWithSignatures,
    ) -> anyhow::Result<Block> {
        let block_id = ledger_info.ledger_info().consensus_block_id();
        let mut blocks = self.request_block(1, block_id).await?;
        if blocks.len() == 1 {
            Ok(blocks.remove(0))
        } else {
            bail!("retrieve_block_for_ledger_info returns incorrect block number: {}", blocks.len())
        }
    }

    async fn request_block(
        &mut self, num_blocks: u64, block_id: HashValue,
    ) -> anyhow::Result<Vec<Block>> {
        let blocks = take_chain(&mut self.prefetched, block_id, num_blocks);
        if !blocks.is_empty() {
            return Ok(blocks);
        }

        let mut peers: Vec<AccountAddress> = self
            .network
            .network_sender()
            .protocol_handler
            .pos_peer_mapping
            .read()
            .keys()
            .map(Clone::clone)
            .collect();
        let mut attempt = 0_u32;
        loop {
            if peers.is_empty() {
                bail!(
                    "Failed to fetch block {} in {} attempts: no more peers available",
                    block_id,
                    attempt
                );
            }
            let peer = self.pick_peer(attempt, &mut peers);
            attempt += 1;

            diem_debug!(
                LogSchema::new(LogEvent::RetrieveBlock).remote_peer(peer),
                block_id = block_id,
                "Fetching block, attempt {}",
                attempt
            );
            let response = self
                .network
                .request_block(
                    BlockRetrievalRequest::new(block_id, num_blocks),
                    peer,
                    retrieval_timeout(attempt),
                )
                .await;
            match response.and_then(|result| {
                if result.status() == BlockRetrievalStatus::Succeeded {
                    Ok(result.blocks().clone())
                } else {
                    Err(format_err!("{:?}", result.status()))
                }
            }) {
                result @ Ok(_) => return result,
                Err(e) => diem_warn!(
                    remote_peer = peer,
                    block_id = block_id,
                    error = ?e, "Failed to fetch block, trying another peer",
                ),
            }
        }
    }

    fn pick_peer(
        &self, attempt: u32, peers: &mut Vec<AccountAddress>,
    ) -> AccountAddress {
        assert!(!peers.is_empty(), "pick_peer on empty peer list");

        if attempt == 0 {
            // remove preferred_peer if its in list of peers
            // (strictly speaking it is not required to be there)
            for i in 0..peers.len() {
                if peers[i] == self.preferred_peer {
                    peers.remove(i);
                    break;
                }
            }
            return self.preferred_peer;
        }

        let peer_idx = rng().random_range(0..peers.len());
        peers.remove(peer_idx)
    }
}

/// Remove the block `block_id` and its ancestors from `blocks`, `num_blocks` at
/// most, and return them from child to parent.
fn take_chain(
    blocks: &mut HashMap<HashValue, Block>, block_id: HashValue,
    num_blocks: u64,
) -> Vec<Block> {
    let mut chain = Vec::new();
    let mut next_id = block_id;
    while (chain.len() as u64) < num_blocks {
        let Some(block) = blocks.remove(&next_id) else {
            break;
        };
        next_id = block.parent_id();
        chain.push(block);
    }
    chain
}

/// Retrieves the blocks of the coming epochs in the background, while the
/// blocks of the current one are executed.
///
/// It only saves the waiting for peers: the blocks are executed and committed
/// in the same order and with the same checks as without it, and an epoch it
/// fails to retrieve is retrieved when it is synced.
pub struct EpochPrefetcher {
    network: ConsensusNetworkSender,
    /// The epochs not requested yet, each with the id of its last block.
    waiting: VecDeque<(EpochState, HashValue)>,
    in_flight: VecDeque<(EpochState, JoinHandle<HashMap<HashValue, Block>>)>,
}

impl EpochPrefetcher {
    /// `ledger_infos` are the ending ledger infos of consecutive epochs, from
    /// an `EpochChangeProof` that has been verified. The epochs up to
    /// `current_epoch` are not prefetched.
    pub fn new(
        network: ConsensusNetworkSender,
        ledger_infos: &[LedgerInfoWithSignatures], current_epoch: u64,
    ) -> Self {
        let mut prefetcher = Self {
            network,
            waiting: epochs_to_prefetch(ledger_infos, current_epoch),
            in_flight: VecDeque::new(),
        };
        prefetcher.fill_window();
        prefetcher
    }

    /// Return the blocks retrieved for the epoch of `epoch_state`, by id, and
    /// go on with the epochs after it.
    pub async fn take(
        &mut self, epoch_state: &EpochState,
    ) -> HashMap<HashValue, Block> {
        while let Some((state, task)) = self.in_flight.pop_front() {
            if state.epoch > epoch_state.epoch {
                self.in_flight.push_front((state, task));
                break;
            }
            self.fill_window();
            // The blocks have been verified with the validators in `state`.
            if state == *epoch_state {
                return task.await.unwrap_or_default();
            }
            task.abort();
        }
        HashMap::new()
    }

    fn fill_window(&mut self) {
        while self.in_flight.len() < EPOCH_PREFETCH_WINDOW {
            let Some((epoch_state, last_block)) = self.waiting.pop_front()
            else {
                break;
            };
            let network = self.network.with_validators(&epoch_state);
            let task = tokio::spawn(async move {
                let peer = network
                    .network_sender()
                    .protocol_handler
                    .pos_peer_mapping
                    .read()
                    .keys()
                    .choose(&mut rng())
                    .cloned();
                match peer {
                    Some(peer) => {
                        BlockRetriever::new(network, peer)
                            .retrieve_epoch_blocks(last_block)
                            .await
                    }
                    None => HashMap::new(),
                }
            });
            self.in_flight.push_back((epoch_state, task));
        }
    }
}

impl Drop for EpochPrefetcher {
    fn drop(&mut self) {
        for (_, task) in &self.in_flight {
            task.abort();
        }
    }
}

/// The epochs after `current_epoch` which end with one of `ledger_infos`, each
/// with the id of its last block. The validators of an epoch are in the ledger
/// info before it.
fn epochs_to_prefetch(
    ledger_infos: &[LedgerInfoWithSignatures], current_epoch: u64,
) -> VecDeque<(EpochState, HashValue)> {
    ledger_infos
        .windows(2)
        .filter_map(|pair| {
            let epoch_state = pair[0].ledger_info().next_epoch_state()?;
            let ending = pair[1].ledger_info();
            (epoch_state.epoch == ending.epoch()
                && epoch_state.epoch > current_epoch)
                .then(|| (epoch_state.clone(), ending.consensus_block_id()))
        })
        .collect()
}

// Max timeout is 16s=RETRIEVAL_INITIAL_TIMEOUT*(2^RETRIEVAL_MAX_EXP)
const RETRIEVAL_INITIAL_TIMEOUT: Duration = Duration::from_millis(1000);
const RETRIEVAL_MAX_EXP: u32 = 4;

/// Returns exponentially increasing timeout with
/// limit of RETRIEVAL_INITIAL_TIMEOUT*(2^RETRIEVAL_MAX_EXP)
#[allow(clippy::trivially_copy_pass_by_ref)]
fn retrieval_timeout(attempt: u32) -> Duration {
    assert!(attempt > 0, "retrieval_timeout attempt can't be 0");
    let exp = RETRIEVAL_MAX_EXP.min(attempt - 1); // [0..RETRIEVAL_MAX_EXP]
    RETRIEVAL_INITIAL_TIMEOUT * 2_u32.pow(exp)
}

#[cfg(test)]
mod tests {
    use super::{epochs_to_prefetch, take_chain};
    use consensus_types::{
        block::Block, quorum_cert::QuorumCert, vote_data::VoteData,
    };
    use diem_crypto::HashValue;
    use diem_types::{
        block_info::BlockInfo,
        epoch_state::EpochState,
        ledger_info::{LedgerInfo, LedgerInfoWithSignatures},
    };
    use std::collections::{BTreeMap, HashMap};

    fn block_info(epoch: u64, round: u64, id: HashValue) -> BlockInfo {
        BlockInfo::new(epoch, round, id, HashValue::zero(), 0, 0, None, None)
    }

    /// Blocks of rounds `1..=len`, from parent to child.
    fn chain(len: u64) -> Vec<Block> {
        let mut blocks: Vec<Block> = Vec::new();
        for round in 1..=len {
            let parent_id = blocks.last().map_or(HashValue::zero(), |b| b.id());
            let certified = block_info(1, round - 1, parent_id);
            let vote_data = VoteData::new(certified.clone(), certified);
            let ledger_info = LedgerInfoWithSignatures::new(
                LedgerInfo::new(BlockInfo::empty(), HashValue::zero()),
                BTreeMap::new(),
            );
            blocks.push(Block::new_nil(
                round,
                QuorumCert::new(vote_data, ledger_info),
            ));
        }
        blocks
    }

    #[test]
    fn take_chain_returns_child_to_parent_and_removes() {
        let blocks = chain(5);
        let mut map: HashMap<_, _> =
            blocks.iter().map(|b| (b.id(), b.clone())).collect();
        let rounds = |chain: Vec<Block>| {
            chain.iter().map(|b| b.round()).collect::<Vec<_>>()
        };

        assert_eq!(rounds(take_chain(&mut map, blocks[4].id(), 1)), [5]);
        assert_eq!(rounds(take_chain(&mut map, blocks[3].id(), 2)), [4, 3]);
        // It stops at the end of what was prefetched.
        assert_eq!(rounds(take_chain(&mut map, blocks[1].id(), 60)), [2, 1]);
        assert!(map.is_empty());
        assert!(take_chain(&mut map, blocks[1].id(), 60).is_empty());
    }

    #[test]
    fn take_chain_stops_at_a_missing_block() {
        let blocks = chain(4);
        let mut map: HashMap<_, _> = blocks
            .iter()
            .filter(|b| b.round() != 2)
            .map(|b| (b.id(), b.clone()))
            .collect();

        let taken = take_chain(&mut map, blocks[3].id(), 60);
        assert_eq!(taken.len(), 2);
        assert!(map.contains_key(&blocks[0].id()));
    }

    #[test]
    fn epochs_are_paired_with_the_validators_before_them() {
        let ending = |epoch: u64| {
            let mut next = EpochState::empty();
            next.epoch = epoch + 1;
            let info = BlockInfo::new(
                epoch,
                60,
                HashValue::sha3_256_of(&epoch.to_be_bytes()),
                HashValue::zero(),
                0,
                0,
                Some(next),
                None,
            );
            LedgerInfoWithSignatures::new(
                LedgerInfo::new(info, HashValue::zero()),
                BTreeMap::new(),
            )
        };
        let infos: Vec<_> = (3..8).map(ending).collect();

        let epochs = epochs_to_prefetch(&infos, 5);
        assert_eq!(
            epochs
                .iter()
                .map(|(state, id)| (state.epoch, *id))
                .collect::<Vec<_>>(),
            [6u64, 7].map(|e| (e, HashValue::sha3_256_of(&e.to_be_bytes())))
        );
        // A proof of the current epoch alone, as in normal operation, asks for
        // nothing.
        assert!(epochs_to_prefetch(&infos[2..3], 5).is_empty());
    }
}
