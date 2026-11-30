// Copyright 2026 Conflux Foundation. All rights reserved.
// Conflux is free software and distributed under GNU General Public License.
// See http://www.gnu.org/licenses/

//! Downloads the chunks of an LVMT snapshot and hands them to the import the
//! storage engine started when it accepted the manifest.
//!
//! The engine verifies every chunk as it applies it and writes it at once. A
//! data chunk can only be applied once the anchor chunks it refers to are;
//! the manifest lists the anchor chunks first and they are requested first,
//! but responses come in any order, so a data chunk that arrives early is
//! kept and applied again after the next accepted chunk.
//!
//! A peer answers with an empty chunk while it is still preparing the
//! snapshot. The chunk is asked for again, from that peer only after
//! `NOT_READY_DELAY`, so that the other peers are asked meanwhile. A peer not
//! ready for longer than the chunk request timeout is no longer asked, as if
//! its requests had timed out.

use crate::sync::{
    message::{msgid, Context, SnapshotChunkRequest},
    state::storage::{SnapshotChunkId, SnapshotSyncCandidate},
    synchronization_state::PeerFilter,
};
use cfx_storage::{LvmtChunkApplied, LvmtImportSession};
use network::node_table::NodeId;
use std::{
    collections::{HashMap, HashSet, VecDeque},
    fmt::{Debug, Formatter},
    time::{Duration, Instant},
};

/// How long a peer that is still preparing the snapshot is not asked again.
const NOT_READY_DELAY: Duration = Duration::from_secs(2);

pub struct LvmtChunkManager {
    pub snapshot_candidate: SnapshotSyncCandidate,
    active_peers: HashSet<NodeId>,
    pending_chunks: VecDeque<Vec<u8>>,
    downloading_chunks: HashMap<Vec<u8>, (NodeId, Instant)>,
    downloading_attempts: HashMap<Vec<u8>, usize>,
    /// Data chunks received before their anchor chunks were applied.
    deferred_chunks: Vec<(Vec<u8>, Vec<u8>)>,
    num_downloaded: usize,
    max_downloading_chunks: usize,
    chunk_request_timeout: Duration,
    /// Peers still preparing the snapshot: since when, and when to ask them
    /// again.
    not_ready_peers: HashMap<NodeId, (Instant, Instant)>,
    /// `None` once taken by `take_import` after every chunk is applied.
    import: Option<LvmtImportSession>,
}

impl LvmtChunkManager {
    pub fn new_and_start(
        ctx: &Context, snapshot_candidate: SnapshotSyncCandidate,
        import: LvmtImportSession, chunk_ids: Vec<Vec<u8>>,
        active_peers: HashSet<NodeId>, max_downloading_chunks: usize,
        chunk_request_timeout: Duration,
    ) -> Self {
        let mut manager = Self {
            snapshot_candidate,
            active_peers,
            pending_chunks: chunk_ids.into(),
            downloading_chunks: Default::default(),
            downloading_attempts: Default::default(),
            deferred_chunks: vec![],
            num_downloaded: 0,
            max_downloading_chunks,
            chunk_request_timeout,
            not_ready_peers: Default::default(),
            import: Some(import),
        };
        manager.request_chunks(ctx);
        manager
    }

    /// Applies a received chunk and requests more. Returns `true` once every
    /// chunk of the manifest is applied; the import is then ready for
    /// `take_import`.
    pub fn add_chunk(
        &mut self, ctx: &Context, chunk_id: Vec<u8>, chunk: Vec<u8>,
    ) -> bool {
        if self.downloading_chunks.remove(&chunk_id).is_none() {
            info!(
                "LVMT snapshot chunk received, but not in downloading queue, \
                 progress is {:?}",
                self
            );
            return false;
        }
        self.not_ready_peers.remove(&ctx.node_id);
        self.num_downloaded += 1;
        let import = match &mut self.import {
            Some(import) => import,
            None => return false,
        };
        match import.apply_chunk(&chunk) {
            Ok(LvmtChunkApplied::Accepted) => self.apply_deferred(),
            Ok(LvmtChunkApplied::Deferred) => {
                self.deferred_chunks.push((chunk_id, chunk))
            }
            Ok(LvmtChunkApplied::AlreadyApplied) => {}
            Err(e) => {
                warn!("Receive invalid LVMT snapshot chunk: {}", e);
                self.pending_chunks.push_back(chunk_id);
                self.active_peers.remove(&ctx.node_id);
            }
        }
        if self.is_complete() {
            debug!("LVMT snapshot chunks are all applied");
            return true;
        }
        self.request_chunks(ctx);
        false
    }

    /// The peer of `ctx` answered that it is still preparing the snapshot,
    /// or cannot serve it: asks for the chunk again, from that peer only
    /// after `NOT_READY_DELAY`, and no longer once it has not been ready for
    /// longer than the chunk request timeout.
    pub fn on_not_ready(&mut self, ctx: &Context, chunk_id: Vec<u8>) {
        if self.downloading_chunks.remove(&chunk_id).is_none() {
            return;
        }
        // At the front: the anchor chunks come first in the manifest.
        self.pending_chunks.push_front(chunk_id);
        let now = Instant::now();
        let since = self
            .not_ready_peers
            .get(&ctx.node_id)
            .map_or(now, |(since, _)| *since);
        if now.duration_since(since) > self.chunk_request_timeout {
            debug!(
                "LVMT snapshot still not ready at {:?}, no longer asking it",
                ctx.node_id
            );
            self.not_ready_peers.remove(&ctx.node_id);
            self.active_peers.remove(&ctx.node_id);
        } else {
            debug!(
                "LVMT snapshot chunk not ready at {:?}, progress is {:?}",
                ctx.node_id, self
            );
            self.not_ready_peers
                .insert(ctx.node_id, (since, now + NOT_READY_DELAY));
        }
        self.request_chunks(ctx);
    }

    /// Applies the deferred data chunks whose anchor chunks are now all
    /// applied, until no more can be.
    fn apply_deferred(&mut self) {
        let import = self.import.as_mut().expect("checked by the caller");
        loop {
            let mut progress = false;
            let mut still_deferred = vec![];
            for (chunk_id, chunk) in std::mem::take(&mut self.deferred_chunks) {
                match import.apply_chunk(&chunk) {
                    Ok(LvmtChunkApplied::Accepted) => progress = true,
                    Ok(LvmtChunkApplied::Deferred) => {
                        still_deferred.push((chunk_id, chunk))
                    }
                    Ok(LvmtChunkApplied::AlreadyApplied) => {}
                    Err(e) => {
                        // Anchor chunks were verified, so a data chunk that
                        // fails now is bad; download it again.
                        warn!("Deferred LVMT snapshot chunk is invalid: {}", e);
                        self.pending_chunks.push_back(chunk_id);
                    }
                }
            }
            self.deferred_chunks = still_deferred;
            if !progress || self.deferred_chunks.is_empty() {
                return;
            }
        }
    }

    fn is_complete(&self) -> bool {
        self.import
            .as_ref()
            .map_or(false, |import| import.missing_chunks() == 0)
    }

    /// The import, once every chunk is applied.
    pub fn take_import(&mut self) -> Option<LvmtImportSession> {
        if self.is_complete() {
            self.import.take()
        } else {
            None
        }
    }

    fn request_chunks(&mut self, ctx: &Context) {
        let now = Instant::now();
        let ready_peers: HashSet<NodeId> = self
            .active_peers
            .iter()
            .filter(|peer| {
                self.not_ready_peers
                    .get(*peer)
                    .map_or(true, |(_, not_before)| *not_before <= now)
            })
            .cloned()
            .collect();
        let chosen_peers = PeerFilter::new(msgid::GET_SNAPSHOT_CHUNK)
            .choose_from(&ready_peers)
            .select_n(
                self.max_downloading_chunks
                    .saturating_sub(self.downloading_chunks.len()),
                &ctx.manager.syn,
            );
        for peer in chosen_peers {
            let chunk_id = match self.pending_chunks.pop_front() {
                Some(chunk_id) => chunk_id,
                None => break,
            };
            self.downloading_chunks
                .insert(chunk_id.clone(), (peer, Instant::now()));
            let request = SnapshotChunkRequest::new(
                self.snapshot_candidate.clone(),
                SnapshotChunkId::Lvmt(chunk_id),
            );
            ctx.manager.request_manager.request_with_delay(
                ctx.io,
                Box::new(request),
                Some(peer),
                None,
            );
        }
    }

    /// Requests again the chunks that timed out. Returns `false` once a
    /// chunk timed out too many times.
    pub fn check_timeout(&mut self, ctx: &Context) -> bool {
        let timeout_chunks: Vec<_> = self
            .downloading_chunks
            .iter()
            .filter(|(_, (_, start))| {
                start.elapsed() > self.chunk_request_timeout
            })
            .map(|(chunk_id, (peer, _))| (chunk_id.clone(), *peer))
            .collect();
        for (chunk_id, peer) in timeout_chunks {
            self.active_peers.remove(&peer);
            let attempts = self
                .downloading_attempts
                .entry(chunk_id.clone())
                .or_insert(0);
            *attempts += 1;
            if *attempts
                >= ctx.manager.protocol_config.max_downloading_chunk_attempts
            {
                error!("Exceeds max attempts to download an LVMT chunk");
                return false;
            }
            self.downloading_chunks.remove(&chunk_id);
            self.pending_chunks.push_back(chunk_id);
        }
        self.request_chunks(ctx);
        true
    }

    pub fn is_inactive(&self) -> bool { self.active_peers.is_empty() }

    pub fn set_active_peers(&mut self, new_active_peers: HashSet<NodeId>) {
        self.active_peers = new_active_peers;
    }

    pub fn on_peer_disconnected(&mut self, peer: &NodeId) {
        self.active_peers.remove(peer);
        self.not_ready_peers.remove(peer);
    }
}

impl Debug for LvmtChunkManager {
    fn fmt(&self, f: &mut Formatter) -> std::fmt::Result {
        write!(
            f,
            "(LVMT download = {}/{}/{}, deferred: {}, missing: {:?}, \
             active_peers: {})",
            self.pending_chunks.len(),
            self.downloading_chunks.len(),
            self.num_downloaded,
            self.deferred_chunks.len(),
            self.import.as_ref().map(|i| i.missing_chunks()),
            self.active_peers.len(),
        )
    }
}
