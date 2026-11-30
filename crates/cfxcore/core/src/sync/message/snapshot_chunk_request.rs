// Copyright 2019 Conflux Foundation. All rights reserved.
// Conflux is free software and distributed under GNU General Public License.
// See http://www.gnu.org/licenses/

use crate::{
    message::{
        GetMaybeRequestId, Message, MessageProtocolVersionBound, MsgId,
        RequestId, SetRequestId,
    },
    sync::{
        message::{
            msgid, Context, DynamicCapability, Handleable, KeyContainer,
            SnapshotChunkResponse,
        },
        request_manager::{AsAny, Request},
        state::storage::{
            Chunk, SnapshotChunk, SnapshotChunkId, SnapshotSyncCandidate,
            LVMT_MAX_CHUNK_BYTES,
        },
        Error, ProtocolConfiguration, SYNC_PROTO_V1, SYNC_PROTO_V3,
    },
};
use malloc_size_of_derive::MallocSizeOf as DeriveMallocSizeOf;
use network::service::ProtocolVersion;
use rlp::Encodable;
use rlp_derive::{RlpDecodable, RlpEncodable};
use std::{any::Any, time::Duration};

#[derive(Debug, Clone, RlpDecodable, RlpEncodable, DeriveMallocSizeOf)]
pub struct SnapshotChunkRequest {
    // request_id for SnapshotChunkRequest is independent from each other
    // because request_id is set per message when the request is sent.
    pub request_id: u64,
    pub snapshot_to_sync: SnapshotSyncCandidate,
    pub chunk_key: SnapshotChunkId,
}

build_msg_with_request_id_impl! {
    SnapshotChunkRequest, msgid::GET_SNAPSHOT_CHUNK,
    "SnapshotChunkRequest", SYNC_PROTO_V1, SYNC_PROTO_V3
}

impl SnapshotChunkRequest {
    pub fn new(
        snapshot_sync_candidate: SnapshotSyncCandidate,
        chunk_key: SnapshotChunkId,
    ) -> Self {
        SnapshotChunkRequest {
            request_id: 0,
            snapshot_to_sync: snapshot_sync_candidate,
            chunk_key,
        }
    }
}

impl Handleable for SnapshotChunkRequest {
    fn handle(self, ctx: &Context) -> Result<(), Error> {
        let chunk = match (&self.snapshot_to_sync, &self.chunk_key) {
            (
                SnapshotSyncCandidate::FullSync {
                    snapshot_epoch_id, ..
                },
                SnapshotChunkId::Ranged(chunk_key),
            ) if !ctx.manager.storage.is_lvmt() => {
                match Chunk::load(
                    snapshot_epoch_id,
                    chunk_key,
                    &ctx.manager.storage,
                    ctx.manager.protocol_config.chunk_size_byte * 2,
                ) {
                    Ok(Some(chunk)) => SnapshotChunk::Ranged(chunk),
                    Err(r) => return Err(r),
                    _ => SnapshotChunk::default(),
                }
            }
            (
                SnapshotSyncCandidate::LvmtSync { .. },
                SnapshotChunkId::Lvmt(chunk_id),
            ) => match self.load_lvmt_chunk(ctx, chunk_id) {
                Some(chunk) => SnapshotChunk::Lvmt(chunk),
                // Not prepared yet (preparing starts then), or cannot be: an
                // empty chunk, so that the receiver asks the other peers
                // instead of waiting for its request to time out.
                None => SnapshotChunk::Lvmt(vec![]),
            },
            _ => {
                debug!(
                    "cannot serve chunk {:?} of {:?}",
                    self.chunk_key, self.snapshot_to_sync
                );
                SnapshotChunk::default()
            }
        };

        ctx.send_response(&SnapshotChunkResponse {
            request_id: self.request_id,
            chunk,
        })
    }
}

impl SnapshotChunkRequest {
    /// The encoded LVMT chunk, or `None` if its snapshot is not prepared yet
    /// (preparing starts then) or this node cannot serve it.
    fn load_lvmt_chunk(
        &self, ctx: &Context, chunk_id: &[u8],
    ) -> Option<Vec<u8>> {
        let (snapshot_epoch_id, base) = match &self.snapshot_to_sync {
            SnapshotSyncCandidate::LvmtSync {
                snapshot_epoch_id,
                base,
                ..
            } => (snapshot_epoch_id, *base),
            _ => return None,
        };
        let engine = ctx.manager.storage.as_lvmt()?;
        let export = engine.prepared_snapshot_export(
            snapshot_epoch_id,
            base,
            ctx.manager.protocol_config.chunk_size_byte as usize,
        )?;
        match export.load_chunk(chunk_id, LVMT_MAX_CHUNK_BYTES) {
            Ok(bytes) => Some(bytes),
            Err(e) => {
                debug!(
                    "cannot serve an LVMT chunk of {:?}: {}",
                    self.snapshot_to_sync, e
                );
                None
            }
        }
    }
}

impl AsAny for SnapshotChunkRequest {
    fn as_any(&self) -> &dyn Any { self }

    fn as_any_mut(&mut self) -> &mut dyn Any { self }
}

impl Request for SnapshotChunkRequest {
    fn timeout(&self, conf: &ProtocolConfiguration) -> Duration {
        conf.snapshot_chunk_request_timeout
    }

    fn on_removed(&self, _inflight_keys: &KeyContainer) {}

    fn with_inflight(&mut self, _inflight_keys: &KeyContainer) {}

    fn is_empty(&self) -> bool { false }

    fn resend(&self) -> Option<Box<dyn Request>> { None }

    fn required_capability(&self) -> Option<DynamicCapability> { None }
}
