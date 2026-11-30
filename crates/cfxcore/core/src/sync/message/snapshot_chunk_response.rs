// Copyright 2019 Conflux Foundation. All rights reserved.
// Conflux is free software and distributed under GNU General Public License.
// See http://www.gnu.org/licenses/

use crate::{
    message::{GetMaybeRequestId, Message, MessageProtocolVersionBound, MsgId},
    sync::{
        message::{msgid, Context, Handleable, SnapshotChunkRequest},
        state::storage::{SnapshotChunk, SnapshotChunkId},
        Error, SYNC_PROTO_V1, SYNC_PROTO_V3,
    },
};
use network::service::ProtocolVersion;
use rlp::Encodable;
use rlp_derive::{RlpDecodable, RlpEncodable};

#[derive(RlpDecodable, RlpEncodable)]
pub struct SnapshotChunkResponse {
    pub request_id: u64,
    pub chunk: SnapshotChunk,
}

build_msg_impl! {
    SnapshotChunkResponse, msgid::GET_SNAPSHOT_CHUNK_RESPONSE,
    "SnapshotChunkResponse", SYNC_PROTO_V1, SYNC_PROTO_V3
}

impl Handleable for SnapshotChunkResponse {
    fn handle(self, ctx: &Context) -> Result<(), Error> {
        let message = ctx.match_request(self.request_id)?;

        let request = message.downcast_ref::<SnapshotChunkRequest>(
            ctx.io,
            &ctx.manager.request_manager,
        )?;

        let valid = match (&request.chunk_key, &self.chunk) {
            (
                SnapshotChunkId::Ranged(chunk_key),
                SnapshotChunk::Ranged(chunk),
            ) => {
                debug!(
                    "handle_snapshot_chunk_response key={:?} chunk_len={}",
                    chunk_key,
                    chunk.keys.len()
                );
                chunk.validate(chunk_key)
            }
            // The storage engine verifies LVMT chunks when it applies them.
            // An empty one means that the peer is still preparing the
            // snapshot, or cannot serve it.
            (SnapshotChunkId::Lvmt(_), SnapshotChunk::Lvmt(bytes)) => {
                debug!(
                    "handle_snapshot_chunk_response LVMT chunk of {} bytes",
                    bytes.len()
                );
                Ok(())
            }
            _ => Err(Error::EmptySnapshotChunk.into()),
        };
        if let Err(e) = valid {
            debug!("failed to validate the snapshot chunk, error = {}", e);
            // TODO: is the "other" peer guaranteed to have the chunk?
            // How did we pass the peer list?
            ctx.manager
                .request_manager
                .resend_request_to_another_peer(ctx.io, &message);
            return Err(e);
        }

        ctx.manager.state_sync.handle_snapshot_chunk_response(
            ctx,
            request.chunk_key.clone(),
            self.chunk,
        )?;

        Ok(())
    }
}
