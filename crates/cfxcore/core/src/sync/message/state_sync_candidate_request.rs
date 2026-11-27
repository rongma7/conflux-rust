use crate::{
    message::{
        GetMaybeRequestId, Message, MessageProtocolVersionBound, MsgId,
        RequestId, SetRequestId,
    },
    sync::{
        message::{
            msgid, Context, DynamicCapability, Handleable, KeyContainer,
            StateSyncCandidateResponse,
        },
        request_manager::{AsAny, Request},
        state::storage::SnapshotSyncCandidate,
        Error, ProtocolConfiguration, SYNC_PROTO_V1, SYNC_PROTO_V3,
    },
};
use cfx_storage::StorageEngine;
use malloc_size_of_derive::MallocSizeOf as DeriveMallocSizeOf;
use network::service::ProtocolVersion;
use rlp::Encodable;
use rlp_derive::{RlpDecodable, RlpEncodable};
use std::{any::Any, time::Duration};

#[derive(Clone, RlpEncodable, RlpDecodable, Debug, DeriveMallocSizeOf)]
pub struct StateSyncCandidateRequest {
    pub request_id: RequestId,
    pub candidates: Vec<SnapshotSyncCandidate>,
}

build_msg_with_request_id_impl! {
    StateSyncCandidateRequest, msgid::STATE_SYNC_CANDIDATE_REQUEST,
    "StateSyncCandidateRequest", SYNC_PROTO_V1, SYNC_PROTO_V3
}

impl Handleable for StateSyncCandidateRequest {
    fn handle(self, ctx: &Context) -> Result<(), Error> {
        let mut supported_candidates =
            Vec::with_capacity(self.candidates.len());
        for candidate in self.candidates {
            if supports_candidate(ctx, &candidate) {
                supported_candidates.push(candidate);
            }
        }
        ctx.send_response(&StateSyncCandidateResponse {
            request_id: self.request_id,
            supported_candidates,
        })?;

        Ok(())
    }
}

/// Whether this node can serve `candidate`. Each storage backend serves only
/// its own kind of snapshot.
fn supports_candidate(
    ctx: &Context, candidate: &SnapshotSyncCandidate,
) -> bool {
    let storage = &ctx.manager.storage;
    match candidate {
        SnapshotSyncCandidate::FullSync {
            height,
            snapshot_epoch_id,
        } => {
            if storage.is_lvmt() {
                debug!(
                    "MPT snapshot requested from an LVMT node: {:?}",
                    candidate
                );
                return false;
            }
            match storage
                .get_storage_manager()
                .get_snapshot_info_at_epoch(snapshot_epoch_id)
            {
                Some(snapshot_info) => {
                    if snapshot_info.height == *height {
                        true
                    } else {
                        warn!(
                            "Invalid SnapshotSyncCandidate, height unmatch: get {:?}, \
                            local_height of the snapshot is {}",
                            candidate, snapshot_info.height);
                        false
                    }
                }
                None => {
                    debug!("Requested snapshot not exist: {:?}", candidate);
                    false
                }
            }
        }
        SnapshotSyncCandidate::LvmtSync {
            height,
            snapshot_epoch_id,
            ..
        } => {
            if !storage.is_lvmt() {
                debug!(
                    "LVMT snapshot requested from an MPT node: {:?}",
                    candidate
                );
                return false;
            }
            let local_height = ctx
                .manager
                .graph
                .data_man
                .block_header_by_hash(snapshot_epoch_id)
                .map(|header| header.height());
            if local_height != Some(*height) {
                debug!(
                    "Requested LVMT snapshot not on this node's chain: {:?}, \
                     local height {:?}",
                    candidate, local_height
                );
                return false;
            }
            match storage.usable_as_base(snapshot_epoch_id) {
                Ok(true) => {
                    // Start preparing the snapshot, so that it is likely
                    // ready when the manifest is asked for.
                    if let (
                        Some(engine),
                        SnapshotSyncCandidate::LvmtSync { base, .. },
                    ) = (storage.as_lvmt(), candidate)
                    {
                        engine.prepared_snapshot_export(
                            snapshot_epoch_id,
                            *base,
                            ctx.manager.protocol_config.chunk_size_byte
                                as usize,
                        );
                    }
                    true
                }
                Ok(false) => {
                    debug!(
                        "Requested LVMT state not on this node: {:?}",
                        candidate
                    );
                    false
                }
                Err(e) => {
                    warn!(
                        "failed to look up the LVMT state of {:?}: {}",
                        candidate, e
                    );
                    false
                }
            }
        }
    }
}

impl AsAny for StateSyncCandidateRequest {
    fn as_any(&self) -> &dyn Any { self }

    fn as_any_mut(&mut self) -> &mut dyn Any { self }
}

impl Request for StateSyncCandidateRequest {
    fn timeout(&self, conf: &ProtocolConfiguration) -> Duration {
        conf.snapshot_candidate_request_timeout
    }

    fn on_removed(&self, _inflight_keys: &KeyContainer) {}

    fn with_inflight(&mut self, _inflight_keys: &KeyContainer) {}

    fn is_empty(&self) -> bool { false }

    fn resend(&self) -> Option<Box<dyn Request>> { None }

    fn required_capability(&self) -> Option<DynamicCapability> { None }
}
