// Copyright 2019 Conflux Foundation. All rights reserved.
// Conflux is free software and distributed under GNU General Public License.
// See http://www.gnu.org/licenses/

use network::node_table::NodeId;
use std::{cmp, collections::HashMap};

/// How many epochs one request asks for.
pub const EPOCH_SYNC_BATCH_SIZE: u64 = 30;
/// How many epochs may be requested from all peers together.
pub const EPOCH_SYNC_MAX_INFLIGHT: u64 = 1200;
/// How many epochs may be requested from one peer. The headers of the epochs
/// come from the same peer and are verified by the one network worker the peer
/// is bound to, before it gets to the later responses: with many more, these
/// would wait longer than the request timeout.
const EPOCH_SYNC_MAX_INFLIGHT_PER_PEER: u64 = 120;
/// With few peers, each may have a larger share, so that they have this many
/// epochs together.
const EPOCH_SYNC_MIN_WINDOW: u64 = 300;

/// The epochs requested from each peer and not answered yet.
///
/// Without a limit for each peer, the slow ones end up with most of the
/// requests in flight: a peer holds a request for as long as it takes to
/// answer, however rarely it is chosen.
pub struct EpochWindow {
    in_flight: HashMap<NodeId, u64>,
    max_per_peer: u64,
}

impl EpochWindow {
    /// `in_flight` has every connected peer, those without requests too.
    pub fn new(in_flight: HashMap<NodeId, u64>) -> Self {
        let peers = cmp::max(in_flight.len() as u64, 1);
        EpochWindow {
            in_flight,
            max_per_peer: cmp::max(
                EPOCH_SYNC_MAX_INFLIGHT_PER_PEER,
                EPOCH_SYNC_MIN_WINDOW / peers,
            ),
        }
    }

    /// The peers without room for one more batch.
    pub fn full_peers(&self) -> impl Iterator<Item = &NodeId> {
        self.in_flight
            .iter()
            .filter(move |(_, n)| {
                **n + EPOCH_SYNC_BATCH_SIZE > self.max_per_peer
            })
            .map(|(peer, _)| peer)
    }

    pub fn on_requested(&mut self, peer: NodeId, epochs: u64) {
        *self.in_flight.entry(peer).or_default() += epochs;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn peers(n: u64) -> HashMap<NodeId, u64> {
        (0..n).map(|i| (NodeId::from_low_u64_be(i), 0)).collect()
    }

    fn room(window: &mut EpochWindow, peer: NodeId) -> u64 {
        let mut epochs = 0;
        while !window.full_peers().any(|p| *p == peer) {
            window.on_requested(peer, EPOCH_SYNC_BATCH_SIZE);
            epochs += EPOCH_SYNC_BATCH_SIZE;
        }
        epochs
    }

    #[test]
    fn a_slow_peer_fills_its_own_share_only() {
        let slow = NodeId::from_low_u64_be(0);
        let mut window = EpochWindow::new(peers(10));
        assert_eq!(room(&mut window, slow), EPOCH_SYNC_MAX_INFLIGHT_PER_PEER);
        assert_eq!(window.full_peers().collect::<Vec<_>>(), vec![&slow]);
    }

    #[test]
    fn few_peers_have_larger_shares() {
        for (n, share) in [(1, 300), (2, 150), (3, 120), (20, 120)] {
            let mut window = EpochWindow::new(peers(n));
            let peer = NodeId::from_low_u64_be(0);
            assert_eq!(room(&mut window, peer), share, "{} peers", n);
        }
    }

    #[test]
    fn what_is_in_flight_already_counts() {
        let mut in_flight = peers(10);
        let peer = NodeId::from_low_u64_be(3);
        in_flight.insert(peer, 100);
        let window = EpochWindow::new(in_flight);
        assert_eq!(window.full_peers().collect::<Vec<_>>(), vec![&peer]);
    }
}
