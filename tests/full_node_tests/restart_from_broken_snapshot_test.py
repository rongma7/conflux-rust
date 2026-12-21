#!/usr/bin/env python3
"""Restart after a crash: a node killed with SIGKILL mid run comes back up,
replays from the recomputation start consensus proposes, and every epoch
it executed has to agree with the node that never went down.

The former state engine's broken snapshot recovery (the isolated MPT table,
its per commit recovery flag and the log lines checked for it) went away
with that engine; the crash and the end to end comparison stay.
"""

import os
import random
import sys

sys.path.insert(1, os.path.dirname(sys.path[0]))

from test_framework.test_framework import ConfluxTestFramework
from test_framework.util import sync_blocks, connect_sample_nodes, assert_equal
from conflux.rpc import RpcClient


SNAPSHOT_EPOCH_COUNT = 100
ERA_EPOCH_COUNT = 500

# The recomputation start consensus proposes on the restart, pinned below
# the newest snapshot.
FORCE_RECOMPUTE_HEIGHT = 950

NUM_BLOCKS = 1400

# Executed info is compared from this height up: the era anchor below the
# proposed start plus two periods, where the former engine re-anchored the
# replay.
CHECK_START = (
    (FORCE_RECOMPUTE_HEIGHT - SNAPSHOT_EPOCH_COUNT - 1)
    // ERA_EPOCH_COUNT
    * ERA_EPOCH_COUNT
    + 2 * SNAPSHOT_EPOCH_COUNT
)


class RestartFromBrokenSnapshotTest(ConfluxTestFramework):
    def set_test_params(self):
        self.num_nodes = 2
        self.conf_parameters = {
            "dev_snapshot_epoch_count": str(SNAPSHOT_EPOCH_COUNT),
            "era_epoch_count": str(ERA_EPOCH_COUNT),
            "adaptive_weight_beta": "1",
            "timer_chain_block_difficulty_ratio": "2",
            "timer_chain_beta": "6",
            "anticone_penalty_ratio": "5",
            "chunk_size_byte": "1000",
            "dev_allow_phase_change_without_peer": "false",
            # Disable pos reference because pow blocks are generated too fast.
            "pos_reference_enable_height": "10000",
            "cip1559_transition_height": "10000",
            # Keep every snapshot for the length of this test, so that the
            # inputs of the handshake do not depend on where the confirmation
            # meter happens to be.
            "additional_maintained_snapshot_count": "20",
            # Consensus policy, applied before the handshake: it pins the
            # proposed recomputation start below the newest snapshot.
            "force_recompute_height_during_construct_pivot": str(
                FORCE_RECOMPUTE_HEIGHT
            ),
        }

    def setup_network(self):
        self.add_nodes(self.num_nodes)
        for i in range(self.num_nodes):
            self.start_node(i, phase_to_wait=None)
        connect_sample_nodes(self.nodes, self.log, latency_max=1)
        for i in range(self.num_nodes):
            self.nodes[i].wait_for_recovery(["NormalSyncPhase"], 10)

    def _generate_txs(self, peer, num):
        client = RpcClient(self.nodes[peer])
        txs = []
        for _ in range(num):
            addr = client.rand_addr()
            tx = client.new_tx(
                receiver=addr,
                nonce=self.genesis_nonce,
                value=21000,
                gas=client.DEFAULT_TX_GAS,
                data=b"",
            )
            self.genesis_nonce += 1
            txs.append(tx)
        return txs

    def run_test(self):
        client0 = RpcClient(self.nodes[0])
        node_index = 1
        client1 = RpcClient(self.nodes[node_index])

        self.genesis_nonce = client0.get_nonce(client0.GENESIS_ADDR)
        block_hashes = []
        for _ in range(NUM_BLOCKS):
            txs = self._generate_txs(0, random.randint(1, 2))
            block_hashes.append(client0.generate_block_with_fake_txs(txs))
        sync_blocks(self.nodes)
        tip_height = client0.epoch_number()
        self.log.info("all nodes synced, tip height %d", tip_height)
        assert_equal(client1.epoch_number(), tip_height)

        self.stop_node(node_index, kill=True)
        self.nodes[node_index].wait_until_stopped()
        self.start_node(node_index, phase_to_wait=None)
        self.nodes[node_index].wait_for_phase(["NormalSyncPhase"], wait_time=240)
        self.log.info("node %d back in NormalSyncPhase", node_index)
        self._check_executed_info(client0, client1, node_index, block_hashes)

    def _check_executed_info(self, client0, client1, node_index, block_hashes):
        # End to end: the replayed states have to agree with the archive node.
        sync_blocks(self.nodes, timeout=120)
        assert_equal(client1.epoch_number(), client0.epoch_number())
        # `CHECK_START` is a height, and `block_hashes[i]` is the block of
        # epoch i + 1, so that height sits at index `CHECK_START - 1`.
        for block_hash in block_hashes[CHECK_START - 1:-8]:
            executed1 = self.nodes[node_index].test_getExecutedInfo(block_hash)
            executed0 = self.nodes[0].test_getExecutedInfo(block_hash)
            assert_equal(executed1, executed0)
        self.log.info("executed info matches the archive node")


if __name__ == "__main__":
    RestartFromBrokenSnapshotTest().main()
