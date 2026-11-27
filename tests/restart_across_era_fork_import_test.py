#!/usr/bin/env python3
"""A node whose historical states are on a fork the network left imports the
state of the new stable checkpoint on top of the common ancestor.

Two miners share a chain up to FORK_HEIGHT, then are cut apart. The node
follows the first miner, which mines enough for the node to move states above
the fork into its historical part: with the network cut, PoS cannot commit,
so state maintenance goes by the PoW confirmation. Its stable checkpoint stays
at or below the fork, since consensus never goes back below it. The node then
stops and restarts connected to the second miner only, whose chain is longer
by far.

The import first asks for the snapshot on top of the node's historical tip,
which the node finds is not an ancestor of the snapshot. It truncates its
history to the highest state the two chains share and asks again on top of
that. The node ends up with the balances of the second miner's chain, and
nothing written on the first miner's chain above the fork.

Both the archive node and the node of the default type do this.
"""
import os
import re
import sys

USE_LVMT = os.environ.get("USE_LVMT_STORAGE", "").lower() in ("1", "true", "yes")

if not USE_LVMT and "--print-test-params" not in sys.argv:
    # The base of an import and the truncation exist only with LVMT.
    print("Skipping restart_across_era_fork_import_test under MPT", flush=True)
    sys.exit(0)

sys.path.insert(1, os.path.dirname(sys.path[0]))

from conflux.rpc import RpcClient
from test_framework.test_framework import ConfluxTestFramework
from test_framework.util import (
    assert_equal,
    connect_nodes,
    disconnect_nodes,
    sync_blocks,
    wait_until,
)

ERA_EPOCH_COUNT = 100
FORK_HEIGHT = 350
EPOCHS_AFTER_FORK_FIRST = 100
EPOCHS_AFTER_FORK_SECOND = 9 * ERA_EPOCH_COUNT

FIRST_MINER = 0
SECOND_MINER = 1
ARCHIVE = 2
DEFAULT_TYPE = 3
FOLLOWERS = (ARCHIVE, DEFAULT_TYPE)

IMPORT_CHOICE_MARKER = "catch up by Import"
IMPORTED_MARKER = "LVMT snapshot of"
FORK_RE = re.compile(r"the local LVMT history forks from the network above height (\d+) \(historical tip at (\d+)\)")
CANDIDATE_RE = re.compile(
    r"start to sync state, snapshot_to_sync = LvmtSync \{[^}]*base: (?:None|Some\(\(0x[0-9a-f]+, (\d+)\)\))")


class RestartAcrossEraForkImportTest(ConfluxTestFramework):
    def set_test_params(self):
        self.num_nodes = 4
        self.conf_parameters = {
            "era_epoch_count": str(ERA_EPOCH_COUNT),
            "dev_snapshot_epoch_count": "25",
            "adaptive_weight_beta": "1",
            "timer_chain_block_difficulty_ratio": "2",
            "timer_chain_beta": "6",
            "anticone_penalty_ratio": "5",
            "dev_allow_phase_change_without_peer": "false",
            "cip1559_transition_height": "10000",
            "lvmt_pending_retention_commits": "20",
        }

    def setup_network(self):
        self.add_nodes(self.num_nodes)
        self.start_node(FIRST_MINER, phase_to_wait=None)
        self.start_node(SECOND_MINER, phase_to_wait=None)
        self.start_node(ARCHIVE, ["--archive"], phase_to_wait=None)
        self.start_node(DEFAULT_TYPE, phase_to_wait=None)
        for i in (SECOND_MINER,) + FOLLOWERS:
            connect_nodes(self.nodes, FIRST_MINER, i)
        for i in range(self.num_nodes):
            self.nodes[i].wait_for_recovery(["NormalSyncPhase"], 30)

    def _log_offset(self, index):
        return os.path.getsize(os.path.join(self.nodes[index].datadir, "conflux.log"))

    def _read_log(self, index, offset):
        with open(os.path.join(self.nodes[index].datadir, "conflux.log"),
                  encoding="utf8", errors="replace") as f:
            f.seek(offset)
            return f.read()

    def _send(self, miner, receivers):
        nonce = miner.get_nonce(miner.GENESIS_ADDR)
        for i, addr in enumerate(receivers):
            miner.send_tx(miner.new_tx(receiver=addr, nonce=nonce + i, value=10 ** 18))
        # Empty blocks do not pack transactions.
        miner.generate_block(len(receivers))

    def _mine(self, miner, count):
        while count > 0:
            n = min(50, count)
            miner.generate_empty_blocks(n)
            count -= n

    def run_test(self):
        first = RpcClient(self.nodes[FIRST_MINER])
        second = RpcClient(self.nodes[SECOND_MINER])

        common_receivers = [first.rand_addr() for _ in range(2)]
        self._send(first, common_receivers)
        self._mine(first, FORK_HEIGHT - first.epoch_number())
        sync_blocks(self.nodes)
        fork_height = first.epoch_number()
        self.log.info("chains share epochs up to %d", fork_height)

        disconnect_nodes(self.nodes, FIRST_MINER, SECOND_MINER)

        # Written on the first miner's chain only.
        first_receivers = [first.rand_addr() for _ in range(2)]
        self._send(first, first_receivers)
        self._mine(first, EPOCHS_AFTER_FORK_FIRST)
        sync_blocks([self.nodes[i] for i in (FIRST_MINER,) + FOLLOWERS])
        first_tip = first.epoch_number()
        for i in FOLLOWERS:
            client = RpcClient(self.nodes[i])
            wait_until(lambda: client.epoch_number("latest_state") >= first_tip - 10)
            checkpoint = client.epoch_number("latest_checkpoint")
            assert checkpoint <= fork_height, \
                "node {}: stable checkpoint {} above the fork".format(i, checkpoint)
        for i in FOLLOWERS + (FIRST_MINER,):
            self.stop_node(i)

        # Written on the second miner's chain only.
        second_receivers = [second.rand_addr() for _ in range(2)]
        self._send(second, second_receivers)
        self._mine(second, EPOCHS_AFTER_FORK_SECOND)
        self.log.info("second miner: best epoch %d, checkpoint %d",
                      second.epoch_number(), second.epoch_number("latest_checkpoint"))

        offsets = {}
        for i in FOLLOWERS:
            offsets[i] = self._log_offset(i)
            self.start_node(i, phase_to_wait=None)
            connect_nodes(self.nodes, SECOND_MINER, i)
        for i in FOLLOWERS:
            self.nodes[i].wait_for_recovery(["NormalSyncPhase"], 300)
        # The followers keep the first miner's blocks above the fork as well,
        # so only the tips are compared.
        sync_blocks([self.nodes[i] for i in (SECOND_MINER,) + FOLLOWERS],
                    sync_count=False, timeout=120)

        tip_state = second.epoch_number("latest_state")
        for i in FOLLOWERS:
            client = RpcClient(self.nodes[i])
            wait_until(lambda: client.epoch_number("latest_state") >= tip_state, timeout=120)
            for addr in common_receivers + first_receivers + second_receivers:
                assert_equal(client.get_balance(addr, hex(tip_state)),
                             second.get_balance(addr, hex(tip_state)))
            for addr in first_receivers:
                assert_equal(client.get_balance(addr, hex(tip_state)), 0)

        for i in FOLLOWERS:
            log_text = self._read_log(i, offsets[i])
            assert IMPORT_CHOICE_MARKER in log_text, \
                "node {} did not choose to import".format(i)
            fork = FORK_RE.search(log_text)
            assert fork, "node {} did not find its history on a fork".format(i)
            ancestor, old_tip = int(fork.group(1)), int(fork.group(2))
            self.log.info("node %d: historical tip %d, truncated to %d", i, old_tip, ancestor)
            assert old_tip > fork_height, \
                "node {}: historical tip {} is not above the fork".format(i, old_tip)
            assert ancestor <= fork_height, \
                "node {}: truncated to {}, above the fork".format(i, ancestor)
            bases = [m.group(1) for m in CANDIDATE_RE.finditer(log_text)]
            self.log.info("node %d: candidate bases %s", i, bases)
            assert_equal(bases[0], str(old_tip))
            assert str(ancestor) in bases, \
                "node {} did not ask again on top of {}".format(i, ancestor)
            assert IMPORTED_MARKER in log_text, \
                "node {} did not finish the import".format(i)


if __name__ == "__main__":
    RestartAcrossEraForkImportTest().main()
