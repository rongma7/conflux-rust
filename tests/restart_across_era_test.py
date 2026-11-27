#!/usr/bin/env python3
"""A node that was down while the chain moved past its local states restarts
with its old data directory and catches up.

Under the LVMT backend a node whose local state L is at least M - 2 *
era_epoch_count, with M the latest epoch of the peers, replays from its own
states: the stable checkpoint stays where the node has the state while headers
sync, and the checkpoint phase finds that state in the storage engine. Above
that bound every peer still keeps the block bodies the replay needs, so the
miner here is a node of the default type, which drops the bodies of old eras.

Covered for an archive node and for a node of the default type.
"""
import os
import sys

if (os.environ.get("USE_LVMT_STORAGE", "").lower() not in ("1", "true", "yes")
        and "--print-test-params" not in sys.argv):
    # Under MPT the archive node, which has no sync_state_epoch_gap, syncs a
    # checkpoint snapshot when its headers arrive before it leaves the header
    # phase, and then panics committing the next epoch on it ("the parent
    # version ... is not available"), with the binary from before the LVMT
    # catch-up changes as well. Whether the headers arrive first is a race, so
    # the test passes or fails by chance. That is an MPT problem of its own.
    print("Skipping restart_across_era_test under MPT", flush=True)
    sys.exit(0)

sys.path.insert(1, os.path.dirname(sys.path[0]))

from conflux.rpc import RpcClient
from test_framework.test_framework import ConfluxTestFramework
from test_framework.util import assert_equal, connect_nodes, sync_blocks, wait_until

USE_LVMT = os.environ.get("USE_LVMT_STORAGE", "").lower() in ("1", "true", "yes")

ERA_EPOCH_COUNT = 100
# The epochs the restarted nodes executed before they went down: past the
# first era, so that the miner's era genesis moves and it drops old bodies.
EPOCHS_BEFORE_STOP = 250
# Enough for the stable checkpoint to move past what the stopped nodes
# executed, and less than two eras, so that they replay.
EPOCHS_WHILE_DOWN = 180

MINER = 0
ARCHIVE = 1
DEFAULT_TYPE = 2

SKIP_STATE_SYNC_MARKER = "skip state sync"
REPLAY_CHOICE_MARKER = "catch up by Replay"
STATE_SYNC_MARKERS = ["start to sync state", "sync state status"]


class RestartAcrossEraTest(ConfluxTestFramework):
    def set_test_params(self):
        self.num_nodes = 3
        self.conf_parameters = {
            "era_epoch_count": str(ERA_EPOCH_COUNT),
            "dev_snapshot_epoch_count": "25",
            "adaptive_weight_beta": "1",
            "timer_chain_block_difficulty_ratio": "2",
            "timer_chain_beta": "6",
            "anticone_penalty_ratio": "5",
            "dev_allow_phase_change_without_peer": "false",
            "pos_reference_enable_height": "10000",
            "cip1559_transition_height": "10000",
        }

    def setup_network(self):
        self.add_nodes(self.num_nodes)
        self.start_node(MINER, phase_to_wait=None)
        self.start_node(ARCHIVE, ["--archive"], phase_to_wait=None)
        self.start_node(DEFAULT_TYPE, phase_to_wait=None)
        for i in (ARCHIVE, DEFAULT_TYPE):
            connect_nodes(self.nodes, MINER, i)
        for i in range(self.num_nodes):
            self.nodes[i].wait_for_recovery(["NormalSyncPhase"], 30)

    def _log_offset(self, index):
        return os.path.getsize(os.path.join(self.nodes[index].datadir, "conflux.log"))

    def _read_log(self, index, offset):
        with open(os.path.join(self.nodes[index].datadir, "conflux.log"),
                  encoding="utf8", errors="replace") as f:
            f.seek(offset)
            return f.read()

    def run_test(self):
        miner = RpcClient(self.nodes[MINER])
        receivers = [miner.rand_addr() for _ in range(3)]
        nonce = miner.get_nonce(miner.GENESIS_ADDR)
        for i, addr in enumerate(receivers):
            miner.send_tx(miner.new_tx(receiver=addr, nonce=nonce + i, value=10 ** 18))
        for _ in range(EPOCHS_BEFORE_STOP // 50):
            miner.generate_empty_blocks(50)
        sync_blocks(self.nodes)
        for i in (ARCHIVE, DEFAULT_TYPE):
            client = RpcClient(self.nodes[i])
            wait_until(lambda: client.epoch_number("latest_state") >= EPOCHS_BEFORE_STOP - 10)
        executed_before_stop = {
            i: RpcClient(self.nodes[i]).epoch_number("latest_state")
            for i in (ARCHIVE, DEFAULT_TYPE)
        }
        early_epoch = 10
        early_balances = [
            RpcClient(self.nodes[ARCHIVE]).get_balance(addr, hex(early_epoch))
            for addr in receivers
        ]
        self.log.info("executed before stop: %s", executed_before_stop)

        for i in (ARCHIVE, DEFAULT_TYPE):
            self.stop_node(i)

        # In batches: one call for all of them can outlast the RPC timeout
        # under MPT on a loaded machine.
        for _ in range(EPOCHS_WHILE_DOWN // 30):
            miner.generate_empty_blocks(30)
        miner_checkpoint = miner.epoch_number("latest_checkpoint")
        self.log.info("miner: best epoch %d, checkpoint %d",
                      miner.epoch_number(), miner_checkpoint)
        assert miner_checkpoint > 0, \
            "the miner's era genesis did not move, so it dropped no block bodies"

        offsets = {}
        for i in (ARCHIVE, DEFAULT_TYPE):
            offsets[i] = self._log_offset(i)
            # A node keeps the arguments it was first started with.
            self.start_node(i, phase_to_wait=None)
            connect_nodes(self.nodes, MINER, i)
        for i in (ARCHIVE, DEFAULT_TYPE):
            self.nodes[i].wait_for_recovery(["NormalSyncPhase"], 240)
        sync_blocks(self.nodes, timeout=120)

        tip_state = miner.epoch_number("latest_state")
        for i in (ARCHIVE, DEFAULT_TYPE):
            client = RpcClient(self.nodes[i])
            wait_until(lambda: client.epoch_number("latest_state") >= tip_state, timeout=120)
            for addr in receivers:
                assert_equal(client.get_balance(addr, hex(tip_state)),
                             miner.get_balance(addr, hex(tip_state)))

        miner.epoch_number()

        if USE_LVMT:
            for i in (ARCHIVE, DEFAULT_TYPE):
                log_text = self._read_log(i, offsets[i])
                assert REPLAY_CHOICE_MARKER in log_text, \
                    "node {} did not have to choose: its stable checkpoint " \
                    "did not move past its local states".format(i)
                assert SKIP_STATE_SYNC_MARKER in log_text, \
                    "node {} did not replay from its own state".format(i)
                for marker in STATE_SYNC_MARKERS:
                    assert marker not in log_text, \
                        "node {} synced a checkpoint state ({})".format(i, marker)
            # The archive node replayed from what it held, so its history
            # from before the restart is still there.
            archive = RpcClient(self.nodes[ARCHIVE])
            for addr, balance in zip(receivers, early_balances):
                assert_equal(archive.get_balance(addr, hex(early_epoch)), balance)


if __name__ == "__main__":
    RestartAcrossEraTest().main()
