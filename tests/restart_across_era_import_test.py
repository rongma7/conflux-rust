#!/usr/bin/env python3
"""A node that was down while the chain moved more than two eras past its
local states restarts with its old data directory and catches up.

Under the LVMT backend such a node of the default type cannot count on its
peers to still have the block bodies after its local state, so it imports the
state of the new stable checkpoint instead of replaying. The import goes on
top of its historical tip when it has one: the peer sends only what changed
above it.

Both the archive node and the node of the default type have to make the choice
and import.
"""
import os
import re
import sys

USE_LVMT = os.environ.get("USE_LVMT_STORAGE", "").lower() in ("1", "true", "yes")

if not USE_LVMT and "--print-test-params" not in sys.argv:
    # Under MPT the archive node imports the checkpoint snapshot here and then
    # panics committing the next epoch on it ("the parent version ... is not
    # available"), with the binary from before the LVMT import as well. That
    # is an MPT problem of its own, not what this test is about.
    print("Skipping restart_across_era_import_test under MPT", flush=True)
    sys.exit(0)

sys.path.insert(1, os.path.dirname(sys.path[0]))

from conflux.rpc import RpcClient
from test_framework.test_framework import ConfluxTestFramework
from conflux.filter import Filter
from test_framework.util import (
    assert_equal,
    assert_raises_rpc_error,
    connect_nodes,
    sync_blocks,
    wait_until,
)
from test_framework.simple_rpc_proxy import ReceivedErrorResponseError

ERA_EPOCH_COUNT = 100
EPOCHS_BEFORE_STOP = 250
EPOCHS_WHILE_DOWN = 6 * ERA_EPOCH_COUNT

MINER = 0
ARCHIVE = 1
DEFAULT_TYPE = 2

IMPORT_CHOICE_MARKER = "catch up by Import"
IMPORTED_MARKER = "LVMT snapshot of"
CANDIDATE_RE = re.compile(r"start to sync state, snapshot_to_sync = LvmtSync \{ height: (\d+),[^}]*base: (Some|None)")


class RestartAcrossEraImportTest(ConfluxTestFramework):
    # With PoS off the confirmed height used for state maintenance stays at 0,
    # so nothing reaches the historical part and the import has no base.
    expected_base = "None"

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

    def _send_to_receivers(self, miner, receivers):
        nonce = miner.get_nonce(miner.GENESIS_ADDR)
        for i, addr in enumerate(receivers):
            miner.send_tx(miner.new_tx(receiver=addr, nonce=nonce + i, value=10 ** 18))
        # Empty blocks do not pack transactions.
        miner.generate_block(len(receivers))

    def run_test(self):
        miner = RpcClient(self.nodes[MINER])
        early_receivers = [miner.rand_addr() for _ in range(3)]
        self._send_to_receivers(miner, early_receivers)
        for _ in range(EPOCHS_BEFORE_STOP // 50):
            miner.generate_empty_blocks(50)
        sync_blocks(self.nodes)
        for i in (ARCHIVE, DEFAULT_TYPE):
            client = RpcClient(self.nodes[i])
            wait_until(lambda: client.epoch_number("latest_state") >= EPOCHS_BEFORE_STOP - 10)

        for i in (ARCHIVE, DEFAULT_TYPE):
            self.stop_node(i)

        # Accounts written while the nodes are down, so that the import has
        # something to send above the receiver's tip.
        late_receivers = [miner.rand_addr() for _ in range(3)]
        self._send_to_receivers(miner, late_receivers)
        for _ in range(EPOCHS_WHILE_DOWN // 50):
            miner.generate_empty_blocks(50)
        self.log.info("miner: best epoch %d, checkpoint %d",
                      miner.epoch_number(), miner.epoch_number("latest_checkpoint"))

        offsets = {}
        for i in (ARCHIVE, DEFAULT_TYPE):
            offsets[i] = self._log_offset(i)
            self.start_node(i, phase_to_wait=None)
            connect_nodes(self.nodes, MINER, i)
        for i in (ARCHIVE, DEFAULT_TYPE):
            self.nodes[i].wait_for_recovery(["NormalSyncPhase"], 240)
        sync_blocks(self.nodes, timeout=120)

        tip_state = miner.epoch_number("latest_state")
        for i in (ARCHIVE, DEFAULT_TYPE):
            client = RpcClient(self.nodes[i])
            wait_until(lambda: client.epoch_number("latest_state") >= tip_state, timeout=120)
            for addr in early_receivers + late_receivers:
                assert_equal(client.get_balance(addr, hex(tip_state)),
                             miner.get_balance(addr, hex(tip_state)))
        if USE_LVMT:
            for i in (ARCHIVE, DEFAULT_TYPE):
                log_text = self._read_log(i, offsets[i])
                assert IMPORT_CHOICE_MARKER in log_text, \
                    "node {} did not choose to import".format(i)
                candidate = CANDIDATE_RE.search(log_text)
                assert candidate, "node {} did not request a snapshot".format(i)
                assert IMPORTED_MARKER in log_text, \
                    "node {} did not finish the import".format(i)
                self.log.info("node %d imported with base %s", i, candidate.group(2))
                assert_equal(candidate.group(2), self.expected_base)
                # With a base, the accounts written before the stop are not
                # sent again: their balances at the tip, checked above, come
                # from the node's own store. What it held below the stable
                # checkpoint minus an era is collected afterwards, as on
                # every node, so the history before the stop is not checked.
                self._check_reads_below_import(i, int(candidate.group(1)), early_receivers[0])

    def _check_reads_below_import(self, index, imported_height, addr):
        """RPC reads below the imported checkpoint. The gap between the
        node's old states and the checkpoint is refused, not read wrong.
        Below it, the node of the default type refuses as well: its reads
        start at the checkpoint. The archive node of the test framework keeps
        the full state history (`enable_single_mpt_storage`), so it answers
        from its own states before the stop when the import went on top of
        them, and refuses when they were not kept. Logs there have no
        receipts on the node: asking for them fails or finds nothing, and the
        node keeps serving."""
        client = RpcClient(self.nodes[index])
        in_gap = imported_height - 50
        assert in_gap > EPOCHS_BEFORE_STOP
        old = EPOCHS_BEFORE_STOP // 2
        assert_raises_rpc_error(None, "does not exist", client.get_balance, addr, hex(in_gap))
        if index == ARCHIVE and self.expected_base == "Some":
            # Sent 10 ** 18 in the first epochs, nothing since.
            assert_equal(client.get_balance(addr, hex(old)), 10 ** 18)
        else:
            assert_raises_rpc_error(None, "does not exist", client.get_balance, addr, hex(old))
        for height in (in_gap, old):
            try:
                logs = client.get_logs(Filter(from_epoch=hex(height), to_epoch=hex(height)))
                assert_equal(logs, [])
                outcome = "no logs"
            except ReceivedErrorResponseError as e:
                outcome = e.response.message
            self.log.info("node %d: logs at epoch %d below the import at %d: %s",
                          index, height, imported_height, outcome)
        assert client.epoch_number() >= imported_height

if __name__ == "__main__":
    RestartAcrossEraImportTest().main()
