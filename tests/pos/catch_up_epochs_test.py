#!/usr/bin/env python3
"""A node which missed many PoS epochs catches up, prefetching their blocks."""

# allow imports from parent directory
# source: https://stackoverflow.com/a/11158224
import os
import re
import sys

sys.path.insert(1, os.path.join(sys.path[0], '..'))

from conflux.rpc import RpcClient
from conflux.utils import int_to_hex
from test_framework.test_framework import DefaultConfluxTestFramework
from test_framework.util import *

ROUND_PER_TERM = 10
MISSED_EPOCHS = 8


class PosCatchUpEpochsTest(DefaultConfluxTestFramework):
    def set_test_params(self):
        self.num_nodes = 4
        self.conf_parameters["vrf_proposal_threshold"] = '"{}"'.format(int_to_hex(int(2 ** 256 - 1)))
        self.conf_parameters["pos_pivot_decision_defer_epoch_count"] = '120'
        self.conf_parameters["pos_round_per_term"] = str(ROUND_PER_TERM)
        self.pos_parameters["round_time_ms"] = 1000

    def epoch(self, client):
        return int(client.pos_status()["epoch"], 0)

    def prefetched_blocks(self, index):
        """The number of prefetched blocks for each epoch, from the PoS log."""
        path = os.path.join(self.nodes[index].datadir, "pos.log")
        with open(path, errors="replace") as log:
            return [
                int(m.group(1))
                for m in re.finditer(r'Sync to the end of the epoch.*?"prefetched_blocks":(\d+)', log.read())
            ]

    def run_test(self):
        client = RpcClient(self.nodes[0])
        late = self.num_nodes - 1
        wait_until(lambda: client.pos_status()["latestCommitted"] is not None)
        self.stop_node(late)
        missed_from = self.epoch(client)
        already_logged = len(self.prefetched_blocks(late))

        target = missed_from + MISSED_EPOCHS
        wait_until(lambda: self.epoch(client) >= target, timeout=300)

        self.start_node(late)
        for i in range(late):
            connect_nodes(self.nodes, late, i)
        late_client = RpcClient(self.nodes[late])
        wait_until(lambda: self.epoch(late_client) >= target, timeout=120)

        prefetched = self.prefetched_blocks(late)[already_logged:]
        self.log.info("prefetched blocks of each epoch: %s", prefetched)
        assert_greater_than(sum(1 for n in prefetched if n >= ROUND_PER_TERM), MISSED_EPOCHS // 2)

        # Every block of the missed epochs is the one the other nodes have.
        last_view = int(late_client.pos_status()["latestCommitted"], 0)
        assert_greater_than(last_view, (MISSED_EPOCHS - 1) * ROUND_PER_TERM)
        for view in range(1, last_view + 1):
            late_block, block = late_client.pos_get_block(view), client.pos_get_block(view)
            # The signatures for the last block of an epoch are not in any block, so a node
            # catching up does not have them.
            if late_block["signatures"] == []:
                next_block = client.pos_get_block(view + 1)
                assert next_block is None or next_block["epoch"] != block["epoch"]
                del late_block["signatures"], block["signatures"]
            assert_equal(late_block, block)


if __name__ == '__main__':
    PosCatchUpEpochsTest().main()
