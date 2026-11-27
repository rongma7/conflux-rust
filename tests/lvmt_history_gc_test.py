#!/usr/bin/env python3
"""Under LVMT the historical part is collected below the stable checkpoint
minus an era, as the MPT engine keeps states down to its era genesis.

A node mines several eras with a short pending window, so that states reach
the historical part. Afterwards the states far below the stable checkpoint are
no longer readable, the recent ones are, and the node restarts from its data
directory although its genesis state is gone.
"""
import os
import sys

USE_LVMT = os.environ.get("USE_LVMT_STORAGE", "").lower() in ("1", "true", "yes")

if not USE_LVMT and "--print-test-params" not in sys.argv:
    print("Skipping lvmt_history_gc_test under MPT", flush=True)
    sys.exit(0)

sys.path.insert(1, os.path.dirname(sys.path[0]))

from conflux.rpc import RpcClient
from test_framework.simple_rpc_proxy import ReceivedErrorResponseError
from test_framework.test_framework import ConfluxTestFramework
from test_framework.util import assert_equal, wait_until

ERA_EPOCH_COUNT = 100
GC_MARKER = "LVMT historical GC"


class LvmtHistoryGcTest(ConfluxTestFramework):
    def set_test_params(self):
        self.num_nodes = 1
        self.conf_parameters = {
            "era_epoch_count": str(ERA_EPOCH_COUNT),
            "dev_snapshot_epoch_count": str(ERA_EPOCH_COUNT // 2),
            "timer_chain_beta": "20",
            "timer_chain_block_difficulty_ratio": "3",
            "lvmt_pending_retention_commits": "20",
        }

    def setup_network(self):
        self.setup_nodes()

    def _readable(self, client, epoch):
        try:
            client.get_balance(client.GENESIS_ADDR, client.EPOCH_NUM(epoch))
            return True
        except ReceivedErrorResponseError as e:
            assert "does not exist" in e.response.message, e.response.message
            return False

    def run_test(self):
        client = RpcClient(self.nodes[0])
        for _ in range(10):
            client.generate_empty_blocks(ERA_EPOCH_COUNT)
        checkpoint = client.epoch_number("latest_checkpoint")
        self.log.info("best epoch %d, checkpoint %d", client.epoch_number(), checkpoint)
        assert checkpoint > ERA_EPOCH_COUNT, "the stable checkpoint did not move far enough"

        log_path = os.path.join(self.nodes[0].datadir, "conflux.log")

        def collected_low_states():
            return not self._readable(client, 1)

        wait_until(collected_low_states, timeout=60)
        with open(log_path, encoding="utf8", errors="replace") as f:
            gc_lines = [line for line in f if "LVMT notify_state_confirmed" in line
                        and "first_available_state_height" in line]
        self.log.info("last maintenance: %s", gc_lines[-1].strip() if gc_lines else None)

        latest = client.epoch_number("latest_state")
        balance = client.get_balance(client.GENESIS_ADDR, client.EPOCH_NUM(latest))
        # The pending window and the era below the stable checkpoint stay.
        assert self._readable(client, latest - 10), "a recent state was collected"

        # The genesis state is gone; the node still starts and reads the same.
        self.stop_node(0)
        self.start_node(0)
        client = RpcClient(self.nodes[0])
        wait_until(lambda: client.epoch_number("latest_state") >= latest, timeout=60)
        assert_equal(client.get_balance(client.GENESIS_ADDR, client.EPOCH_NUM(latest)), balance)
        assert not self._readable(client, 1)
        client.generate_empty_blocks(10)
        wait_until(lambda: client.epoch_number("latest_state") >= latest + 5, timeout=60)


if __name__ == "__main__":
    LvmtHistoryGcTest().main()
