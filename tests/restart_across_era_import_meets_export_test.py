#!/usr/bin/env python3
"""A node that catches up by an import while it prepares a snapshot for a
peer: the store refuses the import until the preparation ends, and the node
asks again and catches up.

The store pauses in every preparation of a snapshot of a historical commit for
as long as `dev_lvmt_export_preparation_pause_ms` says, so the two meet. This
is the store's own refusal, unlike restart_across_era_import_refused_test.

- The server and the miner share a chain with PoS on, so that the stable
  checkpoint is a historical commit.
- A joiner with an empty data directory syncs from the server only and asks it
  for the snapshot of that checkpoint. The server is stopped while it prepares
  it, so the joiner keeps asking for it.
- The miner goes on alone for several eras.
- The server restarts connected to the joiner and the miner. It prepares the
  joiner's snapshot again, and has to import the miner's new checkpoint
  itself: the import is refused while the preparation pauses. The miner
  pauses shorter in its own preparation for the server, so the server asks
  to import only once it has started preparing for the joiner.
- The server ends up with the miner's balances, and the joiner imports the
  snapshot the server prepared for it.

The joiner's view of the chain stays where it was when it asked, several eras
behind the miner by then; whether it catches up from there is not checked.
"""
import os
import sys

USE_LVMT = os.environ.get("USE_LVMT_STORAGE", "").lower() in ("1", "true", "yes")

if not USE_LVMT and "--print-test-params" not in sys.argv:
    # The pauses and the refusal exist only with LVMT.
    print("Skipping restart_across_era_import_meets_export_test under MPT", flush=True)
    sys.exit(0)

sys.path.insert(1, os.path.dirname(sys.path[0]))

from conflux.rpc import RpcClient
from test_framework.test_framework import ConfluxTestFramework
from test_framework.util import (
    assert_equal,
    connect_nodes,
    sync_blocks,
    wait_until,
)

ERA_EPOCH_COUNT = 100
EPOCHS_BEFORE_JOIN = 450
EPOCHS_WHILE_DOWN = 6 * ERA_EPOCH_COUNT

SERVER_PAUSE_MS = 40000
MINER_PAUSE_MS = 15000

MINER = 0
SERVER = 1
JOINER = 2

PREPARING = "LVMT: preparing the snapshot of"
PREPARED_UNLOCKED = "prepared without the store's lock"
IMPORT_REFUSED = "a snapshot is being prepared for a peer, importing"
INJECTED = ("refusing the import as configured for tests",
            "refusing the truncation as configured for tests")
IMPORT_CHOICE_MARKER = "catch up by Import"
IMPORTED_MARKER = "LVMT snapshot of"


class RestartAcrossEraImportMeetsExportTest(ConfluxTestFramework):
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
            "cip1559_transition_height": "10000",
            "lvmt_pending_retention_commits": "20",
        }

    def setup_network(self):
        self.add_nodes(self.num_nodes)
        for i, pause in ((MINER, MINER_PAUSE_MS), (SERVER, SERVER_PAUSE_MS)):
            with open(os.path.join(self.nodes[i].datadir, "conflux.conf"), "a",
                      encoding="utf8") as f:
                f.write("dev_lvmt_export_preparation_pause_ms={}\n".format(pause))
        self.start_node(MINER, phase_to_wait=None)
        self.start_node(SERVER, ["--archive"], phase_to_wait=None)
        connect_nodes(self.nodes, MINER, SERVER)
        for i in (MINER, SERVER):
            self.nodes[i].wait_for_recovery(["NormalSyncPhase"], 30)

    def _log_path(self, index):
        return os.path.join(self.nodes[index].datadir, "conflux.log")

    def _log_offset(self, index):
        return os.path.getsize(self._log_path(index))

    def _read_log(self, index, offset):
        with open(self._log_path(index), encoding="utf8", errors="replace") as f:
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
        miner = RpcClient(self.nodes[MINER])
        server = RpcClient(self.nodes[SERVER])

        early_receivers = [miner.rand_addr() for _ in range(3)]
        self._send(miner, early_receivers)
        self._mine(miner, EPOCHS_BEFORE_JOIN)
        sync_blocks([self.nodes[MINER], self.nodes[SERVER]])
        tip = miner.epoch_number()
        wait_until(lambda: server.epoch_number("latest_state") >= tip - 10)
        self.log.info("server: best epoch %d, checkpoint %d",
                      server.epoch_number(), server.epoch_number("latest_checkpoint"))

        # The joiner learns the chain from the server only, and asks it for
        # the snapshot of the checkpoint. The server is stopped while it
        # prepares it.
        offset = self._log_offset(SERVER)
        self.start_node(JOINER, phase_to_wait=None)
        connect_nodes(self.nodes, SERVER, JOINER)
        wait_until(lambda: PREPARING in self._read_log(SERVER, offset), timeout=120)
        assert self._read_log(SERVER, offset).count(PREPARING) == 1
        self.log.info("server is preparing the joiner's snapshot, stopping it")
        self.stop_node(SERVER)

        late_receivers = [miner.rand_addr() for _ in range(3)]
        self._send(miner, late_receivers)
        self._mine(miner, EPOCHS_WHILE_DOWN)
        self.log.info("miner: best epoch %d, checkpoint %d",
                      miner.epoch_number(), miner.epoch_number("latest_checkpoint"))

        offsets = {i: self._log_offset(i) for i in (SERVER, JOINER)}
        # Started again with the arguments of the first start.
        self.start_node(SERVER, phase_to_wait=None)
        # The joiner is connected once the server asks the miner for its
        # snapshot: the miner pauses MINER_PAUSE_MS before it is ready, and
        # the joiner asks the server again meanwhile, so the server starts
        # preparing before it tries to import.
        connect_nodes(self.nodes, MINER, SERVER)
        self.nodes[SERVER].wait_for_phase(["CatchUpCheckpointPhase"], wait_time=120)
        connect_nodes(self.nodes, SERVER, JOINER)
        self.nodes[SERVER].wait_for_recovery(["NormalSyncPhase"], 300)
        sync_blocks([self.nodes[MINER], self.nodes[SERVER]], timeout=180)
        tip_state = miner.epoch_number("latest_state")
        wait_until(lambda: server.epoch_number("latest_state") >= tip_state, timeout=180)
        for addr in early_receivers + late_receivers:
            assert_equal(server.get_balance(addr, hex(tip_state)),
                         miner.get_balance(addr, hex(tip_state)))
        wait_until(lambda: IMPORTED_MARKER in self._read_log(JOINER, offsets[JOINER]),
                   timeout=180)

        server_log = self._read_log(SERVER, offsets[SERVER])
        joiner_log = self._read_log(JOINER, offsets[JOINER])
        assert not any(m in server_log for m in INJECTED), "a refusal was injected"
        assert PREPARED_UNLOCKED in server_log, \
            "the server did not prepare a historical snapshot"
        assert IMPORT_CHOICE_MARKER in server_log, "the server did not choose to import"
        refusals = server_log.count(IMPORT_REFUSED)
        self.log.info("server: import refused %d times", refusals)
        assert refusals >= 1, "the server's import never met its preparation"
        assert IMPORTED_MARKER in server_log, "the server did not finish the import"
        assert IMPORTED_MARKER in joiner_log, "the joiner did not import"
        # Asked for again at most every LVMT_REFUSED_RETRY_DELAY (30 s) while
        # the server pauses SERVER_PAUSE_MS in its preparation.
        assert refusals <= SERVER_PAUSE_MS // 30000 + 2, \
            "the server asked again {} times".format(refusals)


if __name__ == "__main__":
    RestartAcrossEraImportMeetsExportTest().main()
