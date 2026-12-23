#!/usr/bin/env python3
"""Build a local chain for the replay self test and keep its data directory.

One archive node in test mode mines a linear chain of `--epochs` epochs, with a
side block referenced every few epochs so that some epochs hold two blocks.
The blocks carry transfers to a pool of plain accounts, mapping writes,
overwrites and deletions on random slots, and cross space transfers into
eSpace accounts, so that state keys are created, changed and removed in every
snapshot period.

Run it with `--nocleanup --tmpdir <dir>`; `run_selftest.sh` then extracts the
chain with cfx-replay-data-extractor and replays it with cfx-replay-exec.
"""

import os
import random
import sys

import eth_utils

TESTS_DIR = os.path.join(
    os.path.dirname(os.path.realpath(__file__)), "..", "..", "..", "tests")
sys.path.insert(1, TESTS_DIR)

from conflux.config import default_config
from conflux.rpc import RpcClient
from conflux.utils import sha3 as keccak
from test_framework.test_framework import ConfluxTestFramework
from test_framework.util import assert_equal, wait_until

DEFERRED_STATE_EPOCH_COUNT = 5
CROSS_SPACE_CALL = "0x0888000000000000000000000000000000000006"
TRANSFER_EVM_SELECTOR = "da8d5daf"
MAPPING_PATH = os.path.join(TESTS_DIR, "contracts", "mapping_bytecode.dat")


def selector(signature):
    return eth_utils.encode_hex(keccak(signature.encode()))[2:10]


def abi_address(addr):
    return addr.replace("0x", "").rjust(64, "0")


def abi_bytes20(addr):
    return addr.replace("0x", "").ljust(64, "0")


def abi_uint(value):
    return hex(value)[2:].rjust(64, "0")


def pool_address(prefix, i):
    return "0x" + prefix + hex(i)[2:].rjust(38, "0")


class ReplayChain(ConfluxTestFramework):
    def set_test_params(self):
        self.num_nodes = 1
        self.conf_parameters["evm_transaction_block_ratio"] = "1"

    def add_options(self, parser):
        parser.add_argument("--epochs", dest="epochs", default=3000, type=int)
        parser.add_argument("--seed", dest="seed", default=1, type=int)
        parser.add_argument(
            "--snapshot-epochs", dest="snapshot_epochs", default=20, type=int)
        parser.add_argument(
            "--era-epochs", dest="era_epochs", default=200, type=int)
        parser.add_argument(
            "--accounts", dest="accounts", default=3000, type=int,
            help="size of each address pool the transactions draw from")

    def after_options_parsed(self):
        super().after_options_parsed()
        self.conf_parameters["dev_snapshot_epoch_count"] = str(
            self.options.snapshot_epochs)
        self.conf_parameters["era_epoch_count"] = str(self.options.era_epochs)

    def setup_network(self):
        self.add_nodes(self.num_nodes)
        self.start_node(0, ["--archive"])
        self.nodes[0].wait_for_phase(["NormalSyncPhase"])
        self.rpc = RpcClient(self.nodes[0])

    def next_nonce(self):
        nonce = self.nonce
        self.nonce += 1
        return nonce

    def contract_tx(self, receiver, data_hex, value=0):
        return self.rpc.new_contract_tx(
            receiver=receiver, data_hex=data_hex, priv_key=self.priv_key,
            nonce=self.next_nonce(), gas=1000000, value=value,
            storage_limit=20000, epoch_height=0)

    def transfer_tx(self, receiver, value):
        return self.rpc.new_tx(
            receiver=receiver, priv_key=self.priv_key,
            nonce=self.next_nonce(), value=value, epoch_height=0)

    def mine(self, txs=(), referees=()):
        block = self.rpc.generate_custom_block(
            self.chain[-1], list(referees), list(txs))
        self.chain.append(block)
        return block

    def run_test(self):
        rng = random.Random(self.options.seed)
        self.priv_key = default_config["GENESIS_PRI_KEY"]
        self.nonce = 0
        self.chain = [self.nodes[0].cfx_getBestBlockHash()]

        deploy = self.contract_tx("", open(MAPPING_PATH).read().strip()
                                  + abi_uint(1))
        self.mine([deploy])
        for _ in range(DEFERRED_STATE_EPOCH_COUNT + 1):
            self.mine()
        receipt = self.rpc.get_transaction_receipt(deploy.hash_hex())
        assert_equal(int(receipt["outcomeStatus"], 0), 0)
        mapping = receipt["contractCreated"]
        setters = [selector("set0(address)"), selector("set1(address)"),
                   selector("set2(address)")]

        n = self.options.accounts
        side = None
        while len(self.chain) <= self.options.epochs:
            txs = []
            for _ in range(rng.randint(0, 4)):
                txs.append(self.transfer_tx(
                    pool_address("15", rng.randrange(n)),
                    rng.randint(1, 10**15)))
            for _ in range(rng.randint(0, 4)):
                ward = pool_address("10", rng.randrange(n))
                txs.append(self.contract_tx(
                    mapping, "0x" + rng.choice(setters) + abi_address(ward)))
            if rng.random() < 0.3:
                evm = pool_address("20", rng.randrange(n))
                txs.append(self.contract_tx(
                    CROSS_SPACE_CALL,
                    "0x" + TRANSFER_EVM_SELECTOR + abi_bytes20(evm),
                    value=10**15))
            referees = []
            if side is not None:
                referees.append(side)
                side = None
            self.mine(txs, referees)
            if len(self.chain) % 7 == 0:
                # A child of the grandparent of the block just mined, which
                # the next pivot block references, so that the next epoch
                # holds two blocks. Its subtree is lighter than the pivot
                # one, so it never takes over the pivot chain.
                side = self.rpc.generate_custom_block(
                    self.chain[-3], [], [])
            if len(self.chain) % 500 == 0:
                self.log.info("mined %d epochs, nonce %d",
                              len(self.chain) - 1, self.nonce)

        for _ in range(DEFERRED_STATE_EPOCH_COUNT + 1):
            self.mine()
        last = len(self.chain) - 1
        # Every block mined above extends the pivot chain; a block judged
        # invalid would leave the chain shorter than what was mined.
        assert_equal(self.rpc.epoch_number("latest_mined"), last)
        wait_until(
            lambda: self.rpc.epoch_number("latest_state") >= last
            - DEFERRED_STATE_EPOCH_COUNT, timeout=600)
        executed = self.rpc.epoch_number("latest_state")
        assert executed >= last - DEFERRED_STATE_EPOCH_COUNT, executed
        self.log.info("chain of %d epochs, %d transactions, executed to %d",
                      last, self.nonce, executed)
        failed = 0
        for height in range(1, executed + 1, 97):
            block = self.rpc.block_by_epoch(height, include_txs=True)
            for tx in block["transactions"]:
                r = self.rpc.get_transaction_receipt(tx["hash"])
                if r is not None and int(r["outcomeStatus"], 0) != 0:
                    failed += 1
        self.log.info("sampled receipts with a failed outcome: %d", failed)


if __name__ == "__main__":
    ReplayChain().main()
