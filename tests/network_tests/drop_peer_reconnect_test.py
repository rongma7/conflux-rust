#!/usr/bin/env python3
"""
Regression test: a peer dropped by RPC on both sides can connect again.

`disconnect_nodes` asks both nodes to drop each other (`test_removeNode`).
When one side's drop reaches the other first, the other closes the session
as "connection closed" before its own drop request is handled; its
`drop_peers` then found no session to kill and left the node in
`dropped_nodes`. When the peer dialed again, `session_readable` and
`session_writable` ignored the new session as soon as the handshake named
the peer, so neither side ever got the other's Hello and `connect_nodes`
timed out. This happened within a few rounds of the loop below.

The test drops and reconnects a random node from the others many times and
requires every reconnection to complete its handshake.
"""

import os
import random
import sys
import time

sys.path.insert(1, os.path.dirname(sys.path[0]))

from conflux.rpc import RpcClient
from test_framework.test_framework import ConfluxTestFramework
from test_framework.util import connect_nodes, disconnect_nodes

ROUNDS = 100
CONNECT_TIMEOUT = 30


class DropPeerReconnectTest(ConfluxTestFramework):
    def set_test_params(self):
        self.num_nodes = 4

    def setup_network(self):
        self.setup_nodes()
        for i in range(self.num_nodes):
            for j in range(i + 1, self.num_nodes):
                connect_nodes(self.nodes, i, j)

    def run_test(self):
        for r in range(ROUNDS):
            victim = random.randrange(1, self.num_nodes)
            others = [i for i in range(self.num_nodes) if i != victim]
            for i in others:
                disconnect_nodes(self.nodes, i, victim)
            RpcClient(self.nodes[victim]).generate_empty_blocks(3)
            RpcClient(self.nodes[0]).generate_empty_blocks(5)
            time.sleep(random.uniform(0, 1))
            for i in others:
                try:
                    connect_nodes(self.nodes, i, victim, timeout=CONNECT_TIMEOUT)
                except AssertionError:
                    raise AssertionError(
                        "round {}: node {} could not connect to node {} again "
                        "after both dropped each other".format(r, i, victim))
        self.log.info("%d drop/reconnect rounds completed", ROUNDS)


if __name__ == "__main__":
    DropPeerReconnectTest().main()
