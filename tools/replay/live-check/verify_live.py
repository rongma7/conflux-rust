#!/usr/bin/env python3
"""Check the state a running node serves against a public node of its chain.

1. light client proofs: `light-probe` connects to the node as a light client
   and checks the proof of every key in the key file against state roots taken
   from the headers the public node serves. Covers both spaces.
2. RPC reads: accounts, storage slots, code, storage roots, sponsors, deposits
   and votes of the core space are read from both nodes and compared.
3. eSpace RPC reads: the same for balances, nonces, storage slots and code of
   the eSpace. The node must serve it, see `jsonrpc_http_eth_port`.

The keys come from `sample-keys`; accounts of recent transactions are added.
Only reads; needs nothing but Python 3 and the two files next to this one.
"""
import argparse
import collections
import http.client
import json
import os
import random
import ssl
import subprocess
import sys
import tempfile
import threading
import time
import urllib.parse

HERE = os.path.dirname(os.path.realpath(__file__))
DEFERRED = 5
BASE32 = "abcdefghjkmnprstuvwxyz0123456789"
# How far below the latest state to read; states are kept at least 4000 deep.
DEPTHS = (120, 1000, 2000, 3500)
# A proof also needs the state root of a period before, so half as deep.
PROOF_DEPTHS = (120, 700, 1300, 1800)
EMPTY = (None, "0x", "0x0", "0x" + "0" * 64, [])


class Tee:
    """Standard output, copied to a file."""

    def __init__(self, path):
        self.out, self.file = sys.stdout, open(path, "a")

    def write(self, text):
        self.out.write(text)
        self.file.write(text)

    def flush(self):
        self.out.flush()
        self.file.flush()


class RpcError(Exception):
    pass


class Rpc:
    """A JSON-RPC endpoint; one kept connection per thread, no proxy."""

    def __init__(self, url, qps=0):
        self.url = urllib.parse.urlparse(url)
        self.gap = 1.0 / qps if qps else 0
        self.next_at = 0.0
        self.lock = threading.Lock()
        self.local = threading.local()

    def wait_turn(self):
        if not self.gap:
            return
        with self.lock:
            at = max(self.next_at, time.monotonic())
            self.next_at = at + self.gap
        time.sleep(max(0, at - time.monotonic()))

    def post(self, body):
        conn = getattr(self.local, "conn", None)
        if conn is None:
            if self.url.scheme == "https":
                conn = http.client.HTTPSConnection(
                    self.url.netloc, timeout=20,
                    context=ssl.create_default_context())
            else:
                conn = http.client.HTTPConnection(self.url.netloc, timeout=20)
            self.local.conn = conn
        try:
            conn.request("POST", self.url.path or "/", body,
                         {"content-type": "application/json"})
            r = conn.getresponse()
            data = r.read()
        except Exception:
            conn.close()
            self.local.conn = None
            raise
        if r.status != 200:
            raise OSError("HTTP %d" % r.status)
        return json.loads(data)

    def call(self, method, *params):
        body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": method,
                           "params": list(params)})
        last = None
        for attempt in range(6):
            self.wait_turn()
            try:
                answer = self.post(body)
            except Exception as e:
                last = e
            else:
                if "error" not in answer:
                    return answer["result"]
                text = json.dumps(answer["error"]).lower()
                if not any(w in text for w in
                           ("rate", "limit", "too many", "busy", "exceed")):
                    raise RpcError(json.dumps(answer["error"]))
                last = text
            time.sleep(min(20, 0.5 * 2 ** attempt))
        raise OSError("no answer to %s: %s" % (method, last))


def hex_address(address):
    """The 20 bytes of a base32 address, in hex."""
    payload = address.lower().split(":")[-1][:-8]
    bits = 0
    for c in payload:
        bits = bits << 5 | BASE32.index(c)
    # A version byte, 20 bytes and 2 bits of padding.
    raw = (bits >> (len(payload) * 5 - 168)).to_bytes(21, "big")
    return raw[1:].hex()


def logged_node_id(path):
    """The node writes its id to its log when it starts."""
    with open(path, errors="replace") as f:
        for line in f:
            if "Self node id: 0x" in line:
                return line.split("Self node id: ")[1].strip()
    raise SystemExit("no node id in %s; give it with --node-id" % path)


def state_roots(public, latest, period):
    """Epochs to probe and the roots of them and of a period before, from the
    headers of the public node that blame nobody."""
    roots, epochs = {}, []
    for depth in PROOF_DEPTHS:
        for epoch in range(latest - depth, latest - depth + 40):
            found = {}
            for e in (epoch, epoch - period):
                b = public.call("cfx_getBlockByEpochNumber",
                                hex(e + DEFERRED), False)
                if int(b["blame"], 16) != 0:
                    break
                found[e] = b["deferredStateRoot"]
            if len(found) == 2:
                roots.update(found)
                epochs.append(epoch)
                break
    if len(epochs) != len(PROOF_DEPTHS):
        raise SystemExit("could not find headers without blame")
    return roots, epochs


def recent_accounts(node, public_evm, latest, count):
    """Accounts of the transactions of the last epochs."""
    core, evm = set(), set()
    for epoch in range(latest - 20, latest - 1500, -1):
        if len(core) < count:
            for h in node.call("cfx_getBlocksByEpoch", hex(epoch)):
                block = node.call("cfx_getBlockByHash", h, True)
                for tx in block["transactions"]:
                    for a in (tx["from"], tx.get("to") or
                              tx.get("contractCreated")):
                        if a:
                            core.add(simple_address(a))
        if public_evm and len(evm) < count and epoch > latest - 120:
            block = public_evm.call("eth_getBlockByNumber", hex(epoch), True)
            for tx in (block or {}).get("transactions", []):
                evm.update(a.lower() for a in (tx["from"], tx["to"]) if a)
    return sorted(core)[:count], sorted(evm)[:count]


def simple_address(address):
    """`cfx:aa..` of either way to write an address, `CFX:TYPE.USER:AA..`."""
    parts = address.lower().split(":")
    if len(parts) == 3 and parts[1].startswith("type."):
        del parts[1]
    return ":".join(parts)


def normal(value):
    """One way to write what nodes of other versions write in another."""
    if isinstance(value, dict):
        return {k: normal(v) for k, v in value.items()}
    if isinstance(value, list):
        return [normal(v) for v in value]
    if isinstance(value, int) and not isinstance(value, bool):
        return hex(value)
    return simple_address(value) if isinstance(value, str) else value


def equal(a, b):
    """Same answers; of two objects, the fields both versions have."""
    a, b = normal(a), normal(b)
    # An empty slot is null or 0x.
    if a in (None, "0x") and b in (None, "0x"):
        return True
    if isinstance(a, dict) and isinstance(b, dict):
        common = a.keys() & b.keys()
        return bool(common) and all(a[k] == b[k] for k in common)
    return a == b


def rpc_tasks(keys, recent):
    """(kind, method, parameters before the epoch), without repeats."""
    tasks = {}

    def add(kind, method, *params):
        tasks.setdefault((method,) + params, kind)

    def contract(kind, address):
        add(kind + " storage root", "cfx_getStorageRoot", address)
        add(kind + " sponsor", "cfx_getSponsorInfo", address)

    for pool, space, kind, _, address, slot in keys:
        if space != "core":
            continue
        name = pool + " " + kind
        if kind == "account":
            add(name, "cfx_getAccount", address)
        elif kind == "storage":
            if len(slot) == 66:
                # Some nodes refuse leading zeros.
                add(name, "cfx_getStorageAt", address, hex(int(slot, 16)))
        elif kind == "storage-root":
            contract(pool, address)
        elif kind == "code":
            add(name, "cfx_getCode", address)
        elif kind == "deposit":
            add(name, "cfx_getDepositList", address)
        elif kind == "vote":
            add(name, "cfx_getVoteList", address)
    for address in recent:
        add("recent account", "cfx_getAccount", address)
        # Contract addresses start with 8.
        if hex_address(address)[0] == "8":
            contract("recent", address)
    tasks = [(kind, k[0], k[1:]) for k, kind in tasks.items()]
    random.Random(1).shuffle(tasks)
    return tasks


def evm_rpc_tasks(keys, recent):
    """The same for the eSpace, whose block numbers are the epochs."""
    tasks = {}

    def add(kind, method, *params):
        tasks.setdefault((method,) + params, kind)

    def account(pool, address):
        add(pool + " balance", "eth_getBalance", address)
        add(pool + " nonce", "eth_getTransactionCount", address)

    for pool, space, kind, _, address, slot in keys:
        if space != "evm":
            continue
        if kind == "account":
            account(pool, address)
        elif kind == "storage":
            if len(slot) == 66:
                # Some nodes refuse leading zeros.
                add(pool + " storage", "eth_getStorageAt", address,
                    hex(int(slot, 16)))
        elif kind == "code":
            add(pool + " code", "eth_getCode", address)
    for address in recent:
        account("recent", address)
        add("recent code", "eth_getCode", address)
    tasks = [(kind, k[0], k[1:]) for k, kind in tasks.items()]
    random.Random(1).shuffle(tasks)
    return tasks


def compare_reads(core, node, public, tasks, threads, report):
    """`core` tells the latest state; `node` and `public` are compared."""
    latest = [int(core.call("cfx_epochNumber", "latest_state"), 16)]
    counts = collections.defaultdict(collections.Counter)
    lock, done = threading.Lock(), [0]
    queue = collections.deque(enumerate(tasks))
    finished = threading.Event()

    def refresh():
        while not finished.wait(20):
            try:
                latest[0] = int(core.call("cfx_epochNumber",
                                          "latest_state"), 16)
            except Exception:
                pass

    def read(rpc, method, params, epoch):
        try:
            return "value", rpc.call(method, *params, hex(epoch))
        except RpcError as e:
            return "error", str(e)
        except Exception as e:
            return "none", str(e)

    def run_one(i, kind, method, params):
        for attempt in range(2):
            epoch = latest[0] - DEPTHS[(i + attempt) % len(DEPTHS)]
            ours = read(node, method, params, epoch)
            theirs = read(public, method, params, epoch)
            if ours[0] == "value" and theirs[0] == "value":
                if equal(ours[1], theirs[1]):
                    empty = ours[1] in EMPTY
                    return "empty" if empty else "same", None
                outcome = "DIFF"
            elif ours[0] == "value":
                outcome = "public-none"
            else:
                outcome = "node-none"
            detail = (method, params, epoch, ours, theirs)
            if outcome == "DIFF":
                break
        return outcome, detail

    def work():
        while True:
            try:
                i, (kind, method, params) = queue.popleft()
            except IndexError:
                return
            outcome, detail = run_one(i, kind, method, params)
            with lock:
                counts[kind][outcome] += 1
                done[0] += 1
                if detail:
                    report.write(outcome + " " + json.dumps(detail) + "\n")
                if done[0] % 500 == 0:
                    print("  %d of %d" % (done[0], len(tasks)), flush=True)

    threading.Thread(target=refresh, daemon=True).start()
    workers = [threading.Thread(target=work) for _ in range(threads)]
    for t in workers:
        t.start()
    for t in workers:
        t.join()
    finished.set()
    names = ("same", "empty", "DIFF", "node-none", "public-none")
    print("%-24s" % "kind" + "".join("%12s" % n for n in names))
    total = collections.Counter()
    for kind in sorted(counts):
        total.update(counts[kind])
        print("%-24s" % kind
              + "".join("%12d" % counts[kind][n] for n in names))
    print("%-24s" % "total" + "".join("%12d" % total[n] for n in names))
    return total


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--node", default="http://127.0.0.1:32539")
    p.add_argument("--node-evm", default="http://127.0.0.1:8545")
    p.add_argument("--node-p2p", default="127.0.0.1:32323")
    p.add_argument("--node-id", help="default: read from --log")
    p.add_argument("--log", default=os.path.join(
        HERE, "../node/log/conflux.log"))
    p.add_argument("--public", default="https://main.confluxrpc.com")
    p.add_argument("--public-evm", default="https://evm.confluxrpc.com")
    p.add_argument("--keys", default=os.path.join(HERE, "keys.txt"))
    p.add_argument("--probe", default=os.path.join(HERE, "light-probe"))
    p.add_argument("--probe-arg", action="append", default=[])
    p.add_argument("--period", type=int, default=2000)
    p.add_argument("--recent", type=int, default=500)
    p.add_argument("--qps", type=float, default=15,
                   help="requests per second to the public node")
    p.add_argument("--threads", type=int, default=8)
    p.add_argument("--limit", type=int, default=0,
                   help="only this many keys, for a quick try")
    p.add_argument("--only", choices=("proofs", "reads", "evm-reads"))
    args = p.parse_args()

    out_dir = tempfile.mkdtemp(prefix="verify-" + time.strftime("%m%d-%H%M-"),
                               dir=HERE)
    sys.stdout = Tee(os.path.join(out_dir, "output.txt"))
    node, public = Rpc(args.node), Rpc(args.public, args.qps)
    evm = Rpc(args.public_evm, args.qps) if args.public_evm else None
    latest = int(node.call("cfx_epochNumber", "latest_state"), 16)
    genesis = node.call("cfx_getBlockByEpochNumber", "0x0", False)["hash"]
    if genesis != public.call("cfx_getBlockByEpochNumber",
                              "0x0", False)["hash"]:
        raise SystemExit("the two nodes are on different chains")
    node_evm = Rpc(args.node_evm)
    if args.only in (None, "evm-reads"):
        if not evm:
            raise SystemExit("eSpace reads need --public-evm")
        if node_evm.call("eth_chainId") != evm.call("eth_chainId"):
            raise SystemExit("the two eSpace nodes are on different chains")
    keys = [line.split() for line in open(args.keys)]
    if args.limit:
        keys = random.Random(1).sample(keys, min(args.limit, len(keys)))
    print("node at epoch %d; %d sampled keys" % (latest, len(keys)))
    core, evm_accounts = recent_accounts(node, evm, latest, args.recent)
    print("recent accounts: %d core, %d eSpace"
          % (len(core), len(evm_accounts)), flush=True)

    ok = True
    if args.only in (None, "proofs"):
        print("\n== 1. light client proofs", flush=True)
        roots, epochs = state_roots(public, latest, args.period)
        roots_file = os.path.join(out_dir, "roots.txt")
        with open(roots_file, "w") as f:
            f.writelines("%d %s\n" % r for r in sorted(roots.items()))
        keys_file = os.path.join(out_dir, "keys.txt")
        rows = [" ".join(k) for k in keys]
        rows += ["recent core account %s" % hex_address(a) for a in core]
        # An eSpace key has the space flag after the address.
        rows += ["recent evm account %s81" % a[2:] for a in evm_accounts]
        random.Random(1).shuffle(rows)
        with open(keys_file, "w") as f:
            f.writelines(r + "\n" for r in rows)
        node_id = args.node_id or logged_node_id(args.log)
        r = subprocess.Popen(
            [args.probe, "--node", args.node_p2p, "--id", node_id,
             "--genesis", genesis, "--keys", keys_file, "--roots", roots_file,
             "--period", str(args.period)] + args.probe_arg,
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        for line in r.stdout:
            print(line, end="", flush=True)
        ok &= r.wait() == 0
    for number, name, title, ours, theirs, tasks in (
            (2, "reads", "RPC reads", node, public, rpc_tasks(keys, core)),
            (3, "evm-reads", "eSpace RPC reads", node_evm, evm,
             evm_rpc_tasks(keys, evm_accounts))):
        if args.only not in (None, name):
            continue
        print("\n== %d. %s" % (number, title), flush=True)
        print("%d reads, about %.0f minutes"
              % (len(tasks), len(tasks) / args.qps / 60 if args.qps else 0),
              flush=True)
        path = os.path.join(out_dir, name + ".txt")
        with open(path, "w") as report:
            total = compare_reads(node, ours, theirs, tasks, args.threads,
                                  report)
        bad = total["DIFF"] + total["node-none"] + total["public-none"]
        # Nothing compared is no success either.
        ok &= bad == 0 and total["same"] > 0
        if bad:
            print("details in " + path)
    print("\nRESULT: " + ("PASS" if ok else "NOT CLEAN, see above"), flush=True)
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
