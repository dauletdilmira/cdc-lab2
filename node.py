"""One node of the replicated chat, key-value store and bank. All state is kept in memory."""
import http.client
import json
import os
import queue
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote

NODE_ID = os.environ["NODE_ID"]                 # e.g. "node-a"
PEERS = {address.split(":")[0]: address         # e.g. {"node-b": "node-b:8000", "node-c": "node-c:8000"}
         for address in os.environ["PEERS"].split(",")}

SEND_TIMEOUT = 1.0      # seconds; connections to a cut node hang, so never wait longer than this
RETRY_DELAY = 0.2       # seconds between two attempts to reach the same node
START_BALANCE = 1000


class Chat:
    """The message log and both clocks. One lock protects them, because they change together."""

    def __init__(self):
        self.lock = threading.Lock()
        self.clock = 0              # Lamport clock: one number
        self.vc = {}                # vector clock: one counter per node, a missing node counts as 0
        self.log = []               # messages in the order this node received them
        self.counts = {}            # how many messages from each node are in the log
        self.waiting = []           # messages that arrived before a message they depend on
        self.seen_ids = set()       # ids of all messages that arrived, to ignore duplicates

    def say(self, text):
        """Send event: add 1 to both clocks, log the message and queue it for every other node."""
        with self.lock:
            self.clock += 1
            self.vc[NODE_ID] = self.vc.get(NODE_ID, 0) + 1
            message = {"id": str(uuid.uuid4()), "text": text, "from": NODE_ID,
                       "lamport": self.clock,
                       "vc": dict(self.vc),             # a copy: self.vc keeps changing
                       "seen": dict(self.counts)}       # what this node had in its log before sending
            self.seen_ids.add(message["id"])
            self.append(message)
            broadcast("/internal/message", message)     # inside the lock, to keep the sending order
            return message

    def receive(self, message):
        """Keep a new message aside, then show every waiting message whose turn has come."""
        with self.lock:
            if message["id"] in self.seen_ids:
                return
            self.seen_ids.add(message["id"])
            self.waiting.append(message)
            while (ready := next(filter(self.can_show, self.waiting), None)) is not None:
                self.waiting.remove(ready)
                self.show(ready)        # may unblock others, so look through all of them again

    def can_show(self, message):
        """True if this log has at least as many messages from every node as the sender had."""
        return all(self.counts.get(node, 0) >= count for node, count in message["seen"].items())

    def show(self, message):
        """Receive event: take the maximum of the clocks, then add 1. It happens now, not on arrival."""
        self.clock = max(self.clock, message["lamport"]) + 1
        for node, count in message["vc"].items():
            self.vc[node] = max(self.vc.get(node, 0), count)
        self.vc[NODE_ID] = self.vc.get(NODE_ID, 0) + 1
        self.append(message)

    def append(self, message):
        """Add a message to the log and count it for its sender."""
        self.log.append(message)
        self.counts[message["from"]] = self.counts.get(message["from"], 0) + 1

    def messages(self):
        """The log as the client sees it: without the internal id and seen."""
        with self.lock:
            return [{key: m[key] for key in ("text", "from", "lamport", "vc")} for m in self.log]


def covers(x, y):
    """True if vector clock x is equal to y or after it: no counter of y is larger."""
    return all(x.get(node, 0) >= count for node, count in y.items())


class Store:
    """The key-value store. Each version has its own vector clock, which counts only writes to its key."""

    def __init__(self):
        self.lock = threading.Lock()
        self.versions = {}          # key -> list of concurrent versions {"value": ..., "vc": {...}}
        self.last_counter = {}      # key -> the last counter this node used for this key

    def get(self, key):
        with self.lock:
            return list(self.versions.get(key, []))

    def put(self, key, value, context):
        """A client's write: the new clock is the context with this node's own counter raised."""
        with self.lock:
            # The client's context can be old, so also look at the last counter used here.
            # Otherwise two different versions could get the same clock.
            counter = max(self.last_counter.get(key, 0), context.get(NODE_ID, 0)) + 1
            self.last_counter[key] = counter
            version = {"value": value, "vc": {**context, NODE_ID: counter}}
            self.add(key, version)
            broadcast("/internal/kv", {"key": key, "version": version})
            return version

    def replicate(self, key, version):
        """A copy of a write from another node: its clock stays the same."""
        with self.lock:
            self.add(key, version)

    def add(self, key, new):
        """Keep a version unless another one is after it. Concurrent versions all stay: a conflict."""
        current = self.versions.get(key, [])
        if any(covers(old["vc"], new["vc"]) for old in current):
            return                  # a duplicate, or an old version that arrived late
        self.versions[key] = [old for old in current if not covers(new["vc"], old["vc"])] + [new]


class Bank:
    """This node's account and the Chandy-Lamport snapshots of all accounts.

    The algorithm needs channels that keep the order: a marker must not overtake money that was sent
    before it. The outboxes do that, because each one sends a request only after the previous one was
    confirmed. Queue money and markers inside the lock, so they are queued in the order they happened.
    """

    def __init__(self):
        self.lock = threading.Lock()
        self.balance = START_BALANCE
        self.seen_ids = set()       # ids of all transfers that arrived, to ignore duplicates
        self.snapshots = {}         # id -> {"balance": ..., "in_flight": {peer: [...]}, "open": {peers}}

    def get_balance(self):
        with self.lock:
            return self.balance

    def transfer(self, to, amount):
        """The money leaves this account at once. Until it arrives, it is in flight."""
        with self.lock:
            self.balance -= amount
            OUTBOXES[to].put(("/internal/transfer",
                              {"id": str(uuid.uuid4()), "from": NODE_ID, "amount": amount}))

    def receive(self, transfer):
        """Add the money. A snapshot still waiting for this sender's marker records it as in flight."""
        with self.lock:
            if transfer["id"] in self.seen_ids:
                return
            self.seen_ids.add(transfer["id"])
            self.balance += transfer["amount"]
            for snapshot in self.snapshots.values():
                if transfer["from"] in snapshot["open"]:
                    snapshot["in_flight"][transfer["from"]].append(transfer["amount"])

    def start_snapshot(self):
        with self.lock:
            snapshot_id = str(uuid.uuid4())
            self.record(snapshot_id)
            return snapshot_id

    def receive_marker(self, snapshot_id, sender):
        """The first marker makes this node record its balance. Every marker closes its sender's channel:
        all money that the sender sent before its own recording has arrived."""
        with self.lock:
            if snapshot_id not in self.snapshots:
                self.record(snapshot_id)
            self.snapshots[snapshot_id]["open"].discard(sender)     # a duplicate marker changes nothing

    def record(self, snapshot_id):
        """Record the balance, start listening on every channel and send a marker to every other node."""
        self.snapshots[snapshot_id] = {"balance": self.balance, "in_flight": {peer: [] for peer in PEERS},
                                       "open": set(PEERS)}
        broadcast("/internal/marker", {"id": snapshot_id, "from": NODE_ID})

    def get_snapshot(self, snapshot_id):
        """What this node recorded, or None if it does not know the id. Done when every channel is closed."""
        with self.lock:
            snapshot = self.snapshots.get(snapshot_id)
            if snapshot is None:
                return None
            return {"done": not snapshot["open"], "balance": snapshot["balance"],
                    "in_flight": {peer: list(amounts) for peer, amounts in snapshot["in_flight"].items()}}


def broadcast(path, body):
    """Queue a request for every other node. Returns at once, the background threads send it."""
    for outbox in OUTBOXES.values():
        outbox.put((path, body))


def post(address, path, body):
    """Send one JSON request to another node. True only if that node confirmed it."""
    connection = http.client.HTTPConnection(address, timeout=SEND_TIMEOUT)
    try:
        connection.request("POST", path, json.dumps(body), {"Content-Type": "application/json"})
        return connection.getresponse().status == 200
    except (OSError, http.client.HTTPException):
        return False
    finally:
        connection.close()


def deliver_forever(address, outbox):
    """Background thread, one per peer: send queued requests in order, retry each until confirmed.

    If only the confirmation is lost, the peer gets the request again and must ignore it: a chat message
    or a transfer by its id, a stored version by its clock. So retrying never adds anything twice.
    """
    while True:
        path, body = outbox.get()
        while not post(address, path, body):
            time.sleep(RETRY_DELAY)


OUTBOXES = {peer: queue.Queue() for peer in PEERS}
CHAT = Chat()
STORE = Store()
BANK = Bank()


class Handler(BaseHTTPRequestHandler):
    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        return json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or "{}")

    def key(self):
        return unquote(self.path.removeprefix("/kv/"))

    def do_GET(self):
        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})
        if self.path == "/log":
            return self.reply(200, {"messages": CHAT.messages()})
        if self.path.startswith("/kv/"):
            return self.reply(200, {"versions": STORE.get(self.key())})
        if self.path == "/balance":
            return self.reply(200, {"balance": BANK.get_balance()})
        if self.path.startswith("/snapshot/"):
            snapshot = BANK.get_snapshot(self.path.removeprefix("/snapshot/"))
            if snapshot is not None:
                return self.reply(200, snapshot)
        self.reply(404, {"error": "not found"})

    def do_POST(self):
        body = self.body()
        if self.path == "/say":
            return self.reply(200, {"lamport": CHAT.say(body["text"])["lamport"]})
        if self.path == "/internal/message":                # from another node, not from a client
            CHAT.receive(body)
            return self.reply(200, {})
        if self.path == "/internal/kv":                     # from another node, not from a client
            STORE.replicate(body["key"], body["version"])
            return self.reply(200, {})
        if self.path == "/transfer":
            if body["to"] not in PEERS:
                return self.reply(400, {"error": "unknown node"})
            BANK.transfer(body["to"], body["amount"])
            return self.reply(200, {})
        if self.path == "/snapshot":
            return self.reply(200, {"id": BANK.start_snapshot()})
        if self.path == "/internal/transfer":               # from another node, not from a client
            BANK.receive(body)
            return self.reply(200, {})
        if self.path == "/internal/marker":                 # from another node, not from a client
            BANK.receive_marker(body["id"], body["from"])
            return self.reply(200, {})
        self.reply(404, {"error": "not found"})

    def do_PUT(self):
        body = self.body()
        if self.path.startswith("/kv/"):
            return self.reply(200, STORE.put(self.key(), body["value"], body.get("context") or {}))
        self.reply(404, {"error": "not found"})

    def log_message(self, *args):
        pass


for peer, address in PEERS.items():
    threading.Thread(target=deliver_forever, args=(address, OUTBOXES[peer]), daemon=True).start()
ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
