"""One node of the replicated chat and key-value store. All state is kept in memory."""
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
PEERS = os.environ["PEERS"].split(",")          # e.g. ["node-b:8000", "node-c:8000"]

SEND_TIMEOUT = 1.0      # seconds; connections to a cut node hang, so never wait longer than this
RETRY_DELAY = 0.2       # seconds between two attempts to reach the same node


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


def broadcast(path, body):
    """Queue a request for every other node. Returns at once, the background threads send it."""
    for outbox in OUTBOXES.values():
        outbox.put((path, body))


def post(peer, path, body):
    """Send one JSON request to another node. True only if that node confirmed it."""
    connection = http.client.HTTPConnection(peer, timeout=SEND_TIMEOUT)
    try:
        connection.request("POST", path, json.dumps(body), {"Content-Type": "application/json"})
        return connection.getresponse().status == 200
    except (OSError, http.client.HTTPException):
        return False
    finally:
        connection.close()


def deliver_forever(peer, outbox):
    """Background thread, one per peer: send queued requests in order, retry each until confirmed.

    If only the confirmation is lost, the peer gets the request again and must ignore it: a chat message
    by its id, a stored version by its clock. So retrying never adds anything twice.
    """
    while True:
        path, body = outbox.get()
        while not post(peer, path, body):
            time.sleep(RETRY_DELAY)


OUTBOXES = {peer: queue.Queue() for peer in PEERS}
CHAT = Chat()
STORE = Store()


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
        self.reply(404, {"error": "not found"})

    def do_PUT(self):
        body = self.body()
        if self.path.startswith("/kv/"):
            return self.reply(200, STORE.put(self.key(), body["value"], body.get("context") or {}))
        self.reply(404, {"error": "not found"})

    def log_message(self, *args):
        pass


for peer, outbox in OUTBOXES.items():
    threading.Thread(target=deliver_forever, args=(peer, outbox), daemon=True).start()
ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
