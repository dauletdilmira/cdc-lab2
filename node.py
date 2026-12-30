"""One node of the replicated chat. All state is kept in memory."""
import http.client
import json
import os
import queue
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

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
            for outbox in OUTBOXES.values():
                outbox.put(message)     # inside the lock, so every outbox keeps the sending order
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
    """Background thread, one per peer: send queued messages in order, retry each until confirmed.

    If only the confirmation is lost, the peer gets the message again and ignores it by its id.
    Retrying plus ignoring duplicates means that every message arrives exactly once.
    """
    while True:
        message = outbox.get()
        while not post(peer, "/internal/message", message):
            time.sleep(RETRY_DELAY)


OUTBOXES = {peer: queue.Queue() for peer in PEERS}
CHAT = Chat()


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

    def do_GET(self):
        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})
        if self.path == "/log":
            return self.reply(200, {"messages": CHAT.messages()})
        self.reply(404, {"error": "not found"})             # TODO: /kv/<key> (Part 4)

    def do_POST(self):
        body = self.body()
        if self.path == "/say":
            return self.reply(200, {"lamport": CHAT.say(body["text"])["lamport"]})
        if self.path == "/internal/message":                # from another node, not from a client
            CHAT.receive(body)
            return self.reply(200, {})
        self.reply(404, {"error": "not found"})

    def do_PUT(self):
        self.reply(404, {"error": "not implemented"})       # TODO: /kv/<key> (Part 4)

    def log_message(self, *args):
        pass


for peer, outbox in OUTBOXES.items():
    threading.Thread(target=deliver_forever, args=(peer, outbox), daemon=True).start()
ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
