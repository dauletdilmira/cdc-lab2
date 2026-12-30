# Notes

Team: Dilmira Dauletova (solo)

**How to run my image:** Docker and Docker Compose are needed. This starts node-a, node-b and node-c from the
image that GitHub published for the last commit:

```bash
git clone https://github.com/dauletdilmira/cdc-lab2.git
cd cdc-lab2
export IMAGE=ghcr.io/dauletdilmira/cdc-lab2:$(git rev-parse HEAD)
docker compose up -d
curl -X POST localhost:8001/say -d '{"text": "hi"}'     # send a message to node-a
curl localhost:8002/log                                 # node-b has it too
docker compose down
```

**One design decision and why:** Every node has one queue and one background thread for each other node. The thread
sends the next request only after the previous one was confirmed, and repeats it until then. The simpler way was a new
thread for every message, but then messages could overtake each other. With one queue per node:

- `/say` and `PUT /kv` only add to a queue, so the client gets its answer at once, even when the node is cut off.
- A node that is cut off blocks only its own queue. The others still get everything without delay.
- Requests arrive in the order they were sent. The Chandy-Lamport snapshot needs this: a marker must not overtake
  money that was sent before it.

The price is that a request can arrive twice, when only its confirmation was lost. So the receiver ignores duplicates:
messages and transfers by their id, stored versions by their vector clock.

**One bug I had, how I found it, and a link to the commit that fixed it:** The bug was in my repository, not in the
logic of the node. My Part 1 commit contained two files that I did not write: `node.py:Zone.Identifier` and
`Dockerfile:Zone.Identifier`. Windows adds this mark to downloaded files, and it became a real file when I copied them
into WSL. The tests still passed, so they did not show it. It was visible in the list of new files that git printed
for the commit. It matters because Windows does not allow `:` in file names, so git cannot check these files out there.
I deleted them in [61b6280](https://github.com/dauletdilmira/cdc-lab2/commit/61b62800ec950bbbc348b1b85a328eb292641b59)
and since then I run `rm -f *Zone.Identifier` before `git add`.
