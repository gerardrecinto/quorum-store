# quorum-store-lab

A small replicated key-value store in Go (standard library only) that shows how quorum reads and writes, hinted handoff and read repair behave when nodes stop or the network splits. Three nodes, an HTTP API, tests, and a Docker demo with a real iptables partition.

[Pages](https://gerardrecinto.github.io/quorum-store-lab/) | [Demo output](docs/DEMO_OUTPUT.txt)

## Run it

```bash
go test -race ./...        # unit and cluster tests, no Docker
./scripts/demo.sh          # three containers, stop a node, partition one with iptables
```

Needs Go 1.23 for tests, Docker for the demo. The demo builds the image, runs the scenarios below, and tears everything down.

## What it does

- **Placement:** consistent-hash ring with 128 virtual nodes per node, replication factor 3.
- **Writes:** any node coordinates. `PUT /kv/{key}?w=one|quorum|all|N`. Returns 200 once `w` replicas acknowledge, 503 with the ack count otherwise.
- **Reads:** `GET /kv/{key}?r=one|quorum|all|N`. Takes the newest version among the replicas that answered.
- **Hinted handoff:** a coordinator keeps the newest missed write per key for a down replica and retries every 500 ms.
- **Read repair:** a read pushes the newest version to any answering replica that was behind.
- **Conflicts:** last write wins by coordinator timestamp.
- **Other endpoints:** `GET /health` (hint count), `GET /ring?key=` (which nodes own a key).

## Observed in the three-container demo

| Step | Result |
|---|---|
| All nodes up, write and read at quorum | 200, 2 acks |
| One node stopped, write at quorum | 200, 2 acks |
| One node stopped, write at all | 503, 2 of 3 acks |
| Node restarted | coordinator hint count goes 1 to 0, restarted node serves the newest value |
| iptables DROP between the node and its two peers, quorum write | 200 |
| Same partition, write at all | 503 |
| Partition removed | hint drains, node catches up |

Full output: [docs/DEMO_OUTPUT.txt](docs/DEMO_OUTPUT.txt).

One result worth knowing: a write that returns 503 at `all` is not rolled back. The two reachable replicas keep it and the hint carries it to the third, so it became the visible value after recovery. A failed write means "not acknowledged at the level you asked for", not "did not happen". Cassandra behaves the same way. See [cassandra-ops-lab](https://github.com/gerardrecinto/cassandra-ops-lab), which shows it on a real three-node cluster.

## Trade-offs

| Choice | Alternative | What it costs | When I would switch |
|---|---|---|---|
| Last write wins | Vector clocks or CRDTs | A skewed clock can silently drop a newer write | Concurrent writers to the same key that must both survive |
| Hints, no anti-entropy | Merkle tree repair | A node that is down longer than the hint life, or a coordinator that crashes, leaves stale data until a read repairs it | Long outages or cold keys that are rarely read |
| Return at `w` acks, drain the rest in the background | Wait for all replicas | A slow replica does not slow writes, but a late failure shows up only as a hint | Strict latency is not a goal and you want simpler reasoning |
| Static membership | Gossip and ring changes | Adding a node means restarting every node with a new peer list | More than a few nodes or planned scaling |

## Tested

`go test -race` covers: ring balance (each node owns 2400 to 3600 of 9000 keys), adding a fourth node moves about a quarter of keys, quorum with one node down, quorum failing with two down, hinted handoff after restart, read repair with hints off, last write wins including an older timestamp, and the API error codes (400, 404, 405, 503). CI runs the tests and the container demo and checks the 503 and hint-drain lines.

## Not covered

- No deletes or tombstones, no persistence to disk. A restarted process starts empty; in the demo the restarted node gets its data from the coordinator's hint.
- No anti-entropy, no membership changes, no authentication or TLS.
- Timing numbers are not benchmarks. This runs on one laptop.

## Layout

```
store/        ring, node, coordinator, hints, read repair, tests
cmd/          quorum-store binary
scripts/      demo.sh
docs/         Pages site and recorded demo output
```

Related: [raft-lab](https://github.com/gerardrecinto/raft-lab) (consensus, the strongly consistent alternative), [cassandra-ops-lab](https://github.com/gerardrecinto/cassandra-ops-lab) (the same ideas on real Cassandra).

MIT license.
