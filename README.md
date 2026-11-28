# Distributed Shopping List

A local-first shopping list with a terminal client and a replicated cloud service, implemented in Go.

**Team T7G4** · Diogo Paulo Neves, Guilherme de Sá Guerra, Martim Moniz, Lucas Alfonsi.

## Key Features

- **Offline editing** keeps lists on disk and uses [CRDTs](src/crdt.go) to merge edits when clients sync.
- **Distributed replication** uses gossip to track cloud nodes and consistent hashing to place replicas. A [ZeroMQ proxy](src/proxy_node.go) routes requests.
- **Stress testing** launches a local cluster and checks how many items survive the workload. A three-node, three-client smoke test accounted for all 32 sent items. [Stress harness](src/stressTesting/stress.go)

## Run locally

You need Go 1.21 or later, a C compiler, pkg-config, and ZeroMQ development headers. On Ubuntu or Debian, install the system dependencies with `sudo apt install build-essential pkg-config libzmq3-dev`.

```bash
cd src
go build -o shopping-list .
```

From `src`, start each cloud node in a separate terminal. The first node is the seed. The other two use different loopback IPs so the nodes can use the same ports.

```bash
./shopping-list cloud cloud1 127.0.0.1
./shopping-list cloud cloud2 127.0.0.2 tcp://127.0.0.1:7555
./shopping-list cloud cloud3 127.0.0.3 tcp://127.0.0.1:7555
```

In another terminal, start the proxy and wait for it to log a connection to the cloud nodes.

```bash
./shopping-list proxy tcp://127.0.0.1:6555
```

Start a client with `./shopping-list client client1`. Try these commands at the client prompt.

```text
create Pantry
add Pantry apples 2
show Pantry
help
quit
```

The three-node smoke test created a list, added an item, displayed it in the client, and found three saved copies containing the item. Stop the proxy and cloud nodes with Ctrl+C.

## Stress test

From `src`, run the stress harness in a disposable working copy:

```bash
go run ./stressTesting -clouds 3 -clients 10 -duration 30s
```

The runner waits for the proxy to discover every cloud node before it starts sending traffic. It writes `data/` and `logs/` in the working copy. Pass `-clean` only when you intend to delete existing test data and logs.

See the [project presentation](doc/SDLE%20Presentation.pdf) for the design.
