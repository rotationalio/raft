# Raft

This library implements the [Raft](https://raft.github.io/) consensus algorithm for embedding distributed logs into an application. Raft is a protocol that allows a cluster of replicas to maintain a consistent state via a distributed log and leader-oriented consensus. For more information, please read [_In Search of an Understandable Consensus Algorithm_] (https://raft.github.io/raft.pdfby Diego Ongaro and John Ousterhout.

This library is meant to provide a flexible implementation of the Raft algorithm without being as minimalistic as the reference implementation in [github.com/etcd-io/raft](https://github.com/etcd-io/raft). While this library does provide support for bringing your own implementation for network and disk IO, it also provides a ready-to-go production implementation of the storage and messaging interfaces.

To simplify local concurrency, the implementation of the state machine serializes all events into a single order through a channel we refer to as "one big pipe". Events can be local timer updates, messages from peers, or operations performed by the user. Events are aggregated to deduplicate operations and to minimize network IO, increasing the performance of the algorithm which can be bottlenecked through the leader.

## Data Serialization

In order to maximize data serialization performance we do not use `gob` or protocol buffers in this package, both of which require reflection (benchmarks show that the custom data serialization in this package is 5-10x faster than `gob`). The serializable data structs such as `Entry`, `Snapshot`, `Message`, etc. implement `encoding.BinaryMarshaler`, `encoding.BinaryUnmarshaler`, `encoding.BinaryAppender`, `io.WriterTo` and `io.ReaderFrom` to make reading and writing these structs easier.

The data format is generally the same across all structs and data is represented in binary form in the following order:

1. Fixed Length Metadata
2. Varint Metadata
3. Variable length Metadata

The header order is designed to maximize the ease of coding marshal and unmarshal functions, and is not necessarily the same order represented in the struct.

## Terminology

- **Node**: A raft instance that has an underlying `Network` to send and receive messages and `Storage` to maintain the distributed log. The node implements the raft algorithm.
- **Peer**: A specific type of Node that votes in quorum decisions.
- **Replica**: A specific type of Node that receives log entries without voting.


### Peers vs Replicas

While a peer participates in leader elections and counts towards commit quorums, a replica is a non-voting node that receives log entries without affecting consensus or availability in the cluster. Replicas solve two main operational challenges:

1. **Safe Scaling (Catch Up)**: When a new node is added to a cluster, its log is empty; if it joins immediately as a peer it can stall commits or cause timeouts as the new node catches up on all of the historical data. Joining as a replica allows it to replicate the log safely in the background before being promoted to a peer.
2. **Read Scaling and Geo-Replication**: Replicas can satisfy read-heavy workloads or replicate data across high latency network connections without increasing the consensus quorum size, avoiding higher commit (write) latencies.