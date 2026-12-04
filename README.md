# Raft

This library implements the [Raft](https://raft.github.io/) consensus algorithm for embedding distributed logs into an application. Raft is a protocol that allows a cluster of replicas to maintain a consistent state via a distributed log and leader-oriented consensus. For more information, please read [_In Search of an Understandable Consensus Algorithm_] (https://raft.github.io/raft.pdfby Diego Ongaro and John Ousterhout.

This library is meant to provide a flexible implementation of the Raft algorithm without being as minimalistic as the reference implementation in [github.com/etcd-io/raft](https://github.com/etcd-io/raft). While this library does provide support for bringing your own implementation for network and disk IO, it also provides a ready-to-go production implementation of the storage and messaging interfaces.

To simplify local concurrency, the implementation of the state machine serializes all events into a single order through a channel we refer to as "one big pipe". Events can be local timer updates, messages from peers, or operations performed by the user. Events are aggregated to deduplicate operations and to minimize network IO, increasing the performance of the algorithm which can be bottlenecked through the leader.

## Data Serialization

In order to maximize data serialization performance we do not use `gob` or protocol buffers in this package, both of which require reflection. The serializable data structs such as `Entry`, `Snapshot`, `Message`, etc. are encoded with [`lani`](lani/README.md) instead, the byte serialization format of this package: each struct implements `lani.Encodable` and `lani.Decodable` to write its fields one after another to a `lani.Encoder` and to read them back in the same order from a `lani.Decoder`. The benchmarks in [`entry_bench_test.go`](entry_bench_test.go) show that, for entries of up to 1KiB, this is 2.5-4x faster than a long-lived `gob` stream and at least 8x faster than encoding each entry with `gob` on its own.

Pointers to these structs implement `encoding.BinaryMarshaler`, `encoding.BinaryUnmarshaler`, `encoding.BinaryAppender`, `io.WriterTo` and `io.ReaderFrom` to make reading and writing them easier. All of these methods read and write the same bytes, so what is written with one can be read with another.

Every struct is marshaled as a frame: the size of its encoding as a uvarint, followed by the encoding itself. The size delimits the struct, so structs can be written one after another to a stream and read back without reading past the end of each one. The data that is unmarshaled must be exactly one frame, and the frame exactly one encoding: `lani.ErrTrailingData` is returned for any bytes that remain.

The encoding has no field numbers and no type definitions. The data format is generally the same across all structs and data is represented in binary form in the following order:

1. Version: a single byte, currently `1`, so that the format can be changed without misreading the data that was written before. `ErrEncodingVersion` is returned when decoding any other version.
2. Metadata: single bytes and fixed length identifiers (such as the 16 bytes of a `pid.PID`) are written as they are, unsigned integers as uvarints and timestamps as the zig-zag varint of their Unix nanoseconds, with `0` for the zero time.
3. Variable length data: the length of the data as a uvarint, followed by the data.

| Struct      | Encoding                                                                                                                         |
|:------------|:---------------------------------------------------------------------------------------------------------------------------------|
| `Entry`     | version (1 byte), type (1 byte), term (uvarint), index (uvarint), data length (uvarint), data                                    |
| `Snapshot`  | version (1 byte), term (uvarint), index (uvarint), leader (16 bytes), created (varint), data length (uvarint), data              |
| `HardState` | version (1 byte), term (uvarint), vote (16 bytes), commit (uvarint)                                                              |
| `Quorum`    | version (1 byte), then the peers, replicas, outgoing and demoted lists, each as its length (uvarint) and PIDs (16 bytes each)    |

For example, `Entry{Type: EntryNormal, Term: 7, Index: 42, Data: []byte("hello")}` is marshaled as the 11 bytes `0a 01 00 07 2a 05 68 65 6c 6c 6f`: a frame of 10 bytes that holds the version, the type, the term, the index and the 5 bytes of the data.

The order of the fields is designed to maximize the ease of coding the encode and decode methods, and is not necessarily the same order represented in the struct. Timestamps are decoded in UTC because the time zone is not encoded, and a timestamp that is exactly the Unix epoch or is outside of the range of Unix nanoseconds in an `int64` cannot be encoded: `lani.ErrUnrepresentableTime` is returned.

## Terminology

- **Node**: A raft instance that has an underlying `Network` to send and receive messages and `Storage` to maintain the distributed log. The node implements the raft algorithm.
- **Peer**: A specific type of Node that votes in quorum decisions.
- **Replica**: A specific type of Node that receives log entries without voting.


### Peers vs Replicas

While a peer participates in leader elections and counts towards commit quorums, a replica is a non-voting node that receives log entries without affecting consensus or availability in the cluster. Replicas solve two main operational challenges:

1. **Safe Scaling (Catch Up)**: When a new node is added to a cluster, its log is empty; if it joins immediately as a peer it can stall commits or cause timeouts as the new node catches up on all of the historical data. Joining as a replica allows it to replicate the log safely in the background before being promoted to a peer.
2. **Read Scaling and Geo-Replication**: Replicas can satisfy read-heavy workloads or replicate data across high latency network connections without increasing the consensus quorum size, avoiding higher commit (write) latencies.