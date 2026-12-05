# Lani

Lani is the byte serialization format that Raft uses to store data. A type implements `Encodable` and `Decodable` to write its fields one after another to an `Encoder` and to read them back in the same order from a `Decoder`. The encoding has no field numbers and no type definitions, so the reader has to know the fields and their order.

## Performance

This report compares lani to protocol buffers (protobuf) and to `encoding/gob` on the `MockData` struct in [`lani_test.go`](lani_test.go), which has a field for every type that lani encodes. It covers the time to marshal and unmarshal a single message, the time to write messages to a stream, the number of allocations, and the number of bytes written.

### Summary

For a struct that has data in it (the small, typical and large payloads below), lani is the fastest and the smallest of the three.

- **Single message.** Protobuf takes 1.6–1.9× as long as lani to marshal and 1.8–2.1× as long to unmarshal. Gob takes 8.3–29× and 11–75× as long, because a gob message that stands alone carries the definition of its type.
- **Stream writes.** Protobuf takes 1.9–2.2× as long as lani when it marshals into a reused buffer and 2.4–2.7× as long with `protodelim`. A gob stream takes 3.6–7.1× as long.
- **Allocations.** To marshal a message, lani and protobuf each make 1 allocation and gob 30–38. On a stream, lani makes none, protobuf none into a reused buffer and 2 with `protodelim`, and gob 4–8. To unmarshal the typical payload, lani makes 52 allocations, protobuf 68 and gob 359, or 61 from a stream.
- **Bytes written.** On a stream, where every message is written with its size, protobuf writes 4–15% more bytes than lani and gob 4–33% more. A single lani message is written with its size too, so a single protobuf message, which is not, is 3–13% larger than it. A gob message that stands alone is another 237 bytes.

Two things qualify that:

- **Protobuf is closer if it stores the time as lani does.** The protobuf message holds `F13` as a `Timestamp`. With nanoseconds in a `sint64` instead, protobuf takes 1.4–1.8× as long as lani to marshal, 1.7–2.0× as long to unmarshal and about 1.8–2.0× as long on stream writes into a reused buffer. See [the protobuf message](#the-protobuf-message).
- **Protobuf wins on a struct with no data in it.** It does not write a field that holds its zero value, so the zero payload is 0 bytes, which it marshals in 109 ns and unmarshals in 103 ns. Lani writes 108 bytes, 96 of them for its three fixed size fields, and takes 137 ns and 187 ns. On a stream lani is still the faster of the two, at 101 ns to 117 ns.

### What was measured

#### Payloads

Four `MockData` structs that are the same in every run:

| Payload | Contents |
|:--|:--|
| zero | The zero value of every field. |
| small | A value in every field but the nested struct, with a few bytes of data. |
| typical | 528 bytes of data and 21 strings of 8 characters, with a nested struct of the same size. |
| large | 1,024 bytes of data and 42 strings of 12 characters, with a nested struct of the same size. |

#### Operations

- **Marshal a single message** returns a new `[]byte` for every message: `lani.Marshal`, `proto.Marshal`, and a new `gob.Encoder` on a new `bytes.Buffer`.
- **Unmarshal a single message** decodes one encoded message into a new struct: `lani.Unmarshal`, `proto.Unmarshal`, and a new `gob.Decoder`. The gob (stream) rows decode from one long-lived `gob.Decoder` instead, which has already read the type definition.
- **Stream writes** encode one message after another into a buffer that is reused:
  - **lani** appends the size of the message as a varint and then the message, with `lani.Append`, to a reused `[]byte`. These are the bytes that `lani.Marshal` returns. The size is computed with `Size()` for every message.
  - **protobuf (reused buffer)** appends the size of the message as a varint and then the message, with `MarshalAppend`, to a reused `[]byte`. The size is computed once with `proto.Size` and reused with `UseCachedSize`, as the gRPC codec does.
  - **protobuf (`protodelim`)** calls `protodelim.MarshalTo`, the stream writer of the library, on a reused `bytes.Buffer`. It writes the same bytes, but marshals every message into a new buffer first.
  - **gob** uses one `gob.Encoder` on a reused `bytes.Buffer`. The type definition is written once, before the measurement.

A protobuf message does not delimit itself, so on a stream it is preceded by its size. Those 1–2 bytes are counted in the bytes written. A lani message is always preceded by its size, so its 1–2 bytes are counted for a single message as well as on a stream.

#### The protobuf message

The protobuf implementation was temporary. Its message matched `MockData` field for field:

```proto
syntax = "proto3";

import "google/protobuf/timestamp.proto";

message MockData {
  bytes f1 = 1;                       // []byte
  string f2 = 2;                      // string
  repeated string f3 = 3;             // []string
  uint32 f4 = 4;                      // byte
  bool f5 = 5;                        // bool
  uint32 f6 = 6;                      // uint8
  uint32 f7 = 7;                      // uint32
  uint64 f8 = 8;                      // uint64
  sint64 f9 = 9;                      // int64
  bytes f10 = 10;                     // [64]byte
  bytes f11 = 11;                     // ulid.ULID
  bytes f12 = 12;                     // uuid.UUID
  google.protobuf.Timestamp f13 = 13; // time.Time
  MockData f14 = 14;                  // *MockData
}
```

- Protobuf has no 8 bit integer and no fixed size bytes, so `F4` and `F6` are `uint32` and `F10`–`F12` are `bytes`.
- `F7`–`F9` are varints, as they are in lani; `sint64` is the zig-zag encoding that `EncodeInt64` writes.
- `F13` is a `Timestamp`, which is the protobuf type for a time but is a nested message. It was also measured as nanoseconds in a `sint64`, which is what `EncodeTime` writes. On the payloads with data, protobuf then took 5–12% less time to marshal, 3–12% less on stream writes and 3–9% less to unmarshal, the most on the small payload and the least on the large one. It made one allocation fewer per struct to unmarshal and wrote 2–3 bytes fewer per time. The zero payload has no time and took 4–5% longer to write. The results below are for the `Timestamp`.
- A field that holds its zero value in `MockData` is not set in the message, so the zero struct is the zero message.
- Protobuf was timed on the generated struct, as it is when an application uses the generated struct as its own type: no conversion to or from `MockData` is in any measurement. Before it was timed, every operation checked that what it wrote decodes to a struct equal to the `MockData` it came from.

#### Environment

Go 1.27.4 on darwin/arm64 (Apple M1 Max, macOS 26.6.2) with `google.golang.org/protobuf` v1.36.12 and code generated by `protoc-gen-go` v1.36.12, measured on 2026-12-04.

Every number is the median of 10 runs of one second each. The runs were taken in 10 passes over all of the benchmarks rather than 10 in a row, so that every codec was measured under the same conditions. The interquartile range of the times was under 3% of the median for 35 of the 44 results and 6.2% at most. The allocations and the bytes written were the same in every run. The two ways for protobuf to store the time were compared in 6 further passes that alternated between them.

The 12 lani results were measured again later the same day, in 10 passes of their own, after lani started to write the size of every message and the stream writes changed from a reused `Encoder` to `lani.Append`. The protobuf and gob results are from the first session, so **vs lani** compares times from two sessions. The times for lani to marshal and to unmarshal a single message were within 3.1% of the first session. The interquartile range of the new times was under 3% of the median for 10 of the 12 results and 3.5% at most. The times for protobuf with the time in a `sint64` are no longer available, so its stream writes relative to lani are an estimate.

### Results

Times are per message. **vs lani** is the time relative to lani for the same payload, so lani is faster where it is above 1×. **Bytes allocated** is the heap memory allocated per message and **bytes written** is the size of the encoded message.

#### Marshal a single message

| Payload | Codec | Time | vs lani | Allocations | Bytes allocated | Bytes written |
|:--|:--|--:|--:|--:|--:|--:|
| **zero** | lani | 137 ns | 1.0× | 1 | 112 | 108 |
|  | protobuf | 109 ns | 0.8× | 0 | 0 | 0 |
|  | gob | 5,241 ns | 38× | 26 | 2,848 | 325 |
| **small** | lani | 187 ns | 1.0× | 1 | 144 | 131 |
|  | protobuf | 301 ns | 1.6× | 1 | 160 | 148 |
|  | gob | 5,457 ns | 29× | 30 | 2,920 | 411 |
| **typical** | lani | 729 ns | 1.0× | 1 | 1,792 | 1,725 |
|  | protobuf | 1,407 ns | 1.9× | 1 | 2,048 | 1,802 |
|  | gob | 8,616 ns | 12× | 38 | 10,160 | 2,093 |
| **large** | lani | 1,192 ns | 1.0× | 1 | 3,457 | 3,440 |
|  | protobuf | 2,080 ns | 1.7× | 1 | 4,096 | 3,559 |
|  | gob | 9,904 ns | 8.3× | 38 | 16,240 | 3,814 |

#### Unmarshal a single message

Gob (stream) is the same message read by a long-lived decoder.

| Payload | Codec | Time | vs lani | Allocations | Bytes allocated |
|:--|:--|--:|--:|--:|--:|
| **zero** | lani | 187 ns | 1.0× | 3 | 512 |
|  | protobuf | 103 ns | 0.6× | 1 | 224 |
|  | gob | 19,275 ns | 103× | 302 | 12,752 |
|  | gob (stream) | 933 ns | 5.0× | 4 | 464 |
| **small** | lani | 263 ns | 1.0× | 7 | 576 |
|  | protobuf | 479 ns | 1.8× | 11 | 512 |
|  | gob | 19,781 ns | 75× | 309 | 12,968 |
|  | gob (stream) | 1,367 ns | 5.2× | 11 | 680 |
| **typical** | lani | 1,335 ns | 1.0× | 52 | 2,960 |
|  | protobuf | 2,744 ns | 2.1× | 68 | 4,288 |
|  | gob | 23,097 ns | 17× | 359 | 17,424 |
|  | gob (stream) | 4,426 ns | 3.3× | 61 | 5,136 |
| **large** | lani | 2,256 ns | 1.0× | 94 | 5,584 |
|  | protobuf | 4,364 ns | 1.9× | 112 | 8,512 |
|  | gob | 24,655 ns | 11× | 401 | 22,096 |
|  | gob (stream) | 5,687 ns | 2.5× | 103 | 9,808 |

#### Stream writes

| Payload | Codec | Time | vs lani | Allocations | Bytes allocated | Bytes written |
|:--|:--|--:|--:|--:|--:|--:|
| **zero** | lani | 101 ns | 1.0× | 0 | 0 | 108 |
|  | protobuf (reused buffer) | 117 ns | 1.2× | 0 | 0 | 1 |
|  | protobuf (`protodelim`) | 138 ns | 1.4× | 1 | 8 | 1 |
|  | gob | 758 ns | 7.5× | 0 | 0 | 88 |
| **small** | lani | 135 ns | 1.0× | 0 | 0 | 131 |
|  | protobuf (reused buffer) | 269 ns | 2.0× | 0 | 0 | 150 |
|  | protobuf (`protodelim`) | 336 ns | 2.5× | 2 | 168 | 150 |
|  | gob | 950 ns | 7.1× | 4 | 72 | 174 |
| **typical** | lani | 543 ns | 1.0× | 0 | 0 | 1,725 |
|  | protobuf (reused buffer) | 1,183 ns | 2.2× | 0 | 0 | 1,804 |
|  | protobuf (`protodelim`) | 1,469 ns | 2.7× | 2 | 2,056 | 1,804 |
|  | gob | 2,798 ns | 5.2× | 8 | 144 | 1,856 |
| **large** | lani | 884 ns | 1.0× | 0 | 0 | 3,440 |
|  | protobuf (reused buffer) | 1,637 ns | 1.9× | 0 | 0 | 3,561 |
|  | protobuf (`protodelim`) | 2,159 ns | 2.4× | 2 | 4,104 | 3,561 |
|  | gob | 3,139 ns | 3.6× | 8 | 144 | 3,577 |

### Where the differences come from

- **Field tags.** Protobuf writes a tag before every field and before every string of `F3`, where lani writes a single count. The tags are most of the 79 bytes that protobuf adds to the typical payload on a stream.
- **Allocations to unmarshal.** Protobuf makes 68 allocations for the typical payload and lani 52. In each of the two structs, protobuf grows `F3` by appending one string at a time (6 allocations, where lani makes 1 because it reads the count first), allocates a slice for each of `F10`–`F12` (lani copies them into the arrays of the struct) and allocates the `Timestamp`. Lani makes 2 allocations that protobuf does not: its `Decoder`, and a nested struct that `MockData.Decode` allocates before it knows that there is none.
- **Gob type definitions.** A gob message that stands alone starts with the definition of its type, which is 237 bytes for `MockData` and has to be compiled by every new decoder. That is why the zero payload takes 19 µs to unmarshal on its own and 0.9 µs from a stream.
- **`protodelim`.** It marshals every message into a new buffer and allocates the bytes of its size, which are the allocations that the reused buffer avoids.

### Limits

- **`MockData` is a test struct.** Its `Encode` and `Decode` choose every field through the `order` slice, and `Decode` allocates the nested struct before it knows whether there is one. A type that is written for production does neither, so it has less work to do than is measured here.
- **Only speed and size are compared.** Protobuf and gob identify the fields that they write, so a field can be added or removed without breaking the reader, and protobuf can be read from other languages. Lani needs `Size`, `Encode` and `Decode` to be written by hand for every type and to change together.
- **The times are from one machine.** Compare the codecs to each other rather than to times that were measured elsewhere.

### Reproducing

The lani and gob results come from the benchmarks in [`lani_bench_test.go`](lani_bench_test.go), where the stream writes are the `lani-reuse` and `gob-stream` codecs of `BenchmarkMockDataMarshal`:

```sh
go test ./lani/ -run '^$' -bench BenchmarkMockData -benchmem -count 10
```

The protobuf results cannot be reproduced from this repository. The message above and the benchmarks for it were removed once they had been measured, so that this module does not depend on protobuf. They were built with `go test -modfile` against a copy of `go.mod` that required `google.golang.org/protobuf`, which left `go.mod` and `go.sum` unchanged. To measure them again, generate the message with `protoc-gen-go` and add the protobuf operations described above next to the lani and gob ones.
