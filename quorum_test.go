package raft

import (
	"bytes"
	"encoding"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"slices"
	"testing"
	"testing/iotest"

	"go.rtnl.ai/raft/lani"
	"go.rtnl.ai/raft/pid"
)

// The encoding methods have pointer receivers, so only a pointer to a quorum is
// marshaled, appended, written, and encoded.
var (
	_ encoding.BinaryMarshaler   = (*Quorum)(nil)
	_ encoding.BinaryUnmarshaler = (*Quorum)(nil)
	_ encoding.BinaryAppender    = (*Quorum)(nil)
	_ io.WriterTo                = (*Quorum)(nil)
	_ io.ReaderFrom              = (*Quorum)(nil)
	_ lani.Encodable             = (*Quorum)(nil)
	_ lani.Decodable             = (*Quorum)(nil)
)

var (
	// The nodes of the quorums in these tests, in the order that they are compared
	// in. Every byte is different, in a PID and between the PIDs, so a byte or a PID
	// that is moved or dropped is detected.
	pidA = pid.PID{0x20, 0x21, 0x22, 0x23, 0x24, 0x25, 0x26, 0x27, 0x28, 0x29, 0x2a, 0x2b, 0x2c, 0x2d, 0x2e, 0x2f}
	pidB = pid.PID{0x30, 0x31, 0x32, 0x33, 0x34, 0x35, 0x36, 0x37, 0x38, 0x39, 0x3a, 0x3b, 0x3c, 0x3d, 0x3e, 0x3f}
	pidC = pid.PID{0x40, 0x41, 0x42, 0x43, 0x44, 0x45, 0x46, 0x47, 0x48, 0x49, 0x4a, 0x4b, 0x4c, 0x4d, 0x4e, 0x4f}
	pidD = pid.PID{0x50, 0x51, 0x52, 0x53, 0x54, 0x55, 0x56, 0x57, 0x58, 0x59, 0x5a, 0x5b, 0x5c, 0x5d, 0x5e, 0x5f}
	pidE = pid.PID{0x60, 0x61, 0x62, 0x63, 0x64, 0x65, 0x66, 0x67, 0x68, 0x69, 0x6a, 0x6b, 0x6c, 0x6d, 0x6e, 0x6f}
	pidF = pid.PID{0x70, 0x71, 0x72, 0x73, 0x74, 0x75, 0x76, 0x77, 0x78, 0x79, 0x7a, 0x7b, 0x7c, 0x7d, 0x7e, 0x7f}

	// Every byte is the continuation byte of a varint, which must not be read as one.
	maxPID = pid.PID{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}

	// The nodes of quorums that are decoded into, one for each list: decoding must
	// replace them, and failing to decode must not.
	priorPeer     = pid.PID{0xe1, 0xe1, 0xe1, 0xe1, 0xe1, 0xe1, 0xe1, 0xe1, 0xe1, 0xe1, 0xe1, 0xe1, 0xe1, 0xe1, 0xe1, 0xe1}
	priorReplica  = pid.PID{0xe2, 0xe2, 0xe2, 0xe2, 0xe2, 0xe2, 0xe2, 0xe2, 0xe2, 0xe2, 0xe2, 0xe2, 0xe2, 0xe2, 0xe2, 0xe2}
	priorOutgoing = pid.PID{0xe3, 0xe3, 0xe3, 0xe3, 0xe3, 0xe3, 0xe3, 0xe3, 0xe3, 0xe3, 0xe3, 0xe3, 0xe3, 0xe3, 0xe3, 0xe3}
	priorDemoted  = pid.PID{0xe4, 0xe4, 0xe4, 0xe4, 0xe4, 0xe4, 0xe4, 0xe4, 0xe4, 0xe4, 0xe4, 0xe4, 0xe4, 0xe4, 0xe4, 0xe4}
)

// Joins the 16 bytes of each of the PIDs, which is how a list of PIDs is encoded
// after its length.
func pidBytes(pids ...pid.PID) []byte {
	out := make([]byte, 0, 16*len(pids))
	for _, p := range pids {
		out = append(out, p[:]...)
	}
	return out
}

// Returns n PIDs that are all different to each other: the number of the PID is in
// its first 8 bytes and the complement of it is in its last 8 bytes. The PIDs are
// not made with the pid package so that its string encoding is not selected by it.
func seqPIDs(n int) []pid.PID {
	pids := make([]pid.PID, n)
	for i := range pids {
		binary.BigEndian.PutUint64(pids[i][:8], uint64(i+1))
		binary.BigEndian.PutUint64(pids[i][8:], ^uint64(i+1))
	}
	return pids
}

// The encoding of a quorum is hand-encoded in these tests so that the expected bytes
// are independent of the implementation: a byte for the version and then the lists of
// the peers, the replicas, the outgoing, and the demoted nodes, each of which is the
// uvarint of its length followed by the 16 bytes of each of its PIDs in order.
//
// A quorum is marshaled, appended, and written as the frame of its encoding, and is
// unmarshaled and read from it: every one of those must produce exactly the frame of
// these bytes for the quorum, or the quorum from the frame of them.
var quorumEncodings = []struct {
	name   string
	quorum Quorum
	want   []byte
}{
	{
		name:   "zero value",
		quorum: Quorum{},
		want:   []byte{v1, 0x00, 0x00, 0x00, 0x00},
	},
	{
		name:   "empty lists",
		quorum: Quorum{Peers: []pid.PID{}, Replicas: []pid.PID{}, Outgoing: []pid.PID{}, Demoted: []pid.PID{}},
		want:   []byte{v1, 0x00, 0x00, 0x00, 0x00},
	},
	{
		name:   "single peer",
		quorum: Quorum{Peers: []pid.PID{pidA}},
		want:   wire([]byte{v1, 0x01}, pidA[:], []byte{0x00, 0x00, 0x00}),
	},
	{
		name:   "single replica",
		quorum: Quorum{Replicas: []pid.PID{pidA}},
		want:   wire([]byte{v1, 0x00, 0x01}, pidA[:], []byte{0x00, 0x00}),
	},
	{
		name:   "single outgoing",
		quorum: Quorum{Outgoing: []pid.PID{pidA}},
		want:   wire([]byte{v1, 0x00, 0x00, 0x01}, pidA[:], []byte{0x00}),
	},
	{
		name:   "single demoted",
		quorum: Quorum{Demoted: []pid.PID{pidA}},
		want:   wire([]byte{v1, 0x00, 0x00, 0x00, 0x01}, pidA[:]),
	},
	{
		name:   "three peers",
		quorum: Quorum{Peers: []pid.PID{pidA, pidB, pidC}},
		want:   wire([]byte{v1, 0x03}, pidBytes(pidA, pidB, pidC), []byte{0x00, 0x00, 0x00}),
	},
	{
		name:   "peers are encoded in order",
		quorum: Quorum{Peers: []pid.PID{pidC, pidA, pidB}},
		want:   wire([]byte{v1, 0x03}, pidBytes(pidC, pidA, pidB), []byte{0x00, 0x00, 0x00}),
	},
	{
		name:   "peers and replicas",
		quorum: Quorum{Peers: []pid.PID{pidA, pidB, pidC}, Replicas: []pid.PID{pidD, pidE}},
		want:   wire([]byte{v1, 0x03}, pidBytes(pidA, pidB, pidC), []byte{0x02}, pidBytes(pidD, pidE), []byte{0x00, 0x00}),
	},
	{
		name:   "every list",
		quorum: Quorum{Peers: []pid.PID{pidA, pidB, pidC}, Replicas: []pid.PID{pidD}, Outgoing: []pid.PID{pidE}, Demoted: []pid.PID{pidF}},
		want:   wire([]byte{v1, 0x03}, pidBytes(pidA, pidB, pidC), []byte{0x01}, pidD[:], []byte{0x01}, pidE[:], []byte{0x01}, pidF[:]),
	},
	{
		name:   "every list with empty lists between them",
		quorum: Quorum{Peers: []pid.PID{pidA, pidB}, Replicas: []pid.PID{}, Outgoing: nil, Demoted: []pid.PID{pidC, pidD}},
		want:   wire([]byte{v1, 0x02}, pidBytes(pidA, pidB), []byte{0x00, 0x00, 0x02}, pidBytes(pidC, pidD)),
	},
	{
		name:   "repeated peer",
		quorum: Quorum{Peers: []pid.PID{pidA, pidA}},
		want:   wire([]byte{v1, 0x02}, pidBytes(pidA, pidA), []byte{0x00, 0x00, 0x00}),
	},
	{
		name:   "same node in every list",
		quorum: Quorum{Peers: []pid.PID{pidA}, Replicas: []pid.PID{pidA}, Outgoing: []pid.PID{pidA}, Demoted: []pid.PID{pidA}},
		want:   wire([]byte{v1, 0x01}, pidA[:], []byte{0x01}, pidA[:], []byte{0x01}, pidA[:], []byte{0x01}, pidA[:]),
	},
	{
		name:   "zero pids",
		quorum: Quorum{Peers: []pid.PID{pid.None, pid.None}, Demoted: []pid.PID{pid.None}},
		want:   wire([]byte{v1, 0x02}, make([]byte, 32), []byte{0x00, 0x00, 0x01}, make([]byte, 16)),
	},
	{
		name:   "max pids",
		quorum: Quorum{Peers: []pid.PID{maxPID}, Replicas: []pid.PID{maxPID}, Outgoing: []pid.PID{maxPID}, Demoted: []pid.PID{maxPID}},
		want:   wire([]byte{v1, 0x01}, maxPID[:], []byte{0x01}, maxPID[:], []byte{0x01}, maxPID[:], []byte{0x01}, maxPID[:]),
	},
	{
		name:   "longest single byte list length",
		quorum: Quorum{Peers: slices.Repeat([]pid.PID{pidA}, 127)},
		want:   wire([]byte{v1, 0x7f}, bytes.Repeat(pidA[:], 127), []byte{0x00, 0x00, 0x00}),
	},
	{
		name:   "shortest two byte list length",
		quorum: Quorum{Peers: slices.Repeat([]pid.PID{pidA}, 128)},
		want:   wire([]byte{v1, 0x80, 0x01}, bytes.Repeat(pidA[:], 128), []byte{0x00, 0x00, 0x00}),
	},
	{
		name:   "multi byte list length",
		quorum: Quorum{Peers: []pid.PID{pidA}, Replicas: slices.Repeat([]pid.PID{pidB}, 200), Demoted: []pid.PID{pidC}},
		want:   wire([]byte{v1, 0x01}, pidA[:], []byte{0xc8, 0x01}, bytes.Repeat(pidB[:], 200), []byte{0x00, 0x01}, pidC[:]),
	},
}

// An encoding that a quorum cannot be decoded from, which is inside of a frame of
// its size, so all of it is unmarshaled and read: ReadFrom returns the same error as
// UnmarshalBinary, except that io.EOF, which is the end of the frame and not of the
// stream, is io.ErrUnexpectedEOF. The quorum that is decoded into is not modified.
var quorumInvalid = []struct {
	name    string
	data    []byte
	wantErr error
}{
	{
		name:    "no encoding",
		data:    nil,
		wantErr: io.EOF,
	},
	{
		name:    "missing peers length",
		data:    []byte{v1},
		wantErr: io.EOF,
	},
	{
		name:    "missing replicas length",
		data:    []byte{v1, 0x00},
		wantErr: io.EOF,
	},
	{
		name:    "missing outgoing length",
		data:    []byte{v1, 0x00, 0x00},
		wantErr: io.EOF,
	},
	{
		name:    "missing demoted length",
		data:    []byte{v1, 0x00, 0x00, 0x00},
		wantErr: io.EOF,
	},
	{
		name:    "missing replicas length after the peers",
		data:    wire([]byte{v1, 0x01}, pidA[:]),
		wantErr: io.EOF,
	},
	{
		name:    "missing demoted length after the outgoing",
		data:    wire([]byte{v1, 0x00, 0x00, 0x01}, pidA[:]),
		wantErr: io.EOF,
	},
	{
		name:    "missing peer",
		data:    []byte{v1, 0x01},
		wantErr: io.ErrUnexpectedEOF,
	},
	{
		name:    "single byte of a peer",
		data:    wire([]byte{v1, 0x01}, pidA[:1]),
		wantErr: io.ErrUnexpectedEOF,
	},
	{
		name:    "peer one byte short",
		data:    wire([]byte{v1, 0x01}, pidA[:15]),
		wantErr: io.ErrUnexpectedEOF,
	},
	{
		name:    "missing second peer",
		data:    wire([]byte{v1, 0x02}, pidA[:]),
		wantErr: io.EOF,
	},
	{
		name:    "second peer one byte short",
		data:    wire([]byte{v1, 0x02}, pidA[:], pidB[:15]),
		wantErr: io.ErrUnexpectedEOF,
	},
	{
		name:    "fewer peers than the length before the other lists",
		data:    wire([]byte{v1, 0x02}, pidA[:], []byte{0x00, 0x00, 0x00}),
		wantErr: io.ErrUnexpectedEOF,
	},
	{
		name:    "missing replica",
		data:    []byte{v1, 0x00, 0x01},
		wantErr: io.ErrUnexpectedEOF,
	},
	{
		name:    "replica one byte short",
		data:    wire([]byte{v1, 0x00, 0x01}, pidA[:15]),
		wantErr: io.ErrUnexpectedEOF,
	},
	{
		name:    "missing outgoing",
		data:    []byte{v1, 0x00, 0x00, 0x01},
		wantErr: io.ErrUnexpectedEOF,
	},
	{
		name:    "outgoing one byte short",
		data:    wire([]byte{v1, 0x00, 0x00, 0x01}, pidA[:15]),
		wantErr: io.ErrUnexpectedEOF,
	},
	{
		name:    "missing demoted",
		data:    []byte{v1, 0x00, 0x00, 0x00, 0x01},
		wantErr: io.ErrUnexpectedEOF,
	},
	{
		name:    "demoted one byte short",
		data:    wire([]byte{v1, 0x00, 0x00, 0x00, 0x01}, pidA[:15]),
		wantErr: io.ErrUnexpectedEOF,
	},
	{
		name:    "missing second demoted",
		data:    wire([]byte{v1, 0x00, 0x00, 0x00, 0x02}, pidA[:]),
		wantErr: io.EOF,
	},
	{
		name:    "truncated peers length varint",
		data:    []byte{v1, 0x80},
		wantErr: lani.ErrNoLength,
	},
	{
		name:    "truncated replicas length varint",
		data:    []byte{v1, 0x00, 0x80},
		wantErr: lani.ErrNoLength,
	},
	{
		name:    "truncated outgoing length varint",
		data:    []byte{v1, 0x00, 0x00, 0x80},
		wantErr: lani.ErrNoLength,
	},
	{
		name:    "truncated demoted length varint",
		data:    []byte{v1, 0x00, 0x00, 0x00, 0x80},
		wantErr: lani.ErrNoLength,
	},
	{
		name:    "peers length overflows uint64",
		data:    wire([]byte{v1}, overflowVarint, pidA[:], []byte{0x00, 0x00, 0x00}),
		wantErr: lani.ErrNoLength,
	},
	{
		name:    "replicas length overflows uint64",
		data:    wire([]byte{v1, 0x00}, overflowVarint, pidA[:], []byte{0x00, 0x00}),
		wantErr: lani.ErrNoLength,
	},
	{
		name:    "outgoing length overflows uint64",
		data:    wire([]byte{v1, 0x00, 0x00}, overflowVarint, pidA[:], []byte{0x00}),
		wantErr: lani.ErrNoLength,
	},
	{
		name:    "demoted length overflows uint64",
		data:    wire([]byte{v1, 0x00, 0x00, 0x00}, overflowVarint, pidA[:]),
		wantErr: lani.ErrNoLength,
	},
	{
		name:    "varint longer than max length",
		data:    wire([]byte{v1}, bytes.Repeat([]byte{0x80}, 11), []byte{0x00, 0x00, 0x00}),
		wantErr: lani.ErrNoLength,
	},

	// The length of a list is not trusted: a length that is more than the bytes that
	// follow it is an error before any of the list is decoded, however long the list
	// says it is.
	{
		name:    "peers length is max uint64 without peers",
		data:    wire([]byte{v1}, maxVarint),
		wantErr: io.ErrUnexpectedEOF,
	},
	{
		name:    "peers length is max uint64",
		data:    wire([]byte{v1}, maxVarint, pidBytes(pidA, pidB)),
		wantErr: io.ErrUnexpectedEOF,
	},
	{
		name:    "peers length is one more than the bytes that follow it",
		data:    wire([]byte{v1, 0x14}, pidA[:], []byte{0x00, 0x00, 0x00}),
		wantErr: io.ErrUnexpectedEOF,
	},
	// A length that is no more than the bytes that follow it is an error at the PID
	// that the encoding does not hold, which is the end of the encoding here.
	{
		name:    "peers length is the bytes that follow it",
		data:    wire([]byte{v1, 0x20}, pidBytes(pidA, pidB)),
		wantErr: io.EOF,
	},
	{
		name:    "peers length is max uint64 before the other lists",
		data:    wire([]byte{v1}, maxVarint, pidBytes(pidA, pidB), []byte{0x00, 0x00, 0x00}),
		wantErr: io.ErrUnexpectedEOF,
	},
	{
		name:    "demoted length is max uint64",
		data:    wire([]byte{v1, 0x00, 0x00, 0x00}, maxVarint, pidBytes(pidA, pidB)),
		wantErr: io.ErrUnexpectedEOF,
	},
	{
		name:    "every length is max uint64",
		data:    wire([]byte{v1}, maxVarint, maxVarint, maxVarint, maxVarint),
		wantErr: io.ErrUnexpectedEOF,
	},

	// The version is checked before anything else is decoded, so a quorum that is
	// valid in every other way cannot be decoded as another version.
	{
		name:    "version zero",
		data:    wire([]byte{0x00, 0x01}, pidA[:], []byte{0x01}, pidB[:], []byte{0x00, 0x00}),
		wantErr: ErrEncodingVersion,
	},
	{
		name:    "next version",
		data:    wire([]byte{0x02, 0x01}, pidA[:], []byte{0x01}, pidB[:], []byte{0x00, 0x00}),
		wantErr: ErrEncodingVersion,
	},
	{
		name:    "last version",
		data:    wire([]byte{0xff, 0x01}, pidA[:], []byte{0x01}, pidB[:], []byte{0x00, 0x00}),
		wantErr: ErrEncodingVersion,
	},
	{
		name:    "another version and nothing else",
		data:    []byte{0x02},
		wantErr: ErrEncodingVersion,
	},
	{
		name:    "another version before an invalid varint",
		data:    wire([]byte{0x02}, overflowVarint, pidA[:], []byte{0x00, 0x00, 0x00}),
		wantErr: ErrEncodingVersion,
	},
}

// The encoding of a quorum that is valid, which the frames that are not valid are
// made from: Quorum{Peers: []pid.PID{pidA}, Replicas: []pid.PID{pidB}}.
func quorumEncoding() []byte {
	return wire([]byte{v1, 0x01}, pidA[:], []byte{0x01}, pidB[:], []byte{0x00, 0x00})
}

// Returns a quorum to decode into, every list of which is different to those of the
// quorums that are decoded in these tests.
func priorQuorum() Quorum {
	return Quorum{
		Peers:    []pid.PID{priorPeer},
		Replicas: []pid.PID{priorReplica},
		Outgoing: []pid.PID{priorOutgoing},
		Demoted:  []pid.PID{priorDemoted},
	}
}

// Returns a copy of the quorum that does not share its lists.
func cloneQuorum(q Quorum) Quorum {
	q.Peers = slices.Clone(q.Peers)
	q.Replicas = slices.Clone(q.Replicas)
	q.Outgoing = slices.Clone(q.Outgoing)
	q.Demoted = slices.Clone(q.Demoted)
	return q
}

// The lists are compared in order and a nil list is the same as an empty one, as it
// is encoded. The first PID that is different is reported by its bytes, rather than
// the string of the quorum, so that a failure does not depend on how a quorum or a
// PID is formatted and so that a long list is not printed.
func assertQuorumEqual(t testing.TB, want, got *Quorum) {
	t.Helper()
	assertPIDsEqual(t, "peers", want.Peers, got.Peers)
	assertPIDsEqual(t, "replicas", want.Replicas, got.Replicas)
	assertPIDsEqual(t, "outgoing", want.Outgoing, got.Outgoing)
	assertPIDsEqual(t, "demoted", want.Demoted, got.Demoted)
}

func assertPIDsEqual(t testing.TB, list string, want, got []pid.PID) {
	t.Helper()
	if len(got) != len(want) {
		t.Errorf("%s mismatch: want %d pids, got %d pids", list, len(want), len(got))
		return
	}

	for i := range want {
		if got[i] != want[i] {
			t.Errorf("%s mismatch at position %d: want %x, got %x", list, i, want[i][:], got[i][:])
			return
		}
	}
}

func TestQuorumIsZero(t *testing.T) {
	tests := []struct {
		name   string
		quorum Quorum
		want   bool
	}{
		{name: "zero value", quorum: Quorum{}, want: true},
		{name: "empty lists", quorum: Quorum{Peers: []pid.PID{}, Replicas: []pid.PID{}, Outgoing: []pid.PID{}, Demoted: []pid.PID{}}, want: true},
		{name: "empty lists with capacity", quorum: Quorum{Peers: make([]pid.PID, 0, 3), Replicas: make([]pid.PID, 0, 3), Outgoing: make([]pid.PID, 0, 3), Demoted: make([]pid.PID, 0, 3)}, want: true},
		{name: "peers only", quorum: Quorum{Peers: []pid.PID{pidA}}, want: false},
		{name: "replicas only", quorum: Quorum{Replicas: []pid.PID{pidA}}, want: false},
		{name: "outgoing only", quorum: Quorum{Outgoing: []pid.PID{pidA}}, want: false},
		{name: "demoted only", quorum: Quorum{Demoted: []pid.PID{pidA}}, want: false},
		{name: "peers and replicas", quorum: Quorum{Peers: []pid.PID{pidA, pidB, pidC}, Replicas: []pid.PID{pidD}}, want: false},
		{name: "every list", quorum: Quorum{Peers: []pid.PID{pidA}, Replicas: []pid.PID{pidB}, Outgoing: []pid.PID{pidC}, Demoted: []pid.PID{pidD}}, want: false},

		// A list that holds a node is not empty, even if the PID of the node is zero.
		{name: "zero pid peer", quorum: Quorum{Peers: []pid.PID{pid.None}}, want: false},
		{name: "zero pid demoted", quorum: Quorum{Demoted: []pid.PID{pid.None}}, want: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.quorum.IsZero(); got != tc.want {
				t.Errorf("unexpected result: want %t, got %t", tc.want, got)
			}
		})
	}
}

func TestQuorumSize(t *testing.T) {
	// The size is exactly the number of bytes that the quorum is encoded in: a byte
	// for the version and then, for each of its four lists, the varint of its length
	// and 16 bytes for each of its PIDs. It is counted by hand here.
	tests := []struct {
		name   string
		quorum Quorum
		want   int
	}{
		{name: "zero value", quorum: Quorum{}, want: 5},
		{name: "empty lists", quorum: Quorum{Peers: []pid.PID{}, Replicas: []pid.PID{}, Outgoing: []pid.PID{}, Demoted: []pid.PID{}}, want: 5},
		{name: "single peer", quorum: Quorum{Peers: []pid.PID{pidA}}, want: 21},
		{name: "single demoted", quorum: Quorum{Demoted: []pid.PID{pidA}}, want: 21},
		{name: "three peers", quorum: Quorum{Peers: []pid.PID{pidA, pidB, pidC}}, want: 53},
		{name: "peers and replicas", quorum: Quorum{Peers: []pid.PID{pidA, pidB, pidC}, Replicas: []pid.PID{pidD, pidE}}, want: 85},
		{name: "every list", quorum: Quorum{Peers: []pid.PID{pidA, pidB, pidC}, Replicas: []pid.PID{pidD}, Outgoing: []pid.PID{pidE}, Demoted: []pid.PID{pidF}}, want: 101},
		{name: "zero pids", quorum: Quorum{Peers: []pid.PID{pid.None, pid.None}, Demoted: []pid.PID{pid.None}}, want: 53},
		{name: "longest single byte list length", quorum: Quorum{Peers: seqPIDs(127)}, want: 2037},
		{name: "shortest two byte list length", quorum: Quorum{Peers: seqPIDs(128)}, want: 2054},
		{name: "two byte length of every list", quorum: Quorum{Peers: seqPIDs(128), Replicas: seqPIDs(128), Outgoing: seqPIDs(128), Demoted: seqPIDs(128)}, want: 8201},
		{name: "multi byte list length", quorum: Quorum{Replicas: seqPIDs(200)}, want: 3206},
		{name: "longest two byte list length", quorum: Quorum{Replicas: seqPIDs(16383)}, want: 262134},
		{name: "shortest three byte list length", quorum: Quorum{Replicas: seqPIDs(16384)}, want: 262151},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			size := tc.quorum.Size()
			if size != tc.want {
				t.Fatalf("unexpected size: want %d, got %d", tc.want, size)
			}

			// The size is written before the quorum is encoded, so the quorum must
			// be encoded in exactly that many bytes: no more and no fewer.
			encoder := lani.NewEncoder(nil)
			n, err := tc.quorum.Encode(encoder)
			if err != nil {
				t.Fatalf("could not encode quorum: %v", err)
			}

			if n != size {
				t.Errorf("unexpected number of bytes reported by encode: want %d, got %d", size, n)
			}

			if encoded := len(encoder.Bytes()); encoded != size {
				t.Errorf("unexpected number of bytes encoded: want %d, got %d", size, encoded)
			}

			// The quorum is marshaled as a frame: its size and then its encoding.
			data, err := tc.quorum.MarshalBinary()
			if err != nil {
				t.Fatalf("could not marshal quorum: %v", err)
			}

			if want := len(binary.AppendUvarint(nil, uint64(size))) + size; len(data) != want {
				t.Errorf("unexpected length of the marshaled quorum: want %d, got %d", want, len(data))
			}
		})
	}
}

func TestQuorumEqual(t *testing.T) {
	tests := []struct {
		name string
		a, b Quorum
		want bool
	}{
		{
			name: "zero values",
			a:    Quorum{},
			b:    Quorum{},
			want: true,
		},
		{
			name: "nil and empty lists",
			a:    Quorum{},
			b:    Quorum{Peers: []pid.PID{}, Replicas: []pid.PID{}, Outgoing: []pid.PID{}, Demoted: []pid.PID{}},
			want: true,
		},
		{
			name: "identical peers in different arrays",
			a:    Quorum{Peers: []pid.PID{pidA, pidB, pidC}},
			b:    Quorum{Peers: []pid.PID{pidA, pidB, pidC}},
			want: true,
		},
		{
			name: "identical peers with different capacity",
			a:    Quorum{Peers: []pid.PID{pidA, pidB, pidC}},
			b:    Quorum{Peers: append(make([]pid.PID, 0, 64), pidA, pidB, pidC)},
			want: true,
		},
		{
			name: "identical in every list",
			a:    Quorum{Peers: []pid.PID{pidA, pidB, pidC}, Replicas: []pid.PID{pidD}, Outgoing: []pid.PID{pidE}, Demoted: []pid.PID{pidF}},
			b:    Quorum{Peers: []pid.PID{pidA, pidB, pidC}, Replicas: []pid.PID{pidD}, Outgoing: []pid.PID{pidE}, Demoted: []pid.PID{pidF}},
			want: true,
		},
		{
			name: "identical peers with nil and empty replicas",
			a:    Quorum{Peers: []pid.PID{pidA, pidB, pidC}},
			b:    Quorum{Peers: []pid.PID{pidA, pidB, pidC}, Replicas: []pid.PID{}},
			want: true,
		},
		{
			name: "different peer",
			a:    Quorum{Peers: []pid.PID{pidA, pidB, pidC}},
			b:    Quorum{Peers: []pid.PID{pidA, pidB, pidD}},
			want: false,
		},
		{
			name: "peers that differ in their last byte",
			a:    Quorum{Peers: []pid.PID{{15: 0x01}}},
			b:    Quorum{Peers: []pid.PID{{15: 0x02}}},
			want: false,
		},
		{
			name: "peers in a different order",
			a:    Quorum{Peers: []pid.PID{pidA, pidB, pidC}},
			b:    Quorum{Peers: []pid.PID{pidC, pidB, pidA}},
			want: false,
		},
		{
			name: "peers are a prefix",
			a:    Quorum{Peers: []pid.PID{pidA, pidB}},
			b:    Quorum{Peers: []pid.PID{pidA, pidB, pidC}},
			want: false,
		},
		{
			name: "peers and no peers",
			a:    Quorum{Peers: []pid.PID{pidA, pidB, pidC}},
			b:    Quorum{},
			want: false,
		},
		{
			name: "repeated peer",
			a:    Quorum{Peers: []pid.PID{pidA}},
			b:    Quorum{Peers: []pid.PID{pidA, pidA}},
			want: false,
		},
		{
			name: "zero pid peer and no peers",
			a:    Quorum{Peers: []pid.PID{pid.None}},
			b:    Quorum{},
			want: false,
		},
		{
			name: "different replicas",
			a:    Quorum{Peers: []pid.PID{pidA, pidB, pidC}, Replicas: []pid.PID{pidD}},
			b:    Quorum{Peers: []pid.PID{pidA, pidB, pidC}, Replicas: []pid.PID{pidE}},
			want: false,
		},
		{
			name: "replicas and no replicas",
			a:    Quorum{Peers: []pid.PID{pidA, pidB, pidC}, Replicas: []pid.PID{pidD}},
			b:    Quorum{Peers: []pid.PID{pidA, pidB, pidC}},
			want: false,
		},
		{
			name: "different outgoing",
			a:    Quorum{Peers: []pid.PID{pidA, pidB, pidC}, Outgoing: []pid.PID{pidD}},
			b:    Quorum{Peers: []pid.PID{pidA, pidB, pidC}, Outgoing: []pid.PID{pidE}},
			want: false,
		},
		{
			name: "different demoted",
			a:    Quorum{Peers: []pid.PID{pidA, pidB, pidC}, Demoted: []pid.PID{pidD}},
			b:    Quorum{Peers: []pid.PID{pidA, pidB, pidC}, Demoted: []pid.PID{pidE}},
			want: false,
		},
		{
			name: "same node in a different list",
			a:    Quorum{Peers: []pid.PID{pidA}},
			b:    Quorum{Replicas: []pid.PID{pidA}},
			want: false,
		},
		{
			name: "outgoing and demoted swapped",
			a:    Quorum{Outgoing: []pid.PID{pidA}, Demoted: []pid.PID{pidB}},
			b:    Quorum{Outgoing: []pid.PID{pidB}, Demoted: []pid.PID{pidA}},
			want: false,
		},
		{
			name: "node moved from the end of one list to the start of the next",
			a:    Quorum{Peers: []pid.PID{pidA, pidB}, Replicas: []pid.PID{pidC}},
			b:    Quorum{Peers: []pid.PID{pidA}, Replicas: []pid.PID{pidB, pidC}},
			want: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.a.Equal(&tc.b); got != tc.want {
				t.Errorf("unexpected result for a.Equal(b): want %t, got %t", tc.want, got)
			}

			// Equality must not depend on which quorum is the receiver.
			if got := tc.b.Equal(&tc.a); got != tc.want {
				t.Errorf("unexpected result for b.Equal(a): want %t, got %t", tc.want, got)
			}

			// Every quorum must be equal to itself.
			if !tc.a.Equal(&tc.a) || !tc.b.Equal(&tc.b) {
				t.Errorf("expected each quorum to be equal to itself")
			}

			// Quorums compare the same if and only if they are equal.
			if got := tc.a.Compare(&tc.b) == 0; got != tc.want {
				t.Errorf("unexpected result for a.Compare(b) == 0: want %t, got %t", tc.want, got)
			}
		})
	}
}

func TestQuorumCompare(t *testing.T) {
	tests := []struct {
		name string
		a, b Quorum
		want int
	}{
		{
			name: "zero values",
			a:    Quorum{},
			b:    Quorum{},
			want: 0,
		},
		{
			name: "nil and empty lists",
			a:    Quorum{},
			b:    Quorum{Peers: []pid.PID{}, Replicas: []pid.PID{}, Outgoing: []pid.PID{}, Demoted: []pid.PID{}},
			want: 0,
		},
		{
			name: "identical in every list",
			a:    Quorum{Peers: []pid.PID{pidA, pidB, pidC}, Replicas: []pid.PID{pidD}, Outgoing: []pid.PID{pidE}, Demoted: []pid.PID{pidF}},
			b:    Quorum{Peers: []pid.PID{pidA, pidB, pidC}, Replicas: []pid.PID{pidD}, Outgoing: []pid.PID{pidE}, Demoted: []pid.PID{pidF}},
			want: 0,
		},
		{
			name: "lower peer",
			a:    Quorum{Peers: []pid.PID{pidA}},
			b:    Quorum{Peers: []pid.PID{pidB}},
			want: -1,
		},
		{
			name: "peers that differ in their last byte",
			a:    Quorum{Peers: []pid.PID{{15: 0x01}}},
			b:    Quorum{Peers: []pid.PID{{15: 0x02}}},
			want: -1,
		},
		{
			name: "pids are compared as unsigned bytes",
			a:    Quorum{Peers: []pid.PID{{0: 0x7f}}},
			b:    Quorum{Peers: []pid.PID{{0: 0x80}}},
			want: -1,
		},
		{
			name: "first byte of a pid takes precedence over its last byte",
			a:    Quorum{Peers: []pid.PID{{0: 0x01, 15: 0xff}}},
			b:    Quorum{Peers: []pid.PID{{0: 0x02, 15: 0x00}}},
			want: -1,
		},
		{
			name: "lower last peer",
			a:    Quorum{Peers: []pid.PID{pidA, pidB, pidC}},
			b:    Quorum{Peers: []pid.PID{pidA, pidB, pidD}},
			want: -1,
		},
		{
			name: "first peer that is different takes precedence",
			a:    Quorum{Peers: []pid.PID{pidA, pidF}},
			b:    Quorum{Peers: []pid.PID{pidB, pidA}},
			want: -1,
		},
		{
			name: "peers are a prefix",
			a:    Quorum{Peers: []pid.PID{pidA, pidB}},
			b:    Quorum{Peers: []pid.PID{pidA, pidB, pidC}},
			want: -1,
		},
		{
			name: "lower peer takes precedence over the number of peers",
			a:    Quorum{Peers: []pid.PID{pidA, pidB, pidC}},
			b:    Quorum{Peers: []pid.PID{pidB}},
			want: -1,
		},
		{
			name: "peers in a different order",
			a:    Quorum{Peers: []pid.PID{pidA, pidB}},
			b:    Quorum{Peers: []pid.PID{pidB, pidA}},
			want: -1,
		},
		{
			name: "no peers are before a zero pid peer",
			a:    Quorum{},
			b:    Quorum{Peers: []pid.PID{pid.None}},
			want: -1,
		},
		{
			name: "zero value is before any other quorum",
			a:    Quorum{},
			b:    Quorum{Demoted: []pid.PID{pid.None}},
			want: -1,
		},
		{
			name: "peers take precedence over replicas",
			a:    Quorum{Peers: []pid.PID{pidA}, Replicas: []pid.PID{pidF}},
			b:    Quorum{Peers: []pid.PID{pidB}, Replicas: []pid.PID{pidA}},
			want: -1,
		},
		{
			name: "peers take precedence over every other list",
			a:    Quorum{Peers: []pid.PID{pidA}, Replicas: []pid.PID{maxPID}, Outgoing: []pid.PID{maxPID}, Demoted: []pid.PID{maxPID}},
			b:    Quorum{Peers: []pid.PID{pidB}},
			want: -1,
		},
		{
			name: "lower replica with the same peers",
			a:    Quorum{Peers: []pid.PID{pidA, pidB, pidC}, Replicas: []pid.PID{pidD}},
			b:    Quorum{Peers: []pid.PID{pidA, pidB, pidC}, Replicas: []pid.PID{pidE}},
			want: -1,
		},
		{
			name: "no replicas are before replicas with the same peers",
			a:    Quorum{Peers: []pid.PID{pidA, pidB, pidC}},
			b:    Quorum{Peers: []pid.PID{pidA, pidB, pidC}, Replicas: []pid.PID{pidD}},
			want: -1,
		},
		{
			name: "replicas take precedence over outgoing",
			a:    Quorum{Replicas: []pid.PID{pidA}, Outgoing: []pid.PID{pidF}},
			b:    Quorum{Replicas: []pid.PID{pidB}, Outgoing: []pid.PID{pidA}},
			want: -1,
		},
		{
			name: "lower outgoing with the same peers and replicas",
			a:    Quorum{Peers: []pid.PID{pidA}, Replicas: []pid.PID{pidB}, Outgoing: []pid.PID{pidC}},
			b:    Quorum{Peers: []pid.PID{pidA}, Replicas: []pid.PID{pidB}, Outgoing: []pid.PID{pidD}},
			want: -1,
		},
		{
			name: "outgoing take precedence over demoted",
			a:    Quorum{Outgoing: []pid.PID{pidA}, Demoted: []pid.PID{pidF}},
			b:    Quorum{Outgoing: []pid.PID{pidB}, Demoted: []pid.PID{pidA}},
			want: -1,
		},
		{
			name: "lower demoted with the same peers, replicas, and outgoing",
			a:    Quorum{Peers: []pid.PID{pidA}, Replicas: []pid.PID{pidB}, Outgoing: []pid.PID{pidC}, Demoted: []pid.PID{pidD}},
			b:    Quorum{Peers: []pid.PID{pidA}, Replicas: []pid.PID{pidB}, Outgoing: []pid.PID{pidC}, Demoted: []pid.PID{pidE}},
			want: -1,
		},
		{
			name: "same node in an earlier list is later",
			a:    Quorum{Replicas: []pid.PID{pidA}},
			b:    Quorum{Peers: []pid.PID{pidA}},
			want: -1,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.a.Compare(&tc.b); got != tc.want {
				t.Errorf("unexpected result for a.Compare(b): want %d, got %d", tc.want, got)
			}

			// Swapping the quorums must reverse the order.
			if got := tc.b.Compare(&tc.a); got != -tc.want {
				t.Errorf("unexpected result for b.Compare(a): want %d, got %d", -tc.want, got)
			}

			// Every quorum must compare the same as itself.
			if tc.a.Compare(&tc.a) != 0 || tc.b.Compare(&tc.b) != 0 {
				t.Errorf("expected each quorum to compare the same as itself")
			}

			// Quorums compare the same if and only if they are equal.
			if got, want := tc.a.Equal(&tc.b), tc.want == 0; got != want {
				t.Errorf("unexpected result for a.Equal(b): want %t, got %t", want, got)
			}
		})
	}
}

func TestQuorumCompareSort(t *testing.T) {
	// Compare must order quorums list by list when used to sort them: by the peers,
	// then the replicas, the outgoing, and the demoted nodes.
	want := []Quorum{
		{},
		{Demoted: []pid.PID{pidA}},
		{Outgoing: []pid.PID{pidA}},
		{Replicas: []pid.PID{pidA}},
		{Replicas: []pid.PID{pidA}, Demoted: []pid.PID{pidA}},
		{Peers: []pid.PID{pid.None}},
		{Peers: []pid.PID{pidA}},
		{Peers: []pid.PID{pidA}, Replicas: []pid.PID{pidB}},
		{Peers: []pid.PID{pidA, pidB}},
		{Peers: []pid.PID{pidA, pidB, pidC}},
		{Peers: []pid.PID{pidB}},
		{Peers: []pid.PID{maxPID}},
	}

	got := []Quorum{want[7], want[2], want[9], want[0], want[11], want[5], want[3], want[8], want[1], want[10], want[6], want[4]}
	slices.SortFunc(got, func(a, b Quorum) int { return a.Compare(&b) })

	for i := range want {
		if !got[i].Equal(&want[i]) {
			t.Errorf("unexpected quorum at position %d", i)
			assertQuorumEqual(t, &want[i], &got[i])
		}
	}
}

func TestQuorumEncode(t *testing.T) {
	for _, tc := range quorumEncodings {
		t.Run(tc.name, func(t *testing.T) {
			orig := cloneQuorum(tc.quorum)

			// The quorum is encoded without a frame, after whatever the encoder
			// already holds, as it is when it is a field of another encoding.
			prefix := []byte("prefix")
			encoder := lani.NewEncoder(nil)
			if _, err := encoder.EncodeFixed(prefix); err != nil {
				t.Fatalf("could not encode prefix: %v", err)
			}

			n, err := tc.quorum.Encode(encoder)
			if err != nil {
				t.Fatalf("could not encode quorum: %v", err)
			}

			if n != len(tc.want) {
				t.Errorf("unexpected number of bytes reported: want %d, got %d", len(tc.want), n)
			}

			if want, got := wire(prefix, tc.want), encoder.Bytes(); !bytes.Equal(got, want) {
				t.Errorf("unexpected encoding:\nwant %x\ngot  %x", want, got)
			}

			// Encoding must not modify the quorum.
			assertQuorumEqual(t, &orig, &tc.quorum)
		})
	}
}

func TestQuorumDecode(t *testing.T) {
	for _, tc := range quorumEncodings {
		t.Run(tc.name, func(t *testing.T) {
			// The quorum is decoded without a frame and is followed by a byte that
			// belongs to whatever is decoded after it, which must not be decoded.
			data := wire(tc.want, []byte{0x2a})
			orig := bytes.Clone(data)

			// Every list of a quorum that is decoded into must be replaced.
			got := priorQuorum()
			decoder := lani.NewDecoder(data)
			if err := got.Decode(decoder); err != nil {
				t.Fatalf("could not decode quorum: %v", err)
			}

			assertQuorumEqual(t, &tc.quorum, &got)

			if c, err := decoder.DecodeByte(); err != nil || c != 0x2a {
				t.Errorf("unexpected byte decoded after the quorum: want 0x2a, got %#02x (%v)", c, err)
			}

			if _, err := decoder.DecodeByte(); !errors.Is(err, io.EOF) {
				t.Errorf("expected all of the data to be decoded, got %v", err)
			}

			// Decoding must not modify the input.
			if !bytes.Equal(data, orig) {
				t.Errorf("input was modified by decoding: want %x, got %x", orig, data)
			}
		})
	}
}

func TestQuorumDecodeInvalid(t *testing.T) {
	for _, tc := range quorumInvalid {
		t.Run(tc.name, func(t *testing.T) {
			prior := priorQuorum()
			got := priorQuorum()

			err := got.Decode(lani.NewDecoder(tc.data))
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("unexpected error: want %v, got %v", tc.wantErr, err)
			}

			// A quorum that could not be decoded must not be modified.
			assertQuorumEqual(t, &prior, &got)
		})
	}
}

func TestQuorumMarshalBinary(t *testing.T) {
	for _, tc := range quorumEncodings {
		t.Run(tc.name, func(t *testing.T) {
			orig := cloneQuorum(tc.quorum)

			got, err := tc.quorum.MarshalBinary()
			if err != nil {
				t.Fatalf("could not marshal quorum: %v", err)
			}

			// The output must be exactly the frame with no padding after it.
			if want := frame(tc.want); !bytes.Equal(got, want) {
				t.Errorf("unexpected encoding:\nwant %x\ngot  %x", want, got)
			}

			// Marshaling must not modify the quorum.
			assertQuorumEqual(t, &orig, &tc.quorum)
		})
	}
}

func TestQuorumMarshalBinaryFrame(t *testing.T) {
	// These are written out in full, with the size of the frame, so that the bytes
	// that are stored for a quorum are in these tests without any of them computed.
	tests := []struct {
		name   string
		quorum Quorum
		want   []byte
	}{
		{
			name:   "zero value",
			quorum: Quorum{},
			want:   []byte{0x05, 0x01, 0x00, 0x00, 0x00, 0x00},
		},
		{
			name:   "quorum",
			quorum: Quorum{Peers: []pid.PID{pidA, pidB, pidC}, Replicas: []pid.PID{pidD}},
			want: []byte{
				0x45, 0x01,
				0x03,
				0x20, 0x21, 0x22, 0x23, 0x24, 0x25, 0x26, 0x27, 0x28, 0x29, 0x2a, 0x2b, 0x2c, 0x2d, 0x2e, 0x2f,
				0x30, 0x31, 0x32, 0x33, 0x34, 0x35, 0x36, 0x37, 0x38, 0x39, 0x3a, 0x3b, 0x3c, 0x3d, 0x3e, 0x3f,
				0x40, 0x41, 0x42, 0x43, 0x44, 0x45, 0x46, 0x47, 0x48, 0x49, 0x4a, 0x4b, 0x4c, 0x4d, 0x4e, 0x4f,
				0x01,
				0x50, 0x51, 0x52, 0x53, 0x54, 0x55, 0x56, 0x57, 0x58, 0x59, 0x5a, 0x5b, 0x5c, 0x5d, 0x5e, 0x5f,
				0x00,
				0x00,
			},
		},
		{
			name:   "two byte frame size",
			quorum: Quorum{Peers: []pid.PID{pidA, pidB, pidC}, Replicas: []pid.PID{pidD}, Outgoing: []pid.PID{pidE, pidF}, Demoted: []pid.PID{pidE, pidF}},
			want: []byte{
				0x85, 0x01, 0x01,
				0x03,
				0x20, 0x21, 0x22, 0x23, 0x24, 0x25, 0x26, 0x27, 0x28, 0x29, 0x2a, 0x2b, 0x2c, 0x2d, 0x2e, 0x2f,
				0x30, 0x31, 0x32, 0x33, 0x34, 0x35, 0x36, 0x37, 0x38, 0x39, 0x3a, 0x3b, 0x3c, 0x3d, 0x3e, 0x3f,
				0x40, 0x41, 0x42, 0x43, 0x44, 0x45, 0x46, 0x47, 0x48, 0x49, 0x4a, 0x4b, 0x4c, 0x4d, 0x4e, 0x4f,
				0x01,
				0x50, 0x51, 0x52, 0x53, 0x54, 0x55, 0x56, 0x57, 0x58, 0x59, 0x5a, 0x5b, 0x5c, 0x5d, 0x5e, 0x5f,
				0x02,
				0x60, 0x61, 0x62, 0x63, 0x64, 0x65, 0x66, 0x67, 0x68, 0x69, 0x6a, 0x6b, 0x6c, 0x6d, 0x6e, 0x6f,
				0x70, 0x71, 0x72, 0x73, 0x74, 0x75, 0x76, 0x77, 0x78, 0x79, 0x7a, 0x7b, 0x7c, 0x7d, 0x7e, 0x7f,
				0x02,
				0x60, 0x61, 0x62, 0x63, 0x64, 0x65, 0x66, 0x67, 0x68, 0x69, 0x6a, 0x6b, 0x6c, 0x6d, 0x6e, 0x6f,
				0x70, 0x71, 0x72, 0x73, 0x74, 0x75, 0x76, 0x77, 0x78, 0x79, 0x7a, 0x7b, 0x7c, 0x7d, 0x7e, 0x7f,
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := tc.quorum.MarshalBinary()
			if err != nil {
				t.Fatalf("could not marshal quorum: %v", err)
			}

			if !bytes.Equal(got, tc.want) {
				t.Errorf("unexpected encoding:\nwant %x\ngot  %x", tc.want, got)
			}

			var quorum Quorum
			if err := quorum.UnmarshalBinary(tc.want); err != nil {
				t.Fatalf("could not unmarshal quorum: %v", err)
			}

			assertQuorumEqual(t, &tc.quorum, &quorum)
		})
	}
}

func TestQuorumAppendBinary(t *testing.T) {
	// The buffers are sized from the spare capacity that the quorum is appended to
	// without allocating: exactly the length of its frame.
	buffers := []struct {
		name string
		buf  func(required int) []byte
		// inPlace is true when the spare capacity is large enough that the
		// quorum must be appended to the backing array of the buffer.
		inPlace bool
	}{
		{name: "nil buffer", buf: func(int) []byte { return nil }},
		{name: "empty buffer without capacity", buf: func(int) []byte { return []byte{} }},
		{name: "empty buffer with capacity", buf: func(n int) []byte { return filled(0, n) }, inPlace: true},
		{name: "full buffer", buf: func(int) []byte { return filled(4, 4) }},
		{name: "spare capacity smaller than the quorum", buf: func(int) []byte { return filled(4, 6) }},
		{name: "spare capacity one byte short", buf: func(n int) []byte { return filled(4, 4+n-1) }},
		{name: "spare capacity exact", buf: func(n int) []byte { return filled(4, 4+n) }, inPlace: true},
		{name: "spare capacity ample", buf: func(n int) []byte { return filled(4, 4+2*n) }, inPlace: true},
		{name: "full buffer longer than the quorum", buf: func(n int) []byte { return filled(2*n, 2*n) }},
		{name: "buffer longer than the quorum with spare capacity", buf: func(n int) []byte { return filled(2*n, 3*n) }, inPlace: true},
	}

	for _, tc := range quorumEncodings {
		t.Run(tc.name, func(t *testing.T) {
			encoded := frame(tc.want)

			marshaled, err := tc.quorum.MarshalBinary()
			if err != nil {
				t.Fatalf("could not marshal quorum: %v", err)
			}

			for _, bc := range buffers {
				t.Run(bc.name, func(t *testing.T) {
					buf := bc.buf(len(encoded))
					orig := bytes.Clone(buf)

					got, err := tc.quorum.AppendBinary(buf)
					if err != nil {
						t.Fatalf("could not append quorum: %v", err)
					}

					// An appender must not mutate any bytes within b[:len(b)].
					if !bytes.Equal(buf, orig) {
						t.Errorf("buffer was modified by appending:\nwant %x\ngot  %x", orig, buf)
					}

					// The result must be the original buffer followed by exactly
					// the frame, with no padding after it.
					if want := wire(orig, encoded); !bytes.Equal(got, want) {
						t.Fatalf("unexpected result:\nwant %x\ngot  %x", want, got)
					}

					// The appended bytes must be the same as the marshaled quorum.
					if !bytes.Equal(got[len(orig):], marshaled) {
						t.Errorf("appended bytes do not match MarshalBinary:\nwant %x\ngot  %x", marshaled, got[len(orig):])
					}

					// A larger slice must be allocated if and only if the frame
					// does not fit in the spare capacity of the buffer.
					if inPlace := sameArray(got, buf); inPlace != bc.inPlace {
						t.Errorf("unexpected append in place: want %t, got %t", bc.inPlace, inPlace)
					}
				})
			}
		})
	}
}

func TestQuorumAppendBinarySequence(t *testing.T) {
	appendAll := func(t *testing.T, buf []byte) []byte {
		t.Helper()

		var want []byte
		for i, tc := range quorumEncodings {
			var err error
			if buf, err = tc.quorum.AppendBinary(buf); err != nil {
				t.Fatalf("could not append quorum %d: %v", i, err)
			}

			// Every append must extend the buffer by exactly one frame and leave
			// the quorums appended before it intact.
			if want = append(want, frame(tc.want)...); !bytes.Equal(buf, want) {
				t.Fatalf("unexpected buffer after appending quorum %d:\nwant %x\ngot  %x", i, want, buf)
			}
		}
		return buf
	}

	buf := appendAll(t, nil)

	// The quorums must be decodable back out of the buffer in order: each one from
	// the bytes of its frame, and one after another from a stream of the buffer.
	offset, src := 0, bytes.NewReader(buf)
	for i, tc := range quorumEncodings {
		length := len(frame(tc.want))

		got := priorQuorum()
		if err := got.UnmarshalBinary(buf[offset : offset+length]); err != nil {
			t.Fatalf("could not unmarshal quorum %d: %v", i, err)
		}
		assertQuorumEqual(t, &tc.quorum, &got)

		got = priorQuorum()
		if n, err := got.ReadFrom(src); err != nil || n != int64(length) {
			t.Fatalf("could not read quorum %d: read %d of %d bytes: %v", i, n, length, err)
		}
		assertQuorumEqual(t, &tc.quorum, &got)

		offset += length
	}

	// Truncating the buffer for reuse must append the same bytes without
	// allocating, since it already has the capacity for these quorums.
	reused := appendAll(t, buf[:0])
	if !sameArray(reused, buf) {
		t.Errorf("expected the reused buffer to be appended in place, got a new allocation")
	}
}

func TestQuorumUnmarshalBinary(t *testing.T) {
	for _, tc := range quorumEncodings {
		t.Run(tc.name, func(t *testing.T) {
			data := frame(tc.want)
			orig := bytes.Clone(data)

			// Every list of a quorum that is decoded into must be replaced.
			got := priorQuorum()
			if err := got.UnmarshalBinary(data); err != nil {
				t.Fatalf("could not unmarshal quorum: %v", err)
			}

			// Decoding must not modify the input.
			if !bytes.Equal(data, orig) {
				t.Errorf("input was modified by unmarshaling: want %x, got %x", orig, data)
			}

			assertQuorumEqual(t, &tc.quorum, &got)
		})
	}
}

func TestQuorumUnmarshalBinaryInvalid(t *testing.T) {
	check := func(t *testing.T, data []byte, wantErr error) {
		t.Helper()
		orig := bytes.Clone(data)

		prior := priorQuorum()
		got := priorQuorum()

		err := got.UnmarshalBinary(data)
		if !errors.Is(err, wantErr) {
			t.Fatalf("unexpected error: want %v, got %v", wantErr, err)
		}

		// Decoding must not modify the input when it fails either.
		if !bytes.Equal(data, orig) {
			t.Errorf("input was modified by unmarshaling: want %x, got %x", orig, data)
		}

		// A quorum that could not be decoded must not be modified.
		assertQuorumEqual(t, &prior, &got)
	}

	t.Run("frame", func(t *testing.T) {
		for _, tc := range invalidFrames(quorumEncoding()) {
			t.Run(tc.name, func(t *testing.T) {
				check(t, tc.data, tc.wantErr)
			})
		}
	})

	t.Run("encoding", func(t *testing.T) {
		for _, tc := range quorumInvalid {
			t.Run(tc.name, func(t *testing.T) {
				check(t, frame(tc.data), tc.wantErr)
			})
		}
	})
}

func TestQuorumTrailingData(t *testing.T) {
	encoding := quorumEncoding()
	want := Quorum{Peers: []pid.PID{pidA}, Replicas: []pid.PID{pidB}}

	// Bytes that would be decoded as another quorum, or as part of this one, if they
	// were not rejected.
	trailing := [][]byte{{0x00}, {0xff}, {0x00, 0x00, 0xff}, pidC[:], encoding, frame(encoding)}

	// The data that is unmarshaled must be exactly one frame: the bytes that follow
	// it are found before any of it is decoded, so the quorum is not modified.
	t.Run("after the frame", func(t *testing.T) {
		for i, extra := range trailing {
			t.Run(fmt.Sprintf("trailing %d", i), func(t *testing.T) {
				prior := priorQuorum()
				got := priorQuorum()

				err := got.UnmarshalBinary(wire(frame(encoding), extra))
				if !errors.Is(err, lani.ErrTrailingData) {
					t.Fatalf("unexpected error: want %v, got %v", lani.ErrTrailingData, err)
				}

				assertQuorumEqual(t, &prior, &got)
			})
		}
	})

	// A stream is one frame after another, so the bytes that follow a frame are
	// left in the reader and are not an error.
	t.Run("after the frame in a stream", func(t *testing.T) {
		for i, extra := range trailing {
			t.Run(fmt.Sprintf("trailing %d", i), func(t *testing.T) {
				src := bytes.NewReader(wire(frame(encoding), extra))

				got := priorQuorum()
				n, err := got.ReadFrom(src)
				if err != nil {
					t.Fatalf("could not read quorum: %v", err)
				}

				if want := int64(len(frame(encoding))); n != want {
					t.Errorf("unexpected number of bytes read: want %d, got %d", want, n)
				}

				if src.Len() != len(extra) {
					t.Errorf("expected %d bytes to be left in the reader, got %d", len(extra), src.Len())
				}

				assertQuorumEqual(t, &want, &got)
			})
		}
	})

	// The frame must be exactly one encoding: bytes that remain inside of it after
	// the quorum is decoded are an error, and all of the frame is read from a stream.
	// They are only found once the quorum has been decoded from the frame, but the
	// quorum that was decoded is rejected with them: the quorum is not modified.
	t.Run("inside of the frame", func(t *testing.T) {
		for i, extra := range trailing {
			t.Run(fmt.Sprintf("trailing %d", i), func(t *testing.T) {
				data := frame(encoding, extra)
				prior := priorQuorum()

				got := priorQuorum()
				if err := got.UnmarshalBinary(data); !errors.Is(err, lani.ErrTrailingData) {
					t.Fatalf("unexpected error unmarshaling: want %v, got %v", lani.ErrTrailingData, err)
				}

				assertQuorumEqual(t, &prior, &got)

				got = priorQuorum()
				n, err := got.ReadFrom(bytes.NewReader(data))
				if !errors.Is(err, lani.ErrTrailingData) {
					t.Fatalf("unexpected error reading: want %v, got %v", lani.ErrTrailingData, err)
				}

				if n != int64(len(data)) {
					t.Errorf("unexpected number of bytes read: want %d, got %d", len(data), n)
				}

				assertQuorumEqual(t, &prior, &got)
			})
		}
	})
}

func TestQuorumDecodeCopiesData(t *testing.T) {
	// The ways that a quorum is decoded: each of them must decode into new lists.
	decoders := []struct {
		name   string
		decode func(q *Quorum, data []byte) error
	}{
		{
			name:   "unmarshal",
			decode: func(q *Quorum, data []byte) error { return q.UnmarshalBinary(data) },
		},
		{
			name: "read",
			decode: func(q *Quorum, data []byte) error {
				_, err := q.ReadFrom(bytes.NewReader(data))
				return err
			},
		},
	}

	for _, dc := range decoders {
		t.Run(dc.name, func(t *testing.T) {
			data := frame(quorumEncoding())
			orig := bytes.Clone(data)

			// A copy of a quorum shares its lists with the quorum that it is a copy
			// of, so the lists of a quorum that is decoded into must be replaced
			// and not written to: the quorum that shares them must not change.
			shared := priorQuorum()
			quorum := shared

			if err := dc.decode(&quorum, data); err != nil {
				t.Fatalf("could not decode quorum: %v", err)
			}

			// Decoding must not modify the input.
			if !bytes.Equal(data, orig) {
				t.Fatalf("input was modified by decoding: want %x, got %x", orig, data)
			}

			prior := priorQuorum()
			assertQuorumEqual(t, &prior, &shared)

			// Mutating the input after decoding must not change the quorum.
			for i := range data {
				data[i] = 0xff
			}

			assertQuorumEqual(t, &Quorum{Peers: []pid.PID{pidA}, Replicas: []pid.PID{pidB}}, &quorum)
		})
	}
}

func TestQuorumReadFrom(t *testing.T) {
	// Continuation bytes would change the frame if any were read as part of it.
	trailing := bytes.Repeat([]byte{0xff}, 32)

	for _, tc := range quorumEncodings {
		t.Run(tc.name, func(t *testing.T) {
			for _, rc := range streamReaders {
				t.Run(rc.name, func(t *testing.T) {
					// The quorum is followed by more of the stream, which must be
					// left in the reader for whatever reads from it next.
					encoded := frame(tc.want)
					stream := wire(encoded, trailing)

					// Every list of a quorum that is decoded into must be replaced.
					got := priorQuorum()

					src := bytes.NewReader(stream)
					n, err := got.ReadFrom(rc.wrap(src))
					if err != nil {
						t.Fatalf("could not read quorum: %v", err)
					}

					if n != int64(len(encoded)) {
						t.Errorf("unexpected number of bytes read: want %d, got %d", len(encoded), n)
					}

					if consumed := int64(len(stream) - src.Len()); consumed != n {
						t.Errorf("reported %d bytes read but consumed %d bytes from the reader", n, consumed)
					}

					assertQuorumEqual(t, &tc.quorum, &got)
				})
			}
		})
	}
}

func TestQuorumReadFromInvalid(t *testing.T) {
	// Nothing is read after the bytes that show that the input is not a frame.
	t.Run("frame", func(t *testing.T) {
		for _, tc := range invalidFrames(quorumEncoding()) {
			t.Run(tc.name, func(t *testing.T) {
				for _, rc := range streamReaders {
					t.Run(rc.name, func(t *testing.T) {
						prior := priorQuorum()
						got := priorQuorum()

						src := bytes.NewReader(tc.data)
						n, err := got.ReadFrom(rc.wrap(src))
						if !errors.Is(err, tc.readErr) {
							t.Fatalf("unexpected error: want %v, got %v", tc.readErr, err)
						}

						if n != tc.readN {
							t.Errorf("unexpected number of bytes read: want %d, got %d", tc.readN, n)
						}

						if consumed := int64(len(tc.data) - src.Len()); consumed != n {
							t.Errorf("reported %d bytes read but consumed %d bytes from the reader", n, consumed)
						}

						// A quorum that could not be decoded must not be modified.
						assertQuorumEqual(t, &prior, &got)
					})
				}
			})
		}
	})

	// All of a frame is read before its encoding is decoded, so a quorum that
	// cannot be decoded leaves the reader at the start of whatever follows it.
	t.Run("encoding", func(t *testing.T) {
		next := Quorum{Peers: []pid.PID{pidD, pidE, pidF}, Replicas: []pid.PID{maxPID}, Demoted: []pid.PID{pidA}}
		following, err := next.MarshalBinary()
		if err != nil {
			t.Fatalf("could not marshal quorum: %v", err)
		}

		for _, tc := range quorumInvalid {
			t.Run(tc.name, func(t *testing.T) {
				for _, rc := range streamReaders {
					t.Run(rc.name, func(t *testing.T) {
						invalid := frame(tc.data)
						stream := wire(invalid, following)

						prior := priorQuorum()
						got := priorQuorum()

						src := bytes.NewReader(stream)
						r := rc.wrap(src)

						n, err := got.ReadFrom(r)
						if wantErr := readError(tc.wantErr); !errors.Is(err, wantErr) {
							t.Fatalf("unexpected error: want %v, got %v", wantErr, err)
						}

						if n != int64(len(invalid)) {
							t.Errorf("unexpected number of bytes read: want %d, got %d", len(invalid), n)
						}

						if consumed := int64(len(stream) - src.Len()); consumed != n {
							t.Errorf("reported %d bytes read but consumed %d bytes from the reader", n, consumed)
						}

						// A quorum that could not be decoded must not be modified.
						assertQuorumEqual(t, &prior, &got)

						if n, err = got.ReadFrom(r); err != nil || n != int64(len(following)) {
							t.Fatalf("could not read the quorum that follows: read %d of %d bytes: %v", n, len(following), err)
						}

						assertQuorumEqual(t, &next, &got)
					})
				}
			})
		}
	})
}

func TestQuorumReadFromSequence(t *testing.T) {
	// The number of PIDs that are encoded in a chunk of a frame: lists are sized
	// around it so that quorums are read on both sides of a chunk and across chunks.
	const chunk = frameChunk / 16

	quorums := []Quorum{
		{Peers: []pid.PID{pidA, pidB, pidC}},
		{},
		{Peers: []pid.PID{pidA, pidB, pidC}, Replicas: []pid.PID{pidD}},
		{Peers: []pid.PID{pidA, pidB, pidC}, Replicas: []pid.PID{pidD}, Outgoing: []pid.PID{pidE}, Demoted: []pid.PID{pidF}},
		{Peers: []pid.PID{maxPID}, Demoted: []pid.PID{maxPID}},
		{Peers: []pid.PID{pidA}, Replicas: seqPIDs(chunk - 1)},
		{Peers: []pid.PID{pidB}, Replicas: seqPIDs(chunk)},
		{Peers: []pid.PID{pidC}, Replicas: seqPIDs(chunk + 1)},
		{Peers: seqPIDs(3*chunk + 5), Outgoing: []pid.PID{pidD}},
		{Demoted: []pid.PID{pidF}},
	}

	var buf bytes.Buffer
	sizes := make([]int64, len(quorums))
	for i := range quorums {
		var err error
		if sizes[i], err = quorums[i].WriteTo(&buf); err != nil {
			t.Fatalf("could not write quorum %d: %v", i, err)
		}
	}

	for _, rc := range streamReaders {
		t.Run(rc.name, func(t *testing.T) {
			// Every quorum must be read back in order, each read leaving the reader
			// at the start of the next quorum and replacing the quorum that was read
			// before it.
			src := bytes.NewReader(buf.Bytes())
			r := rc.wrap(src)

			var got Quorum
			for i := range quorums {
				n, err := got.ReadFrom(r)
				if err != nil {
					t.Fatalf("could not read quorum %d: %v", i, err)
				}

				if n != sizes[i] {
					t.Errorf("unexpected number of bytes read for quorum %d: want %d, got %d", i, sizes[i], n)
				}

				assertQuorumEqual(t, &quorums[i], &got)
			}

			// The end of the stream is only a clean EOF on a quorum boundary.
			prior := priorQuorum()
			got = priorQuorum()

			n, err := got.ReadFrom(r)
			if !errors.Is(err, io.EOF) {
				t.Fatalf("unexpected error at the end of the stream: want %v, got %v", io.EOF, err)
			}

			if n != 0 {
				t.Errorf("expected no bytes read at the end of the stream, got %d", n)
			}

			assertQuorumEqual(t, &prior, &got)
		})
	}
}

func TestQuorumReadFromError(t *testing.T) {
	tests := []struct {
		name   string
		quorum Quorum
	}{
		{name: "one byte frame size", quorum: Quorum{Peers: []pid.PID{pidA, pidB, pidC}, Replicas: []pid.PID{pidD}}},
		{name: "two byte frame size", quorum: Quorum{Peers: []pid.PID{pidA, pidB, pidC}, Replicas: []pid.PID{pidD}, Outgoing: []pid.PID{pidE, pidF}, Demoted: []pid.PID{pidE, pidF}}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			data, err := tc.quorum.MarshalBinary()
			if err != nil {
				t.Fatalf("could not marshal quorum: %v", err)
			}

			// The reader fails before the quorum and after every byte of it but the
			// last: in the size of the frame and in every list of the quorum.
			for read := range len(data) {
				prior := priorQuorum()
				got := priorQuorum()

				// An error from the reader must be returned as it is, along with
				// the number of bytes that were read before it.
				r := io.MultiReader(bytes.NewReader(data[:read]), iotest.ErrReader(io.ErrClosedPipe))
				n, err := got.ReadFrom(r)
				if !errors.Is(err, io.ErrClosedPipe) {
					t.Fatalf("unexpected error after %d bytes: want %v, got %v", read, io.ErrClosedPipe, err)
				}

				if n != int64(read) {
					t.Errorf("unexpected number of bytes read: want %d, got %d", read, n)
				}

				assertQuorumEqual(t, &prior, &got)
			}
		})
	}
}

func TestQuorumWriteTo(t *testing.T) {
	for _, tc := range quorumEncodings {
		t.Run(tc.name, func(t *testing.T) {
			orig := cloneQuorum(tc.quorum)
			encoded := frame(tc.want)

			// The quorum is written after whatever the writer already holds.
			prefix := []byte("prefix")
			w := &recordWriter{}
			w.Buffer.Write(prefix)

			n, err := tc.quorum.WriteTo(w)
			if err != nil {
				t.Fatalf("could not write quorum: %v", err)
			}

			if n != int64(len(encoded)) {
				t.Errorf("unexpected number of bytes written: want %d, got %d", len(encoded), n)
			}

			// Exactly the frame must be written, with no padding after it.
			if want := wire(prefix, encoded); !bytes.Equal(w.Bytes(), want) {
				t.Errorf("unexpected bytes written:\nwant %x\ngot  %x", want, w.Bytes())
			}

			// The frame is written all at once so that a writer that is shared is
			// not given part of a quorum.
			if w.calls != 1 {
				t.Errorf("expected the quorum to be written in a single write, got %d writes", w.calls)
			}

			// Writing must not modify the quorum.
			assertQuorumEqual(t, &orig, &tc.quorum)
		})
	}
}

func TestQuorumWriteToError(t *testing.T) {
	tests := []struct {
		name   string
		quorum Quorum
	}{
		{name: "zero value", quorum: Quorum{}},
		{name: "small quorum", quorum: Quorum{Peers: []pid.PID{pidA, pidB, pidC}, Replicas: []pid.PID{pidD}}},
		{name: "large quorum", quorum: Quorum{Peers: []pid.PID{pidA, pidB, pidC}, Replicas: seqPIDs(4096)}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			data, err := tc.quorum.MarshalBinary()
			if err != nil {
				t.Fatalf("could not marshal quorum: %v", err)
			}

			// The writer fails before the quorum, part way through it, and on its
			// last byte.
			for _, limit := range []int{0, 1, len(data) / 2, len(data) - 1} {
				t.Run(fmt.Sprintf("after %d bytes", limit), func(t *testing.T) {
					// An error from the writer must be returned as it is, along
					// with the number of bytes that were written before it.
					n, err := tc.quorum.WriteTo(&limitWriter{limit: limit})
					if !errors.Is(err, io.ErrClosedPipe) {
						t.Fatalf("unexpected error: want %v, got %v", io.ErrClosedPipe, err)
					}

					if n != int64(limit) {
						t.Errorf("unexpected number of bytes written: want %d, got %d", limit, n)
					}
				})
			}
		})
	}
}

// The ways that a quorum is encoded and then decoded into another quorum.
var quorumCodecs = []struct {
	name      string
	roundTrip func(src, dst *Quorum) error
}{
	{
		name: "binary",
		roundTrip: func(src, dst *Quorum) error {
			data, err := src.MarshalBinary()
			if err != nil {
				return err
			}
			return dst.UnmarshalBinary(data)
		},
	},
	{
		name: "append",
		roundTrip: func(src, dst *Quorum) error {
			data, err := src.AppendBinary(nil)
			if err != nil {
				return err
			}
			return dst.UnmarshalBinary(data)
		},
	},
	{
		name: "stream",
		roundTrip: func(src, dst *Quorum) error {
			var buf bytes.Buffer
			if _, err := src.WriteTo(&buf); err != nil {
				return err
			}

			_, err := dst.ReadFrom(&buf)
			return err
		},
	},
	{
		name: "encoder",
		roundTrip: func(src, dst *Quorum) error {
			encoder := lani.NewEncoder(nil)
			if _, err := src.Encode(encoder); err != nil {
				return err
			}
			return dst.Decode(lani.NewDecoder(encoder.Bytes()))
		},
	},
}

func TestQuorumRoundTrip(t *testing.T) {
	type testCase struct {
		name   string
		quorum Quorum
	}

	tests := []testCase{
		{name: "five peers", quorum: Quorum{Peers: seqPIDs(5)}},
		{name: "list length boundary below", quorum: Quorum{Peers: seqPIDs(127)}},
		{name: "list length boundary above", quorum: Quorum{Peers: seqPIDs(128)}},
		{name: "every list at the list length boundary", quorum: Quorum{Peers: seqPIDs(128), Replicas: seqPIDs(127), Outgoing: seqPIDs(128), Demoted: seqPIDs(127)}},
		{name: "large quorum", quorum: Quorum{Peers: seqPIDs(7), Replicas: seqPIDs(1 << 12)}},
		{name: "longer than a frame chunk", quorum: Quorum{Peers: seqPIDs(7), Replicas: seqPIDs(1 << 14), Demoted: seqPIDs(3)}},
		{name: "pids that are the bytes of a version and list lengths", quorum: Quorum{Peers: []pid.PID{{v1, 0x00, 0x00, 0x00, 0x00}, {v1, 0x01}}, Demoted: []pid.PID{{0x80, 0x80, 0x01}}}},
	}

	for _, ec := range quorumEncodings {
		tests = append(tests, testCase{name: ec.name, quorum: ec.quorum})
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			for _, cc := range quorumCodecs {
				t.Run(cc.name, func(t *testing.T) {
					// Every list of a quorum that is decoded into must be replaced.
					got := priorQuorum()
					if err := cc.roundTrip(&tc.quorum, &got); err != nil {
						t.Fatalf("could not round trip quorum: %v", err)
					}

					assertQuorumEqual(t, &tc.quorum, &got)

					if !got.Equal(&tc.quorum) {
						t.Errorf("expected the decoded quorum to be equal to the quorum")
					}
				})
			}
		})
	}
}

func FuzzQuorumUnmarshalBinary(f *testing.F) {
	for _, tc := range quorumEncodings {
		f.Add(frame(tc.want))
	}

	for _, tc := range invalidFrames(quorumEncoding()) {
		f.Add(tc.data)
	}

	for _, tc := range quorumInvalid {
		f.Add(frame(tc.data))
	}

	f.Fuzz(func(t *testing.T, data []byte) {
		orig := bytes.Clone(data)

		// Arbitrary input must return an error rather than panic, and must
		// never be modified.
		quorum := priorQuorum()
		err := quorum.UnmarshalBinary(data)
		if !bytes.Equal(data, orig) {
			t.Fatalf("input was modified by unmarshaling: want %x, got %x", orig, data)
		}

		// A quorum is only modified by input that it is decoded from.
		if err != nil {
			prior := priorQuorum()
			assertQuorumEqual(t, &prior, &quorum)
			return
		}

		// Anything that decodes successfully must survive a round trip.
		buf, err := quorum.MarshalBinary()
		if err != nil {
			t.Fatalf("could not marshal decoded quorum: %v", err)
		}

		var got Quorum
		if err := got.UnmarshalBinary(buf); err != nil {
			t.Fatalf("could not unmarshal re-encoded quorum: %v", err)
		}

		assertQuorumEqual(t, &quorum, &got)
	})
}

func FuzzQuorumReadFrom(f *testing.F) {
	for _, tc := range quorumEncodings {
		f.Add(frame(tc.want))
		f.Add(wire(frame(tc.want), []byte{0xff, 0xff}))
	}

	for _, tc := range invalidFrames(quorumEncoding()) {
		f.Add(tc.data)
	}

	for _, tc := range quorumInvalid {
		f.Add(frame(tc.data))
	}

	f.Fuzz(func(t *testing.T, data []byte) {
		got := priorQuorum()
		src := bytes.NewReader(data)
		n, err := got.ReadFrom(src)

		if consumed := int64(len(data) - src.Len()); consumed != n {
			t.Fatalf("reported %d bytes read but consumed %d bytes from the reader", n, consumed)
		}

		// Reading a quorum from a stream must agree with decoding the same bytes:
		// the bytes that were read are exactly the frame that the quorum is in.
		var want Quorum
		if err == nil {
			if err := want.UnmarshalBinary(data[:n]); err != nil {
				t.Fatalf("read a quorum from %d bytes that could not be unmarshaled: %v", n, err)
			}

			assertQuorumEqual(t, &want, &got)
			return
		}

		// A stream that a quorum cannot be read from is not a marshaled quorum.
		if want.UnmarshalBinary(data) == nil {
			t.Fatalf("unmarshaled a quorum that could not be read from a stream: %v", err)
		}

		// A quorum is only modified by a stream that it is read from.
		prior := priorQuorum()
		assertQuorumEqual(t, &prior, &got)
	})
}
