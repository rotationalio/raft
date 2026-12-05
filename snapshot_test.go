package raft

import (
	"bytes"
	"encoding"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"slices"
	"testing"
	"testing/iotest"
	"time"

	"go.rtnl.ai/raft/lani"
	"go.rtnl.ai/raft/pid"
)

// The encoding methods have pointer receivers, so only a pointer to a snapshot is
// marshaled, appended, written, and encoded.
var (
	_ encoding.BinaryMarshaler   = (*Snapshot)(nil)
	_ encoding.BinaryUnmarshaler = (*Snapshot)(nil)
	_ encoding.BinaryAppender    = (*Snapshot)(nil)
	_ io.WriterTo                = (*Snapshot)(nil)
	_ io.ReaderFrom              = (*Snapshot)(nil)
	_ lani.Encodable             = (*Snapshot)(nil)
	_ lani.Decodable             = (*Snapshot)(nil)
	_ slog.LogValuer             = Snapshot{}
	_ fmt.Stringer               = Snapshot{}
)

var (
	// Every byte is different, so a byte that is moved or dropped is detected.
	seqLeader = pid.PID{0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f}
	maxLeader = pid.PID{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}

	// The leader of snapshots that are decoded into: decoding must replace it, and
	// failing to decode must not.
	priorLeader = pid.PID{0xee, 0xee, 0xee, 0xee, 0xee, 0xee, 0xee, 0xee, 0xee, 0xee, 0xee, 0xee, 0xee, 0xee, 0xee, 0xee}
)

// A timestamp is encoded as the varint of its nanoseconds since the Unix epoch, which
// are signed and so are written in the zig-zag encoding: these are paired with the
// encodings that were worked out by hand for them. The zero time, a snapshot without
// a timestamp, is encoded as zero: a single zero byte.
var (
	// The Unix epoch is zero nanoseconds, which is the encoding of the zero time, so
	// a snapshot that was created at exactly the epoch cannot be encoded.
	epoch = time.Unix(0, 0)

	// 2026-11-30T13:42:07.123456789Z is 1796046127123456789ns after the epoch, which
	// is 3592092254246913578 in the zig-zag encoding.
	created       = time.Date(2026, time.November, 30, 13, 42, 7, 123456789, time.UTC)
	createdVarint = []byte{0xaa, 0x8c, 0xc7, 0xf6, 0xf9, 0x9b, 0xeb, 0xec, 0x31}

	// The latest timestamp that has nanoseconds since the epoch, math.MaxInt64, which
	// is math.MaxUint64-1 in the zig-zag encoding.
	maxCreated       = time.Unix(0, math.MaxInt64)
	maxCreatedVarint = []byte{0xfe, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01}

	// The earliest timestamp that has nanoseconds since the epoch, math.MinInt64,
	// which is math.MaxUint64 in the zig-zag encoding and so is encoded as maxVarint:
	// the longest encoding that a timestamp can have.
	minCreated = time.Unix(0, math.MinInt64)

	// A nanosecond before the epoch is -1, which is 1 in the zig-zag encoding.
	beforeEpoch = time.Unix(0, -1)
)

// The encoding of a snapshot is hand-encoded in these tests so that the expected
// bytes are independent of the implementation: a byte for the version, uvarint term,
// uvarint index, the 16 bytes of the leader, varint created timestamp, uvarint data
// length, and then the data.
//
// A snapshot is marshaled, appended, and written as the frame of its encoding, and is
// unmarshaled and read from it: every one of those must produce exactly the frame of
// these bytes for the snapshot, or the snapshot from the frame of them.
var snapshotEncodings = []struct {
	name     string
	snapshot Snapshot
	want     []byte
}{
	{
		name:     "zero value",
		snapshot: Snapshot{},
		want:     wire([]byte{v1, 0x00, 0x00}, make([]byte, 16), []byte{0x00, 0x00}),
	},
	{
		name:     "no timestamp",
		snapshot: Snapshot{Term: 1, Index: 2, Leader: seqLeader, Data: []byte("a")},
		want:     wire([]byte{v1, 0x01, 0x02}, seqLeader[:], []byte{0x00, 0x01, 'a'}),
	},
	{
		name:     "nil data",
		snapshot: Snapshot{Term: 1, Index: 2, Leader: seqLeader, Created: time.Unix(0, 3)},
		want:     wire([]byte{v1, 0x01, 0x02}, seqLeader[:], []byte{0x06, 0x00}),
	},
	{
		name:     "empty data",
		snapshot: Snapshot{Term: 1, Index: 2, Leader: seqLeader, Created: time.Unix(0, 3), Data: []byte{}},
		want:     wire([]byte{v1, 0x01, 0x02}, seqLeader[:], []byte{0x06, 0x00}),
	},
	{
		name:     "single byte varints",
		snapshot: Snapshot{Term: 1, Index: 2, Leader: seqLeader, Created: time.Unix(0, 3), Data: []byte("abc")},
		want:     wire([]byte{v1, 0x01, 0x02}, seqLeader[:], []byte{0x06, 0x03, 'a', 'b', 'c'}),
	},
	{
		name:     "multi byte varints",
		snapshot: Snapshot{Term: 300, Index: 16384, Leader: seqLeader, Created: time.Unix(0, 2097152), Data: []byte("x")},
		want:     wire([]byte{v1, 0xac, 0x02, 0x80, 0x80, 0x01}, seqLeader[:], []byte{0x80, 0x80, 0x80, 0x02, 0x01, 'x'}),
	},
	{
		name:     "multi byte data length",
		snapshot: Snapshot{Term: 1, Index: 2, Leader: seqLeader, Created: time.Unix(0, 3), Data: bytes.Repeat([]byte{0xab}, 200)},
		want:     wire([]byte{v1, 0x01, 0x02}, seqLeader[:], []byte{0x06, 0xc8, 0x01}, bytes.Repeat([]byte{0xab}, 200)),
	},
	{
		name:     "timestamp with nanoseconds",
		snapshot: Snapshot{Term: 7, Index: 42, Leader: seqLeader, Created: created, Data: []byte("hello")},
		want:     wire([]byte{v1, 0x07, 0x2a}, seqLeader[:], createdVarint, []byte{0x05}, []byte("hello")),
	},
	{
		name:     "max leader, term, and index",
		snapshot: Snapshot{Term: math.MaxUint64, Index: math.MaxUint64, Leader: maxLeader, Created: created, Data: []byte{0xff}},
		want:     wire([]byte{v1}, maxVarint, maxVarint, maxLeader[:], createdVarint, []byte{0x01, 0xff}),
	},
	{
		name:     "latest timestamp",
		snapshot: Snapshot{Term: 1, Index: 2, Leader: seqLeader, Created: maxCreated, Data: []byte("a")},
		want:     wire([]byte{v1, 0x01, 0x02}, seqLeader[:], maxCreatedVarint, []byte{0x01, 'a'}),
	},
	{
		name:     "earliest timestamp",
		snapshot: Snapshot{Term: 1, Index: 2, Leader: seqLeader, Created: minCreated, Data: []byte("a")},
		want:     wire([]byte{v1, 0x01, 0x02}, seqLeader[:], maxVarint, []byte{0x01, 'a'}),
	},
	{
		name:     "timestamp a nanosecond before the epoch",
		snapshot: Snapshot{Term: 1, Index: 2, Leader: seqLeader, Created: beforeEpoch, Data: []byte("a")},
		want:     wire([]byte{v1, 0x01, 0x02}, seqLeader[:], []byte{0x01, 0x01, 'a'}),
	},
	{
		name:     "timestamp a nanosecond after the epoch",
		snapshot: Snapshot{Term: 1, Index: 2, Leader: seqLeader, Created: time.Unix(0, 1), Data: []byte("a")},
		want:     wire([]byte{v1, 0x01, 0x02}, seqLeader[:], []byte{0x02, 0x01, 'a'}),
	},
	{
		name:     "longest header without data",
		snapshot: Snapshot{Term: math.MaxUint64, Index: math.MaxUint64, Leader: maxLeader, Created: minCreated},
		want:     wire([]byte{v1}, maxVarint, maxVarint, maxLeader[:], maxVarint, []byte{0x00}),
	},
	{
		name:     "longest header with data",
		snapshot: Snapshot{Term: math.MaxUint64, Index: math.MaxUint64, Leader: maxLeader, Created: minCreated, Data: []byte("abcdefgh")},
		want:     wire([]byte{v1}, maxVarint, maxVarint, maxLeader[:], maxVarint, []byte{0x08}, []byte("abcdefgh")),
	},
}

// An encoding that a snapshot cannot be decoded from, which is inside of a frame of
// its size, so all of it is unmarshaled and read: ReadFrom returns the same error as
// UnmarshalBinary, except that io.EOF, which is the end of the frame and not of the
// stream, is io.ErrUnexpectedEOF. The snapshot that is decoded into is not modified.
var snapshotInvalid = []struct {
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
		name:    "missing term",
		data:    []byte{v1},
		wantErr: io.EOF,
	},
	{
		name:    "missing index",
		data:    []byte{v1, 0x01},
		wantErr: io.EOF,
	},
	{
		name:    "missing leader",
		data:    []byte{v1, 0x01, 0x02},
		wantErr: io.EOF,
	},
	{
		name:    "single byte of the leader",
		data:    wire([]byte{v1, 0x01, 0x02}, seqLeader[:1]),
		wantErr: io.ErrUnexpectedEOF,
	},
	{
		name:    "leader one byte short",
		data:    wire([]byte{v1, 0x01, 0x02}, seqLeader[:15]),
		wantErr: io.ErrUnexpectedEOF,
	},
	{
		name:    "missing timestamp",
		data:    wire([]byte{v1, 0x01, 0x02}, seqLeader[:]),
		wantErr: io.EOF,
	},
	{
		name:    "missing data length",
		data:    wire([]byte{v1, 0x01, 0x02}, seqLeader[:], []byte{0x06}),
		wantErr: io.EOF,
	},
	{
		name:    "truncated term varint",
		data:    []byte{v1, 0x80},
		wantErr: lani.ErrParseVarInt,
	},
	{
		name:    "truncated index varint",
		data:    []byte{v1, 0x01, 0x80},
		wantErr: lani.ErrParseVarInt,
	},
	{
		name:    "truncated timestamp varint",
		data:    wire([]byte{v1, 0x01, 0x02}, seqLeader[:], []byte{0x80}),
		wantErr: lani.ErrParseVarInt,
	},
	{
		name:    "truncated data length varint",
		data:    wire([]byte{v1, 0x01, 0x02}, seqLeader[:], []byte{0x06, 0xff}),
		wantErr: lani.ErrNoLength,
	},
	{
		name:    "term overflows uint64",
		data:    wire([]byte{v1}, overflowVarint, []byte{0x02}, seqLeader[:], []byte{0x06, 0x00}),
		wantErr: lani.ErrParseVarInt,
	},
	{
		name:    "index overflows uint64",
		data:    wire([]byte{v1, 0x01}, overflowVarint, seqLeader[:], []byte{0x06, 0x00}),
		wantErr: lani.ErrParseVarInt,
	},
	{
		name:    "timestamp overflows int64",
		data:    wire([]byte{v1, 0x01, 0x02}, seqLeader[:], overflowVarint, []byte{0x00}),
		wantErr: lani.ErrParseVarInt,
	},
	{
		name:    "data length overflows uint64",
		data:    wire([]byte{v1, 0x01, 0x02}, seqLeader[:], []byte{0x06}, overflowVarint, []byte("abc")),
		wantErr: lani.ErrNoLength,
	},
	{
		name:    "varint longer than max length",
		data:    wire([]byte{v1}, bytes.Repeat([]byte{0x80}, 11), []byte{0x01, 0x02}, seqLeader[:], []byte{0x06, 0x00}),
		wantErr: lani.ErrParseVarInt,
	},
	{
		name:    "data shorter than declared length",
		data:    wire([]byte{v1, 0x01, 0x02}, seqLeader[:], []byte{0x06, 0x05, 'a', 'b'}),
		wantErr: io.ErrUnexpectedEOF,
	},
	{
		name:    "data missing entirely",
		data:    wire([]byte{v1, 0x01, 0x02}, seqLeader[:], []byte{0x06, 0x05}),
		wantErr: io.ErrUnexpectedEOF,
	},
	{
		name:    "declared length is max uint64",
		data:    wire([]byte{v1, 0x01, 0x02}, seqLeader[:], []byte{0x06}, maxVarint, []byte("abc")),
		wantErr: io.ErrUnexpectedEOF,
	},

	// The version is checked before anything else is decoded, so a snapshot that is
	// valid in every other way cannot be decoded as another version.
	{
		name:    "version zero",
		data:    wire([]byte{0x00, 0x01, 0x02}, seqLeader[:], []byte{0x06, 0x03, 'a', 'b', 'c'}),
		wantErr: ErrEncodingVersion,
	},
	{
		name:    "next version",
		data:    wire([]byte{0x02, 0x01, 0x02}, seqLeader[:], []byte{0x06, 0x03, 'a', 'b', 'c'}),
		wantErr: ErrEncodingVersion,
	},
	{
		name:    "last version",
		data:    wire([]byte{0xff, 0x01, 0x02}, seqLeader[:], []byte{0x06, 0x03, 'a', 'b', 'c'}),
		wantErr: ErrEncodingVersion,
	},
	{
		name:    "another version and nothing else",
		data:    []byte{0x02},
		wantErr: ErrEncodingVersion,
	},
	{
		name:    "another version before an invalid varint",
		data:    wire([]byte{0x02}, overflowVarint, []byte{0x02}, seqLeader[:], []byte{0x06, 0x00}),
		wantErr: ErrEncodingVersion,
	},
}

// Returns a snapshot to decode into, every field of which is different to those of
// the snapshots that are decoded in these tests.
func priorSnapshot() Snapshot {
	return Snapshot{Term: 99, Index: 99, Leader: priorLeader, Created: time.Unix(99, 99), Data: []byte("prior")}
}

// Returns a copy of the snapshot that does not share its data.
func cloneSnapshot(s Snapshot) Snapshot {
	s.Data = bytes.Clone(s.Data)
	return s
}

func assertSnapshotEqual(t testing.TB, want, got *Snapshot) {
	t.Helper()
	if got.Term != want.Term {
		t.Errorf("term mismatch: want %d, got %d", want.Term, got.Term)
	}
	if got.Index != want.Index {
		t.Errorf("index mismatch: want %d, got %d", want.Index, got.Index)
	}
	if got.Leader != want.Leader {
		t.Errorf("leader mismatch: want %s, got %s", want.Leader, got.Leader)
	}

	// The timestamps are compared as instants, as the time zone is not encoded.
	if !got.Created.Equal(want.Created) {
		t.Errorf("created mismatch: want %s, got %s", want.Created, got.Created)
	}
	if !bytes.Equal(got.Data, want.Data) {
		t.Errorf("data mismatch: want %d bytes %x, got %d bytes %x", len(want.Data), want.Data, len(got.Data), got.Data)
	}
}

func TestSnapshotString(t *testing.T) {
	tests := []struct {
		name     string
		snapshot Snapshot
		want     string
	}{
		{
			name:     "zero value",
			snapshot: Snapshot{},
			want:     "Snapshot{Term: 0, Index: 0}",
		},
		{
			name:     "term and index",
			snapshot: Snapshot{Term: 3, Index: 17},
			want:     "Snapshot{Term: 3, Index: 17}",
		},
		{
			name:     "leader, timestamp, and data are not included",
			snapshot: Snapshot{Term: 3, Index: 17, Leader: seqLeader, Created: created, Data: []byte("foo=bar")},
			want:     "Snapshot{Term: 3, Index: 17}",
		},
		{
			name:     "max term and index",
			snapshot: Snapshot{Term: math.MaxUint64, Index: math.MaxUint64},
			want:     "Snapshot{Term: 18446744073709551615, Index: 18446744073709551615}",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.snapshot.String(); got != tc.want {
				t.Errorf("unexpected string: want %q, got %q", tc.want, got)
			}

			// Both a snapshot and a pointer to it must format as a fmt.Stringer.
			if got := fmt.Sprint(tc.snapshot); got != tc.want {
				t.Errorf("unexpected formatted snapshot: want %q, got %q", tc.want, got)
			}

			if got := fmt.Sprint(&tc.snapshot); got != tc.want {
				t.Errorf("unexpected formatted pointer: want %q, got %q", tc.want, got)
			}
		})
	}
}

func TestSnapshotLogValue(t *testing.T) {
	tests := []struct {
		name     string
		snapshot Snapshot
		want     []string
	}{
		{
			name:     "zero value",
			snapshot: Snapshot{},
			want:     []string{"term=0", "index=0", "length=0"},
		},
		{
			name:     "nil data",
			snapshot: Snapshot{Term: 3, Index: 17},
			want:     []string{"term=3", "index=17", "length=0"},
		},
		{
			name:     "empty data",
			snapshot: Snapshot{Term: 3, Index: 17, Data: []byte{}},
			want:     []string{"term=3", "index=17", "length=0"},
		},
		{
			name:     "data is logged by length",
			snapshot: Snapshot{Term: 3, Index: 17, Data: []byte("foo=bar")},
			want:     []string{"term=3", "index=17", "length=7"},
		},
		{
			name:     "leader and timestamp are not logged",
			snapshot: Snapshot{Term: 3, Index: 17, Leader: seqLeader, Created: created, Data: []byte("foo=bar")},
			want:     []string{"term=3", "index=17", "length=7"},
		},
		{
			name:     "large snapshot",
			snapshot: Snapshot{Term: math.MaxUint32, Index: 1 << 40, Data: make([]byte, 65536)},
			want:     []string{"term=4294967295", "index=1099511627776", "length=65536"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// Resolve the snapshot as a handler does, both by value and by pointer.
			values := []struct {
				name  string
				value slog.Value
			}{
				{name: "value", value: slog.AnyValue(tc.snapshot)},
				{name: "pointer", value: slog.AnyValue(&tc.snapshot)},
			}

			for _, vc := range values {
				t.Run(vc.name, func(t *testing.T) {
					resolved := vc.value.Resolve()
					if resolved.Kind() != slog.KindGroup {
						t.Fatalf("unexpected kind of log value: want %s, got %s", slog.KindGroup, resolved.Kind())
					}

					// The attributes are compared as text so that the test does
					// not depend on the kind of value used to log each number.
					got := make([]string, 0, len(tc.want))
					for _, attr := range resolved.Group() {
						got = append(got, attr.String())
					}

					if !slices.Equal(got, tc.want) {
						t.Errorf("unexpected log attributes: want %v, got %v", tc.want, got)
					}
				})
			}
		})
	}
}

func TestSnapshotIsZero(t *testing.T) {
	tests := []struct {
		name     string
		snapshot Snapshot
		want     bool
	}{
		{name: "zero value", snapshot: Snapshot{}, want: true},
		{name: "empty data", snapshot: Snapshot{Data: []byte{}}, want: true},
		{name: "empty data with capacity", snapshot: Snapshot{Data: make([]byte, 0, 16)}, want: true},
		{name: "term only", snapshot: Snapshot{Term: 1}, want: false},
		{name: "index only", snapshot: Snapshot{Index: 1}, want: false},
		{name: "data only", snapshot: Snapshot{Data: []byte{0x00}}, want: false},
		{name: "term and index", snapshot: Snapshot{Term: 1, Index: 1}, want: false},
		{name: "all fields", snapshot: Snapshot{Term: 1, Index: 1, Leader: seqLeader, Created: created, Data: []byte("a")}, want: false},

		// The leader and the timestamp are secondary metadata, which is ignored.
		{name: "leader only", snapshot: Snapshot{Leader: seqLeader}, want: true},
		{name: "timestamp only", snapshot: Snapshot{Created: created}, want: true},
		{name: "epoch timestamp only", snapshot: Snapshot{Created: epoch}, want: true},
		{name: "leader and timestamp", snapshot: Snapshot{Leader: seqLeader, Created: created}, want: true},
		{name: "leader, timestamp, and empty data", snapshot: Snapshot{Leader: seqLeader, Created: created, Data: []byte{}}, want: true},
		{name: "leader, timestamp, and term", snapshot: Snapshot{Term: 1, Leader: seqLeader, Created: created}, want: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.snapshot.IsZero(); got != tc.want {
				t.Errorf("unexpected result: want %t, got %t", tc.want, got)
			}
		})
	}
}

func TestSnapshotSize(t *testing.T) {
	// The size is exactly the number of bytes that the snapshot is encoded in: a byte
	// for the version, the 16 bytes of the leader, the varints of the term, the index,
	// the created timestamp, and the length of the data, and then the data. It is
	// counted by hand here: the created timestamp is 9 bytes.
	tests := []struct {
		name     string
		snapshot Snapshot
		want     int
	}{
		{name: "zero value", snapshot: Snapshot{}, want: 21},
		{name: "no timestamp", snapshot: Snapshot{Term: 1, Index: 2, Leader: seqLeader, Data: []byte("a")}, want: 22},
		{name: "nil data", snapshot: Snapshot{Term: 1, Index: 2, Leader: seqLeader, Created: created}, want: 29},
		{name: "empty data", snapshot: Snapshot{Term: 1, Index: 2, Leader: seqLeader, Created: created, Data: []byte{}}, want: 29},
		{name: "small data", snapshot: Snapshot{Term: 1, Index: 2, Leader: seqLeader, Created: created, Data: []byte("set foo=bar")}, want: 40},
		{name: "longest single byte varints", snapshot: Snapshot{Term: 127, Index: 127, Leader: seqLeader, Created: time.Unix(0, 63), Data: make([]byte, 127)}, want: 148},
		{name: "shortest two byte varints", snapshot: Snapshot{Term: 128, Index: 128, Leader: seqLeader, Created: time.Unix(0, 64), Data: make([]byte, 128)}, want: 153},
		{name: "multi byte data length", snapshot: Snapshot{Term: 1, Index: 2, Leader: seqLeader, Created: created, Data: make([]byte, 200)}, want: 230},
		{name: "max term and index", snapshot: Snapshot{Term: math.MaxUint64, Index: math.MaxUint64, Leader: maxLeader, Created: created, Data: []byte{0xff}}, want: 48},
		{name: "timestamp before the epoch", snapshot: Snapshot{Term: 1, Index: 2, Leader: seqLeader, Created: beforeEpoch, Data: []byte("a")}, want: 22},
		{name: "longest header without data", snapshot: Snapshot{Term: math.MaxUint64, Index: math.MaxUint64, Leader: maxLeader, Created: minCreated}, want: 48},
		{name: "longest header with data", snapshot: Snapshot{Term: math.MaxUint64, Index: math.MaxUint64, Leader: maxLeader, Created: maxCreated, Data: []byte("abcdefgh")}, want: 56},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			size := tc.snapshot.Size()
			if size != tc.want {
				t.Fatalf("unexpected size: want %d, got %d", tc.want, size)
			}

			// The size is written before the snapshot is encoded, so the snapshot
			// must be encoded in exactly that many bytes: no more and no fewer.
			encoder := lani.NewEncoder(nil)
			n, err := tc.snapshot.Encode(encoder)
			if err != nil {
				t.Fatalf("could not encode snapshot: %v", err)
			}

			if n != size {
				t.Errorf("unexpected number of bytes reported by encode: want %d, got %d", size, n)
			}

			if encoded := len(encoder.Bytes()); encoded != size {
				t.Errorf("unexpected number of bytes encoded: want %d, got %d", size, encoded)
			}

			// The snapshot is marshaled as a frame: its size and then its encoding.
			data, err := tc.snapshot.MarshalBinary()
			if err != nil {
				t.Fatalf("could not marshal snapshot: %v", err)
			}

			if want := len(binary.AppendUvarint(nil, uint64(size))) + size; len(data) != want {
				t.Errorf("unexpected length of the marshaled snapshot: want %d, got %d", want, len(data))
			}
		})
	}
}

func TestSnapshotEqual(t *testing.T) {
	tests := []struct {
		name string
		a, b Snapshot
		want bool
	}{
		{
			name: "zero values",
			a:    Snapshot{},
			b:    Snapshot{},
			want: true,
		},
		{
			name: "identical without data",
			a:    Snapshot{Term: 3, Index: 17, Leader: seqLeader, Created: created},
			b:    Snapshot{Term: 3, Index: 17, Leader: seqLeader, Created: created},
			want: true,
		},
		{
			name: "identical data in different arrays",
			a:    Snapshot{Term: 3, Index: 17, Leader: seqLeader, Created: created, Data: []byte("foo=bar")},
			b:    Snapshot{Term: 3, Index: 17, Leader: seqLeader, Created: created, Data: []byte("foo=bar")},
			want: true,
		},
		{
			name: "identical data with different capacity",
			a:    Snapshot{Term: 3, Index: 17, Leader: seqLeader, Created: created, Data: []byte("abc")},
			b:    Snapshot{Term: 3, Index: 17, Leader: seqLeader, Created: created, Data: append(make([]byte, 0, 64), "abc"...)},
			want: true,
		},
		{
			name: "nil and empty data",
			a:    Snapshot{Term: 3, Index: 17, Leader: seqLeader, Created: created},
			b:    Snapshot{Term: 3, Index: 17, Leader: seqLeader, Created: created, Data: []byte{}},
			want: true,
		},
		{
			name: "same instant in different time zones",
			a:    Snapshot{Term: 3, Index: 17, Leader: seqLeader, Created: created, Data: []byte("abc")},
			b:    Snapshot{Term: 3, Index: 17, Leader: seqLeader, Created: created.In(time.FixedZone("CST", -6*60*60)), Data: []byte("abc")},
			want: true,
		},
		{
			name: "different term",
			a:    Snapshot{Term: 3, Index: 17, Leader: seqLeader, Created: created, Data: []byte("abc")},
			b:    Snapshot{Term: 4, Index: 17, Leader: seqLeader, Created: created, Data: []byte("abc")},
			want: false,
		},
		{
			name: "different index",
			a:    Snapshot{Term: 3, Index: 17, Leader: seqLeader, Created: created, Data: []byte("abc")},
			b:    Snapshot{Term: 3, Index: 18, Leader: seqLeader, Created: created, Data: []byte("abc")},
			want: false,
		},
		{
			name: "term and index swapped",
			a:    Snapshot{Term: 3, Index: 17},
			b:    Snapshot{Term: 17, Index: 3},
			want: false,
		},
		{
			name: "different leader",
			a:    Snapshot{Term: 3, Index: 17, Leader: seqLeader, Created: created, Data: []byte("abc")},
			b:    Snapshot{Term: 3, Index: 17, Leader: maxLeader, Created: created, Data: []byte("abc")},
			want: false,
		},
		{
			name: "leader and no leader",
			a:    Snapshot{Term: 3, Index: 17, Leader: seqLeader},
			b:    Snapshot{Term: 3, Index: 17},
			want: false,
		},
		{
			name: "timestamps a nanosecond apart",
			a:    Snapshot{Term: 3, Index: 17, Leader: seqLeader, Created: created, Data: []byte("abc")},
			b:    Snapshot{Term: 3, Index: 17, Leader: seqLeader, Created: created.Add(time.Nanosecond), Data: []byte("abc")},
			want: false,
		},
		{
			name: "timestamp and no timestamp",
			a:    Snapshot{Term: 3, Index: 17, Created: created},
			b:    Snapshot{Term: 3, Index: 17},
			want: false,
		},
		{
			name: "epoch timestamp and no timestamp",
			a:    Snapshot{Created: epoch},
			b:    Snapshot{},
			want: false,
		},
		{
			name: "different data",
			a:    Snapshot{Term: 3, Index: 17, Leader: seqLeader, Created: created, Data: []byte("abc")},
			b:    Snapshot{Term: 3, Index: 17, Leader: seqLeader, Created: created, Data: []byte("abd")},
			want: false,
		},
		{
			name: "data is a prefix",
			a:    Snapshot{Term: 3, Index: 17, Leader: seqLeader, Created: created, Data: []byte("abc")},
			b:    Snapshot{Term: 3, Index: 17, Leader: seqLeader, Created: created, Data: []byte("abcd")},
			want: false,
		},
		{
			name: "data and no data",
			a:    Snapshot{Term: 3, Index: 17, Leader: seqLeader, Created: created, Data: []byte("abc")},
			b:    Snapshot{Term: 3, Index: 17, Leader: seqLeader, Created: created},
			want: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.a.Equal(&tc.b); got != tc.want {
				t.Errorf("unexpected result for a.Equal(b): want %t, got %t", tc.want, got)
			}

			// Equality must not depend on which snapshot is the receiver.
			if got := tc.b.Equal(&tc.a); got != tc.want {
				t.Errorf("unexpected result for b.Equal(a): want %t, got %t", tc.want, got)
			}

			// Every snapshot must be equal to itself.
			if !tc.a.Equal(&tc.a) || !tc.b.Equal(&tc.b) {
				t.Errorf("expected each snapshot to be equal to itself")
			}
		})
	}
}

func TestSnapshotCompare(t *testing.T) {
	tests := []struct {
		name string
		a, b Snapshot
		want int
	}{
		{
			name: "zero values",
			a:    Snapshot{},
			b:    Snapshot{},
			want: 0,
		},
		{
			name: "same term and index",
			a:    Snapshot{Term: 3, Index: 17},
			b:    Snapshot{Term: 3, Index: 17},
			want: 0,
		},
		{
			name: "leader, timestamp, and data are not compared",
			a:    Snapshot{Term: 3, Index: 17, Leader: maxLeader, Created: maxCreated, Data: []byte("zzz")},
			b:    Snapshot{Term: 3, Index: 17, Leader: seqLeader, Created: epoch, Data: []byte("a")},
			want: 0,
		},
		{
			name: "lower term",
			a:    Snapshot{Term: 2, Index: 17},
			b:    Snapshot{Term: 3, Index: 17},
			want: -1,
		},
		{
			name: "lower index in the same term",
			a:    Snapshot{Term: 3, Index: 16},
			b:    Snapshot{Term: 3, Index: 17},
			want: -1,
		},
		{
			name: "lower term and lower index",
			a:    Snapshot{Term: 2, Index: 16},
			b:    Snapshot{Term: 3, Index: 17},
			want: -1,
		},
		{
			name: "term takes precedence over index",
			a:    Snapshot{Term: 2, Index: 99},
			b:    Snapshot{Term: 3, Index: 17},
			want: -1,
		},
		{
			name: "term and index take precedence over the timestamp",
			a:    Snapshot{Term: 2, Index: 16, Leader: maxLeader, Created: maxCreated, Data: []byte("zzz")},
			b:    Snapshot{Term: 3, Index: 17, Leader: seqLeader, Created: epoch, Data: []byte("a")},
			want: -1,
		},
		{
			name: "zero value is before any other snapshot",
			a:    Snapshot{},
			b:    Snapshot{Term: 1, Index: 1},
			want: -1,
		},
		{
			name: "terms beyond the range of a signed integer",
			a:    Snapshot{Term: math.MaxInt64, Index: 1},
			b:    Snapshot{Term: math.MaxUint64, Index: 1},
			want: -1,
		},
		{
			name: "indices beyond the range of a signed integer",
			a:    Snapshot{Term: 1, Index: math.MaxInt64},
			b:    Snapshot{Term: 1, Index: math.MaxUint64},
			want: -1,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.a.Compare(&tc.b); got != tc.want {
				t.Errorf("unexpected result for a.Compare(b): want %d, got %d", tc.want, got)
			}

			// Swapping the snapshots must reverse the order.
			if got := tc.b.Compare(&tc.a); got != -tc.want {
				t.Errorf("unexpected result for b.Compare(a): want %d, got %d", -tc.want, got)
			}

			// Every snapshot must compare the same as itself.
			if tc.a.Compare(&tc.a) != 0 || tc.b.Compare(&tc.b) != 0 {
				t.Errorf("expected each snapshot to compare the same as itself")
			}
		})
	}
}

func TestSnapshotCompareSort(t *testing.T) {
	// Compare must order snapshots as they are in the log when used to sort them.
	want := []Snapshot{
		{},
		{Term: 1, Index: 1},
		{Term: 1, Index: 2},
		{Term: 1, Index: 3},
		{Term: 2, Index: 3},
		{Term: 2, Index: 4},
		{Term: 5, Index: 4},
		{Term: 5, Index: 5},
		{Term: math.MaxUint64, Index: 6},
		{Term: math.MaxUint64, Index: math.MaxUint64},
	}

	got := []Snapshot{want[7], want[2], want[9], want[0], want[5], want[3], want[8], want[1], want[6], want[4]}
	slices.SortFunc(got, func(a, b Snapshot) int { return a.Compare(&b) })

	for i := range want {
		if got[i].Term != want[i].Term || got[i].Index != want[i].Index {
			t.Fatalf("unexpected snapshot at position %d: want %s, got %s", i, want[i], got[i])
		}
	}
}

func TestSnapshotEncode(t *testing.T) {
	for _, tc := range snapshotEncodings {
		t.Run(tc.name, func(t *testing.T) {
			orig := cloneSnapshot(tc.snapshot)

			// The snapshot is encoded without a frame, after whatever the encoder
			// already holds, as it is when it is a field of another encoding.
			prefix := []byte("prefix")
			encoder := lani.NewEncoder(nil)
			if _, err := encoder.EncodeFixed(prefix); err != nil {
				t.Fatalf("could not encode prefix: %v", err)
			}

			n, err := tc.snapshot.Encode(encoder)
			if err != nil {
				t.Fatalf("could not encode snapshot: %v", err)
			}

			if n != len(tc.want) {
				t.Errorf("unexpected number of bytes reported: want %d, got %d", len(tc.want), n)
			}

			if want, got := wire(prefix, tc.want), encoder.Bytes(); !bytes.Equal(got, want) {
				t.Errorf("unexpected encoding:\nwant %x\ngot  %x", want, got)
			}

			// Encoding must not modify the snapshot.
			assertSnapshotEqual(t, &orig, &tc.snapshot)
		})
	}
}

func TestSnapshotDecode(t *testing.T) {
	for _, tc := range snapshotEncodings {
		t.Run(tc.name, func(t *testing.T) {
			// The snapshot is decoded without a frame and is followed by a byte that
			// belongs to whatever is decoded after it, which must not be decoded.
			data := wire(tc.want, []byte{0x2a})
			orig := bytes.Clone(data)

			// Every field of a snapshot that is decoded into must be replaced.
			got := priorSnapshot()
			decoder := lani.NewDecoder(data)
			if err := got.Decode(decoder); err != nil {
				t.Fatalf("could not decode snapshot: %v", err)
			}

			assertSnapshotEqual(t, &tc.snapshot, &got)

			if c, err := decoder.DecodeByte(); err != nil || c != 0x2a {
				t.Errorf("unexpected byte decoded after the snapshot: want 0x2a, got %#02x (%v)", c, err)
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

func TestSnapshotDecodeInvalid(t *testing.T) {
	for _, tc := range snapshotInvalid {
		t.Run(tc.name, func(t *testing.T) {
			prior := priorSnapshot()
			got := priorSnapshot()

			err := got.Decode(lani.NewDecoder(tc.data))
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("unexpected error: want %v, got %v", tc.wantErr, err)
			}

			// A snapshot that could not be decoded must not be modified.
			assertSnapshotEqual(t, &prior, &got)
		})
	}
}

func TestSnapshotMarshalBinary(t *testing.T) {
	for _, tc := range snapshotEncodings {
		t.Run(tc.name, func(t *testing.T) {
			got, err := tc.snapshot.MarshalBinary()
			if err != nil {
				t.Fatalf("could not marshal snapshot: %v", err)
			}

			// The output must be exactly the frame with no padding after it.
			if want := frame(tc.want); !bytes.Equal(got, want) {
				t.Errorf("unexpected encoding:\nwant %x\ngot  %x", want, got)
			}
		})
	}
}

func TestSnapshotMarshalBinaryFrame(t *testing.T) {
	// These are written out in full, with the size of the frame, so that the bytes
	// that are stored for a snapshot are in these tests without any of them computed.
	tests := []struct {
		name     string
		snapshot Snapshot
		want     []byte
	}{
		{
			name:     "zero value",
			snapshot: Snapshot{},
			want: []byte{
				0x15, 0x01, 0x00, 0x00,
				0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
				0x00, 0x00,
			},
		},
		{
			name:     "snapshot",
			snapshot: Snapshot{Term: 7, Index: 42, Leader: seqLeader, Created: created, Data: []byte("hello")},
			want: []byte{
				0x22, 0x01, 0x07, 0x2a,
				0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f,
				0xaa, 0x8c, 0xc7, 0xf6, 0xf9, 0x9b, 0xeb, 0xec, 0x31,
				0x05, 'h', 'e', 'l', 'l', 'o',
			},
		},
		{
			name:     "two byte frame size",
			snapshot: Snapshot{Term: 1, Index: 2, Leader: seqLeader, Created: time.Unix(0, 3), Data: bytes.Repeat([]byte{0xab}, 200)},
			want: wire(
				[]byte{0xde, 0x01, 0x01, 0x01, 0x02},
				[]byte{0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f},
				[]byte{0x06, 0xc8, 0x01},
				bytes.Repeat([]byte{0xab}, 200),
			),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := tc.snapshot.MarshalBinary()
			if err != nil {
				t.Fatalf("could not marshal snapshot: %v", err)
			}

			if !bytes.Equal(got, tc.want) {
				t.Errorf("unexpected encoding:\nwant %x\ngot  %x", tc.want, got)
			}

			var snapshot Snapshot
			if err := snapshot.UnmarshalBinary(tc.want); err != nil {
				t.Fatalf("could not unmarshal snapshot: %v", err)
			}

			assertSnapshotEqual(t, &tc.snapshot, &snapshot)
		})
	}
}

func TestSnapshotMarshalBinaryPreservesData(t *testing.T) {
	// Spare capacity would expose an append to the snapshot's data.
	data := make([]byte, 3, 64)
	copy(data, "abc")
	spare := bytes.Clone(data[:cap(data)])

	snapshot := Snapshot{Term: 1, Index: 2, Leader: seqLeader, Created: created, Data: data}
	got, err := snapshot.MarshalBinary()
	if err != nil {
		t.Fatalf("could not marshal snapshot: %v", err)
	}

	// Marshaling must not modify the snapshot's data or its backing array.
	if !bytes.Equal(data[:cap(data)], spare) {
		t.Errorf("snapshot data was modified by marshaling: want %x, got %x", spare, data[:cap(data)])
	}

	// The output must not alias the snapshot's data: writing to the full capacity
	// of the output must not change the snapshot.
	got = got[:cap(got)]
	for i := range got {
		got[i] = 0xff
	}

	if !bytes.Equal(data[:cap(data)], spare) {
		t.Errorf("snapshot data aliases the marshaled output: want %x, got %x", spare, data[:cap(data)])
	}

	assertSnapshotEqual(t, &Snapshot{Term: 1, Index: 2, Leader: seqLeader, Created: created, Data: []byte("abc")}, &snapshot)
}

func TestSnapshotUnrepresentableTime(t *testing.T) {
	// Zero is the encoding of the zero time, so the Unix epoch, which is zero
	// nanoseconds, cannot be encoded, and nor can a timestamp whose nanoseconds
	// since the epoch overflow an int64. Every encoder must return an error for them
	// rather than write a timestamp that is decoded as another one.
	tests := []struct {
		name    string
		created time.Time
	}{
		{name: "unix epoch", created: epoch},
		{name: "unix epoch in another time zone", created: epoch.In(time.FixedZone("CST", -6*60*60))},
		{name: "a nanosecond before the earliest timestamp", created: minCreated.Add(-time.Nanosecond)},
		{name: "a nanosecond after the latest timestamp", created: maxCreated.Add(time.Nanosecond)},
		{name: "year 1", created: time.Date(1, time.January, 2, 0, 0, 0, 0, time.UTC)},
		{name: "year 9999", created: time.Date(9999, time.December, 31, 23, 59, 59, 999999999, time.UTC)},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			snapshot := Snapshot{Term: 1, Index: 2, Leader: seqLeader, Created: tc.created, Data: []byte("abc")}

			t.Run("encode", func(t *testing.T) {
				if _, err := snapshot.Encode(lani.NewEncoder(nil)); !errors.Is(err, lani.ErrUnrepresentableTime) {
					t.Fatalf("unexpected error: want %v, got %v", lani.ErrUnrepresentableTime, err)
				}
			})

			t.Run("marshal", func(t *testing.T) {
				data, err := snapshot.MarshalBinary()
				if !errors.Is(err, lani.ErrUnrepresentableTime) {
					t.Fatalf("unexpected error: want %v, got %v", lani.ErrUnrepresentableTime, err)
				}

				if data != nil {
					t.Errorf("expected nil data on error, got %x", data)
				}
			})

			t.Run("append", func(t *testing.T) {
				buf := filled(4, 128)
				orig := bytes.Clone(buf)

				got, err := snapshot.AppendBinary(buf)
				if !errors.Is(err, lani.ErrUnrepresentableTime) {
					t.Fatalf("unexpected error: want %v, got %v", lani.ErrUnrepresentableTime, err)
				}

				if got != nil {
					t.Errorf("expected nil slice on error, got %x", got)
				}

				// A failed append must not mutate any bytes within b[:len(b)].
				if !bytes.Equal(buf, orig) {
					t.Errorf("buffer was modified on error: want %x, got %x", orig, buf)
				}
			})

			t.Run("write", func(t *testing.T) {
				var buf bytes.Buffer
				n, err := snapshot.WriteTo(&buf)
				if !errors.Is(err, lani.ErrUnrepresentableTime) {
					t.Fatalf("unexpected error: want %v, got %v", lani.ErrUnrepresentableTime, err)
				}

				if n != 0 || buf.Len() != 0 {
					t.Errorf("expected nothing to be written, got %d bytes reported and %d bytes written", n, buf.Len())
				}
			})
		})
	}
}

func TestSnapshotAppendBinary(t *testing.T) {
	// The buffers are sized from the spare capacity that the snapshot is appended to
	// without allocating: exactly the length of its frame.
	buffers := []struct {
		name string
		buf  func(required int) []byte
		// inPlace is true when the spare capacity is large enough that the
		// snapshot must be appended to the backing array of the buffer.
		inPlace bool
	}{
		{name: "nil buffer", buf: func(int) []byte { return nil }},
		{name: "empty buffer without capacity", buf: func(int) []byte { return []byte{} }},
		{name: "empty buffer with capacity", buf: func(n int) []byte { return filled(0, n) }, inPlace: true},
		{name: "full buffer", buf: func(int) []byte { return filled(4, 4) }},
		{name: "spare capacity smaller than the snapshot", buf: func(int) []byte { return filled(4, 6) }},
		{name: "spare capacity one byte short", buf: func(n int) []byte { return filled(4, 4+n-1) }},
		{name: "spare capacity exact", buf: func(n int) []byte { return filled(4, 4+n) }, inPlace: true},
		{name: "spare capacity ample", buf: func(n int) []byte { return filled(4, 4+2*n) }, inPlace: true},
		{name: "full buffer longer than the snapshot", buf: func(n int) []byte { return filled(2*n, 2*n) }},
		{name: "buffer longer than the snapshot with spare capacity", buf: func(n int) []byte { return filled(2*n, 3*n) }, inPlace: true},
	}

	for _, tc := range snapshotEncodings {
		t.Run(tc.name, func(t *testing.T) {
			encoded := frame(tc.want)

			marshaled, err := tc.snapshot.MarshalBinary()
			if err != nil {
				t.Fatalf("could not marshal snapshot: %v", err)
			}

			for _, bc := range buffers {
				t.Run(bc.name, func(t *testing.T) {
					buf := bc.buf(len(encoded))
					orig := bytes.Clone(buf)

					got, err := tc.snapshot.AppendBinary(buf)
					if err != nil {
						t.Fatalf("could not append snapshot: %v", err)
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

					// The appended bytes must be the same as the marshaled snapshot.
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

func TestSnapshotAppendBinarySequence(t *testing.T) {
	appendAll := func(t *testing.T, buf []byte) []byte {
		t.Helper()

		var want []byte
		for i, tc := range snapshotEncodings {
			var err error
			if buf, err = tc.snapshot.AppendBinary(buf); err != nil {
				t.Fatalf("could not append snapshot %d: %v", i, err)
			}

			// Every append must extend the buffer by exactly one frame and leave
			// the snapshots appended before it intact.
			if want = append(want, frame(tc.want)...); !bytes.Equal(buf, want) {
				t.Fatalf("unexpected buffer after appending snapshot %d:\nwant %x\ngot  %x", i, want, buf)
			}
		}
		return buf
	}

	buf := appendAll(t, nil)

	// The snapshots must be decodable back out of the buffer in order: each one from
	// the bytes of its frame, and one after another from a stream of the buffer.
	offset, src := 0, bytes.NewReader(buf)
	for i, tc := range snapshotEncodings {
		length := len(frame(tc.want))

		got := priorSnapshot()
		if err := got.UnmarshalBinary(buf[offset : offset+length]); err != nil {
			t.Fatalf("could not unmarshal snapshot %d: %v", i, err)
		}
		assertSnapshotEqual(t, &tc.snapshot, &got)

		got = priorSnapshot()
		if n, err := got.ReadFrom(src); err != nil || n != int64(length) {
			t.Fatalf("could not read snapshot %d: read %d of %d bytes: %v", i, n, length, err)
		}
		assertSnapshotEqual(t, &tc.snapshot, &got)

		offset += length
	}

	// Truncating the buffer for reuse must append the same bytes without
	// allocating, since it already has the capacity for these snapshots.
	reused := appendAll(t, buf[:0])
	if !sameArray(reused, buf) {
		t.Errorf("expected the reused buffer to be appended in place, got a new allocation")
	}
}

func TestSnapshotAppendBinaryPreservesData(t *testing.T) {
	tests := []struct {
		name string
		buf  []byte
	}{
		{name: "new allocation", buf: nil},
		{name: "appended in place", buf: filled(4, 128)},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// Spare capacity would expose an append to the snapshot's data.
			data := make([]byte, 3, 64)
			copy(data, "abc")
			spare := bytes.Clone(data[:cap(data)])

			snapshot := Snapshot{Term: 1, Index: 2, Leader: seqLeader, Created: created, Data: data}
			got, err := snapshot.AppendBinary(tc.buf)
			if err != nil {
				t.Fatalf("could not append snapshot: %v", err)
			}

			// Appending must not modify the snapshot's data or its backing array.
			if !bytes.Equal(data[:cap(data)], spare) {
				t.Errorf("snapshot data was modified by appending: want %x, got %x", spare, data[:cap(data)])
			}

			// An appender must not retain the buffer: writing to the full capacity
			// of the buffer and the result must not change the snapshot.
			for _, b := range [][]byte{tc.buf[:cap(tc.buf)], got[:cap(got)]} {
				for i := range b {
					b[i] = 0xff
				}
			}

			if !bytes.Equal(data[:cap(data)], spare) {
				t.Errorf("snapshot data aliases the buffer: want %x, got %x", spare, data[:cap(data)])
			}

			assertSnapshotEqual(t, &Snapshot{Term: 1, Index: 2, Leader: seqLeader, Created: created, Data: []byte("abc")}, &snapshot)
		})
	}
}

func TestSnapshotUnmarshalBinary(t *testing.T) {
	for _, tc := range snapshotEncodings {
		t.Run(tc.name, func(t *testing.T) {
			data := frame(tc.want)
			orig := bytes.Clone(data)

			// Every field of a snapshot that is decoded into must be replaced.
			got := priorSnapshot()
			if err := got.UnmarshalBinary(data); err != nil {
				t.Fatalf("could not unmarshal snapshot: %v", err)
			}

			// Decoding must not modify the input.
			if !bytes.Equal(data, orig) {
				t.Errorf("input was modified by unmarshaling: want %x, got %x", orig, data)
			}

			assertSnapshotEqual(t, &tc.snapshot, &got)

			// The time zone is not encoded, so a timestamp is decoded in UTC.
			if !got.Created.IsZero() && got.Created.Location() != time.UTC {
				t.Errorf("expected the timestamp to be decoded in UTC, got %s", got.Created.Location())
			}
		})
	}
}

func TestSnapshotUnmarshalBinaryInvalid(t *testing.T) {
	check := func(t *testing.T, data []byte, wantErr error) {
		t.Helper()
		orig := bytes.Clone(data)

		prior := priorSnapshot()
		got := priorSnapshot()

		err := got.UnmarshalBinary(data)
		if !errors.Is(err, wantErr) {
			t.Fatalf("unexpected error: want %v, got %v", wantErr, err)
		}

		// Decoding must not modify the input when it fails either.
		if !bytes.Equal(data, orig) {
			t.Errorf("input was modified by unmarshaling: want %x, got %x", orig, data)
		}

		// A snapshot that could not be decoded must not be modified.
		assertSnapshotEqual(t, &prior, &got)
	}

	t.Run("frame", func(t *testing.T) {
		for _, tc := range invalidFrames(wire([]byte{v1, 0x01, 0x02}, seqLeader[:], []byte{0x06, 0x03, 'a', 'b', 'c'})) {
			t.Run(tc.name, func(t *testing.T) {
				check(t, tc.data, tc.wantErr)
			})
		}
	})

	t.Run("encoding", func(t *testing.T) {
		for _, tc := range snapshotInvalid {
			t.Run(tc.name, func(t *testing.T) {
				check(t, frame(tc.data), tc.wantErr)
			})
		}
	})
}

func TestSnapshotTrailingData(t *testing.T) {
	encoding := wire([]byte{v1, 0x01, 0x02}, seqLeader[:], []byte{0x06, 0x03, 'a', 'b', 'c'})
	want := Snapshot{Term: 1, Index: 2, Leader: seqLeader, Created: time.Unix(0, 3), Data: []byte("abc")}

	// Bytes that would be decoded as another snapshot, or as part of this one, if
	// they were not rejected.
	trailing := [][]byte{{0x00}, {0xff}, {0x00, 0x00, 0xff}, encoding, frame(encoding)}

	// The data that is unmarshaled must be exactly one frame: the bytes that follow
	// it are found before any of it is decoded, so the snapshot is not modified.
	t.Run("after the frame", func(t *testing.T) {
		for i, extra := range trailing {
			t.Run(fmt.Sprintf("trailing %d", i), func(t *testing.T) {
				prior := priorSnapshot()
				got := priorSnapshot()

				err := got.UnmarshalBinary(wire(frame(encoding), extra))
				if !errors.Is(err, lani.ErrTrailingData) {
					t.Fatalf("unexpected error: want %v, got %v", lani.ErrTrailingData, err)
				}

				assertSnapshotEqual(t, &prior, &got)
			})
		}
	})

	// A stream is one frame after another, so the bytes that follow a frame are
	// left in the reader and are not an error.
	t.Run("after the frame in a stream", func(t *testing.T) {
		for i, extra := range trailing {
			t.Run(fmt.Sprintf("trailing %d", i), func(t *testing.T) {
				src := bytes.NewReader(wire(frame(encoding), extra))

				got := priorSnapshot()
				n, err := got.ReadFrom(src)
				if err != nil {
					t.Fatalf("could not read snapshot: %v", err)
				}

				if want := int64(len(frame(encoding))); n != want {
					t.Errorf("unexpected number of bytes read: want %d, got %d", want, n)
				}

				if src.Len() != len(extra) {
					t.Errorf("expected %d bytes to be left in the reader, got %d", len(extra), src.Len())
				}

				assertSnapshotEqual(t, &want, &got)
			})
		}
	})

	// The frame must be exactly one encoding: bytes that remain inside of it after
	// the snapshot is decoded are an error, and all of the frame is read from a
	// stream. They are only found once the snapshot has been decoded from the frame,
	// but the snapshot that was decoded is rejected with them: the snapshot is not
	// modified.
	t.Run("inside of the frame", func(t *testing.T) {
		for i, extra := range trailing {
			t.Run(fmt.Sprintf("trailing %d", i), func(t *testing.T) {
				data := frame(encoding, extra)
				prior := priorSnapshot()

				got := priorSnapshot()
				if err := got.UnmarshalBinary(data); !errors.Is(err, lani.ErrTrailingData) {
					t.Fatalf("unexpected error unmarshaling: want %v, got %v", lani.ErrTrailingData, err)
				}

				assertSnapshotEqual(t, &prior, &got)

				got = priorSnapshot()
				n, err := got.ReadFrom(bytes.NewReader(data))
				if !errors.Is(err, lani.ErrTrailingData) {
					t.Fatalf("unexpected error reading: want %v, got %v", lani.ErrTrailingData, err)
				}

				if n != int64(len(data)) {
					t.Errorf("unexpected number of bytes read: want %d, got %d", len(data), n)
				}

				assertSnapshotEqual(t, &prior, &got)
			})
		}
	})
}

func TestSnapshotUnmarshalBinaryCopiesData(t *testing.T) {
	data := frame([]byte{v1, 0x01, 0x02}, seqLeader[:], []byte{0x06, 0x03, 'a', 'b', 'c'})
	orig := bytes.Clone(data)

	var snapshot Snapshot
	if err := snapshot.UnmarshalBinary(data); err != nil {
		t.Fatalf("could not unmarshal snapshot: %v", err)
	}

	// Decoding must not modify the input.
	if !bytes.Equal(data, orig) {
		t.Fatalf("input was modified by unmarshaling: want %x, got %x", orig, data)
	}

	// Writing to the full capacity of the decoded data must not change the input.
	decoded := snapshot.Data[:cap(snapshot.Data)]
	for i := range decoded {
		decoded[i] = 0xee
	}

	if !bytes.Equal(data, orig) {
		t.Fatalf("snapshot data aliases the input: want %x, got %x", orig, data)
	}

	// Mutating the input after decoding must not change the snapshot or its leader.
	for i := range data {
		data[i] = 0xff
	}

	assertSnapshotEqual(t, &Snapshot{Term: 1, Index: 2, Leader: seqLeader, Created: time.Unix(0, 3), Data: []byte{0xee, 0xee, 0xee}}, &snapshot)
}

func TestSnapshotReadFrom(t *testing.T) {
	// Continuation bytes would change the frame if any were read as part of it.
	trailing := bytes.Repeat([]byte{0xff}, 32)

	for _, tc := range snapshotEncodings {
		t.Run(tc.name, func(t *testing.T) {
			for _, rc := range streamReaders {
				t.Run(rc.name, func(t *testing.T) {
					// The snapshot is followed by more of the stream, which must be
					// left in the reader for whatever reads from it next.
					encoded := frame(tc.want)
					stream := wire(encoded, trailing)

					// Every field of a snapshot that is decoded into must be replaced.
					got := priorSnapshot()

					src := bytes.NewReader(stream)
					n, err := got.ReadFrom(rc.wrap(src))
					if err != nil {
						t.Fatalf("could not read snapshot: %v", err)
					}

					if n != int64(len(encoded)) {
						t.Errorf("unexpected number of bytes read: want %d, got %d", len(encoded), n)
					}

					if consumed := int64(len(stream) - src.Len()); consumed != n {
						t.Errorf("reported %d bytes read but consumed %d bytes from the reader", n, consumed)
					}

					assertSnapshotEqual(t, &tc.snapshot, &got)
				})
			}
		})
	}
}

func TestSnapshotReadFromInvalid(t *testing.T) {
	// Nothing is read after the bytes that show that the input is not a frame.
	t.Run("frame", func(t *testing.T) {
		for _, tc := range invalidFrames(wire([]byte{v1, 0x01, 0x02}, seqLeader[:], []byte{0x06, 0x03, 'a', 'b', 'c'})) {
			t.Run(tc.name, func(t *testing.T) {
				for _, rc := range streamReaders {
					t.Run(rc.name, func(t *testing.T) {
						prior := priorSnapshot()
						got := priorSnapshot()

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

						// A snapshot that could not be decoded must not be modified.
						assertSnapshotEqual(t, &prior, &got)
					})
				}
			})
		}
	})

	// All of a frame is read before its encoding is decoded, so a snapshot that
	// cannot be decoded leaves the reader at the start of whatever follows it.
	t.Run("encoding", func(t *testing.T) {
		next := Snapshot{Term: 7, Index: 42, Leader: maxLeader, Created: created, Data: []byte("next")}
		following, err := next.MarshalBinary()
		if err != nil {
			t.Fatalf("could not marshal snapshot: %v", err)
		}

		for _, tc := range snapshotInvalid {
			t.Run(tc.name, func(t *testing.T) {
				for _, rc := range streamReaders {
					t.Run(rc.name, func(t *testing.T) {
						invalid := frame(tc.data)
						stream := wire(invalid, following)

						prior := priorSnapshot()
						got := priorSnapshot()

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

						// A snapshot that could not be decoded must not be modified.
						assertSnapshotEqual(t, &prior, &got)

						if n, err = got.ReadFrom(r); err != nil || n != int64(len(following)) {
							t.Fatalf("could not read the snapshot that follows: read %d of %d bytes: %v", n, len(following), err)
						}

						assertSnapshotEqual(t, &next, &got)
					})
				}
			})
		}
	})
}

func TestSnapshotReadFromSequence(t *testing.T) {
	// A pattern that does not repeat on the boundaries the data is read in.
	pattern := func(n int) []byte {
		data := make([]byte, n)
		for i := range data {
			data[i] = byte(i % 251)
		}
		return data
	}

	snapshots := []Snapshot{
		{Term: 1, Index: 1, Leader: seqLeader, Created: created, Data: []byte("foo=bar")},
		{Term: 1, Index: 2, Leader: maxLeader, Created: created.Add(time.Second)},
		{Term: 300, Index: 16384, Leader: seqLeader, Data: bytes.Repeat([]byte{0xab}, 200)},
		{Term: math.MaxUint64, Index: math.MaxUint64, Leader: maxLeader, Created: beforeEpoch, Data: []byte{0xff}},
		{Term: 2, Index: 3, Leader: seqLeader, Created: created, Data: pattern(frameChunk - 1)},
		{Term: 2, Index: 4, Leader: seqLeader, Created: created, Data: pattern(frameChunk)},
		{Term: 2, Index: 5, Leader: seqLeader, Created: created, Data: pattern(frameChunk + 1)},
		{Term: 2, Index: 6, Leader: seqLeader, Created: created, Data: pattern(3*frameChunk + 5)},
		{Term: 3, Index: 7, Created: maxCreated, Data: []byte("last")},
	}

	var buf bytes.Buffer
	sizes := make([]int64, len(snapshots))
	for i := range snapshots {
		var err error
		if sizes[i], err = snapshots[i].WriteTo(&buf); err != nil {
			t.Fatalf("could not write snapshot %d: %v", i, err)
		}
	}

	for _, rc := range streamReaders {
		t.Run(rc.name, func(t *testing.T) {
			// Every snapshot must be read back in order, each read leaving the reader
			// at the start of the next snapshot and replacing the snapshot that was
			// read before it.
			src := bytes.NewReader(buf.Bytes())
			r := rc.wrap(src)

			var got Snapshot
			for i := range snapshots {
				n, err := got.ReadFrom(r)
				if err != nil {
					t.Fatalf("could not read snapshot %d: %v", i, err)
				}

				if n != sizes[i] {
					t.Errorf("unexpected number of bytes read for snapshot %d: want %d, got %d", i, sizes[i], n)
				}

				assertSnapshotEqual(t, &snapshots[i], &got)
			}

			// The end of the stream is only a clean EOF on a snapshot boundary.
			prior := priorSnapshot()
			got = priorSnapshot()

			n, err := got.ReadFrom(r)
			if !errors.Is(err, io.EOF) {
				t.Fatalf("unexpected error at the end of the stream: want %v, got %v", io.EOF, err)
			}

			if n != 0 {
				t.Errorf("expected no bytes read at the end of the stream, got %d", n)
			}

			assertSnapshotEqual(t, &prior, &got)
		})
	}
}

func TestSnapshotReadFromError(t *testing.T) {
	tests := []struct {
		name     string
		snapshot Snapshot
	}{
		{name: "one byte frame size", snapshot: Snapshot{Term: 1, Index: 2, Leader: seqLeader, Created: created, Data: []byte("hello")}},
		{name: "two byte frame size", snapshot: Snapshot{Term: 300, Index: 16384, Leader: maxLeader, Created: created, Data: bytes.Repeat([]byte{0xab}, 200)}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			data, err := tc.snapshot.MarshalBinary()
			if err != nil {
				t.Fatalf("could not marshal snapshot: %v", err)
			}

			// The reader fails before the snapshot and after every byte of it but the
			// last: in the size of the frame and in every field of the snapshot.
			for read := range len(data) {
				prior := priorSnapshot()
				got := priorSnapshot()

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

				assertSnapshotEqual(t, &prior, &got)
			}
		})
	}
}

func TestSnapshotWriteTo(t *testing.T) {
	for _, tc := range snapshotEncodings {
		t.Run(tc.name, func(t *testing.T) {
			orig := cloneSnapshot(tc.snapshot)
			encoded := frame(tc.want)

			// The snapshot is written after whatever the writer already holds.
			prefix := []byte("prefix")
			w := &recordWriter{}
			w.Buffer.Write(prefix)

			n, err := tc.snapshot.WriteTo(w)
			if err != nil {
				t.Fatalf("could not write snapshot: %v", err)
			}

			if n != int64(len(encoded)) {
				t.Errorf("unexpected number of bytes written: want %d, got %d", len(encoded), n)
			}

			// Exactly the frame must be written, with no padding after it.
			if want := wire(prefix, encoded); !bytes.Equal(w.Bytes(), want) {
				t.Errorf("unexpected bytes written:\nwant %x\ngot  %x", want, w.Bytes())
			}

			// The frame is written all at once so that a writer that is shared is
			// not given part of a snapshot.
			if w.calls != 1 {
				t.Errorf("expected the snapshot to be written in a single write, got %d writes", w.calls)
			}

			// Writing must not modify the snapshot.
			assertSnapshotEqual(t, &orig, &tc.snapshot)
		})
	}
}

func TestSnapshotWriteToError(t *testing.T) {
	tests := []struct {
		name     string
		snapshot Snapshot
	}{
		{name: "zero value", snapshot: Snapshot{}},
		{name: "small snapshot", snapshot: Snapshot{Term: 3, Index: 17, Leader: seqLeader, Created: created, Data: []byte("foo=bar")}},
		{name: "large snapshot", snapshot: Snapshot{Term: 3, Index: 18, Leader: seqLeader, Created: created, Data: make([]byte, 65536)}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			data, err := tc.snapshot.MarshalBinary()
			if err != nil {
				t.Fatalf("could not marshal snapshot: %v", err)
			}

			// The writer fails before the snapshot, part way through it, and on
			// its last byte.
			for _, limit := range []int{0, 1, len(data) / 2, len(data) - 1} {
				t.Run(fmt.Sprintf("after %d bytes", limit), func(t *testing.T) {
					// An error from the writer must be returned as it is, along
					// with the number of bytes that were written before it.
					n, err := tc.snapshot.WriteTo(&limitWriter{limit: limit})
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

// The ways that a snapshot is encoded and then decoded into another snapshot.
var snapshotCodecs = []struct {
	name      string
	roundTrip func(src, dst *Snapshot) error
}{
	{
		name: "binary",
		roundTrip: func(src, dst *Snapshot) error {
			data, err := src.MarshalBinary()
			if err != nil {
				return err
			}
			return dst.UnmarshalBinary(data)
		},
	},
	{
		name: "append",
		roundTrip: func(src, dst *Snapshot) error {
			data, err := src.AppendBinary(nil)
			if err != nil {
				return err
			}
			return dst.UnmarshalBinary(data)
		},
	},
	{
		name: "stream",
		roundTrip: func(src, dst *Snapshot) error {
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
		roundTrip: func(src, dst *Snapshot) error {
			encoder := lani.NewEncoder(nil)
			if _, err := src.Encode(encoder); err != nil {
				return err
			}
			return dst.Decode(lani.NewDecoder(encoder.Bytes()))
		},
	},
}

func TestSnapshotRoundTrip(t *testing.T) {
	type testCase struct {
		name     string
		snapshot Snapshot
	}

	tests := []testCase{
		{name: "data with zero bytes", snapshot: Snapshot{Term: 3, Index: 18, Leader: seqLeader, Created: created, Data: []byte{0x00, 0x00, 0x01, 0x00}}},
		{name: "varint boundary below", snapshot: Snapshot{Term: 127, Index: 127, Leader: seqLeader, Created: time.Unix(0, 63), Data: bytes.Repeat([]byte{0x01}, 127)}},
		{name: "varint boundary above", snapshot: Snapshot{Term: 128, Index: 128, Leader: seqLeader, Created: time.Unix(0, 64), Data: bytes.Repeat([]byte{0x01}, 128)}},
		{name: "negative varint boundary below", snapshot: Snapshot{Term: 3, Index: 18, Leader: seqLeader, Created: time.Unix(0, -64), Data: []byte("x")}},
		{name: "negative varint boundary above", snapshot: Snapshot{Term: 3, Index: 18, Leader: seqLeader, Created: time.Unix(0, -65), Data: []byte("x")}},
		{name: "max uint32", snapshot: Snapshot{Term: math.MaxUint32, Index: math.MaxUint32, Leader: seqLeader, Created: time.Unix(0, math.MaxUint32), Data: []byte("x")}},
		{name: "large data", snapshot: Snapshot{Term: 9, Index: 1 << 40, Leader: seqLeader, Created: created, Data: bytes.Repeat([]byte("raft"), 1<<14)}},
		{name: "data longer than a frame chunk", snapshot: Snapshot{Term: 9, Index: 1 << 40, Leader: seqLeader, Created: created, Data: bytes.Repeat([]byte("raft"), 1<<16)}},
		{name: "leader from uint64", snapshot: Snapshot{Term: 3, Index: 19, Leader: pid.FromUint64(42), Created: created, Data: []byte("x")}},
		{name: "timestamp in another time zone", snapshot: Snapshot{Term: 3, Index: 20, Leader: seqLeader, Created: created.In(time.FixedZone("CST", -6*60*60)), Data: []byte("x")}},
		{name: "timestamp with a monotonic clock reading", snapshot: Snapshot{Term: 3, Index: 21, Leader: seqLeader, Created: time.Now(), Data: []byte("x")}},
	}

	for _, ec := range snapshotEncodings {
		tests = append(tests, testCase{name: ec.name, snapshot: ec.snapshot})
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			for _, cc := range snapshotCodecs {
				t.Run(cc.name, func(t *testing.T) {
					// Every field of a snapshot that is decoded into must be replaced.
					got := priorSnapshot()
					if err := cc.roundTrip(&tc.snapshot, &got); err != nil {
						t.Fatalf("could not round trip snapshot: %v", err)
					}

					assertSnapshotEqual(t, &tc.snapshot, &got)

					// The secondary metadata must survive too, which Equal compares.
					if !got.Equal(&tc.snapshot) {
						t.Errorf("expected the decoded snapshot to be equal to the snapshot")
					}
				})
			}
		})
	}
}

func TestSnapshotRoundTripZeroTime(t *testing.T) {
	// The zero time is encoded as zero, whatever its time zone, and zero is decoded
	// as the zero time: a snapshot without a timestamp is decoded without one.
	tests := []struct {
		name    string
		created time.Time
	}{
		{name: "zero time", created: time.Time{}},
		{name: "zero time in another time zone", created: time.Time{}.In(time.FixedZone("CST", -6*60*60))},
	}

	want := Snapshot{Term: 1, Index: 2, Leader: seqLeader, Data: []byte("a")}
	encoded := frame([]byte{v1, 0x01, 0x02}, seqLeader[:], []byte{0x00, 0x01, 'a'})

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			snapshot := cloneSnapshot(want)
			snapshot.Created = tc.created

			data, err := snapshot.MarshalBinary()
			if err != nil {
				t.Fatalf("could not marshal snapshot: %v", err)
			}

			if !bytes.Equal(data, encoded) {
				t.Errorf("unexpected encoding:\nwant %x\ngot  %x", encoded, data)
			}

			for _, cc := range snapshotCodecs {
				t.Run(cc.name, func(t *testing.T) {
					got := priorSnapshot()
					if err := cc.roundTrip(&snapshot, &got); err != nil {
						t.Fatalf("could not round trip snapshot: %v", err)
					}

					if !got.Created.IsZero() {
						t.Errorf("expected the zero time to be decoded, got %s", got.Created)
					}

					assertSnapshotEqual(t, &want, &got)
				})
			}
		})
	}
}

func FuzzSnapshotUnmarshalBinary(f *testing.F) {
	for _, tc := range snapshotEncodings {
		f.Add(frame(tc.want))
	}

	for _, tc := range invalidFrames(wire([]byte{v1, 0x01, 0x02}, seqLeader[:], []byte{0x06, 0x03, 'a', 'b', 'c'})) {
		f.Add(tc.data)
	}

	for _, tc := range snapshotInvalid {
		f.Add(frame(tc.data))
	}

	f.Add(frame([]byte{v1}, maxVarint, maxVarint, maxLeader[:], maxVarint, maxVarint))

	f.Fuzz(func(t *testing.T, data []byte) {
		orig := bytes.Clone(data)

		// Arbitrary input must return an error rather than panic, and must
		// never be modified.
		snapshot := priorSnapshot()
		err := snapshot.UnmarshalBinary(data)
		if !bytes.Equal(data, orig) {
			t.Fatalf("input was modified by unmarshaling: want %x, got %x", orig, data)
		}

		// A snapshot is only modified by input that it is decoded from.
		if err != nil {
			prior := priorSnapshot()
			assertSnapshotEqual(t, &prior, &snapshot)
			return
		}

		// Anything that decodes successfully must survive a round trip.
		buf, err := snapshot.MarshalBinary()
		if err != nil {
			t.Fatalf("could not marshal decoded snapshot: %v", err)
		}

		var got Snapshot
		if err := got.UnmarshalBinary(buf); err != nil {
			t.Fatalf("could not unmarshal re-encoded snapshot: %v", err)
		}

		assertSnapshotEqual(t, &snapshot, &got)
	})
}

func FuzzSnapshotReadFrom(f *testing.F) {
	for _, tc := range snapshotEncodings {
		f.Add(frame(tc.want))
		f.Add(wire(frame(tc.want), []byte{0xff, 0xff}))
	}

	for _, tc := range invalidFrames(wire([]byte{v1, 0x01, 0x02}, seqLeader[:], []byte{0x06, 0x03, 'a', 'b', 'c'})) {
		f.Add(tc.data)
	}

	for _, tc := range snapshotInvalid {
		f.Add(frame(tc.data))
	}

	f.Add(frame([]byte{v1}, maxVarint, maxVarint, maxLeader[:], maxVarint, maxVarint))

	f.Fuzz(func(t *testing.T, data []byte) {
		got := priorSnapshot()
		src := bytes.NewReader(data)
		n, err := got.ReadFrom(src)

		if consumed := int64(len(data) - src.Len()); consumed != n {
			t.Fatalf("reported %d bytes read but consumed %d bytes from the reader", n, consumed)
		}

		// Reading a snapshot from a stream must agree with decoding the same bytes:
		// the bytes that were read are exactly the frame that the snapshot is in.
		var want Snapshot
		if err == nil {
			if err := want.UnmarshalBinary(data[:n]); err != nil {
				t.Fatalf("read a snapshot from %d bytes that could not be unmarshaled: %v", n, err)
			}

			assertSnapshotEqual(t, &want, &got)
			return
		}

		// A stream that a snapshot cannot be read from is not a marshaled snapshot.
		if want.UnmarshalBinary(data) == nil {
			t.Fatalf("unmarshaled a snapshot that could not be read from a stream: %v", err)
		}

		// A snapshot is only modified by a stream that it is read from.
		prior := priorSnapshot()
		assertSnapshotEqual(t, &prior, &got)
	})
}
