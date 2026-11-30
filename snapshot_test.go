package raft

import (
	"bytes"
	"encoding"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"slices"
	"testing"
	"testing/iotest"
	"time"

	"go.rtnl.ai/raft/pid"
)

var (
	_ encoding.BinaryMarshaler   = Snapshot{}
	_ encoding.BinaryUnmarshaler = (*Snapshot)(nil)
	_ io.WriterTo                = Snapshot{}
	_ io.ReaderFrom              = (*Snapshot)(nil)
	_ encoding.BinaryAppender    = Snapshot{}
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

// A timestamp is encoded as the uvarint of its nanoseconds since the Unix epoch, so
// these are paired with the encodings that were worked out by hand for them. The
// zero time, a snapshot without a timestamp, is encoded as zero: a single zero byte.
var (
	// The Unix epoch is zero nanoseconds, which is the encoding of the zero time, so
	// it is encoded as a single zero byte and is decoded as the zero time.
	epoch = time.Unix(0, 0)

	// 2026-11-30T13:42:07.123456789Z is 1796046127123456789ns after the epoch.
	created       = time.Date(2026, time.November, 30, 13, 42, 7, 123456789, time.UTC)
	createdVarint = []byte{0x95, 0xc6, 0xa3, 0xfb, 0xfc, 0xcd, 0xb5, 0xf6, 0x18}

	// The latest timestamp that has nanoseconds since the epoch, math.MaxInt64.
	maxCreated       = time.Unix(0, math.MaxInt64)
	maxCreatedVarint = []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x7f}

	// A nanosecond before the epoch is -1, which is encoded as math.MaxUint64 and
	// so as maxVarint: the longest encoding that a timestamp can have.
	beforeEpoch = time.Unix(0, -1)
)

// The wire format is hand-encoded in these tests so that the expected bytes are
// independent of the implementation: the 16 bytes of the leader, uvarint term,
// uvarint index, uvarint created timestamp, uvarint data length, and then the data.
//
// Every encoder must produce exactly these bytes for the snapshot, and every decoder
// must produce the snapshot from them.
var snapshotEncodings = []struct {
	name     string
	snapshot Snapshot
	want     []byte
}{
	{
		name:     "zero value",
		snapshot: Snapshot{},
		want:     wire(make([]byte, 16), []byte{0x00, 0x00, 0x00, 0x00}),
	},
	{
		name:     "no timestamp",
		snapshot: Snapshot{Term: 1, Index: 2, Leader: seqLeader, Data: []byte("a")},
		want:     wire(seqLeader[:], []byte{0x01, 0x02, 0x00, 0x01, 'a'}),
	},
	{
		name:     "nil data",
		snapshot: Snapshot{Term: 1, Index: 2, Leader: seqLeader, Created: time.Unix(0, 3)},
		want:     wire(seqLeader[:], []byte{0x01, 0x02, 0x03, 0x00}),
	},
	{
		name:     "empty data",
		snapshot: Snapshot{Term: 1, Index: 2, Leader: seqLeader, Created: time.Unix(0, 3), Data: []byte{}},
		want:     wire(seqLeader[:], []byte{0x01, 0x02, 0x03, 0x00}),
	},
	{
		name:     "single byte varints",
		snapshot: Snapshot{Term: 1, Index: 2, Leader: seqLeader, Created: time.Unix(0, 3), Data: []byte("abc")},
		want:     wire(seqLeader[:], []byte{0x01, 0x02, 0x03, 0x03, 'a', 'b', 'c'}),
	},
	{
		name:     "multi byte varints",
		snapshot: Snapshot{Term: 300, Index: 16384, Leader: seqLeader, Created: time.Unix(0, 2097152), Data: []byte("x")},
		want:     wire(seqLeader[:], []byte{0xac, 0x02, 0x80, 0x80, 0x01, 0x80, 0x80, 0x80, 0x01, 0x01, 'x'}),
	},
	{
		name:     "multi byte data length",
		snapshot: Snapshot{Term: 1, Index: 2, Leader: seqLeader, Created: time.Unix(0, 3), Data: bytes.Repeat([]byte{0xab}, 200)},
		want:     wire(seqLeader[:], []byte{0x01, 0x02, 0x03, 0xc8, 0x01}, bytes.Repeat([]byte{0xab}, 200)),
	},
	{
		name:     "timestamp with nanoseconds",
		snapshot: Snapshot{Term: 7, Index: 42, Leader: seqLeader, Created: created, Data: []byte("hello")},
		want:     wire(seqLeader[:], []byte{0x07, 0x2a}, createdVarint, []byte{0x05}, []byte("hello")),
	},
	{
		name:     "max leader, term, and index",
		snapshot: Snapshot{Term: math.MaxUint64, Index: math.MaxUint64, Leader: maxLeader, Created: created, Data: []byte{0xff}},
		want:     wire(maxLeader[:], maxVarint, maxVarint, createdVarint, []byte{0x01, 0xff}),
	},
	{
		name:     "max timestamp",
		snapshot: Snapshot{Term: 1, Index: 2, Leader: seqLeader, Created: maxCreated, Data: []byte("a")},
		want:     wire(seqLeader[:], []byte{0x01, 0x02}, maxCreatedVarint, []byte{0x01, 'a'}),
	},
	{
		name:     "timestamp before the epoch",
		snapshot: Snapshot{Term: 1, Index: 2, Leader: seqLeader, Created: beforeEpoch, Data: []byte("a")},
		want:     wire(seqLeader[:], []byte{0x01, 0x02}, maxVarint, []byte{0x01, 'a'}),
	},
	{
		name:     "longest header without data",
		snapshot: Snapshot{Term: math.MaxUint64, Index: math.MaxUint64, Leader: maxLeader, Created: beforeEpoch},
		want:     wire(maxLeader[:], maxVarint, maxVarint, maxVarint, []byte{0x00}),
	},
	{
		name:     "longest header with data",
		snapshot: Snapshot{Term: math.MaxUint64, Index: math.MaxUint64, Leader: maxLeader, Created: beforeEpoch, Data: []byte("abcdefgh")},
		want:     wire(maxLeader[:], maxVarint, maxVarint, maxVarint, []byte{0x08}, []byte("abcdefgh")),
	},
}

// Input that is not the encoding of a snapshot. A slice is all of the input, so one
// that ends inside of a varint cannot be parsed, whereas a stream that ends there
// has ended unexpectedly; and only a stream can be at a clean EOF.
var snapshotInvalid = []struct {
	name string
	data []byte
	// The error that UnmarshalBinary returns for the data.
	wantErr error
	// The error that ReadFrom returns and the number of bytes that it reads first.
	readErr error
	readN   int64
}{
	{
		name:    "nil input",
		data:    nil,
		wantErr: io.ErrUnexpectedEOF,
		readErr: io.EOF,
		readN:   0,
	},
	{
		name:    "empty input",
		data:    []byte{},
		wantErr: io.ErrUnexpectedEOF,
		readErr: io.EOF,
		readN:   0,
	},
	{
		name:    "single byte",
		data:    []byte{0x00},
		wantErr: io.ErrUnexpectedEOF,
		readErr: io.ErrUnexpectedEOF,
		readN:   1,
	},
	{
		name:    "leader one byte short",
		data:    seqLeader[:15],
		wantErr: io.ErrUnexpectedEOF,
		readErr: io.ErrUnexpectedEOF,
		readN:   15,
	},
	{
		name:    "missing term",
		data:    seqLeader[:],
		wantErr: io.ErrUnexpectedEOF,
		readErr: io.ErrUnexpectedEOF,
		readN:   16,
	},
	{
		name:    "missing index",
		data:    wire(seqLeader[:], []byte{0x01}),
		wantErr: io.ErrUnexpectedEOF,
		readErr: io.ErrUnexpectedEOF,
		readN:   17,
	},
	{
		name:    "missing timestamp",
		data:    wire(seqLeader[:], []byte{0x01, 0x02}),
		wantErr: io.ErrUnexpectedEOF,
		readErr: io.ErrUnexpectedEOF,
		readN:   18,
	},
	{
		name:    "missing data length",
		data:    wire(seqLeader[:], []byte{0x01, 0x02, 0x03}),
		wantErr: io.ErrUnexpectedEOF,
		readErr: io.ErrUnexpectedEOF,
		readN:   19,
	},
	{
		name:    "truncated term varint",
		data:    wire(seqLeader[:], []byte{0x80}),
		wantErr: ErrParseVarint,
		readErr: io.ErrUnexpectedEOF,
		readN:   17,
	},
	{
		name:    "truncated index varint",
		data:    wire(seqLeader[:], []byte{0x01, 0x80}),
		wantErr: ErrParseVarint,
		readErr: io.ErrUnexpectedEOF,
		readN:   18,
	},
	{
		name:    "truncated timestamp varint",
		data:    wire(seqLeader[:], []byte{0x01, 0x02, 0x80}),
		wantErr: ErrParseVarint,
		readErr: io.ErrUnexpectedEOF,
		readN:   19,
	},
	{
		name:    "truncated data length varint",
		data:    wire(seqLeader[:], []byte{0x01, 0x02, 0x03, 0xff}),
		wantErr: ErrParseVarint,
		readErr: io.ErrUnexpectedEOF,
		readN:   20,
	},
	{
		name:    "term overflows uint64",
		data:    wire(seqLeader[:], overflowVarint, []byte{0x02, 0x03, 0x00}),
		wantErr: ErrParseVarint,
		readErr: ErrParseVarint,
		readN:   26,
	},
	{
		name:    "index overflows uint64",
		data:    wire(seqLeader[:], []byte{0x01}, overflowVarint, []byte{0x03, 0x00}),
		wantErr: ErrParseVarint,
		readErr: ErrParseVarint,
		readN:   27,
	},
	{
		name:    "timestamp overflows uint64",
		data:    wire(seqLeader[:], []byte{0x01, 0x02}, overflowVarint, []byte{0x00}),
		wantErr: ErrParseVarint,
		readErr: ErrParseVarint,
		readN:   28,
	},
	{
		name:    "data length overflows uint64",
		data:    wire(seqLeader[:], []byte{0x01, 0x02, 0x03}, overflowVarint, []byte("abc")),
		wantErr: ErrParseVarint,
		readErr: ErrParseVarint,
		readN:   29,
	},
	{
		name:    "varint longer than max length",
		data:    wire(seqLeader[:], bytes.Repeat([]byte{0x80}, 11), []byte{0x01, 0x02, 0x03, 0x00}),
		wantErr: ErrParseVarint,
		readErr: ErrParseVarint,
		readN:   26,
	},
	{
		name:    "data shorter than declared length",
		data:    wire(seqLeader[:], []byte{0x01, 0x02, 0x03, 0x05, 'a', 'b'}),
		wantErr: io.ErrUnexpectedEOF,
		readErr: io.ErrUnexpectedEOF,
		readN:   22,
	},
	{
		name:    "data missing entirely",
		data:    wire(seqLeader[:], []byte{0x01, 0x02, 0x03, 0x05}),
		wantErr: io.ErrUnexpectedEOF,
		readErr: io.ErrUnexpectedEOF,
		readN:   20,
	},
	{
		name:    "declared length is max uint64",
		data:    wire(seqLeader[:], []byte{0x01, 0x02, 0x03}, maxVarint, []byte("abc")),
		wantErr: io.ErrUnexpectedEOF,
		readErr: io.ErrUnexpectedEOF,
		readN:   32,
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
	// The size is the 16 bytes of the leader and four max length varints, 56 bytes,
	// plus the length of the data.
	tests := []struct {
		name     string
		snapshot Snapshot
		want     int
	}{
		{name: "zero value", snapshot: Snapshot{}, want: 56},
		{name: "nil data", snapshot: Snapshot{Term: 1, Index: 2, Leader: seqLeader, Created: created}, want: 56},
		{name: "empty data", snapshot: Snapshot{Term: 1, Index: 2, Leader: seqLeader, Created: created, Data: []byte{}}, want: 56},
		{name: "small data", snapshot: Snapshot{Term: 1, Index: 2, Leader: seqLeader, Created: created, Data: []byte("set foo=bar")}, want: 67},
		{name: "multi byte data length", snapshot: Snapshot{Term: 1, Index: 2, Leader: seqLeader, Created: created, Data: make([]byte, 200)}, want: 256},
		{name: "max term and index", snapshot: Snapshot{Term: math.MaxUint64, Index: math.MaxUint64, Leader: maxLeader, Created: created, Data: []byte{0xff}}, want: 57},
		{name: "longest header without data", snapshot: Snapshot{Term: math.MaxUint64, Index: math.MaxUint64, Leader: maxLeader, Created: beforeEpoch}, want: 56},
		{name: "longest header with data", snapshot: Snapshot{Term: math.MaxUint64, Index: math.MaxUint64, Leader: maxLeader, Created: beforeEpoch, Data: []byte("abcdefgh")}, want: 64},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			size := tc.snapshot.Size()
			if size != tc.want {
				t.Fatalf("unexpected size: want %d, got %d", tc.want, size)
			}

			// The size is the maximum for the snapshot: its encoding never exceeds it.
			data, err := tc.snapshot.MarshalBinary()
			if err != nil {
				t.Fatalf("could not marshal snapshot: %v", err)
			}

			if len(data) > size {
				t.Errorf("encoding is larger than the size: %d bytes encoded, size %d", len(data), size)
			}

			// A buffer of the size must always be large enough to marshal into,
			// and it is the smallest buffer that is guaranteed to be.
			if _, err := tc.snapshot.MarshalBinaryTo(make([]byte, size)); err != nil {
				t.Errorf("could not marshal snapshot into a buffer of its size: %v", err)
			}

			if _, err := tc.snapshot.MarshalBinaryTo(make([]byte, size-1)); !errors.Is(err, io.ErrShortBuffer) {
				t.Errorf("unexpected error for a buffer smaller than the size: want %v, got %v", io.ErrShortBuffer, err)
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

func TestSnapshotMarshalBinary(t *testing.T) {
	for _, tc := range snapshotEncodings {
		t.Run(tc.name, func(t *testing.T) {
			got, err := tc.snapshot.MarshalBinary()
			if err != nil {
				t.Fatalf("could not marshal snapshot: %v", err)
			}

			// The output must be exactly the encoding with no padding after it.
			if !bytes.Equal(got, tc.want) {
				t.Errorf("unexpected encoding:\nwant %x\ngot  %x", tc.want, got)
			}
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

func TestSnapshotMarshalBinaryTo(t *testing.T) {
	snapshots := []struct {
		name     string
		snapshot Snapshot
		want     []byte
	}{
		{
			name:     "short header",
			snapshot: Snapshot{Term: 7, Index: 42, Leader: seqLeader, Created: epoch, Data: []byte("hello")},
			want:     wire(seqLeader[:], []byte{0x07, 0x2a, 0x00, 0x05, 'h', 'e', 'l', 'l', 'o'}),
		},
		{
			name:     "longest header",
			snapshot: Snapshot{Term: math.MaxUint64, Index: math.MaxUint64, Leader: maxLeader, Created: beforeEpoch, Data: []byte("hello")},
			want:     wire(maxLeader[:], maxVarint, maxVarint, maxVarint, []byte{0x05, 'h', 'e', 'l', 'l', 'o'}),
		},
	}

	// The buffers are sized from the size that guarantees the snapshot can be
	// marshaled into them: snapshotBaseSize plus the data length.
	buffers := []struct {
		name    string
		buf     func(required int) []byte
		wantErr error
	}{
		{
			name:    "nil buffer",
			buf:     func(int) []byte { return nil },
			wantErr: io.ErrShortBuffer,
		},
		{
			name:    "empty buffer",
			buf:     func(int) []byte { return []byte{} },
			wantErr: io.ErrShortBuffer,
		},
		{
			name:    "buffer fits data but not header",
			buf:     func(n int) []byte { return bytes.Repeat([]byte{0xaa}, n-snapshotBaseSize) },
			wantErr: io.ErrShortBuffer,
		},
		{
			name:    "buffer one byte short",
			buf:     func(n int) []byte { return bytes.Repeat([]byte{0xaa}, n-1) },
			wantErr: io.ErrShortBuffer,
		},
		{
			name: "buffer exact size",
			buf:  func(n int) []byte { return bytes.Repeat([]byte{0xaa}, n) },
		},
		{
			name: "buffer larger than required",
			buf:  func(n int) []byte { return bytes.Repeat([]byte{0xaa}, 2*n) },
		},
	}

	for _, tc := range snapshots {
		t.Run(tc.name, func(t *testing.T) {
			for _, bc := range buffers {
				t.Run(bc.name, func(t *testing.T) {
					buf := bc.buf(snapshotBaseSize + len(tc.snapshot.Data))
					orig := bytes.Clone(buf)

					n, err := tc.snapshot.MarshalBinaryTo(buf)
					if !errors.Is(err, bc.wantErr) {
						t.Fatalf("unexpected error: want %v, got %v", bc.wantErr, err)
					}

					if bc.wantErr != nil {
						if n != 0 {
							t.Errorf("expected no bytes written on error, got %d", n)
						}

						// A failed marshal must not write to the buffer.
						if !bytes.Equal(buf, orig) {
							t.Errorf("buffer was modified on error: want %x, got %x", orig, buf)
						}
						return
					}

					if n != len(tc.want) {
						t.Fatalf("unexpected number of bytes written: want %d, got %d", len(tc.want), n)
					}

					if !bytes.Equal(buf[:n], tc.want) {
						t.Errorf("unexpected encoding:\nwant %x\ngot  %x", tc.want, buf[:n])
					}

					// Bytes after the encoding belong to the caller and must not be modified.
					if !bytes.Equal(buf[n:], orig[n:]) {
						t.Errorf("buffer was modified after the encoding: want %x, got %x", orig[n:], buf[n:])
					}
				})
			}
		})
	}
}

func TestSnapshotAppendBinary(t *testing.T) {
	// The buffers are sized from the spare capacity that guarantees the snapshot
	// can be appended without allocating: snapshotBaseSize plus the data length.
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
			marshaled, err := tc.snapshot.MarshalBinary()
			if err != nil {
				t.Fatalf("could not marshal snapshot: %v", err)
			}

			for _, bc := range buffers {
				t.Run(bc.name, func(t *testing.T) {
					buf := bc.buf(snapshotBaseSize + len(tc.snapshot.Data))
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
					// the encoding, with no padding after it.
					if want := wire(orig, tc.want); !bytes.Equal(got, want) {
						t.Fatalf("unexpected result:\nwant %x\ngot  %x", want, got)
					}

					// The appended bytes must be the same as the marshaled snapshot.
					if !bytes.Equal(got[len(orig):], marshaled) {
						t.Errorf("appended bytes do not match MarshalBinary:\nwant %x\ngot  %x", marshaled, got[len(orig):])
					}

					// A larger slice must only be allocated if necessary.
					if bc.inPlace && !sameArray(got, buf) {
						t.Errorf("expected the snapshot to be appended in place, got a new allocation")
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

			// Every append must extend the buffer by exactly one encoding and
			// leave the snapshots appended before it intact.
			if want = append(want, tc.want...); !bytes.Equal(buf, want) {
				t.Fatalf("unexpected buffer after appending snapshot %d:\nwant %x\ngot  %x", i, want, buf)
			}
		}
		return buf
	}

	buf := appendAll(t, nil)

	// The snapshots must be decodable back out of the buffer in order.
	offset := 0
	for i, tc := range snapshotEncodings {
		got := priorSnapshot()
		if err := got.UnmarshalBinary(buf[offset:]); err != nil {
			t.Fatalf("could not unmarshal snapshot %d: %v", i, err)
		}

		assertSnapshotEqual(t, &tc.snapshot, &got)
		offset += len(tc.want)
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
	// Bytes that follow the snapshot would change it if any were decoded.
	trailing := []byte{0x00, 0x00, 0xff}

	inputs := []struct {
		name  string
		input func(encoded []byte) []byte
	}{
		{name: "exact input", input: func(encoded []byte) []byte { return bytes.Clone(encoded) }},
		{name: "trailing bytes are ignored", input: func(encoded []byte) []byte { return wire(encoded, trailing) }},
	}

	for _, tc := range snapshotEncodings {
		t.Run(tc.name, func(t *testing.T) {
			for _, ic := range inputs {
				t.Run(ic.name, func(t *testing.T) {
					data := ic.input(tc.want)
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
				})
			}
		})
	}
}

func TestSnapshotUnmarshalBinaryInvalid(t *testing.T) {
	for _, tc := range snapshotInvalid {
		t.Run(tc.name, func(t *testing.T) {
			orig := bytes.Clone(tc.data)

			prior := priorSnapshot()
			got := priorSnapshot()

			err := got.UnmarshalBinary(tc.data)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("unexpected error: want %v, got %v", tc.wantErr, err)
			}

			// Decoding must not modify the input when it fails either.
			if !bytes.Equal(tc.data, orig) {
				t.Errorf("input was modified by unmarshaling: want %x, got %x", orig, tc.data)
			}

			// A snapshot that could not be decoded must not be modified.
			assertSnapshotEqual(t, &prior, &got)
		})
	}
}

func TestSnapshotUnmarshalBinaryCopiesData(t *testing.T) {
	// Trailing bytes would be reachable through the capacity of an aliased slice.
	data := wire(seqLeader[:], []byte{0x01, 0x02, 0x03, 0x03, 'a', 'b', 'c', 'x', 'y'})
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

// A snapshot must decode the same however the reader delivers its bytes. None of
// these readers buffer, so the source records exactly what was read from it.
var snapshotReaders = []struct {
	name string
	wrap func(io.Reader) io.Reader
}{
	{name: "whole reads", wrap: func(r io.Reader) io.Reader { return r }},
	{name: "half reads", wrap: iotest.HalfReader},
	{name: "one byte reads", wrap: iotest.OneByteReader},
}

func TestSnapshotReadFrom(t *testing.T) {
	// Continuation bytes would change the header if any were read as part of it.
	trailing := bytes.Repeat([]byte{0xff}, 2*snapshotBaseSize)

	for _, tc := range snapshotEncodings {
		t.Run(tc.name, func(t *testing.T) {
			for _, rc := range snapshotReaders {
				t.Run(rc.name, func(t *testing.T) {
					// The snapshot is followed by more of the stream, which must be
					// left in the reader for whatever reads from it next.
					stream := wire(tc.want, trailing)

					// Every field of a snapshot that is decoded into must be replaced.
					got := priorSnapshot()

					src := bytes.NewReader(stream)
					n, err := got.ReadFrom(rc.wrap(src))
					if err != nil {
						t.Fatalf("could not read snapshot: %v", err)
					}

					if n != int64(len(tc.want)) {
						t.Errorf("unexpected number of bytes read: want %d, got %d", len(tc.want), n)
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
	for _, tc := range snapshotInvalid {
		t.Run(tc.name, func(t *testing.T) {
			for _, rc := range snapshotReaders {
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
		{Term: 2, Index: 3, Leader: seqLeader, Created: created, Data: pattern(snapshotReadChunk - 1)},
		{Term: 2, Index: 4, Leader: seqLeader, Created: created, Data: pattern(snapshotReadChunk)},
		{Term: 2, Index: 5, Leader: seqLeader, Created: created, Data: pattern(snapshotReadChunk + 1)},
		{Term: 2, Index: 6, Leader: seqLeader, Created: created, Data: pattern(3*snapshotReadChunk + 5)},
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

	// Every snapshot must be read back in order, each read leaving the reader at the
	// start of the next snapshot and replacing the snapshot that was read before it.
	src := bytes.NewReader(buf.Bytes())

	var got Snapshot
	for i := range snapshots {
		n, err := got.ReadFrom(src)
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

	n, err := got.ReadFrom(src)
	if !errors.Is(err, io.EOF) {
		t.Fatalf("unexpected error at the end of the stream: want %v, got %v", io.EOF, err)
	}

	if n != 0 {
		t.Errorf("expected no bytes read at the end of the stream, got %d", n)
	}

	assertSnapshotEqual(t, &prior, &got)
}

func TestSnapshotReadFromError(t *testing.T) {
	tests := []struct {
		name string
		data []byte
	}{
		{name: "before the snapshot", data: nil},
		{name: "in the leader", data: seqLeader[:5]},
		{name: "before the term", data: seqLeader[:]},
		{name: "in the term", data: wire(seqLeader[:], []byte{0x80})},
		{name: "before the index", data: wire(seqLeader[:], []byte{0x01})},
		{name: "in the index", data: wire(seqLeader[:], []byte{0x01, 0x80})},
		{name: "before the timestamp", data: wire(seqLeader[:], []byte{0x01, 0x02})},
		{name: "in the timestamp", data: wire(seqLeader[:], []byte{0x01, 0x02, 0x80})},
		{name: "before the data length", data: wire(seqLeader[:], []byte{0x01, 0x02, 0x03})},
		{name: "in the data length", data: wire(seqLeader[:], []byte{0x01, 0x02, 0x03, 0x80})},
		{name: "before the data", data: wire(seqLeader[:], []byte{0x01, 0x02, 0x03, 0x05})},
		{name: "in the data", data: wire(seqLeader[:], []byte{0x01, 0x02, 0x03, 0x05, 'a', 'b'})},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			prior := priorSnapshot()
			got := priorSnapshot()

			// An error from the reader must be returned as it is, along with the
			// number of bytes that were read before it.
			r := io.MultiReader(bytes.NewReader(tc.data), iotest.ErrReader(io.ErrClosedPipe))
			n, err := got.ReadFrom(r)
			if !errors.Is(err, io.ErrClosedPipe) {
				t.Fatalf("unexpected error: want %v, got %v", io.ErrClosedPipe, err)
			}

			if n != int64(len(tc.data)) {
				t.Errorf("unexpected number of bytes read: want %d, got %d", len(tc.data), n)
			}

			assertSnapshotEqual(t, &prior, &got)
		})
	}
}

func TestSnapshotWriteTo(t *testing.T) {
	for _, tc := range snapshotEncodings {
		t.Run(tc.name, func(t *testing.T) {
			orig := cloneSnapshot(tc.snapshot)

			// The snapshot is written after whatever the writer already holds.
			prefix := []byte("prefix")
			buf := bytes.NewBuffer(bytes.Clone(prefix))

			n, err := tc.snapshot.WriteTo(buf)
			if err != nil {
				t.Fatalf("could not write snapshot: %v", err)
			}

			if n != int64(len(tc.want)) {
				t.Errorf("unexpected number of bytes written: want %d, got %d", len(tc.want), n)
			}

			// Exactly the encoding must be written, with no padding after it.
			if want := wire(prefix, tc.want); !bytes.Equal(buf.Bytes(), want) {
				t.Errorf("unexpected bytes written:\nwant %x\ngot  %x", want, buf.Bytes())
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
}

func TestSnapshotRoundTrip(t *testing.T) {
	type testCase struct {
		name     string
		snapshot Snapshot
	}

	tests := []testCase{
		{name: "data with zero bytes", snapshot: Snapshot{Term: 3, Index: 18, Leader: seqLeader, Created: created, Data: []byte{0x00, 0x00, 0x01, 0x00}}},
		{name: "varint boundary below", snapshot: Snapshot{Term: 127, Index: 127, Leader: seqLeader, Created: time.Unix(0, 127), Data: bytes.Repeat([]byte{0x01}, 127)}},
		{name: "varint boundary above", snapshot: Snapshot{Term: 128, Index: 128, Leader: seqLeader, Created: time.Unix(0, 128), Data: bytes.Repeat([]byte{0x01}, 128)}},
		{name: "max uint32", snapshot: Snapshot{Term: math.MaxUint32, Index: math.MaxUint32, Leader: seqLeader, Created: time.Unix(0, math.MaxUint32), Data: []byte("x")}},
		{name: "large data", snapshot: Snapshot{Term: 9, Index: 1 << 40, Leader: seqLeader, Created: created, Data: bytes.Repeat([]byte("raft"), 1<<14)}},
		{name: "leader from uint64", snapshot: Snapshot{Term: 3, Index: 19, Leader: pid.FromUint64(42), Created: created, Data: []byte("x")}},
		{name: "timestamp in another time zone", snapshot: Snapshot{Term: 3, Index: 20, Leader: seqLeader, Created: created.In(time.FixedZone("CST", -6*60*60)), Data: []byte("x")}},
		{name: "timestamp with a monotonic clock reading", snapshot: Snapshot{Term: 3, Index: 21, Leader: seqLeader, Created: time.Now(), Data: []byte("x")}},
		{name: "earliest timestamp", snapshot: Snapshot{Term: 3, Index: 22, Leader: seqLeader, Created: time.Unix(0, math.MinInt64), Data: []byte("x")}},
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
	// The zero time is encoded as zero, which is also the nanoseconds of the Unix
	// epoch: a snapshot that was created at exactly the epoch is encoded the same as
	// a snapshot without a timestamp, and so both are decoded as the zero time.
	tests := []struct {
		name    string
		created time.Time
	}{
		{name: "zero time", created: time.Time{}},
		{name: "zero time in another time zone", created: time.Time{}.In(time.FixedZone("CST", -6*60*60))},
		{name: "unix epoch", created: epoch},
		{name: "unix epoch in another time zone", created: epoch.In(time.FixedZone("CST", -6*60*60))},
	}

	want := Snapshot{Term: 1, Index: 2, Leader: seqLeader, Data: []byte("a")}
	encoded := wire(seqLeader[:], []byte{0x01, 0x02, 0x00, 0x01, 'a'})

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
		f.Add(tc.want)
	}

	for _, tc := range snapshotInvalid {
		f.Add(tc.data)
	}

	f.Add(wire(maxLeader[:], maxVarint, maxVarint, maxVarint, maxVarint))

	f.Fuzz(func(t *testing.T, data []byte) {
		orig := bytes.Clone(data)

		// Arbitrary input must return an error rather than panic, and must
		// never be modified.
		var snapshot Snapshot
		err := snapshot.UnmarshalBinary(data)
		if !bytes.Equal(data, orig) {
			t.Fatalf("input was modified by unmarshaling: want %x, got %x", orig, data)
		}

		if err != nil {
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
		f.Add(wire(tc.want, []byte{0xff, 0xff}))
	}

	for _, tc := range snapshotInvalid {
		f.Add(tc.data)
	}

	f.Add(wire(maxLeader[:], maxVarint, maxVarint, maxVarint, maxVarint))

	f.Fuzz(func(t *testing.T, data []byte) {
		// Reading a snapshot from a stream must agree with decoding the same bytes.
		var want Snapshot
		wantErr := want.UnmarshalBinary(data)

		var got Snapshot
		src := bytes.NewReader(data)
		n, err := got.ReadFrom(src)

		if consumed := int64(len(data) - src.Len()); consumed != n {
			t.Fatalf("reported %d bytes read but consumed %d bytes from the reader", n, consumed)
		}

		if (err == nil) != (wantErr == nil) {
			t.Fatalf("stream and slice decoding disagree: ReadFrom %v, UnmarshalBinary %v", err, wantErr)
		}

		if err != nil {
			return
		}

		assertSnapshotEqual(t, &want, &got)

		// Every byte that was read must have been necessary: the snapshot cannot be
		// decoded from the bytes that were read without the last one.
		if err := want.UnmarshalBinary(data[:n-1]); err == nil {
			t.Fatalf("read %d bytes but the snapshot is encoded in fewer", n)
		}
	})
}
