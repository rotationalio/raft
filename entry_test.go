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

	"go.rtnl.ai/raft/lani"
)

// The encoding methods have pointer receivers, so only a pointer to an entry is
// marshaled, appended, written, and encoded.
var (
	_ encoding.BinaryMarshaler   = (*Entry)(nil)
	_ encoding.BinaryUnmarshaler = (*Entry)(nil)
	_ encoding.BinaryAppender    = (*Entry)(nil)
	_ io.WriterTo                = (*Entry)(nil)
	_ io.ReaderFrom              = (*Entry)(nil)
	_ lani.Encodable             = (*Entry)(nil)
	_ lani.Decodable             = (*Entry)(nil)
	_ slog.LogValuer             = Entry{}
	_ fmt.Stringer               = Entry{}
)

// The version that every encoding in these tests starts with. It is written out
// here rather than taken from the package so that the bytes of a version do not
// change with the version that the package writes.
const v1 byte = 0x01

// The chunk that lani reads a frame in, and the largest buffer that it keeps to
// read the next frame with: data is sized around it to read on both sides of it.
const frameChunk = 64 << 10

// The varint encoding of math.MaxUint64, the longest valid varint.
var maxVarint = []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01}

// A 10 byte varint whose final byte overflows a uint64.
var overflowVarint = []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x02}

// A type that is not defined, so that it cannot be decoded, for entries that are
// decoded into: decoding must replace it, and failing to decode must not.
const priorType = EntryType(0xee)

// Returns an entry to decode into, every field of which is different to those of
// the entries that are decoded in these tests.
func priorEntry() Entry {
	return Entry{Type: priorType, Term: 99, Index: 99, Data: []byte("prior")}
}

// The wire format is hand-encoded in these tests so that the expected bytes are
// independent of the implementation: wire joins the parts of an encoding.
func wire(parts ...[]byte) []byte {
	return bytes.Join(parts, nil)
}

// A frame is how an entry or a snapshot is marshaled, written, and read: the length
// of its encoding as a uvarint, followed by the encoding. The length is written by
// encoding/binary so that it is independent of the implementation.
func frame(parts ...[]byte) []byte {
	encoding := wire(parts...)
	return append(binary.AppendUvarint(nil, uint64(len(encoding))), encoding...)
}

// sameArray reports whether a and b start at the same element of the same backing
// array, which is how these tests tell a reslice from a reallocation.
func sameArray(a, b []byte) bool {
	return cap(a) > 0 && cap(b) > 0 && &a[:1][0] == &b[:1][0]
}

// filled returns a slice whose length is filled with 0xaa and whose spare capacity
// is filled with 0x55, so that stale bytes in the spare capacity cannot be mistaken
// for zeroed or newly written bytes.
func filled(length, capacity int) []byte {
	buf := make([]byte, capacity)
	for i := range buf {
		buf[i] = 0x55
	}

	buf = buf[:length]
	for i := range buf {
		buf[i] = 0xaa
	}
	return buf
}

// An entry or a snapshot must decode the same however the reader delivers its bytes.
// None of these readers buffer, so the source records exactly what was read from it.
var streamReaders = []struct {
	name string
	wrap func(io.Reader) io.Reader
}{
	{name: "whole reads", wrap: func(r io.Reader) io.Reader { return r }},
	{name: "half reads", wrap: iotest.HalfReader},
	{name: "one byte reads", wrap: iotest.OneByteReader},
}

// Input that is not a frame of the encoding, whatever the encoding is of: the size
// of the frame cannot be parsed or it is not the number of bytes that follow it.
// None of the encoding is decoded from it, so what is decoded into is not modified.
//
// A slice is all of the input, so one that ends inside of the frame cannot be
// decoded, whereas a stream that ends there has ended unexpectedly; and only a
// stream is limited in the size of the frame that it reads.
type invalidFrame struct {
	name string
	data []byte
	// The error that UnmarshalBinary returns for the data.
	wantErr error
	// The error that ReadFrom returns and the number of bytes that it reads first.
	readErr error
	readN   int64
}

func invalidFrames(encoding []byte) []invalidFrame {
	var (
		size    = binary.AppendUvarint(nil, uint64(len(encoding)))
		longer  = binary.AppendUvarint(nil, uint64(len(encoding)+1))
		whole   = wire(size, encoding)
		tooLong = wire(bytes.Repeat([]byte{0x80}, 11), encoding)
	)

	return []invalidFrame{
		{
			name:    "nil input",
			data:    nil,
			wantErr: io.EOF,
			readErr: io.EOF,
			readN:   0,
		},
		{
			name:    "empty input",
			data:    []byte{},
			wantErr: io.EOF,
			readErr: io.EOF,
			readN:   0,
		},
		{
			name:    "truncated frame size",
			data:    []byte{0x80},
			wantErr: lani.ErrParseVarInt,
			readErr: io.ErrUnexpectedEOF,
			readN:   1,
		},
		{
			name:    "frame size overflows uint64",
			data:    wire(overflowVarint, encoding),
			wantErr: lani.ErrParseVarInt,
			readErr: lani.ErrParseVarInt,
			readN:   10,
		},
		{
			name:    "frame size longer than max length",
			data:    tooLong,
			wantErr: lani.ErrParseVarInt,
			readErr: lani.ErrParseVarInt,
			readN:   10,
		},
		{
			name:    "frame size is max uint64",
			data:    wire(maxVarint, encoding),
			wantErr: io.ErrUnexpectedEOF,
			readErr: lani.ErrTooLarge,
			readN:   10,
		},
		{
			name:    "frame size and nothing else",
			data:    size,
			wantErr: io.ErrUnexpectedEOF,
			readErr: io.ErrUnexpectedEOF,
			readN:   int64(len(size)),
		},
		{
			name:    "encoding one byte shorter than the frame size",
			data:    whole[:len(whole)-1],
			wantErr: io.ErrUnexpectedEOF,
			readErr: io.ErrUnexpectedEOF,
			readN:   int64(len(whole) - 1),
		},
		{
			name:    "frame size one byte longer than the encoding",
			data:    wire(longer, encoding),
			wantErr: io.ErrUnexpectedEOF,
			readErr: io.ErrUnexpectedEOF,
			readN:   int64(len(longer) + len(encoding)),
		},
	}
}

// Returns the error that ReadFrom returns for a frame whose encoding cannot be
// decoded with the error that UnmarshalBinary returns for it: the errors are the
// same, except that the end of a frame is not the end of a stream.
func readError(err error) error {
	if err == io.EOF {
		return io.ErrUnexpectedEOF
	}
	return err
}

func assertEntryEqual(t testing.TB, want, got *Entry) {
	t.Helper()
	if got.Type != want.Type {
		t.Errorf("type mismatch: want %d, got %d", want.Type, got.Type)
	}
	if got.Term != want.Term {
		t.Errorf("term mismatch: want %d, got %d", want.Term, got.Term)
	}
	if got.Index != want.Index {
		t.Errorf("index mismatch: want %d, got %d", want.Index, got.Index)
	}
	if !bytes.Equal(got.Data, want.Data) {
		t.Errorf("data mismatch: want %d bytes %x, got %d bytes %x", len(want.Data), want.Data, len(got.Data), got.Data)
	}
}

func TestEntryString(t *testing.T) {
	tests := []struct {
		name  string
		entry Entry
		want  string
	}{
		{
			name:  "zero value",
			entry: Entry{},
			want:  "Entry{Term: 0, Index: 0}",
		},
		{
			name:  "term and index",
			entry: Entry{Term: 3, Index: 17},
			want:  "Entry{Term: 3, Index: 17}",
		},
		{
			name:  "data is not included",
			entry: Entry{Term: 3, Index: 17, Data: []byte("set foo=bar")},
			want:  "Entry{Term: 3, Index: 17}",
		},
		{
			name:  "max term and index",
			entry: Entry{Term: math.MaxUint64, Index: math.MaxUint64},
			want:  "Entry{Term: 18446744073709551615, Index: 18446744073709551615}",
		},
		{
			name:  "configuration",
			entry: Entry{Type: EntryConfiguration, Term: 3, Index: 17},
			want:  "Configuration{Term: 3, Index: 17}",
		},
		{
			name:  "configuration data is not included",
			entry: Entry{Type: EntryConfiguration, Term: 3, Index: 17, Data: []byte("add node 4")},
			want:  "Configuration{Term: 3, Index: 17}",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.entry.String(); got != tc.want {
				t.Errorf("unexpected string: want %q, got %q", tc.want, got)
			}

			// Both an entry and a pointer to it must format as a fmt.Stringer.
			if got := fmt.Sprint(tc.entry); got != tc.want {
				t.Errorf("unexpected formatted entry: want %q, got %q", tc.want, got)
			}

			if got := fmt.Sprint(&tc.entry); got != tc.want {
				t.Errorf("unexpected formatted pointer: want %q, got %q", tc.want, got)
			}
		})
	}
}

func TestEntryLogValue(t *testing.T) {
	tests := []struct {
		name  string
		entry Entry
		want  []string
	}{
		{
			name:  "zero value",
			entry: Entry{},
			want:  []string{"term=0", "index=0", "length=0"},
		},
		{
			name:  "nil data",
			entry: Entry{Term: 3, Index: 17},
			want:  []string{"term=3", "index=17", "length=0"},
		},
		{
			name:  "empty data",
			entry: Entry{Term: 3, Index: 17, Data: []byte{}},
			want:  []string{"term=3", "index=17", "length=0"},
		},
		{
			name:  "data is logged by length",
			entry: Entry{Term: 3, Index: 17, Data: []byte("set foo=bar")},
			want:  []string{"term=3", "index=17", "length=11"},
		},
		{
			name:  "large entry",
			entry: Entry{Term: math.MaxUint32, Index: 1 << 40, Data: make([]byte, 65536)},
			want:  []string{"term=4294967295", "index=1099511627776", "length=65536"},
		},
		{
			name:  "configuration",
			entry: Entry{Type: EntryConfiguration, Term: 3, Index: 17},
			want:  []string{"configuration=true", "term=3", "index=17"},
		},
		{
			name:  "configuration data is not logged",
			entry: Entry{Type: EntryConfiguration, Term: 3, Index: 17, Data: []byte("add node 4")},
			want:  []string{"configuration=true", "term=3", "index=17"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// Resolve the entry as a handler does, both by value and by pointer.
			values := []struct {
				name  string
				value slog.Value
			}{
				{name: "value", value: slog.AnyValue(tc.entry)},
				{name: "pointer", value: slog.AnyValue(&tc.entry)},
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

func TestEntryIsZero(t *testing.T) {
	tests := []struct {
		name  string
		entry Entry
		want  bool
	}{
		{name: "zero value", entry: Entry{}, want: true},
		{name: "empty data", entry: Entry{Data: []byte{}}, want: true},
		{name: "empty data with capacity", entry: Entry{Data: make([]byte, 0, 16)}, want: true},
		{name: "term only", entry: Entry{Term: 1}, want: false},
		{name: "index only", entry: Entry{Index: 1}, want: false},
		{name: "data only", entry: Entry{Data: []byte{0x00}}, want: false},
		{name: "term and index", entry: Entry{Term: 1, Index: 1}, want: false},
		{name: "all fields", entry: Entry{Term: 1, Index: 1, Data: []byte("a")}, want: false},
		{name: "normal type only", entry: Entry{Type: EntryNormal}, want: true},
		{name: "configuration type only", entry: Entry{Type: EntryConfiguration}, want: false},
		{name: "configuration type with empty data", entry: Entry{Type: EntryConfiguration, Data: []byte{}}, want: false},
		{name: "undefined type only", entry: Entry{Type: priorType}, want: false},
		{name: "configuration with all fields", entry: Entry{Type: EntryConfiguration, Term: 1, Index: 1, Data: []byte("a")}, want: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.entry.IsZero(); got != tc.want {
				t.Errorf("unexpected result: want %t, got %t", tc.want, got)
			}
		})
	}
}

func TestEntrySize(t *testing.T) {
	// The size is exactly the number of bytes that the entry is encoded in: a byte
	// for the version, a byte for the type, the varints of the term, the index, and
	// the length of the data, and then the data. It is counted by hand here.
	tests := []struct {
		name  string
		entry Entry
		want  int
	}{
		{name: "zero value", entry: Entry{}, want: 5},
		{name: "nil data", entry: Entry{Term: 1, Index: 2}, want: 5},
		{name: "empty data", entry: Entry{Term: 1, Index: 2, Data: []byte{}}, want: 5},
		{name: "small data", entry: Entry{Term: 1, Index: 2, Data: []byte("set foo=bar")}, want: 16},
		{name: "longest single byte varints", entry: Entry{Term: 127, Index: 127, Data: make([]byte, 127)}, want: 132},
		{name: "shortest two byte varints", entry: Entry{Term: 128, Index: 128, Data: make([]byte, 128)}, want: 136},
		{name: "multi byte data length", entry: Entry{Term: 1, Index: 2, Data: make([]byte, 200)}, want: 206},
		{name: "max term and index", entry: Entry{Term: math.MaxUint64, Index: math.MaxUint64, Data: []byte{0xff}}, want: 24},
		{name: "configuration", entry: Entry{Type: EntryConfiguration, Term: 1, Index: 2}, want: 5},
		{name: "configuration with data", entry: Entry{Type: EntryConfiguration, Term: 1, Index: 2, Data: []byte("add node 4")}, want: 15},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			size := tc.entry.Size()
			if size != tc.want {
				t.Fatalf("unexpected size: want %d, got %d", tc.want, size)
			}

			// The size is written before the entry is encoded, so the entry must be
			// encoded in exactly that many bytes: no more and no fewer.
			encoder := lani.NewEncoder(nil)
			n, err := tc.entry.Encode(encoder)
			if err != nil {
				t.Fatalf("could not encode entry: %v", err)
			}

			if n != size {
				t.Errorf("unexpected number of bytes reported by encode: want %d, got %d", size, n)
			}

			if encoded := len(encoder.Bytes()); encoded != size {
				t.Errorf("unexpected number of bytes encoded: want %d, got %d", size, encoded)
			}

			// The entry is marshaled as a frame: its size and then its encoding.
			data, err := tc.entry.MarshalBinary()
			if err != nil {
				t.Fatalf("could not marshal entry: %v", err)
			}

			if want := len(binary.AppendUvarint(nil, uint64(size))) + size; len(data) != want {
				t.Errorf("unexpected length of the marshaled entry: want %d, got %d", want, len(data))
			}
		})
	}
}

func TestEntryEqual(t *testing.T) {
	tests := []struct {
		name string
		a, b Entry
		want bool
	}{
		{
			name: "zero values",
			a:    Entry{},
			b:    Entry{},
			want: true,
		},
		{
			name: "identical without data",
			a:    Entry{Term: 3, Index: 17},
			b:    Entry{Term: 3, Index: 17},
			want: true,
		},
		{
			name: "identical data in different arrays",
			a:    Entry{Term: 3, Index: 17, Data: []byte("set foo=bar")},
			b:    Entry{Term: 3, Index: 17, Data: []byte("set foo=bar")},
			want: true,
		},
		{
			name: "identical data with different capacity",
			a:    Entry{Term: 3, Index: 17, Data: []byte("abc")},
			b:    Entry{Term: 3, Index: 17, Data: append(make([]byte, 0, 64), "abc"...)},
			want: true,
		},
		{
			name: "nil and empty data",
			a:    Entry{Term: 3, Index: 17},
			b:    Entry{Term: 3, Index: 17, Data: []byte{}},
			want: true,
		},
		{
			name: "different term",
			a:    Entry{Term: 3, Index: 17, Data: []byte("abc")},
			b:    Entry{Term: 4, Index: 17, Data: []byte("abc")},
			want: false,
		},
		{
			name: "different index",
			a:    Entry{Term: 3, Index: 17, Data: []byte("abc")},
			b:    Entry{Term: 3, Index: 18, Data: []byte("abc")},
			want: false,
		},
		{
			name: "term and index swapped",
			a:    Entry{Term: 3, Index: 17},
			b:    Entry{Term: 17, Index: 3},
			want: false,
		},
		{
			name: "different data",
			a:    Entry{Term: 3, Index: 17, Data: []byte("abc")},
			b:    Entry{Term: 3, Index: 17, Data: []byte("abd")},
			want: false,
		},
		{
			name: "data is a prefix",
			a:    Entry{Term: 3, Index: 17, Data: []byte("abc")},
			b:    Entry{Term: 3, Index: 17, Data: []byte("abcd")},
			want: false,
		},
		{
			name: "data and no data",
			a:    Entry{Term: 3, Index: 17, Data: []byte("abc")},
			b:    Entry{Term: 3, Index: 17},
			want: false,
		},
		{
			name: "identical configurations",
			a:    Entry{Type: EntryConfiguration, Term: 3, Index: 17, Data: []byte("add node 4")},
			b:    Entry{Type: EntryConfiguration, Term: 3, Index: 17, Data: []byte("add node 4")},
			want: true,
		},
		{
			name: "identical configurations without data",
			a:    Entry{Type: EntryConfiguration, Term: 3, Index: 17},
			b:    Entry{Type: EntryConfiguration, Term: 3, Index: 17},
			want: true,
		},
		{
			name: "different type",
			a:    Entry{Type: EntryNormal, Term: 3, Index: 17, Data: []byte("abc")},
			b:    Entry{Type: EntryConfiguration, Term: 3, Index: 17, Data: []byte("abc")},
			want: false,
		},
		{
			name: "different type without data",
			a:    Entry{Type: EntryNormal, Term: 3, Index: 17},
			b:    Entry{Type: EntryConfiguration, Term: 3, Index: 17},
			want: false,
		},
		{
			name: "different type only",
			a:    Entry{},
			b:    Entry{Type: EntryConfiguration},
			want: false,
		},
		{
			name: "different configuration data",
			a:    Entry{Type: EntryConfiguration, Term: 3, Index: 17, Data: []byte("add node 4")},
			b:    Entry{Type: EntryConfiguration, Term: 3, Index: 17, Data: []byte("add node 5")},
			want: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.a.Equal(&tc.b); got != tc.want {
				t.Errorf("unexpected result for a.Equal(b): want %t, got %t", tc.want, got)
			}

			// Equality must not depend on which entry is the receiver.
			if got := tc.b.Equal(&tc.a); got != tc.want {
				t.Errorf("unexpected result for b.Equal(a): want %t, got %t", tc.want, got)
			}

			// Every entry must be equal to itself.
			if !tc.a.Equal(&tc.a) || !tc.b.Equal(&tc.b) {
				t.Errorf("expected each entry to be equal to itself")
			}
		})
	}
}

func TestEntryCompare(t *testing.T) {
	tests := []struct {
		name string
		a, b Entry
		want int
	}{
		{
			name: "zero values",
			a:    Entry{},
			b:    Entry{},
			want: 0,
		},
		{
			name: "same term and index",
			a:    Entry{Term: 3, Index: 17},
			b:    Entry{Term: 3, Index: 17},
			want: 0,
		},
		{
			name: "data is not compared",
			a:    Entry{Term: 3, Index: 17, Data: []byte("zzz")},
			b:    Entry{Term: 3, Index: 17, Data: []byte("a")},
			want: 0,
		},
		{
			name: "lower term",
			a:    Entry{Term: 2, Index: 17},
			b:    Entry{Term: 3, Index: 17},
			want: -1,
		},
		{
			name: "lower index in the same term",
			a:    Entry{Term: 3, Index: 16},
			b:    Entry{Term: 3, Index: 17},
			want: -1,
		},
		{
			name: "lower term and lower index",
			a:    Entry{Term: 2, Index: 16},
			b:    Entry{Term: 3, Index: 17},
			want: -1,
		},
		{
			name: "term takes precedence over index",
			a:    Entry{Term: 2, Index: 99},
			b:    Entry{Term: 3, Index: 17},
			want: -1,
		},
		{
			name: "zero value is before any other entry",
			a:    Entry{},
			b:    Entry{Term: 1, Index: 1},
			want: -1,
		},
		{
			name: "terms beyond the range of a signed integer",
			a:    Entry{Term: math.MaxInt64, Index: 1},
			b:    Entry{Term: math.MaxUint64, Index: 1},
			want: -1,
		},
		{
			name: "indices beyond the range of a signed integer",
			a:    Entry{Term: 1, Index: math.MaxInt64},
			b:    Entry{Term: 1, Index: math.MaxUint64},
			want: -1,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.a.Compare(&tc.b); got != tc.want {
				t.Errorf("unexpected result for a.Compare(b): want %d, got %d", tc.want, got)
			}

			// Swapping the entries must reverse the order.
			if got := tc.b.Compare(&tc.a); got != -tc.want {
				t.Errorf("unexpected result for b.Compare(a): want %d, got %d", -tc.want, got)
			}

			// Every entry must compare the same as itself.
			if tc.a.Compare(&tc.a) != 0 || tc.b.Compare(&tc.b) != 0 {
				t.Errorf("expected each entry to compare the same as itself")
			}
		})
	}
}

func TestEntryCompareSort(t *testing.T) {
	// Compare must order entries as they are in the log when used to sort them.
	want := []Entry{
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

	got := []Entry{want[7], want[2], want[9], want[0], want[5], want[3], want[8], want[1], want[6], want[4]}
	slices.SortFunc(got, func(a, b Entry) int { return a.Compare(&b) })

	for i := range want {
		if got[i].Term != want[i].Term || got[i].Index != want[i].Index {
			t.Fatalf("unexpected entry at position %d: want %s, got %s", i, want[i], got[i])
		}
	}
}

func TestEntryClone(t *testing.T) {
	tests := []struct {
		name  string
		entry Entry
	}{
		{name: "zero value", entry: Entry{}},
		{name: "nil data", entry: Entry{Term: 3, Index: 17}},
		{name: "empty data", entry: Entry{Term: 3, Index: 17, Data: []byte{}}},
		{name: "small data", entry: Entry{Term: 3, Index: 17, Data: []byte("set foo=bar")}},
		{name: "data with spare capacity", entry: Entry{Term: 3, Index: 17, Data: append(make([]byte, 0, 64), "abc"...)}},
		{name: "max term and index", entry: Entry{Term: math.MaxUint64, Index: math.MaxUint64, Data: []byte{0xff}}},
		{name: "configuration", entry: Entry{Type: EntryConfiguration, Term: 3, Index: 17, Data: []byte("add node 4")}},
		{name: "configuration without data", entry: Entry{Type: EntryConfiguration, Term: 3, Index: 17}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// The backing array of the data is compared to its full capacity,
			// since spare capacity would expose an append to an aliased slice.
			data := tc.entry.Data[:cap(tc.entry.Data)]
			orig := Entry{Type: tc.entry.Type, Term: tc.entry.Term, Index: tc.entry.Index, Data: bytes.Clone(tc.entry.Data)}
			spare := bytes.Clone(data)

			clone := tc.entry.Clone()
			if clone == nil {
				t.Fatal("expected a clone of the entry, got nil")
			}

			assertEntryEqual(t, &orig, clone)
			if !clone.Equal(&tc.entry) {
				t.Errorf("expected the clone to be equal to the entry")
			}

			// An entry without data must not be given any by cloning it.
			if (clone.Data == nil) != (tc.entry.Data == nil) {
				t.Errorf("unexpected data in the clone: want nil %t, got nil %t", tc.entry.Data == nil, clone.Data == nil)
			}

			// Writing to the clone, including the full capacity of its data, must
			// not change the entry it was cloned from.
			clone.Type, clone.Term, clone.Index = priorType, 99, 99
			clone.Data = clone.Data[:cap(clone.Data)]
			for i := range clone.Data {
				clone.Data[i] = 0xee
			}

			assertEntryEqual(t, &orig, &tc.entry)
			if !bytes.Equal(data, spare) {
				t.Errorf("clone data aliases the entry: want %x, got %x", spare, data)
			}

			// Writing to the entry must not change the clone either.
			for i := range data {
				data[i] = 0xdd
			}

			if bytes.Contains(clone.Data, []byte{0xdd}) {
				t.Errorf("entry data aliases the clone: got %x", clone.Data)
			}
		})
	}
}

// The encoding of an entry is hand-encoded in these tests so that the expected bytes
// are independent of the implementation: a byte for the version, a byte for the type,
// uvarint term, uvarint index, uvarint data length, and then the data.
//
// An entry is marshaled, appended, and written as the frame of its encoding, and is
// unmarshaled and read from it: every one of those must produce exactly the frame of
// these bytes for the entry, or the entry from the frame of them.
var entryEncodings = []struct {
	name  string
	entry Entry
	want  []byte
}{
	{
		name:  "zero value",
		entry: Entry{},
		want:  []byte{v1, 0x00, 0x00, 0x00, 0x00},
	},
	{
		name:  "nil data",
		entry: Entry{Term: 1, Index: 2},
		want:  []byte{v1, 0x00, 0x01, 0x02, 0x00},
	},
	{
		name:  "empty data",
		entry: Entry{Term: 1, Index: 2, Data: []byte{}},
		want:  []byte{v1, 0x00, 0x01, 0x02, 0x00},
	},
	{
		name:  "single byte varints",
		entry: Entry{Term: 1, Index: 2, Data: []byte("abc")},
		want:  []byte{v1, 0x00, 0x01, 0x02, 0x03, 'a', 'b', 'c'},
	},
	{
		name:  "multi byte varints",
		entry: Entry{Term: 300, Index: 16384, Data: []byte("x")},
		want:  []byte{v1, 0x00, 0xac, 0x02, 0x80, 0x80, 0x01, 0x01, 'x'},
	},
	{
		name:  "multi byte data length",
		entry: Entry{Term: 1, Index: 2, Data: bytes.Repeat([]byte{0xab}, 200)},
		want:  wire([]byte{v1, 0x00, 0x01, 0x02, 0xc8, 0x01}, bytes.Repeat([]byte{0xab}, 200)),
	},
	{
		name:  "max term and index",
		entry: Entry{Term: math.MaxUint64, Index: math.MaxUint64, Data: []byte{0xff}},
		want:  wire([]byte{v1, 0x00}, maxVarint, maxVarint, []byte{0x01, 0xff}),
	},
	{
		name:  "normal type",
		entry: Entry{Type: EntryNormal, Term: 7, Index: 42, Data: []byte("abc")},
		want:  []byte{v1, 0x00, 0x07, 0x2a, 0x03, 'a', 'b', 'c'},
	},
	{
		name:  "configuration type",
		entry: Entry{Type: EntryConfiguration, Term: 7, Index: 42, Data: []byte("abc")},
		want:  []byte{v1, 0x01, 0x07, 0x2a, 0x03, 'a', 'b', 'c'},
	},
	{
		name:  "configuration without term, index, or data",
		entry: Entry{Type: EntryConfiguration},
		want:  []byte{v1, 0x01, 0x00, 0x00, 0x00},
	},
	{
		name:  "configuration with max term and index",
		entry: Entry{Type: EntryConfiguration, Term: math.MaxUint64, Index: math.MaxUint64, Data: []byte{0xff}},
		want:  wire([]byte{v1, 0x01}, maxVarint, maxVarint, []byte{0x01, 0xff}),
	},
}

// An encoding that an entry cannot be decoded from, which is inside of a frame of
// its size, so all of it is unmarshaled and read: ReadFrom returns the same error
// as UnmarshalBinary, except that io.EOF, which is the end of the frame and not of
// the stream, is io.ErrUnexpectedEOF. The entry that is decoded into is not modified.
var entryInvalid = []struct {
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
		name:    "missing type",
		data:    []byte{v1},
		wantErr: io.EOF,
	},
	{
		name:    "missing term",
		data:    []byte{v1, 0x00},
		wantErr: io.EOF,
	},
	{
		name:    "missing term of a configuration",
		data:    []byte{v1, 0x01},
		wantErr: io.EOF,
	},
	{
		name:    "missing index",
		data:    []byte{v1, 0x00, 0x01},
		wantErr: io.EOF,
	},
	{
		name:    "missing data length",
		data:    []byte{v1, 0x00, 0x01, 0x02},
		wantErr: io.EOF,
	},
	{
		name:    "truncated term varint",
		data:    []byte{v1, 0x00, 0x80},
		wantErr: lani.ErrParseVarInt,
	},
	{
		name:    "truncated index varint",
		data:    []byte{v1, 0x00, 0x01, 0x80},
		wantErr: lani.ErrParseVarInt,
	},
	{
		name:    "truncated data length varint",
		data:    []byte{v1, 0x00, 0x01, 0x02, 0xff},
		wantErr: lani.ErrNoLength,
	},
	{
		name:    "term overflows uint64",
		data:    wire([]byte{v1, 0x00}, overflowVarint, []byte{0x02, 0x00}),
		wantErr: lani.ErrParseVarInt,
	},
	{
		name:    "index overflows uint64",
		data:    wire([]byte{v1, 0x00, 0x01}, overflowVarint, []byte{0x00}),
		wantErr: lani.ErrParseVarInt,
	},
	{
		name:    "data length overflows uint64",
		data:    wire([]byte{v1, 0x00, 0x01, 0x02}, overflowVarint, []byte("abc")),
		wantErr: lani.ErrNoLength,
	},
	{
		name:    "varint longer than max length",
		data:    wire([]byte{v1, 0x00}, bytes.Repeat([]byte{0x80}, 11), []byte{0x01, 0x02, 0x00}),
		wantErr: lani.ErrParseVarInt,
	},
	{
		name:    "data shorter than declared length",
		data:    []byte{v1, 0x00, 0x01, 0x02, 0x05, 'a', 'b'},
		wantErr: io.ErrUnexpectedEOF,
	},
	{
		name:    "configuration data shorter than declared length",
		data:    []byte{v1, 0x01, 0x01, 0x02, 0x05, 'a', 'b'},
		wantErr: io.ErrUnexpectedEOF,
	},
	{
		name:    "data missing entirely",
		data:    []byte{v1, 0x00, 0x01, 0x02, 0x05},
		wantErr: io.ErrUnexpectedEOF,
	},
	{
		name:    "declared length is max uint64",
		data:    wire([]byte{v1, 0x00, 0x01, 0x02}, maxVarint, []byte("abc")),
		wantErr: io.ErrUnexpectedEOF,
	},

	// The version is checked before anything else is decoded, so an entry that is
	// valid in every other way cannot be decoded as another version.
	{
		name:    "version zero",
		data:    []byte{0x00, 0x00, 0x01, 0x02, 0x03, 'a', 'b', 'c'},
		wantErr: ErrEncodingVersion,
	},
	{
		name:    "next version",
		data:    []byte{0x02, 0x00, 0x01, 0x02, 0x03, 'a', 'b', 'c'},
		wantErr: ErrEncodingVersion,
	},
	{
		name:    "last version",
		data:    []byte{0xff, 0x00, 0x01, 0x02, 0x03, 'a', 'b', 'c'},
		wantErr: ErrEncodingVersion,
	},
	{
		name:    "another version and nothing else",
		data:    []byte{0x02},
		wantErr: ErrEncodingVersion,
	},
	{
		name:    "another version with an undefined type",
		data:    []byte{0x02, 0x02, 0x01, 0x02, 0x00},
		wantErr: ErrEncodingVersion,
	},

	// The type is checked before the term is decoded.
	{
		name:    "first undefined type",
		data:    []byte{v1, 0x02, 0x01, 0x02, 0x03, 'a', 'b', 'c'},
		wantErr: ErrUnknownEntryType,
	},
	{
		name:    "undefined type with the high bit set",
		data:    []byte{v1, 0x80, 0x01, 0x02, 0x03, 'a', 'b', 'c'},
		wantErr: ErrUnknownEntryType,
	},
	{
		name:    "last undefined type",
		data:    []byte{v1, 0xff, 0x01, 0x02, 0x03, 'a', 'b', 'c'},
		wantErr: ErrUnknownEntryType,
	},
	{
		name:    "undefined type without term, index, or data",
		data:    []byte{v1, 0x02, 0x00, 0x00, 0x00},
		wantErr: ErrUnknownEntryType,
	},
	{
		name:    "undefined type and nothing else",
		data:    []byte{v1, 0x02},
		wantErr: ErrUnknownEntryType,
	},
	{
		name:    "undefined type before an invalid varint",
		data:    wire([]byte{v1, 0x02}, overflowVarint, []byte{0x02, 0x00}),
		wantErr: ErrUnknownEntryType,
	},
}

func TestEntryEncode(t *testing.T) {
	for _, tc := range entryEncodings {
		t.Run(tc.name, func(t *testing.T) {
			orig := tc.entry.Clone()

			// The entry is encoded without a frame, after whatever the encoder
			// already holds, as it is when it is a field of another encoding.
			prefix := []byte("prefix")
			encoder := lani.NewEncoder(nil)
			if _, err := encoder.EncodeFixed(prefix); err != nil {
				t.Fatalf("could not encode prefix: %v", err)
			}

			n, err := tc.entry.Encode(encoder)
			if err != nil {
				t.Fatalf("could not encode entry: %v", err)
			}

			if n != len(tc.want) {
				t.Errorf("unexpected number of bytes reported: want %d, got %d", len(tc.want), n)
			}

			if want, got := wire(prefix, tc.want), encoder.Bytes(); !bytes.Equal(got, want) {
				t.Errorf("unexpected encoding:\nwant %x\ngot  %x", want, got)
			}

			// Encoding must not modify the entry.
			assertEntryEqual(t, orig, &tc.entry)
		})
	}
}

func TestEntryEncodeUnknownType(t *testing.T) {
	// An entry of a type that is not defined cannot be decoded, so every encoder
	// must refuse it without writing any of it.
	types := []EntryType{entryTypeTerminator, 0x80, priorType, 0xff}

	for _, etype := range types {
		t.Run(fmt.Sprintf("type %#02x", uint8(etype)), func(t *testing.T) {
			entry := Entry{Type: etype, Term: 1, Index: 2, Data: []byte("abc")}

			t.Run("encode", func(t *testing.T) {
				encoder := lani.NewEncoder(nil)
				n, err := entry.Encode(encoder)
				if !errors.Is(err, ErrUnknownEntryType) {
					t.Fatalf("unexpected error: want %v, got %v", ErrUnknownEntryType, err)
				}

				if n != 0 || encoder.Len() != 0 {
					t.Errorf("expected nothing to be encoded, got %d bytes reported and %d bytes encoded", n, encoder.Len())
				}
			})

			t.Run("marshal", func(t *testing.T) {
				data, err := entry.MarshalBinary()
				if !errors.Is(err, ErrUnknownEntryType) {
					t.Fatalf("unexpected error: want %v, got %v", ErrUnknownEntryType, err)
				}

				if data != nil {
					t.Errorf("expected nil data on error, got %x", data)
				}
			})

			t.Run("append", func(t *testing.T) {
				buf := filled(4, 64)
				orig := bytes.Clone(buf)

				got, err := entry.AppendBinary(buf)
				if !errors.Is(err, ErrUnknownEntryType) {
					t.Fatalf("unexpected error: want %v, got %v", ErrUnknownEntryType, err)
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
				n, err := entry.WriteTo(&buf)
				if !errors.Is(err, ErrUnknownEntryType) {
					t.Fatalf("unexpected error: want %v, got %v", ErrUnknownEntryType, err)
				}

				if n != 0 || buf.Len() != 0 {
					t.Errorf("expected nothing to be written, got %d bytes reported and %d bytes written", n, buf.Len())
				}
			})
		})
	}
}

func TestEntryDecode(t *testing.T) {
	for _, tc := range entryEncodings {
		t.Run(tc.name, func(t *testing.T) {
			// The entry is decoded without a frame and is followed by a byte that
			// belongs to whatever is decoded after it, which must not be decoded.
			data := wire(tc.want, []byte{0x2a})
			orig := bytes.Clone(data)

			// Every field of an entry that is decoded into must be replaced.
			got := priorEntry()
			decoder := lani.NewDecoder(data)
			if err := got.Decode(decoder); err != nil {
				t.Fatalf("could not decode entry: %v", err)
			}

			assertEntryEqual(t, &tc.entry, &got)

			if c, err := decoder.DecodeByte(); err != nil || c != 0x2a {
				t.Errorf("unexpected byte decoded after the entry: want 0x2a, got %#02x (%v)", c, err)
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

func TestEntryDecodeInvalid(t *testing.T) {
	for _, tc := range entryInvalid {
		t.Run(tc.name, func(t *testing.T) {
			prior := priorEntry()
			got := priorEntry()

			err := got.Decode(lani.NewDecoder(tc.data))
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("unexpected error: want %v, got %v", tc.wantErr, err)
			}

			// An entry that could not be decoded must not be modified.
			assertEntryEqual(t, &prior, &got)
		})
	}
}

func TestEntryMarshalBinary(t *testing.T) {
	for _, tc := range entryEncodings {
		t.Run(tc.name, func(t *testing.T) {
			got, err := tc.entry.MarshalBinary()
			if err != nil {
				t.Fatalf("could not marshal entry: %v", err)
			}

			// The output must be exactly the frame with no padding after it.
			if want := frame(tc.want); !bytes.Equal(got, want) {
				t.Errorf("unexpected encoding:\nwant %x\ngot  %x", want, got)
			}
		})
	}
}

func TestEntryMarshalBinaryFrame(t *testing.T) {
	// These are written out in full, with the size of the frame, so that the bytes
	// that are stored for an entry are in these tests without any of them computed.
	tests := []struct {
		name  string
		entry Entry
		want  []byte
	}{
		{
			name:  "zero value",
			entry: Entry{},
			want:  []byte{0x05, 0x01, 0x00, 0x00, 0x00, 0x00},
		},
		{
			name:  "normal entry",
			entry: Entry{Term: 7, Index: 42, Data: []byte("hello")},
			want:  []byte{0x0a, 0x01, 0x00, 0x07, 0x2a, 0x05, 'h', 'e', 'l', 'l', 'o'},
		},
		{
			name:  "configuration entry",
			entry: Entry{Type: EntryConfiguration, Term: 300, Index: 16384, Data: []byte("x")},
			want:  []byte{0x09, 0x01, 0x01, 0xac, 0x02, 0x80, 0x80, 0x01, 0x01, 'x'},
		},
		{
			name:  "two byte frame size",
			entry: Entry{Term: 1, Index: 2, Data: bytes.Repeat([]byte{0xab}, 200)},
			want:  wire([]byte{0xce, 0x01, 0x01, 0x00, 0x01, 0x02, 0xc8, 0x01}, bytes.Repeat([]byte{0xab}, 200)),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := tc.entry.MarshalBinary()
			if err != nil {
				t.Fatalf("could not marshal entry: %v", err)
			}

			if !bytes.Equal(got, tc.want) {
				t.Errorf("unexpected encoding:\nwant %x\ngot  %x", tc.want, got)
			}

			var entry Entry
			if err := entry.UnmarshalBinary(tc.want); err != nil {
				t.Fatalf("could not unmarshal entry: %v", err)
			}

			assertEntryEqual(t, &tc.entry, &entry)
		})
	}
}

func TestEntryMarshalBinaryPreservesData(t *testing.T) {
	// Spare capacity would expose an append to the entry's data.
	data := make([]byte, 3, 64)
	copy(data, "abc")
	spare := bytes.Clone(data[:cap(data)])

	entry := Entry{Term: 1, Index: 2, Data: data}
	got, err := entry.MarshalBinary()
	if err != nil {
		t.Fatalf("could not marshal entry: %v", err)
	}

	// Marshaling must not modify the entry's data or its backing array.
	if !bytes.Equal(data[:cap(data)], spare) {
		t.Errorf("entry data was modified by marshaling: want %x, got %x", spare, data[:cap(data)])
	}

	// The output must not alias the entry's data: writing to the full capacity
	// of the output must not change the entry.
	got = got[:cap(got)]
	for i := range got {
		got[i] = 0xff
	}

	if !bytes.Equal(data[:cap(data)], spare) {
		t.Errorf("entry data aliases the marshaled output: want %x, got %x", spare, data[:cap(data)])
	}

	assertEntryEqual(t, &Entry{Term: 1, Index: 2, Data: []byte("abc")}, &entry)
}

func TestEntryAppendBinary(t *testing.T) {
	// The buffers are sized from the spare capacity that the entry is appended to
	// without allocating: exactly the length of its frame.
	buffers := []struct {
		name string
		buf  func(required int) []byte
		// inPlace is true when the spare capacity is large enough that the
		// entry must be appended to the backing array of the buffer.
		inPlace bool
	}{
		{name: "nil buffer", buf: func(int) []byte { return nil }},
		{name: "empty buffer without capacity", buf: func(int) []byte { return []byte{} }},
		{name: "empty buffer with capacity", buf: func(n int) []byte { return filled(0, n) }, inPlace: true},
		{name: "full buffer", buf: func(int) []byte { return filled(4, 4) }},
		{name: "spare capacity smaller than the entry", buf: func(int) []byte { return filled(4, 6) }},
		{name: "spare capacity one byte short", buf: func(n int) []byte { return filled(4, 4+n-1) }},
		{name: "spare capacity exact", buf: func(n int) []byte { return filled(4, 4+n) }, inPlace: true},
		{name: "spare capacity ample", buf: func(n int) []byte { return filled(4, 4+2*n) }, inPlace: true},
		{name: "full buffer longer than the entry", buf: func(n int) []byte { return filled(2*n, 2*n) }},
		{name: "buffer longer than the entry with spare capacity", buf: func(n int) []byte { return filled(2*n, 3*n) }, inPlace: true},
	}

	for _, tc := range entryEncodings {
		t.Run(tc.name, func(t *testing.T) {
			encoded := frame(tc.want)

			marshaled, err := tc.entry.MarshalBinary()
			if err != nil {
				t.Fatalf("could not marshal entry: %v", err)
			}

			for _, bc := range buffers {
				t.Run(bc.name, func(t *testing.T) {
					buf := bc.buf(len(encoded))
					orig := bytes.Clone(buf)

					got, err := tc.entry.AppendBinary(buf)
					if err != nil {
						t.Fatalf("could not append entry: %v", err)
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

					// The appended bytes must be the same as the marshaled entry.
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

func TestEntryAppendBinarySequence(t *testing.T) {
	appendAll := func(t *testing.T, buf []byte) []byte {
		t.Helper()

		var want []byte
		for i, tc := range entryEncodings {
			var err error
			if buf, err = tc.entry.AppendBinary(buf); err != nil {
				t.Fatalf("could not append entry %d: %v", i, err)
			}

			// Every append must extend the buffer by exactly one frame and leave
			// the entries appended before it intact.
			if want = append(want, frame(tc.want)...); !bytes.Equal(buf, want) {
				t.Fatalf("unexpected buffer after appending entry %d:\nwant %x\ngot  %x", i, want, buf)
			}
		}
		return buf
	}

	buf := appendAll(t, nil)

	// The entries must be decodable back out of the buffer in order: each one from
	// the bytes of its frame, and one after another from a stream of the buffer.
	offset, src := 0, bytes.NewReader(buf)
	for i, tc := range entryEncodings {
		length := len(frame(tc.want))

		got := priorEntry()
		if err := got.UnmarshalBinary(buf[offset : offset+length]); err != nil {
			t.Fatalf("could not unmarshal entry %d: %v", i, err)
		}
		assertEntryEqual(t, &tc.entry, &got)

		got = priorEntry()
		if n, err := got.ReadFrom(src); err != nil || n != int64(length) {
			t.Fatalf("could not read entry %d: read %d of %d bytes: %v", i, n, length, err)
		}
		assertEntryEqual(t, &tc.entry, &got)

		offset += length
	}

	// Truncating the buffer for reuse must append the same bytes without
	// allocating, since it already has the capacity for these entries.
	reused := appendAll(t, buf[:0])
	if !sameArray(reused, buf) {
		t.Errorf("expected the reused buffer to be appended in place, got a new allocation")
	}
}

func TestEntryAppendBinaryPreservesData(t *testing.T) {
	tests := []struct {
		name string
		buf  []byte
	}{
		{name: "new allocation", buf: nil},
		{name: "appended in place", buf: filled(4, 128)},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// Spare capacity would expose an append to the entry's data.
			data := make([]byte, 3, 64)
			copy(data, "abc")
			spare := bytes.Clone(data[:cap(data)])

			entry := Entry{Term: 1, Index: 2, Data: data}
			got, err := entry.AppendBinary(tc.buf)
			if err != nil {
				t.Fatalf("could not append entry: %v", err)
			}

			// Appending must not modify the entry's data or its backing array.
			if !bytes.Equal(data[:cap(data)], spare) {
				t.Errorf("entry data was modified by appending: want %x, got %x", spare, data[:cap(data)])
			}

			// An appender must not retain the buffer: writing to the full
			// capacity of the buffer and the result must not change the entry.
			for _, b := range [][]byte{tc.buf[:cap(tc.buf)], got[:cap(got)]} {
				for i := range b {
					b[i] = 0xff
				}
			}

			if !bytes.Equal(data[:cap(data)], spare) {
				t.Errorf("entry data aliases the buffer: want %x, got %x", spare, data[:cap(data)])
			}

			assertEntryEqual(t, &Entry{Term: 1, Index: 2, Data: []byte("abc")}, &entry)
		})
	}
}

func TestEntryUnmarshalBinary(t *testing.T) {
	for _, tc := range entryEncodings {
		t.Run(tc.name, func(t *testing.T) {
			data := frame(tc.want)
			orig := bytes.Clone(data)

			// Every field of an entry that is decoded into must be replaced.
			got := priorEntry()
			if err := got.UnmarshalBinary(data); err != nil {
				t.Fatalf("could not unmarshal entry: %v", err)
			}

			// Decoding must not modify the input.
			if !bytes.Equal(data, orig) {
				t.Errorf("input was modified by unmarshaling: want %x, got %x", orig, data)
			}

			assertEntryEqual(t, &tc.entry, &got)
		})
	}
}

func TestEntryUnmarshalBinaryInvalid(t *testing.T) {
	check := func(t *testing.T, data []byte, wantErr error) {
		t.Helper()
		orig := bytes.Clone(data)

		prior := priorEntry()
		got := priorEntry()

		err := got.UnmarshalBinary(data)
		if !errors.Is(err, wantErr) {
			t.Fatalf("unexpected error: want %v, got %v", wantErr, err)
		}

		// Decoding must not modify the input when it fails either.
		if !bytes.Equal(data, orig) {
			t.Errorf("input was modified by unmarshaling: want %x, got %x", orig, data)
		}

		// An entry that could not be decoded must not be modified.
		assertEntryEqual(t, &prior, &got)
	}

	t.Run("frame", func(t *testing.T) {
		for _, tc := range invalidFrames([]byte{v1, 0x00, 0x01, 0x02, 0x03, 'a', 'b', 'c'}) {
			t.Run(tc.name, func(t *testing.T) {
				check(t, tc.data, tc.wantErr)
			})
		}
	})

	t.Run("encoding", func(t *testing.T) {
		for _, tc := range entryInvalid {
			t.Run(tc.name, func(t *testing.T) {
				check(t, frame(tc.data), tc.wantErr)
			})
		}
	})
}

func TestEntryTrailingData(t *testing.T) {
	encoding := []byte{v1, 0x01, 0x01, 0x02, 0x03, 'a', 'b', 'c'}
	want := Entry{Type: EntryConfiguration, Term: 1, Index: 2, Data: []byte("abc")}

	// Bytes that would be decoded as another entry, or as part of this one, if they
	// were not rejected.
	trailing := [][]byte{{0x00}, {0xff}, {0x00, 0x00, 0xff}, encoding, frame(encoding)}

	// The data that is unmarshaled must be exactly one frame: the bytes that follow
	// it are found before any of it is decoded, so the entry is not modified.
	t.Run("after the frame", func(t *testing.T) {
		for i, extra := range trailing {
			t.Run(fmt.Sprintf("trailing %d", i), func(t *testing.T) {
				prior := priorEntry()
				got := priorEntry()

				err := got.UnmarshalBinary(wire(frame(encoding), extra))
				if !errors.Is(err, lani.ErrTrailingData) {
					t.Fatalf("unexpected error: want %v, got %v", lani.ErrTrailingData, err)
				}

				assertEntryEqual(t, &prior, &got)
			})
		}
	})

	// A stream is one frame after another, so the bytes that follow a frame are
	// left in the reader and are not an error.
	t.Run("after the frame in a stream", func(t *testing.T) {
		for i, extra := range trailing {
			t.Run(fmt.Sprintf("trailing %d", i), func(t *testing.T) {
				src := bytes.NewReader(wire(frame(encoding), extra))

				got := priorEntry()
				n, err := got.ReadFrom(src)
				if err != nil {
					t.Fatalf("could not read entry: %v", err)
				}

				if want := int64(len(frame(encoding))); n != want {
					t.Errorf("unexpected number of bytes read: want %d, got %d", want, n)
				}

				if src.Len() != len(extra) {
					t.Errorf("expected %d bytes to be left in the reader, got %d", len(extra), src.Len())
				}

				assertEntryEqual(t, &want, &got)
			})
		}
	})

	// The frame must be exactly one encoding: bytes that remain inside of it after
	// the entry is decoded are an error, and all of the frame is read from a stream.
	// They are only found once the entry has been decoded from the frame, but the
	// entry that was decoded is rejected with them: the entry is not modified.
	t.Run("inside of the frame", func(t *testing.T) {
		for i, extra := range trailing {
			t.Run(fmt.Sprintf("trailing %d", i), func(t *testing.T) {
				data := frame(encoding, extra)
				prior := priorEntry()

				got := priorEntry()
				if err := got.UnmarshalBinary(data); !errors.Is(err, lani.ErrTrailingData) {
					t.Fatalf("unexpected error unmarshaling: want %v, got %v", lani.ErrTrailingData, err)
				}

				assertEntryEqual(t, &prior, &got)

				got = priorEntry()
				n, err := got.ReadFrom(bytes.NewReader(data))
				if !errors.Is(err, lani.ErrTrailingData) {
					t.Fatalf("unexpected error reading: want %v, got %v", lani.ErrTrailingData, err)
				}

				if n != int64(len(data)) {
					t.Errorf("unexpected number of bytes read: want %d, got %d", len(data), n)
				}

				assertEntryEqual(t, &prior, &got)
			})
		}
	})
}

func TestEntryUnmarshalBinaryCopiesData(t *testing.T) {
	data := frame([]byte{v1, 0x01, 0x01, 0x02, 0x03, 'a', 'b', 'c'})
	orig := bytes.Clone(data)

	var entry Entry
	if err := entry.UnmarshalBinary(data); err != nil {
		t.Fatalf("could not unmarshal entry: %v", err)
	}

	// Decoding must not modify the input.
	if !bytes.Equal(data, orig) {
		t.Fatalf("input was modified by unmarshaling: want %x, got %x", orig, data)
	}

	// Writing to the full capacity of the decoded data must not change the input.
	decoded := entry.Data[:cap(entry.Data)]
	for i := range decoded {
		decoded[i] = 0xee
	}

	if !bytes.Equal(data, orig) {
		t.Fatalf("entry data aliases the input: want %x, got %x", orig, data)
	}

	// Mutating the input after decoding must not change the entry.
	for i := range data {
		data[i] = 0xff
	}

	assertEntryEqual(t, &Entry{Type: EntryConfiguration, Term: 1, Index: 2, Data: []byte{0xee, 0xee, 0xee}}, &entry)
}

func TestEntryReadFrom(t *testing.T) {
	// Continuation bytes would change the frame if any were read as part of it.
	trailing := bytes.Repeat([]byte{0xff}, 32)

	for _, tc := range entryEncodings {
		t.Run(tc.name, func(t *testing.T) {
			for _, rc := range streamReaders {
				t.Run(rc.name, func(t *testing.T) {
					// The entry is followed by more of the stream, which must be
					// left in the reader for whatever reads from it next.
					encoded := frame(tc.want)
					stream := wire(encoded, trailing)

					// Every field of an entry that is decoded into must be replaced.
					got := priorEntry()

					src := bytes.NewReader(stream)
					n, err := got.ReadFrom(rc.wrap(src))
					if err != nil {
						t.Fatalf("could not read entry: %v", err)
					}

					if n != int64(len(encoded)) {
						t.Errorf("unexpected number of bytes read: want %d, got %d", len(encoded), n)
					}

					if consumed := int64(len(stream) - src.Len()); consumed != n {
						t.Errorf("reported %d bytes read but consumed %d bytes from the reader", n, consumed)
					}

					assertEntryEqual(t, &tc.entry, &got)
				})
			}
		})
	}
}

func TestEntryReadFromInvalid(t *testing.T) {
	// Nothing is read after the bytes that show that the input is not a frame.
	t.Run("frame", func(t *testing.T) {
		for _, tc := range invalidFrames([]byte{v1, 0x00, 0x01, 0x02, 0x03, 'a', 'b', 'c'}) {
			t.Run(tc.name, func(t *testing.T) {
				for _, rc := range streamReaders {
					t.Run(rc.name, func(t *testing.T) {
						prior := priorEntry()
						got := priorEntry()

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

						// An entry that could not be decoded must not be modified.
						assertEntryEqual(t, &prior, &got)
					})
				}
			})
		}
	})

	// All of a frame is read before its encoding is decoded, so an entry that cannot
	// be decoded leaves the reader at the start of the entry that follows it.
	t.Run("encoding", func(t *testing.T) {
		next := Entry{Type: EntryConfiguration, Term: 7, Index: 42, Data: []byte("next")}
		following, err := next.MarshalBinary()
		if err != nil {
			t.Fatalf("could not marshal entry: %v", err)
		}

		for _, tc := range entryInvalid {
			t.Run(tc.name, func(t *testing.T) {
				for _, rc := range streamReaders {
					t.Run(rc.name, func(t *testing.T) {
						invalid := frame(tc.data)
						stream := wire(invalid, following)

						prior := priorEntry()
						got := priorEntry()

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

						// An entry that could not be decoded must not be modified.
						assertEntryEqual(t, &prior, &got)

						if n, err = got.ReadFrom(r); err != nil || n != int64(len(following)) {
							t.Fatalf("could not read the entry that follows: read %d of %d bytes: %v", n, len(following), err)
						}

						assertEntryEqual(t, &next, &got)
					})
				}
			})
		}
	})
}

func TestEntryReadFromSequence(t *testing.T) {
	// A pattern that does not repeat on the boundaries the data is read in.
	pattern := func(n int) []byte {
		data := make([]byte, n)
		for i := range data {
			data[i] = byte(i % 251)
		}
		return data
	}

	entries := []Entry{
		{Term: 1, Index: 1, Data: []byte("set foo=bar")},
		{Type: EntryConfiguration, Term: 1, Index: 2, Data: []byte("add node 4")},
		{Term: 1, Index: 3},
		{Type: EntryConfiguration, Term: 1, Index: 4},
		{Term: 300, Index: 16384, Data: bytes.Repeat([]byte{0xab}, 200)},
		{Term: math.MaxUint64, Index: math.MaxUint64, Data: []byte{0xff}},
		{Term: 2, Index: 3, Data: pattern(frameChunk - 1)},
		{Term: 2, Index: 4, Data: pattern(frameChunk)},
		{Type: EntryConfiguration, Term: 2, Index: 5, Data: pattern(frameChunk + 1)},
		{Term: 2, Index: 6, Data: pattern(3*frameChunk + 5)},
		{Term: 3, Index: 7, Data: []byte("last")},
	}

	var buf bytes.Buffer
	sizes := make([]int64, len(entries))
	for i := range entries {
		var err error
		if sizes[i], err = entries[i].WriteTo(&buf); err != nil {
			t.Fatalf("could not write entry %d: %v", i, err)
		}
	}

	for _, rc := range streamReaders {
		t.Run(rc.name, func(t *testing.T) {
			// Every entry must be read back in order, each read leaving the reader
			// at the start of the next entry and replacing the entry that was read
			// before it.
			src := bytes.NewReader(buf.Bytes())
			r := rc.wrap(src)

			var got Entry
			for i := range entries {
				n, err := got.ReadFrom(r)
				if err != nil {
					t.Fatalf("could not read entry %d: %v", i, err)
				}

				if n != sizes[i] {
					t.Errorf("unexpected number of bytes read for entry %d: want %d, got %d", i, sizes[i], n)
				}

				assertEntryEqual(t, &entries[i], &got)
			}

			// The end of the stream is only a clean EOF on an entry boundary.
			prior := priorEntry()
			got = priorEntry()

			n, err := got.ReadFrom(r)
			if !errors.Is(err, io.EOF) {
				t.Fatalf("unexpected error at the end of the stream: want %v, got %v", io.EOF, err)
			}

			if n != 0 {
				t.Errorf("expected no bytes read at the end of the stream, got %d", n)
			}

			assertEntryEqual(t, &prior, &got)
		})
	}
}

func TestEntryReadFromError(t *testing.T) {
	tests := []struct {
		name  string
		entry Entry
	}{
		{name: "one byte frame size", entry: Entry{Term: 1, Index: 2, Data: []byte("hello")}},
		{name: "two byte frame size", entry: Entry{Type: EntryConfiguration, Term: 300, Index: 16384, Data: bytes.Repeat([]byte{0xab}, 200)}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			data, err := tc.entry.MarshalBinary()
			if err != nil {
				t.Fatalf("could not marshal entry: %v", err)
			}

			// The reader fails before the entry and after every byte of it but the
			// last: in the size of the frame and in every field of the entry.
			for read := range len(data) {
				prior := priorEntry()
				got := priorEntry()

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

				assertEntryEqual(t, &prior, &got)
			}
		})
	}
}

// A writer that records what is written to it and the number of calls to Write.
type recordWriter struct {
	bytes.Buffer
	calls int
}

func (w *recordWriter) Write(p []byte) (int, error) {
	w.calls++
	return w.Buffer.Write(p)
}

func TestEntryWriteTo(t *testing.T) {
	for _, tc := range entryEncodings {
		t.Run(tc.name, func(t *testing.T) {
			orig := tc.entry.Clone()
			want := frame(tc.want)

			// The entry is written after whatever the writer already holds.
			prefix := []byte("prefix")
			w := &recordWriter{}
			w.Buffer.Write(prefix)

			n, err := tc.entry.WriteTo(w)
			if err != nil {
				t.Fatalf("could not write entry: %v", err)
			}

			if n != int64(len(want)) {
				t.Errorf("unexpected number of bytes written: want %d, got %d", len(want), n)
			}

			// Exactly the frame must be written, with no padding after it.
			if want := wire(prefix, want); !bytes.Equal(w.Bytes(), want) {
				t.Errorf("unexpected bytes written:\nwant %x\ngot  %x", want, w.Bytes())
			}

			// The frame is written all at once so that a writer that is shared is
			// not given part of an entry.
			if w.calls != 1 {
				t.Errorf("expected the entry to be written in a single write, got %d writes", w.calls)
			}

			// Writing must not modify the entry.
			assertEntryEqual(t, orig, &tc.entry)
		})
	}
}

// A writer that accepts limit bytes in total and then fails with io.ErrClosedPipe.
type limitWriter struct {
	limit int
}

func (w *limitWriter) Write(p []byte) (int, error) {
	if len(p) > w.limit {
		n := w.limit
		w.limit = 0
		return n, io.ErrClosedPipe
	}

	w.limit -= len(p)
	return len(p), nil
}

func TestEntryWriteToError(t *testing.T) {
	tests := []struct {
		name  string
		entry Entry
	}{
		{name: "zero value", entry: Entry{}},
		{name: "small entry", entry: Entry{Term: 3, Index: 17, Data: []byte("set foo=bar")}},
		{name: "large entry", entry: Entry{Term: 3, Index: 18, Data: make([]byte, 65536)}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			data, err := tc.entry.MarshalBinary()
			if err != nil {
				t.Fatalf("could not marshal entry: %v", err)
			}

			// The writer fails before the entry, part way through it, and on its
			// last byte.
			for _, limit := range []int{0, 1, len(data) / 2, len(data) - 1} {
				t.Run(fmt.Sprintf("after %d bytes", limit), func(t *testing.T) {
					// An error from the writer must be returned as it is, along
					// with the number of bytes that were written before it.
					n, err := tc.entry.WriteTo(&limitWriter{limit: limit})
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

// The ways that an entry is encoded and then decoded into another entry.
var entryCodecs = []struct {
	name      string
	roundTrip func(src, dst *Entry) error
}{
	{
		name: "binary",
		roundTrip: func(src, dst *Entry) error {
			data, err := src.MarshalBinary()
			if err != nil {
				return err
			}
			return dst.UnmarshalBinary(data)
		},
	},
	{
		name: "append",
		roundTrip: func(src, dst *Entry) error {
			data, err := src.AppendBinary(nil)
			if err != nil {
				return err
			}
			return dst.UnmarshalBinary(data)
		},
	},
	{
		name: "stream",
		roundTrip: func(src, dst *Entry) error {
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
		roundTrip: func(src, dst *Entry) error {
			encoder := lani.NewEncoder(nil)
			if _, err := src.Encode(encoder); err != nil {
				return err
			}
			return dst.Decode(lani.NewDecoder(encoder.Bytes()))
		},
	},
}

func TestEntryRoundTrip(t *testing.T) {
	type testCase struct {
		name  string
		entry Entry
	}

	tests := []testCase{
		{name: "data with zero bytes", entry: Entry{Term: 3, Index: 18, Data: []byte{0x00, 0x00, 0x01, 0x00}}},
		{name: "varint boundary below", entry: Entry{Term: 127, Index: 127, Data: bytes.Repeat([]byte{0x01}, 127)}},
		{name: "varint boundary above", entry: Entry{Term: 128, Index: 128, Data: bytes.Repeat([]byte{0x01}, 128)}},
		{name: "max uint32", entry: Entry{Term: math.MaxUint32, Index: math.MaxUint32, Data: []byte("x")}},
		{name: "max uint64", entry: Entry{Term: math.MaxUint64, Index: math.MaxUint64, Data: []byte("x")}},
		{name: "large data", entry: Entry{Term: 9, Index: 1 << 40, Data: bytes.Repeat([]byte("raft"), 1<<14)}},
		{name: "data longer than a frame chunk", entry: Entry{Term: 9, Index: 1 << 40, Data: bytes.Repeat([]byte("raft"), 1<<16)}},
		{name: "configuration without data", entry: Entry{Type: EntryConfiguration, Term: 3, Index: 20}},
		{name: "configuration with large data", entry: Entry{Type: EntryConfiguration, Term: 9, Index: 1 << 40, Data: bytes.Repeat([]byte("raft"), 1<<14)}},
	}

	for _, ec := range entryEncodings {
		tests = append(tests, testCase{name: ec.name, entry: ec.entry})
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			for _, cc := range entryCodecs {
				t.Run(cc.name, func(t *testing.T) {
					// Every field of an entry that is decoded into must be replaced.
					got := priorEntry()
					if err := cc.roundTrip(&tc.entry, &got); err != nil {
						t.Fatalf("could not round trip entry: %v", err)
					}

					assertEntryEqual(t, &tc.entry, &got)
					if !got.Equal(&tc.entry) {
						t.Errorf("expected the decoded entry to be equal to the entry")
					}
				})
			}
		})
	}
}

func FuzzEntryUnmarshalBinary(f *testing.F) {
	for _, tc := range entryEncodings {
		f.Add(frame(tc.want))
	}

	for _, tc := range invalidFrames([]byte{v1, 0x00, 0x01, 0x02, 0x03, 'a', 'b', 'c'}) {
		f.Add(tc.data)
	}

	for _, tc := range entryInvalid {
		f.Add(frame(tc.data))
	}

	f.Add(frame([]byte{v1, 0x01}, maxVarint, maxVarint, maxVarint))

	f.Fuzz(func(t *testing.T, data []byte) {
		orig := bytes.Clone(data)

		// Arbitrary input must return an error rather than panic, and must
		// never be modified.
		entry := priorEntry()
		err := entry.UnmarshalBinary(data)
		if !bytes.Equal(data, orig) {
			t.Fatalf("input was modified by unmarshaling: want %x, got %x", orig, data)
		}

		// An entry is only modified by input that it is decoded from.
		if err != nil {
			prior := priorEntry()
			assertEntryEqual(t, &prior, &entry)
			return
		}

		// Anything that decodes successfully must survive a round trip.
		buf, err := entry.MarshalBinary()
		if err != nil {
			t.Fatalf("could not marshal decoded entry: %v", err)
		}

		var got Entry
		if err := got.UnmarshalBinary(buf); err != nil {
			t.Fatalf("could not unmarshal re-encoded entry: %v", err)
		}

		assertEntryEqual(t, &entry, &got)
	})
}

func FuzzEntryReadFrom(f *testing.F) {
	for _, tc := range entryEncodings {
		f.Add(frame(tc.want))
		f.Add(wire(frame(tc.want), []byte{0xff, 0xff}))
	}

	for _, tc := range invalidFrames([]byte{v1, 0x00, 0x01, 0x02, 0x03, 'a', 'b', 'c'}) {
		f.Add(tc.data)
	}

	for _, tc := range entryInvalid {
		f.Add(frame(tc.data))
	}

	f.Add(frame([]byte{v1, 0x01}, maxVarint, maxVarint, maxVarint))

	f.Fuzz(func(t *testing.T, data []byte) {
		got := priorEntry()
		src := bytes.NewReader(data)
		n, err := got.ReadFrom(src)

		if consumed := int64(len(data) - src.Len()); consumed != n {
			t.Fatalf("reported %d bytes read but consumed %d bytes from the reader", n, consumed)
		}

		// Reading an entry from a stream must agree with decoding the same bytes:
		// the bytes that were read are exactly the frame that the entry is in.
		var want Entry
		if err == nil {
			if err := want.UnmarshalBinary(data[:n]); err != nil {
				t.Fatalf("read an entry from %d bytes that could not be unmarshaled: %v", n, err)
			}

			assertEntryEqual(t, &want, &got)
			return
		}

		// A stream that an entry cannot be read from is not a marshaled entry.
		if want.UnmarshalBinary(data) == nil {
			t.Fatalf("unmarshaled an entry that could not be read from a stream: %v", err)
		}

		// An entry is only modified by a stream that it is read from.
		prior := priorEntry()
		assertEntryEqual(t, &prior, &got)
	})
}
