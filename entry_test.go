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
)

var (
	_ encoding.BinaryMarshaler   = Entry{}
	_ encoding.BinaryUnmarshaler = (*Entry)(nil)
	_ io.WriterTo                = Entry{}
	_ io.ReaderFrom              = (*Entry)(nil)
	_ encoding.BinaryAppender    = Entry{}
	_ slog.LogValuer             = Entry{}
	_ fmt.Stringer               = Entry{}
)

// The varint encoding of math.MaxUint64, the longest valid varint.
var maxVarint = []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01}

// A 10 byte varint whose final byte overflows a uint64.
var overflowVarint = []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x02}

// A type that is not defined, so that it cannot be decoded, for entries that are
// decoded into: decoding must replace it, and failing to decode must not.
const priorType = EntryType(0xee)

// The wire format is hand-encoded in these tests so that the expected bytes are
// independent of the implementation: a byte for the type, uvarint term, uvarint
// index, uvarint data length, and then the data.
func wire(parts ...[]byte) []byte {
	return bytes.Join(parts, nil)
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
	// The size is a byte for the type and three max length varints, 31 bytes, plus
	// the length of the data.
	tests := []struct {
		name  string
		entry Entry
		want  int
	}{
		{name: "zero value", entry: Entry{}, want: 31},
		{name: "nil data", entry: Entry{Term: 1, Index: 2}, want: 31},
		{name: "empty data", entry: Entry{Term: 1, Index: 2, Data: []byte{}}, want: 31},
		{name: "small data", entry: Entry{Term: 1, Index: 2, Data: []byte("set foo=bar")}, want: 42},
		{name: "multi byte data length", entry: Entry{Term: 1, Index: 2, Data: make([]byte, 200)}, want: 231},
		{name: "max term and index", entry: Entry{Term: math.MaxUint64, Index: math.MaxUint64, Data: []byte{0xff}}, want: 32},
		{name: "configuration", entry: Entry{Type: EntryConfiguration, Term: 1, Index: 2}, want: 31},
		{name: "configuration with data", entry: Entry{Type: EntryConfiguration, Term: 1, Index: 2, Data: []byte("add node 4")}, want: 41},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			size := tc.entry.Size()
			if size != tc.want {
				t.Fatalf("unexpected size: want %d, got %d", tc.want, size)
			}

			// The size is the maximum for the entry: its encoding never exceeds it.
			data, err := tc.entry.MarshalBinary()
			if err != nil {
				t.Fatalf("could not marshal entry: %v", err)
			}

			if len(data) > size {
				t.Errorf("encoding is larger than the size: %d bytes encoded, size %d", len(data), size)
			}

			// A buffer of the size must always be large enough to marshal into,
			// and it is the smallest buffer that is guaranteed to be.
			if _, err := tc.entry.MarshalBinaryTo(make([]byte, size)); err != nil {
				t.Errorf("could not marshal entry into a buffer of its size: %v", err)
			}

			if _, err := tc.entry.MarshalBinaryTo(make([]byte, size-1)); !errors.Is(err, io.ErrShortBuffer) {
				t.Errorf("unexpected error for a buffer smaller than the size: want %v, got %v", io.ErrShortBuffer, err)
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

func TestEntryMarshalBinary(t *testing.T) {
	tests := []struct {
		name  string
		entry Entry
		want  []byte
	}{
		{
			name:  "zero value",
			entry: Entry{},
			want:  []byte{0x00, 0x00, 0x00, 0x00},
		},
		{
			name:  "nil data",
			entry: Entry{Term: 1, Index: 2},
			want:  []byte{0x00, 0x01, 0x02, 0x00},
		},
		{
			name:  "empty data",
			entry: Entry{Term: 1, Index: 2, Data: []byte{}},
			want:  []byte{0x00, 0x01, 0x02, 0x00},
		},
		{
			name:  "single byte varints",
			entry: Entry{Term: 1, Index: 2, Data: []byte("abc")},
			want:  []byte{0x00, 0x01, 0x02, 0x03, 'a', 'b', 'c'},
		},
		{
			name:  "multi byte varints",
			entry: Entry{Term: 300, Index: 16384, Data: []byte("x")},
			want:  []byte{0x00, 0xac, 0x02, 0x80, 0x80, 0x01, 0x01, 'x'},
		},
		{
			name:  "multi byte data length",
			entry: Entry{Term: 1, Index: 2, Data: bytes.Repeat([]byte{0xab}, 200)},
			want:  wire([]byte{0x00, 0x01, 0x02, 0xc8, 0x01}, bytes.Repeat([]byte{0xab}, 200)),
		},
		{
			name:  "max term and index",
			entry: Entry{Term: math.MaxUint64, Index: math.MaxUint64, Data: []byte{0xff}},
			want:  wire([]byte{0x00}, maxVarint, maxVarint, []byte{0x01, 0xff}),
		},
		{
			name:  "normal type",
			entry: Entry{Type: EntryNormal, Term: 7, Index: 42, Data: []byte("abc")},
			want:  []byte{0x00, 0x07, 0x2a, 0x03, 'a', 'b', 'c'},
		},
		{
			name:  "configuration type",
			entry: Entry{Type: EntryConfiguration, Term: 7, Index: 42, Data: []byte("abc")},
			want:  []byte{0x01, 0x07, 0x2a, 0x03, 'a', 'b', 'c'},
		},
		{
			name:  "configuration without term, index, or data",
			entry: Entry{Type: EntryConfiguration},
			want:  []byte{0x01, 0x00, 0x00, 0x00},
		},
		{
			name:  "configuration with max term and index",
			entry: Entry{Type: EntryConfiguration, Term: math.MaxUint64, Index: math.MaxUint64, Data: []byte{0xff}},
			want:  wire([]byte{0x01}, maxVarint, maxVarint, []byte{0x01, 0xff}),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := tc.entry.MarshalBinary()
			if err != nil {
				t.Fatalf("could not marshal entry: %v", err)
			}

			// The output must be exactly the encoding with no padding after it.
			if !bytes.Equal(got, tc.want) {
				t.Errorf("unexpected encoding:\nwant %x\ngot  %x", tc.want, got)
			}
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

func TestEntryMarshalBinaryTo(t *testing.T) {
	entry := Entry{Type: EntryConfiguration, Term: 7, Index: 42, Data: []byte("hello")}
	want := []byte{0x01, 0x07, 0x2a, 0x05, 'h', 'e', 'l', 'l', 'o'}
	required := entryBaseSize + len(entry.Data)

	tests := []struct {
		name    string
		buf     []byte
		wantErr error
	}{
		{
			name:    "nil buffer",
			buf:     nil,
			wantErr: io.ErrShortBuffer,
		},
		{
			name:    "empty buffer",
			buf:     []byte{},
			wantErr: io.ErrShortBuffer,
		},
		{
			name:    "buffer fits data but not header",
			buf:     bytes.Repeat([]byte{0xaa}, len(entry.Data)),
			wantErr: io.ErrShortBuffer,
		},
		{
			name:    "buffer one byte short",
			buf:     bytes.Repeat([]byte{0xaa}, required-1),
			wantErr: io.ErrShortBuffer,
		},
		{
			name: "buffer exact size",
			buf:  bytes.Repeat([]byte{0xaa}, required),
		},
		{
			name: "buffer larger than required",
			buf:  bytes.Repeat([]byte{0xaa}, required*2),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			orig := bytes.Clone(tc.buf)

			n, err := entry.MarshalBinaryTo(tc.buf)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("unexpected error: want %v, got %v", tc.wantErr, err)
			}

			if tc.wantErr != nil {
				if n != 0 {
					t.Errorf("expected no bytes written on error, got %d", n)
				}

				// A failed marshal must not write to the buffer.
				if !bytes.Equal(tc.buf, orig) {
					t.Errorf("buffer was modified on error: want %x, got %x", orig, tc.buf)
				}
				return
			}

			if n != len(want) {
				t.Fatalf("unexpected number of bytes written: want %d, got %d", len(want), n)
			}

			if !bytes.Equal(tc.buf[:n], want) {
				t.Errorf("unexpected encoding:\nwant %x\ngot  %x", want, tc.buf[:n])
			}

			// Bytes after the encoding belong to the caller and must not be modified.
			if !bytes.Equal(tc.buf[n:], orig[n:]) {
				t.Errorf("buffer was modified after the encoding: want %x, got %x", orig[n:], tc.buf[n:])
			}
		})
	}
}

func TestEntryAppendBinary(t *testing.T) {
	entries := []struct {
		name  string
		entry Entry
		want  []byte
	}{
		{
			name:  "zero value",
			entry: Entry{},
			want:  []byte{0x00, 0x00, 0x00, 0x00},
		},
		{
			name:  "empty data",
			entry: Entry{Term: 1, Index: 2, Data: []byte{}},
			want:  []byte{0x00, 0x01, 0x02, 0x00},
		},
		{
			name:  "single byte varints",
			entry: Entry{Term: 7, Index: 42, Data: []byte("hello")},
			want:  []byte{0x00, 0x07, 0x2a, 0x05, 'h', 'e', 'l', 'l', 'o'},
		},
		{
			name:  "multi byte varints",
			entry: Entry{Term: 300, Index: 16384, Data: []byte("x")},
			want:  []byte{0x00, 0xac, 0x02, 0x80, 0x80, 0x01, 0x01, 'x'},
		},
		{
			name:  "multi byte data length",
			entry: Entry{Term: 1, Index: 2, Data: bytes.Repeat([]byte{0xab}, 200)},
			want:  wire([]byte{0x00, 0x01, 0x02, 0xc8, 0x01}, bytes.Repeat([]byte{0xab}, 200)),
		},
		{
			name:  "max term and index",
			entry: Entry{Term: math.MaxUint64, Index: math.MaxUint64, Data: []byte{0xff}},
			want:  wire([]byte{0x00}, maxVarint, maxVarint, []byte{0x01, 0xff}),
		},
		{
			name:  "configuration type",
			entry: Entry{Type: EntryConfiguration, Term: 7, Index: 42, Data: []byte("hello")},
			want:  []byte{0x01, 0x07, 0x2a, 0x05, 'h', 'e', 'l', 'l', 'o'},
		},
		{
			name:  "configuration without term, index, or data",
			entry: Entry{Type: EntryConfiguration},
			want:  []byte{0x01, 0x00, 0x00, 0x00},
		},
	}

	// The buffers are sized from the spare capacity that guarantees the entry
	// can be appended without allocating: entryBaseSize plus the data length.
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

	for _, tc := range entries {
		t.Run(tc.name, func(t *testing.T) {
			marshaled, err := tc.entry.MarshalBinary()
			if err != nil {
				t.Fatalf("could not marshal entry: %v", err)
			}

			for _, bc := range buffers {
				t.Run(bc.name, func(t *testing.T) {
					buf := bc.buf(entryBaseSize + len(tc.entry.Data))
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
					// the encoding, with no padding after it.
					if want := wire(orig, tc.want); !bytes.Equal(got, want) {
						t.Fatalf("unexpected result:\nwant %x\ngot  %x", want, got)
					}

					// The appended bytes must be the same as the marshaled entry.
					if !bytes.Equal(got[len(orig):], marshaled) {
						t.Errorf("appended bytes do not match MarshalBinary:\nwant %x\ngot  %x", marshaled, got[len(orig):])
					}

					// A larger slice must only be allocated if necessary.
					if bc.inPlace && !sameArray(got, buf) {
						t.Errorf("expected the entry to be appended in place, got a new allocation")
					}
				})
			}
		})
	}
}

func TestEntryAppendBinarySequence(t *testing.T) {
	entries := []Entry{
		{Term: 1, Index: 1, Data: []byte("set foo=bar")},
		{Type: EntryConfiguration, Term: 1, Index: 2, Data: []byte("add node 4")},
		{Term: 1, Index: 3},
		{Term: 300, Index: 16384, Data: bytes.Repeat([]byte{0xab}, 200)},
		{Type: EntryConfiguration, Term: 300, Index: 16385},
		{Term: math.MaxUint64, Index: math.MaxUint64, Data: []byte{0xff}},
	}

	encoded := [][]byte{
		wire([]byte{0x00, 0x01, 0x01, 0x0b}, []byte("set foo=bar")),
		wire([]byte{0x01, 0x01, 0x02, 0x0a}, []byte("add node 4")),
		{0x00, 0x01, 0x03, 0x00},
		wire([]byte{0x00, 0xac, 0x02, 0x80, 0x80, 0x01, 0xc8, 0x01}, bytes.Repeat([]byte{0xab}, 200)),
		{0x01, 0xac, 0x02, 0x81, 0x80, 0x01, 0x00},
		wire([]byte{0x00}, maxVarint, maxVarint, []byte{0x01, 0xff}),
	}

	appendAll := func(t *testing.T, buf []byte) []byte {
		t.Helper()
		for i := range entries {
			var err error
			if buf, err = entries[i].AppendBinary(buf); err != nil {
				t.Fatalf("could not append entry %d: %v", i, err)
			}

			// Every append must extend the buffer by exactly one encoding and
			// leave the entries appended before it intact.
			if want := wire(encoded[:i+1]...); !bytes.Equal(buf, want) {
				t.Fatalf("unexpected buffer after appending entry %d:\nwant %x\ngot  %x", i, want, buf)
			}
		}
		return buf
	}

	buf := appendAll(t, nil)

	// The entries must be decodable back out of the buffer in order.
	offset := 0
	for i := range entries {
		var got Entry
		if err := got.UnmarshalBinary(buf[offset:]); err != nil {
			t.Fatalf("could not unmarshal entry %d: %v", i, err)
		}

		assertEntryEqual(t, &entries[i], &got)
		offset += len(encoded[i])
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
	tests := []struct {
		name    string
		data    []byte
		want    Entry
		wantErr error
	}{
		{
			name: "zero value",
			data: []byte{0x00, 0x00, 0x00, 0x00},
			want: Entry{},
		},
		{
			name: "no data",
			data: []byte{0x00, 0x01, 0x02, 0x00},
			want: Entry{Term: 1, Index: 2},
		},
		{
			name: "single byte varints",
			data: []byte{0x00, 0x01, 0x02, 0x03, 'a', 'b', 'c'},
			want: Entry{Term: 1, Index: 2, Data: []byte("abc")},
		},
		{
			name: "multi byte varints",
			data: []byte{0x00, 0xac, 0x02, 0x80, 0x80, 0x01, 0x01, 'x'},
			want: Entry{Term: 300, Index: 16384, Data: []byte("x")},
		},
		{
			name: "multi byte data length",
			data: wire([]byte{0x00, 0x01, 0x02, 0xc8, 0x01}, bytes.Repeat([]byte{0xab}, 200)),
			want: Entry{Term: 1, Index: 2, Data: bytes.Repeat([]byte{0xab}, 200)},
		},
		{
			name: "max term and index",
			data: wire([]byte{0x00}, maxVarint, maxVarint, []byte{0x01, 0xff}),
			want: Entry{Term: math.MaxUint64, Index: math.MaxUint64, Data: []byte{0xff}},
		},
		{
			name: "trailing bytes are ignored",
			data: []byte{0x00, 0x01, 0x02, 0x01, 'a', 0x00, 0x00, 0xff},
			want: Entry{Term: 1, Index: 2, Data: []byte("a")},
		},
		{
			name: "normal type",
			data: []byte{0x00, 0x07, 0x2a, 0x03, 'a', 'b', 'c'},
			want: Entry{Type: EntryNormal, Term: 7, Index: 42, Data: []byte("abc")},
		},
		{
			name: "configuration type",
			data: []byte{0x01, 0x07, 0x2a, 0x03, 'a', 'b', 'c'},
			want: Entry{Type: EntryConfiguration, Term: 7, Index: 42, Data: []byte("abc")},
		},
		{
			name: "configuration without term, index, or data",
			data: []byte{0x01, 0x00, 0x00, 0x00},
			want: Entry{Type: EntryConfiguration},
		},
		{
			name: "configuration with max term and index",
			data: wire([]byte{0x01}, maxVarint, maxVarint, []byte{0x01, 0xff}),
			want: Entry{Type: EntryConfiguration, Term: math.MaxUint64, Index: math.MaxUint64, Data: []byte{0xff}},
		},
		{
			name:    "nil input",
			data:    nil,
			wantErr: io.ErrUnexpectedEOF,
		},
		{
			name:    "empty input",
			data:    []byte{},
			wantErr: io.ErrUnexpectedEOF,
		},
		{
			name:    "missing term",
			data:    []byte{0x00},
			wantErr: io.ErrUnexpectedEOF,
		},
		{
			name:    "missing term of a configuration",
			data:    []byte{0x01},
			wantErr: io.ErrUnexpectedEOF,
		},
		{
			name:    "missing index",
			data:    []byte{0x00, 0x01},
			wantErr: io.ErrUnexpectedEOF,
		},
		{
			name:    "missing data length",
			data:    []byte{0x00, 0x01, 0x02},
			wantErr: io.ErrUnexpectedEOF,
		},
		{
			name:    "truncated term varint",
			data:    []byte{0x00, 0x80},
			wantErr: ErrParseVarint,
		},
		{
			name:    "truncated index varint",
			data:    []byte{0x00, 0x01, 0x80},
			wantErr: ErrParseVarint,
		},
		{
			name:    "truncated data length varint",
			data:    []byte{0x00, 0x01, 0x02, 0xff},
			wantErr: ErrParseVarint,
		},
		{
			name:    "term overflows uint64",
			data:    wire([]byte{0x00}, overflowVarint, []byte{0x02, 0x00}),
			wantErr: ErrParseVarint,
		},
		{
			name:    "index overflows uint64",
			data:    wire([]byte{0x00, 0x01}, overflowVarint, []byte{0x00}),
			wantErr: ErrParseVarint,
		},
		{
			name:    "varint longer than max length",
			data:    wire([]byte{0x00}, bytes.Repeat([]byte{0x80}, 11), []byte{0x01, 0x02, 0x00}),
			wantErr: ErrParseVarint,
		},
		{
			name:    "data shorter than declared length",
			data:    []byte{0x00, 0x01, 0x02, 0x05, 'a', 'b'},
			wantErr: io.ErrUnexpectedEOF,
		},
		{
			name:    "configuration data shorter than declared length",
			data:    []byte{0x01, 0x01, 0x02, 0x05, 'a', 'b'},
			wantErr: io.ErrUnexpectedEOF,
		},
		{
			name:    "data missing entirely",
			data:    []byte{0x00, 0x01, 0x02, 0x05},
			wantErr: io.ErrUnexpectedEOF,
		},
		{
			name:    "declared length is max uint64",
			data:    wire([]byte{0x00, 0x01, 0x02}, maxVarint, []byte("abc")),
			wantErr: io.ErrUnexpectedEOF,
		},
		{
			name:    "first undefined type",
			data:    []byte{0x02, 0x01, 0x02, 0x03, 'a', 'b', 'c'},
			wantErr: ErrUnknownEntryType,
		},
		{
			name:    "undefined type with the high bit set",
			data:    []byte{0x80, 0x01, 0x02, 0x03, 'a', 'b', 'c'},
			wantErr: ErrUnknownEntryType,
		},
		{
			name:    "last undefined type",
			data:    []byte{0xff, 0x01, 0x02, 0x03, 'a', 'b', 'c'},
			wantErr: ErrUnknownEntryType,
		},
		{
			name:    "undefined type without term, index, or data",
			data:    []byte{0x02, 0x00, 0x00, 0x00},
			wantErr: ErrUnknownEntryType,
		},
		{
			name:    "undefined type and nothing else",
			data:    []byte{0x02},
			wantErr: ErrUnknownEntryType,
		},
		{
			name:    "undefined type before an invalid varint",
			data:    wire([]byte{0x02}, overflowVarint, []byte{0x02, 0x00}),
			wantErr: ErrUnknownEntryType,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			orig := bytes.Clone(tc.data)

			// Every field of an entry that is decoded into must be replaced.
			prior := Entry{Type: priorType, Term: 99, Index: 99, Data: []byte("prior")}
			got := *prior.Clone()

			err := got.UnmarshalBinary(tc.data)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("unexpected error: want %v, got %v", tc.wantErr, err)
			}

			// Decoding must not modify the input whether or not it succeeds.
			if !bytes.Equal(tc.data, orig) {
				t.Errorf("input was modified by unmarshaling: want %x, got %x", orig, tc.data)
			}

			// An entry that could not be decoded must not be modified.
			if tc.wantErr != nil {
				assertEntryEqual(t, &prior, &got)
				return
			}

			assertEntryEqual(t, &tc.want, &got)
		})
	}
}

func TestEntryUnmarshalBinaryCopiesData(t *testing.T) {
	// Trailing bytes would be reachable through the capacity of an aliased slice.
	data := []byte{0x01, 0x01, 0x02, 0x03, 'a', 'b', 'c', 'x', 'y'}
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
	tests := []struct {
		name string
		data []byte
		want Entry
		// The bytes read before an error; a decoded entry must read all of data.
		wantN   int64
		wantErr error
	}{
		{
			name: "zero value",
			data: []byte{0x00, 0x00, 0x00, 0x00},
			want: Entry{},
		},
		{
			name: "no data",
			data: []byte{0x00, 0x01, 0x02, 0x00},
			want: Entry{Term: 1, Index: 2},
		},
		{
			name: "single byte varints",
			data: []byte{0x00, 0x01, 0x02, 0x03, 'a', 'b', 'c'},
			want: Entry{Term: 1, Index: 2, Data: []byte("abc")},
		},
		{
			name: "multi byte varints",
			data: []byte{0x00, 0xac, 0x02, 0x80, 0x80, 0x01, 0x01, 'x'},
			want: Entry{Term: 300, Index: 16384, Data: []byte("x")},
		},
		{
			name: "multi byte data length",
			data: wire([]byte{0x00, 0x01, 0x02, 0xc8, 0x01}, bytes.Repeat([]byte{0xab}, 200)),
			want: Entry{Term: 1, Index: 2, Data: bytes.Repeat([]byte{0xab}, 200)},
		},
		{
			name: "max term and index",
			data: wire([]byte{0x00}, maxVarint, maxVarint, []byte{0x01, 0xff}),
			want: Entry{Term: math.MaxUint64, Index: math.MaxUint64, Data: []byte{0xff}},
		},
		{
			name: "max term only",
			data: wire([]byte{0x00}, maxVarint, []byte{0x02, 0x01, 'a'}),
			want: Entry{Term: math.MaxUint64, Index: 2, Data: []byte("a")},
		},
		{
			name: "max index only",
			data: wire([]byte{0x00, 0x01}, maxVarint, []byte{0x01, 'a'}),
			want: Entry{Term: 1, Index: math.MaxUint64, Data: []byte("a")},
		},
		{
			name: "normal type",
			data: []byte{0x00, 0x07, 0x2a, 0x03, 'a', 'b', 'c'},
			want: Entry{Type: EntryNormal, Term: 7, Index: 42, Data: []byte("abc")},
		},
		{
			name: "configuration type",
			data: []byte{0x01, 0x07, 0x2a, 0x03, 'a', 'b', 'c'},
			want: Entry{Type: EntryConfiguration, Term: 7, Index: 42, Data: []byte("abc")},
		},
		{
			name: "configuration without term, index, or data",
			data: []byte{0x01, 0x00, 0x00, 0x00},
			want: Entry{Type: EntryConfiguration},
		},
		{
			name: "configuration with max term and index",
			data: wire([]byte{0x01}, maxVarint, maxVarint, []byte{0x01, 0xff}),
			want: Entry{Type: EntryConfiguration, Term: math.MaxUint64, Index: math.MaxUint64, Data: []byte{0xff}},
		},
		{
			name:    "empty input",
			data:    []byte{},
			wantN:   0,
			wantErr: io.EOF,
		},
		{
			name:    "missing term",
			data:    []byte{0x00},
			wantN:   1,
			wantErr: io.ErrUnexpectedEOF,
		},
		{
			name:    "missing term of a configuration",
			data:    []byte{0x01},
			wantN:   1,
			wantErr: io.ErrUnexpectedEOF,
		},
		{
			name:    "missing index",
			data:    []byte{0x00, 0x01},
			wantN:   2,
			wantErr: io.ErrUnexpectedEOF,
		},
		{
			name:    "missing data length",
			data:    []byte{0x00, 0x01, 0x02},
			wantN:   3,
			wantErr: io.ErrUnexpectedEOF,
		},
		{
			name:    "truncated term varint",
			data:    []byte{0x00, 0x80},
			wantN:   2,
			wantErr: io.ErrUnexpectedEOF,
		},
		{
			name:    "truncated index varint",
			data:    []byte{0x00, 0x01, 0x80},
			wantN:   3,
			wantErr: io.ErrUnexpectedEOF,
		},
		{
			name:    "truncated data length varint",
			data:    []byte{0x00, 0x01, 0x02, 0xff},
			wantN:   4,
			wantErr: io.ErrUnexpectedEOF,
		},
		{
			name:    "term overflows uint64",
			data:    wire([]byte{0x00}, overflowVarint, []byte{0x02, 0x00}),
			wantN:   11,
			wantErr: ErrParseVarint,
		},
		{
			name:    "index overflows uint64",
			data:    wire([]byte{0x00, 0x01}, overflowVarint, []byte{0x00}),
			wantN:   12,
			wantErr: ErrParseVarint,
		},
		{
			name:    "data length overflows uint64",
			data:    wire([]byte{0x00, 0x01, 0x02}, overflowVarint, []byte("abc")),
			wantN:   13,
			wantErr: ErrParseVarint,
		},
		{
			name:    "varint longer than max length",
			data:    wire([]byte{0x00}, bytes.Repeat([]byte{0x80}, 11), []byte{0x01, 0x02, 0x00}),
			wantN:   11,
			wantErr: ErrParseVarint,
		},
		{
			name:    "data shorter than declared length",
			data:    []byte{0x00, 0x01, 0x02, 0x05, 'a', 'b'},
			wantN:   6,
			wantErr: io.ErrUnexpectedEOF,
		},
		{
			name:    "configuration data shorter than declared length",
			data:    []byte{0x01, 0x01, 0x02, 0x05, 'a', 'b'},
			wantN:   6,
			wantErr: io.ErrUnexpectedEOF,
		},
		{
			name:    "data missing entirely",
			data:    []byte{0x00, 0x01, 0x02, 0x05},
			wantN:   4,
			wantErr: io.ErrUnexpectedEOF,
		},
		{
			name:    "declared length is max uint64",
			data:    wire([]byte{0x00, 0x01, 0x02}, maxVarint, []byte("abc")),
			wantN:   16,
			wantErr: io.ErrUnexpectedEOF,
		},
		{
			name:    "first undefined type",
			data:    []byte{0x02, 0x01, 0x02, 0x03, 'a', 'b', 'c'},
			wantN:   1,
			wantErr: ErrUnknownEntryType,
		},
		{
			name:    "undefined type with the high bit set",
			data:    []byte{0x80, 0x01, 0x02, 0x03, 'a', 'b', 'c'},
			wantN:   1,
			wantErr: ErrUnknownEntryType,
		},
		{
			name:    "last undefined type",
			data:    []byte{0xff, 0x01, 0x02, 0x03, 'a', 'b', 'c'},
			wantN:   1,
			wantErr: ErrUnknownEntryType,
		},
		{
			name:    "undefined type without term, index, or data",
			data:    []byte{0x02, 0x00, 0x00, 0x00},
			wantN:   1,
			wantErr: ErrUnknownEntryType,
		},
		{
			name:    "undefined type and nothing else",
			data:    []byte{0x02},
			wantN:   1,
			wantErr: ErrUnknownEntryType,
		},
		{
			name:    "undefined type before an invalid varint",
			data:    wire([]byte{0x02}, overflowVarint, []byte{0x02, 0x00}),
			wantN:   1,
			wantErr: ErrUnknownEntryType,
		},
	}

	// An entry must decode the same however the reader delivers its bytes. None of
	// these readers buffer, so the source records exactly what was read from it.
	readers := []struct {
		name string
		wrap func(io.Reader) io.Reader
	}{
		{name: "whole reads", wrap: func(r io.Reader) io.Reader { return r }},
		{name: "half reads", wrap: iotest.HalfReader},
		{name: "one byte reads", wrap: iotest.OneByteReader},
	}

	// Continuation bytes would change the header if any were read as part of it.
	trailing := bytes.Repeat([]byte{0xff}, 2*entryBaseSize)

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			for _, rc := range readers {
				t.Run(rc.name, func(t *testing.T) {
					// A valid entry is followed by more of the stream, which must
					// be left in the reader for whatever reads from it next.
					stream, wantN := tc.data, tc.wantN
					if tc.wantErr == nil {
						stream, wantN = wire(tc.data, trailing), int64(len(tc.data))
					}

					prior := Entry{Type: priorType, Term: 99, Index: 99, Data: []byte("prior")}
					got := *prior.Clone()

					src := bytes.NewReader(stream)
					n, err := got.ReadFrom(rc.wrap(src))
					if !errors.Is(err, tc.wantErr) {
						t.Fatalf("unexpected error: want %v, got %v", tc.wantErr, err)
					}

					if n != wantN {
						t.Errorf("unexpected number of bytes read: want %d, got %d", wantN, n)
					}

					if consumed := int64(len(stream) - src.Len()); consumed != n {
						t.Errorf("reported %d bytes read but consumed %d bytes from the reader", n, consumed)
					}

					// An entry that could not be decoded must not be modified.
					if tc.wantErr != nil {
						assertEntryEqual(t, &prior, &got)
						return
					}

					assertEntryEqual(t, &tc.want, &got)
				})
			}
		})
	}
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
		{Term: 2, Index: 3, Data: pattern(entryReadChunk - 1)},
		{Term: 2, Index: 4, Data: pattern(entryReadChunk)},
		{Type: EntryConfiguration, Term: 2, Index: 5, Data: pattern(entryReadChunk + 1)},
		{Term: 2, Index: 6, Data: pattern(3*entryReadChunk + 5)},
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

	// Every entry must be read back in order, each read leaving the reader at the
	// start of the next entry and replacing the entry that was read before it.
	src := bytes.NewReader(buf.Bytes())

	var got Entry
	for i := range entries {
		n, err := got.ReadFrom(src)
		if err != nil {
			t.Fatalf("could not read entry %d: %v", i, err)
		}

		if n != sizes[i] {
			t.Errorf("unexpected number of bytes read for entry %d: want %d, got %d", i, sizes[i], n)
		}

		assertEntryEqual(t, &entries[i], &got)
	}

	// The end of the stream is only a clean EOF on an entry boundary.
	prior := Entry{Type: priorType, Term: 99, Index: 99, Data: []byte("prior")}
	got = *prior.Clone()

	n, err := got.ReadFrom(src)
	if !errors.Is(err, io.EOF) {
		t.Fatalf("unexpected error at the end of the stream: want %v, got %v", io.EOF, err)
	}

	if n != 0 {
		t.Errorf("expected no bytes read at the end of the stream, got %d", n)
	}

	assertEntryEqual(t, &prior, &got)
}

func TestEntryReadFromError(t *testing.T) {
	tests := []struct {
		name string
		data []byte
	}{
		{name: "before the entry", data: nil},
		{name: "before the term", data: []byte{0x00}},
		{name: "before the term of a configuration", data: []byte{0x01}},
		{name: "in the term", data: []byte{0x00, 0x80}},
		{name: "before the index", data: []byte{0x00, 0x01}},
		{name: "in the index", data: []byte{0x00, 0x01, 0x80}},
		{name: "before the data length", data: []byte{0x00, 0x01, 0x02}},
		{name: "in the data length", data: []byte{0x00, 0x01, 0x02, 0x80}},
		{name: "before the data", data: []byte{0x00, 0x01, 0x02, 0x05}},
		{name: "in the data", data: []byte{0x00, 0x01, 0x02, 0x05, 'a', 'b'}},
		{name: "in the data of a configuration", data: []byte{0x01, 0x01, 0x02, 0x05, 'a', 'b'}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			prior := Entry{Type: priorType, Term: 99, Index: 99, Data: []byte("prior")}
			got := *prior.Clone()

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

			assertEntryEqual(t, &prior, &got)
		})
	}
}

func TestEntryWriteTo(t *testing.T) {
	tests := []struct {
		name  string
		entry Entry
		want  []byte
	}{
		{
			name:  "zero value",
			entry: Entry{},
			want:  []byte{0x00, 0x00, 0x00, 0x00},
		},
		{
			name:  "empty data",
			entry: Entry{Term: 1, Index: 2, Data: []byte{}},
			want:  []byte{0x00, 0x01, 0x02, 0x00},
		},
		{
			name:  "single byte varints",
			entry: Entry{Term: 7, Index: 42, Data: []byte("hello")},
			want:  []byte{0x00, 0x07, 0x2a, 0x05, 'h', 'e', 'l', 'l', 'o'},
		},
		{
			name:  "multi byte varints",
			entry: Entry{Term: 300, Index: 16384, Data: []byte("x")},
			want:  []byte{0x00, 0xac, 0x02, 0x80, 0x80, 0x01, 0x01, 'x'},
		},
		{
			name:  "multi byte data length",
			entry: Entry{Term: 1, Index: 2, Data: bytes.Repeat([]byte{0xab}, 200)},
			want:  wire([]byte{0x00, 0x01, 0x02, 0xc8, 0x01}, bytes.Repeat([]byte{0xab}, 200)),
		},
		{
			name:  "max term and index",
			entry: Entry{Term: math.MaxUint64, Index: math.MaxUint64, Data: []byte{0xff}},
			want:  wire([]byte{0x00}, maxVarint, maxVarint, []byte{0x01, 0xff}),
		},
		{
			name:  "configuration type",
			entry: Entry{Type: EntryConfiguration, Term: 7, Index: 42, Data: []byte("hello")},
			want:  []byte{0x01, 0x07, 0x2a, 0x05, 'h', 'e', 'l', 'l', 'o'},
		},
		{
			name:  "configuration without term, index, or data",
			entry: Entry{Type: EntryConfiguration},
			want:  []byte{0x01, 0x00, 0x00, 0x00},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			orig := tc.entry.Clone()

			// The entry is written after whatever the writer already holds.
			prefix := []byte("prefix")
			buf := bytes.NewBuffer(bytes.Clone(prefix))

			n, err := tc.entry.WriteTo(buf)
			if err != nil {
				t.Fatalf("could not write entry: %v", err)
			}

			if n != int64(len(tc.want)) {
				t.Errorf("unexpected number of bytes written: want %d, got %d", len(tc.want), n)
			}

			// Exactly the encoding must be written, with no padding after it.
			if want := wire(prefix, tc.want); !bytes.Equal(buf.Bytes(), want) {
				t.Errorf("unexpected bytes written:\nwant %x\ngot  %x", want, buf.Bytes())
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

func TestEntryRoundTrip(t *testing.T) {
	tests := []struct {
		name  string
		entry Entry
	}{
		{name: "zero value", entry: Entry{}},
		{name: "nil data", entry: Entry{Term: 1, Index: 1}},
		{name: "empty data", entry: Entry{Term: 1, Index: 1, Data: []byte{}}},
		{name: "small entry", entry: Entry{Term: 3, Index: 17, Data: []byte("set foo=bar")}},
		{name: "data with zero bytes", entry: Entry{Term: 3, Index: 18, Data: []byte{0x00, 0x00, 0x01, 0x00}}},
		{name: "varint boundary below", entry: Entry{Term: 127, Index: 127, Data: bytes.Repeat([]byte{0x01}, 127)}},
		{name: "varint boundary above", entry: Entry{Term: 128, Index: 128, Data: bytes.Repeat([]byte{0x01}, 128)}},
		{name: "max uint32", entry: Entry{Term: math.MaxUint32, Index: math.MaxUint32, Data: []byte("x")}},
		{name: "max uint64", entry: Entry{Term: math.MaxUint64, Index: math.MaxUint64, Data: []byte("x")}},
		{name: "large data", entry: Entry{Term: 9, Index: 1 << 40, Data: bytes.Repeat([]byte("raft"), 1<<14)}},
		{name: "configuration", entry: Entry{Type: EntryConfiguration, Term: 3, Index: 19, Data: []byte("add node 4")}},
		{name: "configuration without data", entry: Entry{Type: EntryConfiguration, Term: 3, Index: 20}},
		{name: "configuration without term, index, or data", entry: Entry{Type: EntryConfiguration}},
		{name: "configuration with max uint64", entry: Entry{Type: EntryConfiguration, Term: math.MaxUint64, Index: math.MaxUint64, Data: []byte("x")}},
		{name: "configuration with large data", entry: Entry{Type: EntryConfiguration, Term: 9, Index: 1 << 40, Data: bytes.Repeat([]byte("raft"), 1<<14)}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			data, err := tc.entry.MarshalBinary()
			if err != nil {
				t.Fatalf("could not marshal entry: %v", err)
			}

			// Every field of an entry that is decoded into must be replaced.
			got := Entry{Type: priorType, Term: 99, Index: 99, Data: []byte("prior")}
			if err := got.UnmarshalBinary(data); err != nil {
				t.Fatalf("could not unmarshal entry: %v", err)
			}

			assertEntryEqual(t, &tc.entry, &got)
		})
	}
}

func FuzzEntryUnmarshalBinary(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte{0x00})
	f.Add([]byte{0x00, 0x01, 0x02, 0x00})
	f.Add([]byte{0x00, 0x01, 0x02, 0x03, 'a', 'b', 'c'})
	f.Add([]byte{0x01, 0x01, 0x02, 0x03, 'a', 'b', 'c'})
	f.Add([]byte{0x02, 0x01, 0x02, 0x03, 'a', 'b', 'c'})
	f.Add([]byte{0x00, 0x01, 0x02, 0x05, 'a', 'b'})
	f.Add(wire([]byte{0x01}, maxVarint, maxVarint, maxVarint))
	f.Add(wire([]byte{0x00}, overflowVarint, []byte{0x02, 0x00}))

	f.Fuzz(func(t *testing.T, data []byte) {
		orig := bytes.Clone(data)

		// Arbitrary input must return an error rather than panic, and must
		// never be modified.
		var entry Entry
		err := entry.UnmarshalBinary(data)
		if !bytes.Equal(data, orig) {
			t.Fatalf("input was modified by unmarshaling: want %x, got %x", orig, data)
		}

		if err != nil {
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
	f.Add([]byte{})
	f.Add([]byte{0x00})
	f.Add([]byte{0x00, 0x01, 0x02, 0x00})
	f.Add([]byte{0x00, 0x01, 0x02, 0x03, 'a', 'b', 'c', 0xff, 0xff})
	f.Add([]byte{0x01, 0x01, 0x02, 0x03, 'a', 'b', 'c', 0xff, 0xff})
	f.Add([]byte{0x02, 0x01, 0x02, 0x03, 'a', 'b', 'c', 0xff, 0xff})
	f.Add([]byte{0x00, 0x01, 0x02, 0x05, 'a', 'b'})
	f.Add(wire([]byte{0x01}, maxVarint, maxVarint, maxVarint))
	f.Add(wire([]byte{0x00}, overflowVarint, []byte{0x02, 0x00}))

	f.Fuzz(func(t *testing.T, data []byte) {
		// Reading an entry from a stream must agree with decoding the same bytes.
		var want Entry
		wantErr := want.UnmarshalBinary(data)

		var got Entry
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

		assertEntryEqual(t, &want, &got)

		// Every byte that was read must have been necessary: the entry cannot be
		// decoded from the bytes that were read without the last one.
		if err := want.UnmarshalBinary(data[:n-1]); err == nil {
			t.Fatalf("read %d bytes but the entry is encoded in fewer", n)
		}
	})
}
