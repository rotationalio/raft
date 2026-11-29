package raft

import (
	"bytes"
	"encoding"
	"errors"
	"io"
	"math"
	"testing"
)

var (
	_ encoding.BinaryMarshaler   = (*Entry)(nil)
	_ encoding.BinaryUnmarshaler = (*Entry)(nil)
)

// The varint encoding of math.MaxUint64, the longest valid varint.
var maxVarint = []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01}

// A 10 byte varint whose final byte overflows a uint64.
var overflowVarint = []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x02}

// The wire format is hand-encoded in these tests so that the expected bytes are
// independent of the implementation: uvarint term, uvarint index, uvarint data
// length, and then the data.
func wire(parts ...[]byte) []byte {
	return bytes.Join(parts, nil)
}

func assertEntryEqual(t testing.TB, want, got *Entry) {
	t.Helper()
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

func TestEntryMarshalBinary(t *testing.T) {
	tests := []struct {
		name  string
		entry Entry
		want  []byte
	}{
		{
			name:  "zero value",
			entry: Entry{},
			want:  []byte{0x00, 0x00, 0x00},
		},
		{
			name:  "nil data",
			entry: Entry{Term: 1, Index: 2},
			want:  []byte{0x01, 0x02, 0x00},
		},
		{
			name:  "empty data",
			entry: Entry{Term: 1, Index: 2, Data: []byte{}},
			want:  []byte{0x01, 0x02, 0x00},
		},
		{
			name:  "single byte varints",
			entry: Entry{Term: 1, Index: 2, Data: []byte("abc")},
			want:  []byte{0x01, 0x02, 0x03, 'a', 'b', 'c'},
		},
		{
			name:  "multi byte varints",
			entry: Entry{Term: 300, Index: 16384, Data: []byte("x")},
			want:  []byte{0xac, 0x02, 0x80, 0x80, 0x01, 0x01, 'x'},
		},
		{
			name:  "multi byte data length",
			entry: Entry{Term: 1, Index: 2, Data: bytes.Repeat([]byte{0xab}, 200)},
			want:  wire([]byte{0x01, 0x02, 0xc8, 0x01}, bytes.Repeat([]byte{0xab}, 200)),
		},
		{
			name:  "max term and index",
			entry: Entry{Term: math.MaxUint64, Index: math.MaxUint64, Data: []byte{0xff}},
			want:  wire(maxVarint, maxVarint, []byte{0x01, 0xff}),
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
	entry := Entry{Term: 7, Index: 42, Data: []byte("hello")}
	want := []byte{0x07, 0x2a, 0x05, 'h', 'e', 'l', 'l', 'o'}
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

func TestEntryUnmarshalBinary(t *testing.T) {
	tests := []struct {
		name    string
		data    []byte
		want    Entry
		wantErr error
	}{
		{
			name: "zero value",
			data: []byte{0x00, 0x00, 0x00},
			want: Entry{},
		},
		{
			name: "no data",
			data: []byte{0x01, 0x02, 0x00},
			want: Entry{Term: 1, Index: 2},
		},
		{
			name: "single byte varints",
			data: []byte{0x01, 0x02, 0x03, 'a', 'b', 'c'},
			want: Entry{Term: 1, Index: 2, Data: []byte("abc")},
		},
		{
			name: "multi byte varints",
			data: []byte{0xac, 0x02, 0x80, 0x80, 0x01, 0x01, 'x'},
			want: Entry{Term: 300, Index: 16384, Data: []byte("x")},
		},
		{
			name: "multi byte data length",
			data: wire([]byte{0x01, 0x02, 0xc8, 0x01}, bytes.Repeat([]byte{0xab}, 200)),
			want: Entry{Term: 1, Index: 2, Data: bytes.Repeat([]byte{0xab}, 200)},
		},
		{
			name: "max term and index",
			data: wire(maxVarint, maxVarint, []byte{0x01, 0xff}),
			want: Entry{Term: math.MaxUint64, Index: math.MaxUint64, Data: []byte{0xff}},
		},
		{
			name: "trailing bytes are ignored",
			data: []byte{0x01, 0x02, 0x01, 'a', 0x00, 0x00, 0xff},
			want: Entry{Term: 1, Index: 2, Data: []byte("a")},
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
			name:    "missing index",
			data:    []byte{0x01},
			wantErr: io.ErrUnexpectedEOF,
		},
		{
			name:    "missing data length",
			data:    []byte{0x01, 0x02},
			wantErr: io.ErrUnexpectedEOF,
		},
		{
			name:    "truncated term varint",
			data:    []byte{0x80},
			wantErr: ErrParseVarint,
		},
		{
			name:    "truncated index varint",
			data:    []byte{0x01, 0x80},
			wantErr: ErrParseVarint,
		},
		{
			name:    "truncated data length varint",
			data:    []byte{0x01, 0x02, 0xff},
			wantErr: ErrParseVarint,
		},
		{
			name:    "term overflows uint64",
			data:    wire(overflowVarint, []byte{0x02, 0x00}),
			wantErr: ErrParseVarint,
		},
		{
			name:    "index overflows uint64",
			data:    wire([]byte{0x01}, overflowVarint, []byte{0x00}),
			wantErr: ErrParseVarint,
		},
		{
			name:    "varint longer than max length",
			data:    wire(bytes.Repeat([]byte{0x80}, 11), []byte{0x01, 0x02, 0x00}),
			wantErr: ErrParseVarint,
		},
		{
			name:    "data shorter than declared length",
			data:    []byte{0x01, 0x02, 0x05, 'a', 'b'},
			wantErr: io.ErrUnexpectedEOF,
		},
		{
			name:    "data missing entirely",
			data:    []byte{0x01, 0x02, 0x05},
			wantErr: io.ErrUnexpectedEOF,
		},
		{
			name:    "declared length is max uint64",
			data:    wire([]byte{0x01, 0x02}, maxVarint, []byte("abc")),
			wantErr: io.ErrUnexpectedEOF,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			orig := bytes.Clone(tc.data)

			var got Entry
			err := got.UnmarshalBinary(tc.data)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("unexpected error: want %v, got %v", tc.wantErr, err)
			}

			// Decoding must not modify the input whether or not it succeeds.
			if !bytes.Equal(tc.data, orig) {
				t.Errorf("input was modified by unmarshaling: want %x, got %x", orig, tc.data)
			}

			if tc.wantErr != nil {
				return
			}

			assertEntryEqual(t, &tc.want, &got)
		})
	}
}

func TestEntryUnmarshalBinaryCopiesData(t *testing.T) {
	// Trailing bytes would be reachable through the capacity of an aliased slice.
	data := []byte{0x01, 0x02, 0x03, 'a', 'b', 'c', 'x', 'y'}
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

	assertEntryEqual(t, &Entry{Term: 1, Index: 2, Data: []byte{0xee, 0xee, 0xee}}, &entry)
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
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			data, err := tc.entry.MarshalBinary()
			if err != nil {
				t.Fatalf("could not marshal entry: %v", err)
			}

			var got Entry
			if err := got.UnmarshalBinary(data); err != nil {
				t.Fatalf("could not unmarshal entry: %v", err)
			}

			assertEntryEqual(t, &tc.entry, &got)
		})
	}
}

func FuzzEntryUnmarshalBinary(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte{0x01, 0x02, 0x00})
	f.Add([]byte{0x01, 0x02, 0x03, 'a', 'b', 'c'})
	f.Add([]byte{0x01, 0x02, 0x05, 'a', 'b'})
	f.Add(wire(maxVarint, maxVarint, maxVarint))
	f.Add(wire(overflowVarint, []byte{0x02, 0x00}))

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
