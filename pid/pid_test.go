package pid

import (
	"bytes"
	"encoding"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/iotest"
	"uuid"

	"go.rtnl.ai/ulid"
)

var (
	_ encoding.BinaryMarshaler   = PID{}
	_ encoding.BinaryUnmarshaler = (*PID)(nil)
	_ encoding.TextMarshaler     = PID{}
	_ encoding.TextUnmarshaler   = (*PID)(nil)
	_ io.WriterTo                = PID{}
	_ io.ReaderFrom              = (*PID)(nil)
	_ json.Marshaler             = PID{}
	_ json.Unmarshaler           = (*PID)(nil)
	_ fmt.Stringer               = PID{}
)

// The bytes and strings of the PIDs in these tests are written out by hand so that
// the expected values are independent of the implementation.
var (
	// Every byte is different, so a byte that is moved or dropped is detected.
	seqPID = PID{0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f}
	maxPID = PID{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}

	// A PID to decode into: decoding must replace it, and failing to decode must not.
	priorPID = PID{0xee, 0xee, 0xee, 0xee, 0xee, 0xee, 0xee, 0xee, 0xee, 0xee, 0xee, 0xee, 0xee, 0xee, 0xee, 0xee}

	// The PIDs of the number 42, of 192.168.1.10 as an IPv4 mapped IPv6 address, of
	// 2001:db8::1 and of the UUID f81d4fae-7dec-11d0-a765-00a0c91e6bf6.
	numPID  = PID{7: 42}
	ipv4PID = PID{10: 0xff, 11: 0xff, 12: 192, 13: 168, 14: 1, 15: 10}
	ipv6PID = PID{0: 0x20, 1: 0x01, 2: 0x0d, 3: 0xb8, 15: 0x01}
	uuidPID = PID{0xf8, 0x1d, 0x4f, 0xae, 0x7d, 0xec, 0x11, 0xd0, 0xa7, 0x65, 0x00, 0xa0, 0xc9, 0x1e, 0x6b, 0xf6}
)

const (
	zeroString = "00000000-0000-0000-0000-000000000000"
	seqString  = "00010203-0405-0607-0809-0a0b0c0d0e0f"
	maxString  = "ffffffff-ffff-ffff-ffff-ffffffffffff"
)

// The PIDs that every encoding must round trip. They are not made with the From*
// constructors, which would select the string encoding when the package is loaded.
var roundTripPIDs = []struct {
	name string
	pid  PID
}{
	{name: "zero value", pid: PID{}},
	{name: "sequential bytes", pid: seqPID},
	{name: "max value", pid: maxPID},
	{name: "only first byte set", pid: PID{0: 0x01}},
	{name: "only last byte set", pid: PID{15: 0x01}},
	{name: "uint64", pid: numPID},
	{name: "ipv4 address", pid: ipv4PID},
	{name: "ipv6 address", pid: ipv6PID},
	{name: "uuid", pid: uuidPID},
}

// The string encoding is package level state: it is selected by whichever test first
// calls a From* constructor or encodes a PID to a string. A test that depends on the
// encoding, or that changes it, must therefore reset it first, and the tests of this
// package must not be run in parallel.
//
// Resets the string encoding to the state that it is in when the package is loaded,
// which is the UUID encoding until the first From* constructor is called, and restores
// the encoding when the test is complete.
func resetEncoding(t *testing.T) {
	t.Helper()

	mu.Lock()
	e, d, s := encoder, decoder, setOnFrom
	encoder, decoder, setOnFrom = UUIDStrEncoder, UUIDStrDecoder, true
	mu.Unlock()

	t.Cleanup(func() {
		mu.Lock()
		encoder, decoder, setOnFrom = e, d, s
		mu.Unlock()
	})
}

func TestNone(t *testing.T) {
	// None must be the zero value so that an unset PID is recognized as none.
	var zero PID
	if None != zero {
		t.Errorf("expected none to be the zero value, got %s", None)
	}
}

func TestIsZero(t *testing.T) {
	tests := []struct {
		name string
		pid  PID
		want bool
	}{
		{name: "none", pid: None, want: true},
		{name: "zero value", pid: PID{}, want: true},
		{name: "only first byte set", pid: PID{0: 0x01}, want: false},
		{name: "only middle byte set", pid: PID{8: 0x01}, want: false},
		{name: "only last byte set", pid: PID{15: 0x01}, want: false},
		{name: "sequential bytes", pid: seqPID, want: false},
		{name: "max value", pid: maxPID, want: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := IsZero(tc.pid); got != tc.want {
				t.Errorf("unexpected result for %s: want %t, got %t", tc.pid, tc.want, got)
			}

			// The method is used by the omitzero option of the json package.
			if got := tc.pid.IsZero(); got != tc.want {
				t.Errorf("unexpected result of method for %s: want %t, got %t", tc.pid, tc.want, got)
			}
		})
	}
}

func TestString(t *testing.T) {
	// A PID is a UUID by default; see TestStrEncodings for the other encodings.
	resetEncoding(t)

	tests := []struct {
		name string
		pid  PID
		want string
	}{
		{name: "zero value", pid: PID{}, want: zeroString},
		{name: "sequential bytes", pid: seqPID, want: seqString},
		{name: "max value", pid: maxPID, want: maxString},
		{name: "only first byte set", pid: PID{0: 0xab}, want: "ab000000-0000-0000-0000-000000000000"},
		{name: "only last byte set", pid: PID{15: 0xab}, want: "00000000-0000-0000-0000-0000000000ab"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.pid.String(); got != tc.want {
				t.Errorf("unexpected string: want %s, got %s", tc.want, got)
			}

			// The PID must be formatted as its string, not as an array of bytes.
			if got := fmt.Sprintf("%s %v", tc.pid, tc.pid); got != tc.want+" "+tc.want {
				t.Errorf("unexpected formatting: want %s %s, got %s", tc.want, tc.want, got)
			}
		})
	}
}

func TestCompare(t *testing.T) {
	tests := []struct {
		name string
		a, b PID
		want int
	}{
		{name: "both zero", a: PID{}, b: PID{}, want: 0},
		{name: "none and zero value", a: None, b: PID{}, want: 0},
		{name: "identical", a: seqPID, b: seqPID, want: 0},
		{name: "both max", a: maxPID, b: maxPID, want: 0},
		{name: "zero before max", a: PID{}, b: maxPID, want: -1},
		{name: "zero before last byte set", a: PID{}, b: PID{15: 0x01}, want: -1},
		{name: "differ in first byte", a: PID{0: 0x01}, b: PID{0: 0x02}, want: -1},
		{name: "differ in middle byte", a: PID{8: 0x01}, b: PID{8: 0x02}, want: -1},
		{name: "differ in last byte", a: PID{15: 0x01}, b: PID{15: 0x02}, want: -1},
		// Earlier bytes are more significant than later bytes.
		{name: "first byte outweighs last byte", a: PID{15: 0xff}, b: PID{0: 0x01}, want: -1},
		{name: "first byte outweighs all others", a: PID{0: 0x01, 1: 0xff, 15: 0xff}, b: PID{0: 0x02}, want: -1},
		// Bytes are unsigned, so a byte with the high bit set is the larger one.
		{name: "high bit set in first byte", a: PID{0: 0x7f}, b: PID{0: 0x80}, want: -1},
		{name: "high bit set in last byte", a: PID{15: 0x7f}, b: PID{15: 0x80}, want: -1},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.a.Compare(tc.b); got != tc.want {
				t.Errorf("unexpected comparison of %s to %s: want %d, got %d", tc.a, tc.b, tc.want, got)
			}

			// Swapping the operands must reverse the order.
			if got := tc.b.Compare(tc.a); got != -tc.want {
				t.Errorf("unexpected comparison of %s to %s: want %d, got %d", tc.b, tc.a, -tc.want, got)
			}

			// Equal must agree with Compare and with the == operator in both directions.
			wantEqual := tc.want == 0
			if got := tc.a.Equal(tc.b); got != wantEqual {
				t.Errorf("unexpected equality of %s to %s: want %t, got %t", tc.a, tc.b, wantEqual, got)
			}

			if got := tc.b.Equal(tc.a); got != wantEqual {
				t.Errorf("unexpected equality of %s to %s: want %t, got %t", tc.b, tc.a, wantEqual, got)
			}

			if got := tc.a == tc.b; got != wantEqual {
				t.Errorf("unexpected == of %s to %s: want %t, got %t", tc.a, tc.b, wantEqual, got)
			}
		})
	}
}

func TestCompareSort(t *testing.T) {
	want := []PID{
		{},
		{15: 0x01},
		{15: 0xff},
		{8: 0x01},
		seqPID,
		{0: 0x01},
		{0: 0x7f},
		{0: 0x80},
		maxPID,
	}

	got := slices.Clone(want)
	slices.Reverse(got)
	slices.SortFunc(got, PID.Compare)

	if !slices.Equal(got, want) {
		t.Errorf("unexpected sort order:\nwant %s\ngot  %s", want, got)
	}

	// A PID is displayed as a UUID, so it must sort in the same order as one.
	uuids := make([]uuid.UUID, len(want))
	for i, p := range want {
		uuids[i] = uuid.UUID(p)
	}

	if !slices.IsSortedFunc(uuids, uuid.UUID.Compare) {
		t.Errorf("sort order does not match the order of the uuids: %s", uuids)
	}
}

func TestClone(t *testing.T) {
	for _, tc := range roundTripPIDs {
		t.Run(tc.name, func(t *testing.T) {
			orig := tc.pid
			clone := tc.pid.Clone()

			if clone != orig {
				t.Fatalf("clone is not identical: want %s, got %s", orig, clone)
			}

			// Writing to the clone must not change the PID that it was cloned from.
			for i := range clone {
				clone[i] ^= 0xff
			}

			if tc.pid != orig {
				t.Errorf("clone aliases the original: want %s, got %s", orig, tc.pid)
			}
		})
	}
}

func TestMarshalBinary(t *testing.T) {
	tests := []struct {
		name string
		pid  PID
		want []byte
	}{
		{
			name: "zero value",
			pid:  PID{},
			want: []byte{0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00},
		},
		{
			name: "sequential bytes",
			pid:  seqPID,
			want: []byte{0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f},
		},
		{
			name: "max value",
			pid:  maxPID,
			want: []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			orig := tc.pid

			got, err := tc.pid.MarshalBinary()
			if err != nil {
				t.Fatalf("could not marshal pid: %v", err)
			}

			if !bytes.Equal(got, tc.want) {
				t.Fatalf("unexpected bytes:\nwant %x\ngot  %x", tc.want, got)
			}

			// The encoding must be a copy: writing to it, or to its spare capacity,
			// must not change the PID or the encoding returned by another call.
			other, err := tc.pid.MarshalBinary()
			if err != nil {
				t.Fatalf("could not marshal pid a second time: %v", err)
			}

			got = got[:cap(got)]
			for i := range got {
				got[i] ^= 0xff
			}

			if tc.pid != orig {
				t.Errorf("encoding aliases the pid: want %s, got %s", orig, tc.pid)
			}

			if !bytes.Equal(other, tc.want) {
				t.Errorf("encodings alias each other:\nwant %x\ngot  %x", tc.want, other)
			}
		})
	}
}

func TestUnmarshalBinary(t *testing.T) {
	tests := []struct {
		name string
		data []byte
		want PID
	}{
		{name: "zero value", data: make([]byte, 16), want: PID{}},
		{name: "sequential bytes", data: seqPID[:], want: seqPID},
		{name: "max value", data: bytes.Repeat([]byte{0xff}, 16), want: maxPID},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			data := bytes.Clone(tc.data)
			got := priorPID

			if err := got.UnmarshalBinary(data); err != nil {
				t.Fatalf("could not unmarshal pid: %v", err)
			}

			if got != tc.want {
				t.Fatalf("unexpected pid: want %s, got %s", tc.want, got)
			}

			// Decoding must not modify the data that it decodes.
			if !bytes.Equal(data, tc.data) {
				t.Errorf("data was modified:\nwant %x\ngot  %x", tc.data, data)
			}

			// The PID must be a copy: writing to the data must not change it.
			for i := range data {
				data[i] ^= 0xff
			}

			if got != tc.want {
				t.Errorf("pid aliases the data: want %s, got %s", tc.want, got)
			}
		})
	}
}

func TestUnmarshalBinaryLength(t *testing.T) {
	tests := []struct {
		name string
		data []byte
	}{
		{name: "nil", data: nil},
		{name: "empty", data: []byte{}},
		{name: "one byte", data: []byte{0x01}},
		{name: "ipv4 address", data: []byte{192, 168, 1, 10}},
		{name: "uint64", data: []byte{0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x2a}},
		{name: "one byte too short", data: bytes.Repeat([]byte{0xab}, 15)},
		{name: "one byte too long", data: bytes.Repeat([]byte{0xab}, 17)},
		{name: "two pids", data: bytes.Repeat([]byte{0xab}, 32)},
		// Only the length matters, not the capacity of the slice.
		{name: "too short with capacity for a pid", data: make([]byte, 15, 16)},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := priorPID

			// Data of the wrong length must not be truncated or padded into a PID.
			if err := got.UnmarshalBinary(tc.data); !errors.Is(err, ErrLength) {
				t.Fatalf("unexpected error: want %v, got %v", ErrLength, err)
			}

			// A PID that could not be decoded must not be modified.
			if got != priorPID {
				t.Errorf("pid was modified: want %s, got %s", priorPID, got)
			}
		})
	}
}

func TestWriteTo(t *testing.T) {
	for _, tc := range roundTripPIDs {
		t.Run(tc.name, func(t *testing.T) {
			orig := tc.pid

			// The PID is written after whatever the writer already holds.
			prefix := []byte("prefix")
			buf := bytes.NewBuffer(bytes.Clone(prefix))

			n, err := tc.pid.WriteTo(buf)
			if err != nil {
				t.Fatalf("could not write pid: %v", err)
			}

			if n != 16 {
				t.Errorf("unexpected number of bytes written: want 16, got %d", n)
			}

			// Exactly the bytes of the PID must be written, with no framing or padding.
			if want := append(bytes.Clone(prefix), orig[:]...); !bytes.Equal(buf.Bytes(), want) {
				t.Errorf("unexpected bytes written:\nwant %x\ngot  %x", want, buf.Bytes())
			}

			// Writing must not modify the PID.
			if tc.pid != orig {
				t.Errorf("pid was modified: want %s, got %s", orig, tc.pid)
			}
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

func TestWriteToError(t *testing.T) {
	for _, limit := range []int{0, 1, 8, 15} {
		t.Run(fmt.Sprintf("after %d bytes", limit), func(t *testing.T) {
			// An error from the writer must be returned as it is, along with the
			// number of bytes that were written before it.
			n, err := seqPID.WriteTo(&limitWriter{limit: limit})
			if !errors.Is(err, io.ErrClosedPipe) {
				t.Fatalf("unexpected error: want %v, got %v", io.ErrClosedPipe, err)
			}

			if n != int64(limit) {
				t.Errorf("unexpected number of bytes written: want %d, got %d", limit, n)
			}
		})
	}
}

func TestReadFrom(t *testing.T) {
	tests := []struct {
		name    string
		data    []byte
		want    PID
		wantErr error
	}{
		{name: "zero value", data: make([]byte, 16), want: PID{}},
		{name: "sequential bytes", data: seqPID[:], want: seqPID},
		{name: "max value", data: bytes.Repeat([]byte{0xff}, 16), want: maxPID},
		// The end of the stream is only a clean EOF before the first byte of a PID.
		{name: "nil", data: nil, wantErr: io.EOF},
		{name: "empty", data: []byte{}, wantErr: io.EOF},
		{name: "one byte", data: []byte{0x01}, wantErr: io.ErrUnexpectedEOF},
		{name: "ipv4 address", data: []byte{192, 168, 1, 10}, wantErr: io.ErrUnexpectedEOF},
		{name: "half a pid", data: seqPID[:8], wantErr: io.ErrUnexpectedEOF},
		{name: "one byte too short", data: seqPID[:15], wantErr: io.ErrUnexpectedEOF},
	}

	// A PID must decode the same however the reader delivers its bytes. None of
	// these readers buffer, so the source records exactly what was read from it.
	readers := []struct {
		name string
		wrap func(io.Reader) io.Reader
	}{
		{name: "whole reads", wrap: func(r io.Reader) io.Reader { return r }},
		{name: "half reads", wrap: iotest.HalfReader},
		{name: "one byte reads", wrap: iotest.OneByteReader},
	}

	trailing := bytes.Repeat([]byte{0xaa}, 32)

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			for _, rc := range readers {
				t.Run(rc.name, func(t *testing.T) {
					// A valid PID is followed by more of the stream, which must be
					// left in the reader for whatever reads from it next.
					stream := tc.data
					if tc.wantErr == nil {
						stream = append(bytes.Clone(tc.data), trailing...)
					}

					got := priorPID

					src := bytes.NewReader(stream)
					n, err := got.ReadFrom(rc.wrap(src))
					if !errors.Is(err, tc.wantErr) {
						t.Fatalf("unexpected error: want %v, got %v", tc.wantErr, err)
					}

					if n != int64(len(tc.data)) {
						t.Errorf("unexpected number of bytes read: want %d, got %d", len(tc.data), n)
					}

					if consumed := int64(len(stream) - src.Len()); consumed != n {
						t.Errorf("reported %d bytes read but consumed %d bytes from the reader", n, consumed)
					}

					// A PID that could not be decoded must not be modified.
					if tc.wantErr != nil {
						if got != priorPID {
							t.Errorf("pid was modified: want %s, got %s", priorPID, got)
						}
						return
					}

					if got != tc.want {
						t.Errorf("unexpected pid: want %s, got %s", tc.want, got)
					}
				})
			}
		})
	}
}

func TestReadFromDataWithEOF(t *testing.T) {
	// A reader may return the EOF along with its final bytes rather than after them.
	tests := []struct {
		name    string
		data    []byte
		want    PID
		wantErr error
	}{
		// The EOF does not belong to the PID, so a whole PID is not an error.
		{name: "whole pid", data: seqPID[:], want: seqPID},
		{name: "one byte too short", data: seqPID[:15], want: priorPID, wantErr: io.ErrUnexpectedEOF},
		{name: "one byte", data: seqPID[:1], want: priorPID, wantErr: io.ErrUnexpectedEOF},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := priorPID

			n, err := got.ReadFrom(iotest.DataErrReader(bytes.NewReader(tc.data)))
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("unexpected error: want %v, got %v", tc.wantErr, err)
			}

			if n != int64(len(tc.data)) {
				t.Errorf("unexpected number of bytes read: want %d, got %d", len(tc.data), n)
			}

			if got != tc.want {
				t.Errorf("unexpected pid: want %s, got %s", tc.want, got)
			}
		})
	}
}

func TestReadFromSequence(t *testing.T) {
	var buf bytes.Buffer
	for _, tc := range roundTripPIDs {
		if _, err := tc.pid.WriteTo(&buf); err != nil {
			t.Fatalf("could not write pid %s: %v", tc.name, err)
		}
	}

	// PIDs are not framed, so the stream must be exactly 16 bytes for each of them.
	if want := 16 * len(roundTripPIDs); buf.Len() != want {
		t.Fatalf("unexpected length of stream: want %d, got %d", want, buf.Len())
	}

	// Every PID must be read back in order, each read leaving the reader at the
	// start of the next PID and replacing the PID that was read before it.
	src := bytes.NewReader(buf.Bytes())

	var got PID
	for _, tc := range roundTripPIDs {
		n, err := got.ReadFrom(src)
		if err != nil {
			t.Fatalf("could not read pid %s: %v", tc.name, err)
		}

		if n != 16 {
			t.Errorf("unexpected number of bytes read for pid %s: want 16, got %d", tc.name, n)
		}

		if got != tc.pid {
			t.Errorf("unexpected pid %s: want %s, got %s", tc.name, tc.pid, got)
		}
	}

	// The end of the stream is a clean EOF on a PID boundary.
	got = priorPID

	n, err := got.ReadFrom(src)
	if !errors.Is(err, io.EOF) {
		t.Fatalf("unexpected error at the end of the stream: want %v, got %v", io.EOF, err)
	}

	if n != 0 {
		t.Errorf("expected no bytes read at the end of the stream, got %d", n)
	}

	if got != priorPID {
		t.Errorf("pid was modified at the end of the stream: want %s, got %s", priorPID, got)
	}
}

func TestReadFromError(t *testing.T) {
	for _, length := range []int{0, 1, 8, 15} {
		t.Run(fmt.Sprintf("after %d bytes", length), func(t *testing.T) {
			got := priorPID

			// An error from the reader must be returned as it is, along with the
			// number of bytes that were read before it.
			r := io.MultiReader(bytes.NewReader(seqPID[:length]), iotest.ErrReader(io.ErrClosedPipe))
			n, err := got.ReadFrom(r)
			if !errors.Is(err, io.ErrClosedPipe) {
				t.Fatalf("unexpected error: want %v, got %v", io.ErrClosedPipe, err)
			}

			if n != int64(length) {
				t.Errorf("unexpected number of bytes read: want %d, got %d", length, n)
			}

			// A PID that could not be decoded must not be modified.
			if got != priorPID {
				t.Errorf("pid was modified: want %s, got %s", priorPID, got)
			}
		})
	}
}

func TestMarshalJSON(t *testing.T) {
	resetEncoding(t)

	tests := []struct {
		name string
		pid  PID
		want string
	}{
		// The zero PID is the empty string and not the string of 16 zero bytes. It
		// must be valid JSON, and not null, which would not decode to the zero PID.
		{name: "zero value", pid: PID{}, want: `""`},
		{name: "none", pid: None, want: `""`},
		{name: "sequential bytes", pid: seqPID, want: `"` + seqString + `"`},
		{name: "max value", pid: maxPID, want: `"` + maxString + `"`},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := json.Marshal(tc.pid)
			if err != nil {
				t.Fatalf("could not marshal pid: %v", err)
			}

			if string(got) != tc.want {
				t.Errorf("unexpected json: want %s, got %s", tc.want, got)
			}

			// A PID must be encoded as a string wherever it appears in a value, and
			// not as an array of 16 numbers.
			type message struct {
				Value   PID   `json:"value"`
				Pointer *PID  `json:"pointer"`
				List    []PID `json:"list"`
			}

			want := fmt.Sprintf(`{"value":%[1]s,"pointer":%[1]s,"list":[%[1]s,%[1]s]}`, tc.want)

			got, err = json.Marshal(message{Value: tc.pid, Pointer: &tc.pid, List: []PID{tc.pid, tc.pid}})
			if err != nil {
				t.Fatalf("could not marshal message: %v", err)
			}

			if string(got) != want {
				t.Errorf("unexpected json of message:\nwant %s\ngot  %s", want, got)
			}
		})
	}
}

func TestUnmarshalJSON(t *testing.T) {
	resetEncoding(t)

	tests := []struct {
		name string
		data string
		want PID
	}{
		// The zero PID is decoded from the empty string that it is encoded as, and
		// from the string of 16 zero bytes.
		{name: "empty string", data: `""`, want: PID{}},
		{name: "zero value", data: `"` + zeroString + `"`, want: PID{}},
		{name: "sequential bytes", data: `"` + seqString + `"`, want: seqPID},
		{name: "max value", data: `"` + maxString + `"`, want: maxPID},
		{name: "upper case", data: `"00010203-0405-0607-0809-0A0B0C0D0E0F"`, want: seqPID},
		{name: "surrounding whitespace", data: " \"" + seqString + "\"\n", want: seqPID},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := priorPID
			if err := json.Unmarshal([]byte(tc.data), &got); err != nil {
				t.Fatalf("could not unmarshal pid: %v", err)
			}

			if got != tc.want {
				t.Errorf("unexpected pid: want %s, got %s", tc.want, got)
			}

			type message struct {
				Value   PID   `json:"value"`
				Pointer *PID  `json:"pointer"`
				List    []PID `json:"list"`
			}

			data := fmt.Sprintf(`{"value":%[1]s,"pointer":%[1]s,"list":[%[1]s,%[1]s]}`, tc.data)

			var msg message
			if err := json.Unmarshal([]byte(data), &msg); err != nil {
				t.Fatalf("could not unmarshal message: %v", err)
			}

			if msg.Value != tc.want {
				t.Errorf("unexpected value: want %s, got %s", tc.want, msg.Value)
			}

			if msg.Pointer == nil || *msg.Pointer != tc.want {
				t.Errorf("unexpected pointer: want %s, got %v", tc.want, msg.Pointer)
			}

			if !slices.Equal(msg.List, []PID{tc.want, tc.want}) {
				t.Errorf("unexpected list: want %s, got %s", []PID{tc.want, tc.want}, msg.List)
			}
		})
	}
}

func TestUnmarshalJSONNull(t *testing.T) {
	// By convention a JSON null is a no-op: it is not an error, and it must leave
	// the PID as it is rather than resetting it to none.
	t.Run("UnmarshalJSON", func(t *testing.T) {
		got := priorPID
		if err := got.UnmarshalJSON([]byte("null")); err != nil {
			t.Fatalf("could not unmarshal null: %v", err)
		}

		if got != priorPID {
			t.Errorf("pid was modified: want %s, got %s", priorPID, got)
		}
	})

	t.Run("json.Unmarshal", func(t *testing.T) {
		got := priorPID
		if err := json.Unmarshal([]byte("null"), &got); err != nil {
			t.Fatalf("could not unmarshal null: %v", err)
		}

		if got != priorPID {
			t.Errorf("pid was modified: want %s, got %s", priorPID, got)
		}
	})

	t.Run("fields", func(t *testing.T) {
		resetEncoding(t)

		type message struct {
			Null    PID   `json:"null"`
			Value   PID   `json:"value"`
			Missing PID   `json:"missing"`
			List    []PID `json:"list"`
		}

		// A null must not stop the fields and elements around it from decoding.
		data := `{"null":null,"value":"` + seqString + `","list":[null,"` + maxString + `"]}`

		got := message{Null: priorPID, Value: priorPID, Missing: priorPID}
		if err := json.Unmarshal([]byte(data), &got); err != nil {
			t.Fatalf("could not unmarshal message: %v", err)
		}

		if got.Null != priorPID {
			t.Errorf("null field was modified: want %s, got %s", priorPID, got.Null)
		}

		if got.Value != seqPID {
			t.Errorf("unexpected value: want %s, got %s", seqPID, got.Value)
		}

		if got.Missing != priorPID {
			t.Errorf("missing field was modified: want %s, got %s", priorPID, got.Missing)
		}

		if want := []PID{None, maxPID}; !slices.Equal(got.List, want) {
			t.Errorf("unexpected list: want %s, got %s", want, got.List)
		}
	})
}

func TestUnmarshalJSONError(t *testing.T) {
	resetEncoding(t)

	tests := []struct {
		name string
		data string
	}{
		{name: "not hexadecimal", data: `"g0010203-0405-0607-0809-0a0b0c0d0e0f"`},
		{name: "one digit too short", data: `"00010203-0405-0607-0809-0a0b0c0d0e0"`},
		{name: "one digit too long", data: `"00010203-0405-0607-0809-0a0b0c0d0e0f0"`},
		{name: "misplaced hyphens", data: `"0001-02030405-0607-0809-0a0b0c0d0e0f"`},
		{name: "ipv4 address", data: `"192.168.1.10"`},
		{name: "ipv6 address", data: `"2001:db8::1"`},
		{name: "number", data: `42`},
		{name: "boolean", data: `true`},
		{name: "object", data: `{"pid":"` + seqString + `"}`},
		{name: "array of strings", data: `["` + seqString + `"]`},
		{name: "array of bytes", data: `[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]`},
		{name: "unterminated string", data: `"` + seqString},
		{name: "no input", data: ``},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// Both through the json package and when the method is called directly.
			decoders := []struct {
				name   string
				decode func(*PID) error
			}{
				{name: "json.Unmarshal", decode: func(p *PID) error { return json.Unmarshal([]byte(tc.data), p) }},
				{name: "UnmarshalJSON", decode: func(p *PID) error { return p.UnmarshalJSON([]byte(tc.data)) }},
			}

			for _, dc := range decoders {
				t.Run(dc.name, func(t *testing.T) {
					got := priorPID
					if err := dc.decode(&got); err == nil {
						t.Fatalf("expected an error, got pid %s", got)
					}

					// A PID that could not be decoded must not be modified.
					if got != priorPID {
						t.Errorf("pid was modified: want %s, got %s", priorPID, got)
					}
				})
			}
		})
	}
}

func TestFromUUID(t *testing.T) {
	resetEncoding(t)

	tests := []struct {
		name string
		uuid uuid.UUID
		want PID
	}{
		{name: "nil uuid is none", uuid: uuid.Nil(), want: None},
		{name: "max uuid", uuid: uuid.Max(), want: maxPID},
		{name: "sequential bytes", uuid: uuid.MustParse(seqString), want: seqPID},
		{
			name: "version 1",
			uuid: uuid.MustParse("f81d4fae-7dec-11d0-a765-00a0c91e6bf6"),
			want: PID{0xf8, 0x1d, 0x4f, 0xae, 0x7d, 0xec, 0x11, 0xd0, 0xa7, 0x65, 0x00, 0xa0, 0xc9, 0x1e, 0x6b, 0xf6},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := FromUUID(tc.uuid)
			if got != tc.want {
				t.Errorf("unexpected pid: want %s, got %s", tc.want, got)
			}

			// The PID must be displayed as the UUID that it was made from.
			if got.String() != tc.uuid.String() {
				t.Errorf("unexpected string: want %s, got %s", tc.uuid, got)
			}
		})
	}

	// Generated UUIDs must keep every one of their bytes, so that the uniqueness
	// and the sort order of the UUIDs carry over to the PIDs made from them.
	generators := []struct {
		name string
		new  func() uuid.UUID
	}{
		{name: "version 4", new: uuid.NewV4},
		{name: "version 7", new: uuid.NewV7},
	}

	for _, tc := range generators {
		t.Run(tc.name, func(t *testing.T) {
			a, b := tc.new(), tc.new()
			pa, pb := FromUUID(a), FromUUID(b)

			if uuid.UUID(pa) != a || uuid.UUID(pb) != b {
				t.Errorf("uuid was not preserved: want %s and %s, got %s and %s", a, b, pa, pb)
			}

			if IsZero(pa) || IsZero(pb) {
				t.Errorf("generated uuid is none: %s and %s", pa, pb)
			}

			if got, want := pa.Compare(pb), a.Compare(b); got != want {
				t.Errorf("unexpected comparison of %s to %s: want %d, got %d", pa, pb, want, got)
			}
		})
	}
}

func TestFromIP(t *testing.T) {
	resetEncoding(t)

	// An IPv4 address is stored in its IPv4 mapped IPv6 form: ::ffff:192.168.1.10
	ipv4 := ipv4PID

	tests := []struct {
		name string
		ip   net.IP
		want PID
	}{
		// The same address must have the same PID whichever way it is represented.
		{name: "ipv4 as 4 bytes", ip: net.IP{192, 168, 1, 10}, want: ipv4},
		{name: "ipv4 as 16 bytes", ip: net.IPv4(192, 168, 1, 10), want: ipv4},
		{name: "ipv4 parsed", ip: net.ParseIP("192.168.1.10"), want: ipv4},
		{name: "ipv4 parsed as 4 bytes", ip: net.ParseIP("192.168.1.10").To4(), want: ipv4},
		{name: "ipv4 mapped ipv6 parsed", ip: net.ParseIP("::ffff:192.168.1.10"), want: ipv4},
		{name: "ipv4 loopback", ip: net.IP{127, 0, 0, 1}, want: PID{10: 0xff, 11: 0xff, 12: 127, 15: 1}},
		{name: "ipv4 broadcast", ip: net.IPv4bcast.To4(), want: PID{10: 0xff, 11: 0xff, 12: 255, 13: 255, 14: 255, 15: 255}},
		// The mapped prefix keeps the unspecified IPv4 address distinct from none.
		{name: "ipv4 unspecified", ip: net.IP{0, 0, 0, 0}, want: PID{10: 0xff, 11: 0xff}},
		{
			name: "ipv6",
			ip:   net.ParseIP("2001:db8::1"),
			want: PID{0x20, 0x01, 0x0d, 0xb8, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01},
		},
		{
			name: "ipv6 with every byte set",
			ip:   net.ParseIP("2001:db8:85a3:8d3:1319:8a2e:370:7348"),
			want: PID{0x20, 0x01, 0x0d, 0xb8, 0x85, 0xa3, 0x08, 0xd3, 0x13, 0x19, 0x8a, 0x2e, 0x03, 0x70, 0x73, 0x48},
		},
		{name: "ipv6 loopback", ip: net.IPv6loopback, want: PID{15: 1}},
		{name: "ipv6 max", ip: net.IP(bytes.Repeat([]byte{0xff}, 16)), want: maxPID},
		// The unspecified IPv6 address is all zeros, so it cannot be told from none.
		{name: "ipv6 unspecified is none", ip: net.IPv6unspecified, want: None},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ip := slices.Clone(tc.ip)

			got, err := FromIP(ip)
			if err != nil {
				t.Fatalf("could not make pid from address: %v", err)
			}

			if got != tc.want {
				t.Fatalf("unexpected pid: want %s, got %s", tc.want, got)
			}

			// The address must be recoverable from the PID.
			if !net.IP(got[:]).Equal(tc.ip) {
				t.Errorf("unexpected address: want %s, got %s", tc.ip, net.IP(got[:]))
			}

			// Making a PID must not modify the address that it is made from, which is
			// a comparison of the bytes and not of the addresses that they represent.
			if !slices.Equal(ip, tc.ip) {
				t.Errorf("address was modified: want %x, got %x", []byte(tc.ip), []byte(ip))
			}

			// The PID must be a copy: writing to the address must not change it.
			for i := range ip {
				ip[i] ^= 0xff
			}

			if got != tc.want {
				t.Errorf("pid aliases the address: want %s, got %s", tc.want, got)
			}
		})
	}
}

func TestFromIPInvalid(t *testing.T) {
	tests := []struct {
		name string
		ip   net.IP
	}{
		{name: "nil", ip: nil},
		{name: "unparsable address", ip: net.ParseIP("not an address")},
		{name: "empty", ip: net.IP{}},
		{name: "one byte", ip: net.IP{0x01}},
		{name: "one byte longer than ipv4", ip: net.IP{192, 168, 1, 10, 0}},
		{name: "uint64", ip: make(net.IP, 8)},
		{name: "one byte shorter than ipv6", ip: make(net.IP, 15)},
		{name: "one byte longer than ipv6", ip: make(net.IP, 17)},
		{name: "two addresses", ip: make(net.IP, 32)},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// An address that is not valid must be returned as an error rather than a
			// panic, and must not be truncated or padded into a PID.
			got, err := FromIP(tc.ip)
			if !errors.Is(err, ErrInvalidIP) {
				t.Fatalf("unexpected error: want %v, got %v", ErrInvalidIP, err)
			}

			if got != (PID{}) {
				t.Errorf("expected the zero pid on error, got %s", got)
			}
		})
	}
}

func TestFromUint64(t *testing.T) {
	resetEncoding(t)

	// The number is stored big endian in the first 8 bytes of the PID.
	tests := []struct {
		name string
		n    uint64
		want PID
	}{
		{name: "zero is none", n: 0, want: None},
		{name: "one", n: 1, want: PID{7: 0x01}},
		{name: "one byte", n: 0xff, want: PID{7: 0xff}},
		{name: "two bytes", n: 0x0100, want: PID{6: 0x01}},
		{name: "high bit of int64", n: 1 << 63, want: PID{0: 0x80}},
		{name: "every byte different", n: 0x0102030405060708, want: PID{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08}},
		{name: "max", n: math.MaxUint64, want: PID{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := FromUint64(tc.n); got != tc.want {
				t.Errorf("unexpected pid: want %s, got %s", tc.want, got)
			}
		})
	}
}

func TestFromUint64Order(t *testing.T) {
	resetEncoding(t)

	// Sequential numbers must make PIDs that sort in the order of the numbers, and
	// different numbers must make different PIDs.
	numbers := []uint64{
		0, 1, 2, 0xff, 0x0100, 0x0101, 0xffff, 0x010000,
		math.MaxUint32, math.MaxUint32 + 1,
		math.MaxInt64, math.MaxInt64 + 1,
		math.MaxUint64 - 1, math.MaxUint64,
	}

	for i, a := range numbers {
		for j, b := range numbers {
			want := 0
			switch {
			case i < j:
				want = -1
			case i > j:
				want = 1
			}

			if got := FromUint64(a).Compare(FromUint64(b)); got != want {
				t.Errorf("unexpected comparison of %d to %d: want %d, got %d", a, b, want, got)
			}
		}
	}
}

func TestRoundTrip(t *testing.T) {
	// The strings are those of the default encoding; see TestRoundTripEncodings.
	resetEncoding(t)

	for _, tc := range roundTripPIDs {
		t.Run(tc.name, func(t *testing.T) {
			t.Run("binary", func(t *testing.T) {
				data, err := tc.pid.MarshalBinary()
				if err != nil {
					t.Fatalf("could not marshal pid: %v", err)
				}

				got := priorPID
				if err := got.UnmarshalBinary(data); err != nil {
					t.Fatalf("could not unmarshal pid: %v", err)
				}

				if got != tc.pid {
					t.Errorf("unexpected pid: want %s, got %s", tc.pid, got)
				}
			})

			t.Run("stream", func(t *testing.T) {
				var buf bytes.Buffer

				written, err := tc.pid.WriteTo(&buf)
				if err != nil {
					t.Fatalf("could not write pid: %v", err)
				}

				got := priorPID

				read, err := got.ReadFrom(&buf)
				if err != nil {
					t.Fatalf("could not read pid: %v", err)
				}

				if read != written {
					t.Errorf("wrote %d bytes but read %d bytes", written, read)
				}

				if buf.Len() != 0 {
					t.Errorf("expected all of the bytes to be read, %d remain", buf.Len())
				}

				if got != tc.pid {
					t.Errorf("unexpected pid: want %s, got %s", tc.pid, got)
				}
			})

			// The two binary encodings are the same bytes, so that a PID written by
			// one can be decoded by the other.
			t.Run("binary to stream", func(t *testing.T) {
				data, err := tc.pid.MarshalBinary()
				if err != nil {
					t.Fatalf("could not marshal pid: %v", err)
				}

				got := priorPID
				if _, err := got.ReadFrom(bytes.NewReader(data)); err != nil {
					t.Fatalf("could not read pid: %v", err)
				}

				if got != tc.pid {
					t.Errorf("unexpected pid: want %s, got %s", tc.pid, got)
				}
			})

			t.Run("json", func(t *testing.T) {
				data, err := json.Marshal(tc.pid)
				if err != nil {
					t.Fatalf("could not marshal pid: %v", err)
				}

				got := priorPID
				if err := json.Unmarshal(data, &got); err != nil {
					t.Fatalf("could not unmarshal pid: %v", err)
				}

				if got != tc.pid {
					t.Errorf("unexpected pid: want %s, got %s", tc.pid, got)
				}
			})

			t.Run("string", func(t *testing.T) {
				uu, err := uuid.Parse(tc.pid.String())
				if err != nil {
					t.Fatalf("could not parse the string of the pid: %v", err)
				}

				if got := FromUUID(uu); got != tc.pid {
					t.Errorf("unexpected pid: want %s, got %s", tc.pid, got)
				}
			})
		})
	}
}

func TestMarshalBinaryTo(t *testing.T) {
	tests := []struct {
		name    string
		buf     []byte
		wantErr error
	}{
		{name: "exact length", buf: make([]byte, 16)},
		{name: "one byte longer", buf: make([]byte, 17)},
		{name: "room for two pids", buf: make([]byte, 32)},
		{name: "nil", buf: nil, wantErr: io.ErrShortBuffer},
		{name: "empty", buf: []byte{}, wantErr: io.ErrShortBuffer},
		{name: "one byte", buf: make([]byte, 1), wantErr: io.ErrShortBuffer},
		{name: "one byte too short", buf: make([]byte, 15), wantErr: io.ErrShortBuffer},
		// Only the length matters, not the capacity of the buffer.
		{name: "too short with capacity for a pid", buf: make([]byte, 15, 16), wantErr: io.ErrShortBuffer},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// The buffer is filled so that the bytes that were written can be told
			// from those that were not, including those of its spare capacity.
			buf := tc.buf[:cap(tc.buf)]
			for i := range buf {
				buf[i] = 0xaa
			}

			want := bytes.Clone(buf)
			wantN := 0
			if tc.wantErr == nil {
				wantN = copy(want, seqPID[:])
			}

			n, err := seqPID.MarshalBinaryTo(tc.buf)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("unexpected error: want %v, got %v", tc.wantErr, err)
			}

			if n != wantN {
				t.Errorf("unexpected number of bytes written: want %d, got %d", wantN, n)
			}

			// The PID is written to the start of the buffer and nothing after it is
			// modified; a buffer that is too short is not modified at all.
			if !bytes.Equal(buf, want) {
				t.Errorf("unexpected buffer:\nwant %x\ngot  %x", want, buf)
			}
		})
	}

	// The bytes are those of MarshalBinary, so that either can be decoded.
	for _, tc := range roundTripPIDs {
		t.Run(tc.name, func(t *testing.T) {
			want, err := tc.pid.MarshalBinary()
			if err != nil {
				t.Fatalf("could not marshal pid: %v", err)
			}

			got := make([]byte, 16)
			if _, err := tc.pid.MarshalBinaryTo(got); err != nil {
				t.Fatalf("could not marshal pid to the buffer: %v", err)
			}

			if !bytes.Equal(got, want) {
				t.Errorf("unexpected bytes:\nwant %x\ngot  %x", want, got)
			}
		})
	}
}

// A writer that accepts at most limit bytes of a write without returning an error,
// which is not allowed of an io.Writer.
type shortWriter struct {
	limit int
}

func (w shortWriter) Write(p []byte) (int, error) {
	return min(len(p), w.limit), nil
}

func TestWriteToShortWrite(t *testing.T) {
	for _, limit := range []int{0, 1, 8, 15} {
		t.Run(fmt.Sprintf("after %d bytes", limit), func(t *testing.T) {
			// A PID that was not written in full must be an error even if the writer
			// did not return one, along with the number of bytes that were written.
			n, err := seqPID.WriteTo(shortWriter{limit: limit})
			if !errors.Is(err, io.ErrShortWrite) {
				t.Fatalf("unexpected error: want %v, got %v", io.ErrShortWrite, err)
			}

			if n != int64(limit) {
				t.Errorf("unexpected number of bytes written: want %d, got %d", limit, n)
			}
		})
	}
}

func TestMarshalText(t *testing.T) {
	resetEncoding(t)

	tests := []struct {
		name string
		pid  PID
		want string
	}{
		// The zero PID is empty text and not the text of 16 zero bytes.
		{name: "zero value", pid: PID{}, want: ""},
		{name: "none", pid: None, want: ""},
		{name: "sequential bytes", pid: seqPID, want: seqString},
		{name: "max value", pid: maxPID, want: maxString},
		{name: "only last byte set", pid: PID{15: 0xab}, want: "00000000-0000-0000-0000-0000000000ab"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := tc.pid.MarshalText()
			if err != nil {
				t.Fatalf("could not marshal pid: %v", err)
			}

			if string(got) != tc.want {
				t.Errorf("unexpected text: want %q, got %q", tc.want, got)
			}

			// The text is what makes a PID usable as the key of a JSON object.
			data, err := json.Marshal(map[PID]int{tc.pid: 1})
			if err != nil {
				t.Fatalf("could not marshal map: %v", err)
			}

			if want := `{"` + tc.want + `":1}`; string(data) != want {
				t.Errorf("unexpected json of map: want %s, got %s", want, data)
			}

			var keys map[PID]int
			if err := json.Unmarshal(data, &keys); err != nil {
				t.Fatalf("could not unmarshal map: %v", err)
			}

			if len(keys) != 1 || keys[tc.pid] != 1 {
				t.Errorf("unexpected map: want %v, got %v", map[PID]int{tc.pid: 1}, keys)
			}
		})
	}
}

func TestUnmarshalText(t *testing.T) {
	resetEncoding(t)

	tests := []struct {
		name string
		data []byte
		want PID
	}{
		// The zero PID is decoded from the empty text that it is encoded as, and from
		// the text of 16 zero bytes.
		{name: "nil", data: nil, want: None},
		{name: "empty", data: []byte{}, want: None},
		{name: "zero value", data: []byte(zeroString), want: None},
		{name: "sequential bytes", data: []byte(seqString), want: seqPID},
		{name: "max value", data: []byte(maxString), want: maxPID},
		{name: "upper case", data: []byte("00010203-0405-0607-0809-0A0B0C0D0E0F"), want: seqPID},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			data := bytes.Clone(tc.data)
			got := priorPID

			if err := got.UnmarshalText(data); err != nil {
				t.Fatalf("could not unmarshal pid: %v", err)
			}

			if got != tc.want {
				t.Errorf("unexpected pid: want %s, got %s", tc.want, got)
			}

			// Decoding must not modify the text that it decodes.
			if !bytes.Equal(data, tc.data) {
				t.Errorf("text was modified: want %q, got %q", tc.data, data)
			}
		})
	}
}

func TestUnmarshalTextError(t *testing.T) {
	resetEncoding(t)

	tests := []struct {
		name string
		data string
	}{
		{name: "not hexadecimal", data: "g0010203-0405-0607-0809-0a0b0c0d0e0f"},
		{name: "one digit too short", data: "00010203-0405-0607-0809-0a0b0c0d0e0"},
		{name: "one digit too long", data: "00010203-0405-0607-0809-0a0b0c0d0e0f0"},
		{name: "ipv4 address", data: "192.168.1.10"},
		{name: "number", data: "42"},
		// Text is not JSON, so it is not quoted and null is not a no-op. Only text
		// that is empty is the zero PID, not text that is blank.
		{name: "quoted", data: `"` + seqString + `"`},
		{name: "null", data: "null"},
		{name: "blank", data: " "},
		{name: "leading whitespace", data: " " + seqString},
		{name: "trailing whitespace", data: seqString + "\n"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := priorPID
			if err := got.UnmarshalText([]byte(tc.data)); err == nil {
				t.Fatalf("expected an error, got pid %s", got)
			}

			// A PID that could not be decoded must not be modified.
			if got != priorPID {
				t.Errorf("pid was modified: want %s, got %s", priorPID, got)
			}
		})
	}
}

func TestMarshalJSONOmitZero(t *testing.T) {
	resetEncoding(t)

	// The zero PID is omitted by the omitzero option, which uses the IsZero method.
	type message struct {
		Leader PID `json:"leader,omitzero"`
	}

	tests := []struct {
		name string
		pid  PID
		want string
	}{
		{name: "zero value", pid: PID{}, want: `{}`},
		{name: "none", pid: None, want: `{}`},
		{name: "sequential bytes", pid: seqPID, want: `{"leader":"` + seqString + `"}`},
		{name: "only last byte set", pid: PID{15: 0xab}, want: `{"leader":"00000000-0000-0000-0000-0000000000ab"}`},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			data, err := json.Marshal(message{Leader: tc.pid})
			if err != nil {
				t.Fatalf("could not marshal message: %v", err)
			}

			if string(data) != tc.want {
				t.Errorf("unexpected json: want %s, got %s", tc.want, data)
			}
		})
	}
}

func TestParse(t *testing.T) {
	tests := []struct {
		name string
		v    any
		want PID
	}{
		// A string is decoded in the string encoding, which is UUID by default.
		{name: "string", v: seqString, want: seqPID},
		{name: "empty string is none", v: "", want: None},
		{name: "bytes", v: seqPID[:], want: seqPID},
		{name: "zero bytes are none", v: make([]byte, 16), want: None},
		{name: "ipv4 as 4 bytes", v: net.IP{192, 168, 1, 10}, want: ipv4PID},
		{name: "ipv4 as 16 bytes", v: net.IPv4(192, 168, 1, 10), want: ipv4PID},
		{name: "ipv6", v: net.ParseIP("2001:db8::1"), want: ipv6PID},
		{name: "uint64", v: uint64(42), want: numPID},
		{name: "zero uint64 is none", v: uint64(0), want: None},
		{name: "uuid", v: uuid.MustParse("f81d4fae-7dec-11d0-a765-00a0c91e6bf6"), want: uuidPID},
		{name: "nil uuid is none", v: uuid.Nil(), want: None},
		{name: "ulid", v: ulid.ULID(seqPID), want: seqPID},
		{name: "zero ulid is none", v: ulid.Zero, want: None},
		{name: "pid", v: seqPID, want: seqPID},
		{name: "none", v: None, want: None},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			resetEncoding(t)

			got, err := Parse(tc.v)
			if err != nil {
				t.Fatalf("could not parse pid: %v", err)
			}

			if got != tc.want {
				t.Errorf("unexpected pid: want %x, got %x", tc.want[:], got[:])
			}
		})
	}
}

func TestParseError(t *testing.T) {
	tests := []struct {
		name string
		v    any
		// Any error is expected if nil: the string decoders return their own errors.
		wantErr error
	}{
		// Only the types that have a constructor are parsed: a value is not converted
		// to one of them, as it would have to be guessed which one was meant.
		{name: "nil", v: nil, wantErr: ErrInvalidType},
		{name: "int", v: 42, wantErr: ErrInvalidType},
		{name: "int64", v: int64(42), wantErr: ErrInvalidType},
		{name: "uint32", v: uint32(42), wantErr: ErrInvalidType},
		{name: "float64", v: 42.0, wantErr: ErrInvalidType},
		{name: "array of bytes", v: [16]byte(seqPID), wantErr: ErrInvalidType},
		{name: "pointer to pid", v: &seqPID, wantErr: ErrInvalidType},
		{name: "pointer to string", v: new(string), wantErr: ErrInvalidType},
		{name: "stringer", v: net.IPv4Mask(255, 255, 255, 0), wantErr: ErrInvalidType},
		{name: "nil bytes", v: []byte(nil), wantErr: ErrLength},
		{name: "empty bytes", v: []byte{}, wantErr: ErrLength},
		{name: "one byte too short", v: make([]byte, 15), wantErr: ErrLength},
		{name: "one byte too long", v: make([]byte, 17), wantErr: ErrLength},
		{name: "nil ip", v: net.IP(nil), wantErr: ErrInvalidIP},
		{name: "ip of invalid length", v: net.IP{192, 168, 1}, wantErr: ErrInvalidIP},
		{name: "string that is not a pid", v: "not a pid"},
		{name: "string of another encoding", v: "192.168.1.10"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			resetEncoding(t)

			got, err := Parse(tc.v)
			if err == nil {
				t.Fatalf("expected an error, got pid %s", got)
			}

			if tc.wantErr != nil && !errors.Is(err, tc.wantErr) {
				t.Errorf("unexpected error: want %v, got %v", tc.wantErr, err)
			}

			if got != (PID{}) {
				t.Errorf("expected the zero pid on error, got %s", got)
			}
		})
	}

	t.Run("names the type", func(t *testing.T) {
		// The error must name the type that could not be parsed.
		_, err := Parse(int64(42))
		if err == nil || !strings.Contains(err.Error(), "int64") {
			t.Errorf("expected the error to name the type int64, got %v", err)
		}
	})
}

func TestFromULID(t *testing.T) {
	resetEncoding(t)

	tests := []struct {
		name string
		ulid ulid.ULID
		want PID
	}{
		{name: "zero ulid is none", ulid: ulid.Zero, want: None},
		{name: "max ulid", ulid: ulid.MustParse("7ZZZZZZZZZZZZZZZZZZZZZZZZZ"), want: maxPID},
		{name: "sequential bytes", ulid: ulid.MustParse("00041061050R3GG28A1C60T3GF"), want: seqPID},
		{
			name: "timestamp and entropy",
			ulid: ulid.MustParse("01ARZ3NDEKTSV4RRFFQ69G5FAV"),
			want: PID{0x01, 0x56, 0x3e, 0x3a, 0xb5, 0xd3, 0xd6, 0x76, 0x4c, 0x61, 0xef, 0xb9, 0x93, 0x02, 0xbd, 0x5b},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := FromULID(tc.ulid)
			if got != tc.want {
				t.Errorf("unexpected pid: want %x, got %x", tc.want[:], got[:])
			}

			// The PID must be displayed as the ULID that it was made from.
			if got.String() != tc.ulid.String() {
				t.Errorf("unexpected string: want %s, got %s", tc.ulid, got)
			}
		})
	}

	t.Run("generated", func(t *testing.T) {
		// Generated ULIDs must keep every one of their bytes, so that the uniqueness
		// and the sort order of the ULIDs carry over to the PIDs made from them.
		a, b := ulid.Make(), ulid.Make()
		pa, pb := FromULID(a), FromULID(b)

		if ulid.ULID(pa) != a || ulid.ULID(pb) != b {
			t.Errorf("ulid was not preserved: want %s and %s, got %s and %s", a, b, pa, pb)
		}

		if IsZero(pa) || IsZero(pb) {
			t.Errorf("generated ulid is none: %s and %s", pa, pb)
		}

		if got, want := pa.Compare(pb), a.Compare(b); got != want {
			t.Errorf("unexpected comparison of %s to %s: want %d, got %d", pa, pb, want, got)
		}
	})
}

func TestFromBytes(t *testing.T) {
	resetEncoding(t)

	tests := []struct {
		name string
		b    []byte
		want PID
	}{
		{name: "zero bytes are none", b: make([]byte, 16), want: None},
		{name: "sequential bytes", b: []byte{0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f}, want: seqPID},
		{name: "max value", b: bytes.Repeat([]byte{0xff}, 16), want: maxPID},
		// Only the length matters, not the capacity of the slice.
		{name: "with spare capacity", b: make([]byte, 16, 32), want: None},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			b := bytes.Clone(tc.b)

			got, err := FromBytes(b)
			if err != nil {
				t.Fatalf("could not make pid from bytes: %v", err)
			}

			if got != tc.want {
				t.Fatalf("unexpected pid: want %x, got %x", tc.want[:], got[:])
			}

			// Making a PID must not modify the bytes that it is made from.
			if !bytes.Equal(b, tc.b) {
				t.Errorf("bytes were modified:\nwant %x\ngot  %x", tc.b, b)
			}

			// The PID must be a copy: writing to the bytes must not change it.
			for i := range b {
				b[i] ^= 0xff
			}

			if got != tc.want {
				t.Errorf("pid aliases the bytes: want %x, got %x", tc.want[:], got[:])
			}
		})
	}
}

func TestFromBytesLength(t *testing.T) {
	resetEncoding(t)

	tests := []struct {
		name string
		b    []byte
	}{
		{name: "nil", b: nil},
		{name: "empty", b: []byte{}},
		{name: "one byte", b: []byte{0x01}},
		{name: "ipv4 address", b: []byte{192, 168, 1, 10}},
		{name: "uint64", b: []byte{0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x2a}},
		{name: "one byte too short", b: bytes.Repeat([]byte{0xab}, 15)},
		{name: "one byte too long", b: bytes.Repeat([]byte{0xab}, 17)},
		{name: "two pids", b: bytes.Repeat([]byte{0xab}, 32)},
		// Only the length matters, not the capacity of the slice.
		{name: "too short with capacity for a pid", b: make([]byte, 15, 16)},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// Bytes of the wrong length must be an error: they must not be truncated
			// or padded into a PID, nor returned as none without an error.
			got, err := FromBytes(tc.b)
			if !errors.Is(err, ErrLength) {
				t.Fatalf("unexpected error: want %v, got %v", ErrLength, err)
			}

			if got != (PID{}) {
				t.Errorf("expected the zero pid on error, got %x", got[:])
			}
		})
	}
}

//============================================================================
// String encodings
//============================================================================

// The strings of numPID in each of the string encodings. They are all different, so
// the encoding that is in use can be told from the string of the PID.
const (
	numUUID   = "00000000-0000-002a-0000-000000000000"
	numULID   = "000000000000N0000000000000"
	numBytes  = "AAAAAAAAACoAAAAAAAAAAA=="
	numIP     = "0:0:0:2a::"
	numUint64 = "42"
)

// A PID and its string in each of the string encodings.
type encodedPID struct {
	name   string
	pid    PID
	uuid   string
	ulid   string
	bytes  string
	ip     string
	uint64 string
}

var numEncoded = encodedPID{name: "uint64", pid: numPID, uuid: numUUID, ulid: numULID, bytes: numBytes, ip: numIP, uint64: numUint64}

var encodedPIDs = []encodedPID{
	{
		name:   "zero value",
		pid:    PID{},
		uuid:   zeroString,
		ulid:   "00000000000000000000000000",
		bytes:  "AAAAAAAAAAAAAAAAAAAAAA==",
		ip:     "::",
		uint64: "0",
	},
	{
		name:   "sequential bytes",
		pid:    seqPID,
		uuid:   seqString,
		ulid:   "00041061050R3GG28A1C60T3GF",
		bytes:  "AAECAwQFBgcICQoLDA0ODw==",
		ip:     "1:203:405:607:809:a0b:c0d:e0f",
		uint64: "283686952306183",
	},
	{
		name:   "max value",
		pid:    maxPID,
		uuid:   maxString,
		ulid:   "7ZZZZZZZZZZZZZZZZZZZZZZZZZ",
		bytes:  "/////////////////////w==",
		ip:     "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff",
		uint64: "18446744073709551615",
	},
	{
		name:   "only first byte set",
		pid:    PID{0: 0xab},
		uuid:   "ab000000-0000-0000-0000-000000000000",
		ulid:   "5B000000000000000000000000",
		bytes:  "qwAAAAAAAAAAAAAAAAAAAA==",
		ip:     "ab00::",
		uint64: "12321848580485677056",
	},
	{
		name:   "only last byte set",
		pid:    PID{15: 0xab},
		uuid:   "00000000-0000-0000-0000-0000000000ab",
		ulid:   "0000000000000000000000005B",
		bytes:  "AAAAAAAAAAAAAAAAAAAAqw==",
		ip:     "::ab",
		uint64: "0",
	},
	{
		name:   "uuid",
		pid:    uuidPID,
		uuid:   "f81d4fae-7dec-11d0-a765-00a0c91e6bf6",
		ulid:   "7R3N7TWZFC278AES80M34HWTZP",
		bytes:  "+B1Prn3sEdCnZQCgyR5r9g==",
		ip:     "f81d:4fae:7dec:11d0:a765:a0:c91e:6bf6",
		uint64: "17878533706586264016",
	},
	{
		// An IPv4 mapped IPv6 address is displayed as the IPv4 address.
		name:   "ipv4 address",
		pid:    ipv4PID,
		uuid:   "00000000-0000-0000-0000-ffffc0a8010a",
		ulid:   "00000000000000007ZZZ0AG08A",
		bytes:  "AAAAAAAAAAAAAP//wKgBCg==",
		ip:     "192.168.1.10",
		uint64: "0",
	},
	{
		name:   "ipv6 address",
		pid:    ipv6PID,
		uuid:   "20010db8-0000-0000-0000-000000000001",
		ulid:   "10046VG0000000000000000001",
		bytes:  "IAENuAAAAAAAAAAAAAAAAQ==",
		ip:     "2001:db8::1",
		uint64: "2306139568115548160",
	},
	numEncoded,
}

// A string encoding that is provided by the package.
type strEncoding struct {
	name    string
	set     func()
	encoder StrEncoder
	decoder StrDecoder

	// The string of a PID in this encoding.
	str func(encodedPID) string

	// The number of bytes of a PID that are in its string. This is all 16 of them
	// except in the uint64 encoding, which is only of the number in the first 8.
	size int
}

// The PID that is decoded from the string of pid in this encoding.
func (e strEncoding) decoded(pid PID) PID {
	clear(pid[e.size:])
	return pid
}

var strEncodings = []strEncoding{
	{
		name:    "uuid",
		set:     SetUUIDEncoding,
		encoder: UUIDStrEncoder,
		decoder: UUIDStrDecoder,
		str:     func(p encodedPID) string { return p.uuid },
		size:    16,
	},
	{
		name:    "ulid",
		set:     SetULIDEncoding,
		encoder: ULIDStrEncoder,
		decoder: ULIDStrDecoder,
		str:     func(p encodedPID) string { return p.ulid },
		size:    16,
	},
	{
		name:    "bytes",
		set:     SetBytesEncoding,
		encoder: BytesStrEncoder,
		decoder: BytesStrDecoder,
		str:     func(p encodedPID) string { return p.bytes },
		size:    16,
	},
	{
		name:    "ip",
		set:     SetIPEncoding,
		encoder: IPStrEncoder,
		decoder: IPStrDecoder,
		str:     func(p encodedPID) string { return p.ip },
		size:    16,
	},
	{
		name:    "uint64",
		set:     SetUint64Encoding,
		encoder: Uint64StrEncoder,
		decoder: Uint64StrDecoder,
		str:     func(p encodedPID) string { return p.uint64 },
		size:    8,
	},
}

// Calls every one of the From* constructors, each of which selects the string
// encoding of its type unless an encoding has already been selected.
func callConstructors(t *testing.T) {
	t.Helper()

	FromUUID(uuid.Max())
	FromULID(ulid.ULID(maxPID))
	FromUint64(7)

	if _, err := FromBytes(maxPID[:]); err != nil {
		t.Fatalf("could not make pid from bytes: %v", err)
	}

	if _, err := FromIP(net.IP{192, 168, 1, 10}); err != nil {
		t.Fatalf("could not make pid from address: %v", err)
	}
}

func TestStrEncodings(t *testing.T) {
	for _, enc := range strEncodings {
		t.Run(enc.name, func(t *testing.T) {
			for _, tc := range encodedPIDs {
				t.Run(tc.name, func(t *testing.T) {
					want := enc.str(tc)
					wantPID := enc.decoded(tc.pid)

					if got := enc.encoder(tc.pid); got != want {
						t.Errorf("unexpected string from the encoder: want %s, got %s", want, got)
					}

					got, err := enc.decoder(want)
					if err != nil {
						t.Fatalf("could not decode %s: %v", want, err)
					}

					if got != wantPID {
						t.Errorf("unexpected pid from the decoder: want %x, got %x", wantPID[:], got[:])
					}

					// Once the encoding is set it must be used for every string of a
					// PID, other than for the zero PID, which is always empty text.
					resetEncoding(t)
					enc.set()

					wantText := want
					if tc.pid.IsZero() {
						wantText = ""
					}

					if got := tc.pid.String(); got != want {
						t.Errorf("unexpected string: want %s, got %s", want, got)
					}

					if got := fmt.Sprintf("%s %v", tc.pid, tc.pid); got != want+" "+want {
						t.Errorf("unexpected formatting: want %s %s, got %s", want, want, got)
					}

					text, err := tc.pid.MarshalText()
					if err != nil {
						t.Fatalf("could not marshal text: %v", err)
					}

					if string(text) != wantText {
						t.Errorf("unexpected text: want %q, got %q", wantText, text)
					}

					data, err := json.Marshal(tc.pid)
					if err != nil {
						t.Fatalf("could not marshal json: %v", err)
					}

					if string(data) != `"`+wantText+`"` {
						t.Errorf("unexpected json: want %q, got %s", wantText, data)
					}

					// The string of the PID must decode however it is decoded, as must
					// the text of the PID if that is different.
					for _, s := range []string{want, wantText} {
						got, err := Parse(s)
						if err != nil {
							t.Fatalf("could not parse %q: %v", s, err)
						}

						if got != wantPID {
							t.Errorf("unexpected pid parsed from %q: want %x, got %x", s, wantPID[:], got[:])
						}

						got = priorPID
						if err := got.UnmarshalText([]byte(s)); err != nil {
							t.Fatalf("could not unmarshal text %q: %v", s, err)
						}

						if got != wantPID {
							t.Errorf("unexpected pid from text %q: want %x, got %x", s, wantPID[:], got[:])
						}

						got = priorPID
						if err := json.Unmarshal([]byte(`"`+s+`"`), &got); err != nil {
							t.Fatalf("could not unmarshal json %q: %v", s, err)
						}

						if got != wantPID {
							t.Errorf("unexpected pid from json %q: want %x, got %x", s, wantPID[:], got[:])
						}
					}
				})
			}
		})
	}
}

func TestStrDecoders(t *testing.T) {
	// The strings that are decoded other than those that the encoders return.
	tests := []struct {
		name    string
		decoder StrDecoder
		s       string
		want    PID
	}{
		// The empty string is none in every one of the encodings.
		{name: "uuid/empty", decoder: UUIDStrDecoder, s: "", want: None},
		{name: "ulid/empty", decoder: ULIDStrDecoder, s: "", want: None},
		{name: "bytes/empty", decoder: BytesStrDecoder, s: "", want: None},
		{name: "ip/empty", decoder: IPStrDecoder, s: "", want: None},
		{name: "uint64/empty", decoder: Uint64StrDecoder, s: "", want: None},

		{name: "uuid/upper case", decoder: UUIDStrDecoder, s: "00010203-0405-0607-0809-0A0B0C0D0E0F", want: seqPID},
		{name: "uuid/without hyphens", decoder: UUIDStrDecoder, s: "000102030405060708090a0b0c0d0e0f", want: seqPID},
		{name: "uuid/braces", decoder: UUIDStrDecoder, s: "{" + seqString + "}", want: seqPID},
		{name: "uuid/urn", decoder: UUIDStrDecoder, s: "urn:uuid:" + seqString, want: seqPID},

		{name: "ulid/lower case", decoder: ULIDStrDecoder, s: "00041061050r3gg28a1c60t3gf", want: seqPID},

		// The same address must have the same PID however it is written.
		{name: "ip/ipv4 mapped ipv6", decoder: IPStrDecoder, s: "::ffff:192.168.1.10", want: ipv4PID},
		{name: "ip/ipv4 mapped ipv6 in hexadecimal", decoder: IPStrDecoder, s: "::ffff:c0a8:10a", want: ipv4PID},
		{name: "ip/ipv6 in full", decoder: IPStrDecoder, s: "2001:0db8:0000:0000:0000:0000:0000:0001", want: ipv6PID},
		{name: "ip/ipv6 upper case", decoder: IPStrDecoder, s: "2001:DB8::1", want: ipv6PID},
		{name: "ip/ipv6 loopback", decoder: IPStrDecoder, s: "::1", want: PID{15: 1}},
		// The mapped prefix keeps the unspecified IPv4 address distinct from none.
		{name: "ip/ipv4 unspecified", decoder: IPStrDecoder, s: "0.0.0.0", want: PID{10: 0xff, 11: 0xff}},

		{name: "uint64/one", decoder: Uint64StrDecoder, s: "1", want: PID{7: 0x01}},
		{name: "uint64/leading zeros", decoder: Uint64StrDecoder, s: "0042", want: numPID},
		{name: "uint64/high bit of int64", decoder: Uint64StrDecoder, s: "9223372036854775808", want: PID{0: 0x80}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := tc.decoder(tc.s)
			if err != nil {
				t.Fatalf("could not decode %q: %v", tc.s, err)
			}

			if got != tc.want {
				t.Errorf("unexpected pid: want %x, got %x", tc.want[:], got[:])
			}
		})
	}
}

func TestStrDecodersError(t *testing.T) {
	tests := []struct {
		name    string
		decoder StrDecoder
		s       string
		// Any error is expected if nil: not all of the decoders have errors to match.
		wantErr error
	}{
		{name: "uuid/not hexadecimal", decoder: UUIDStrDecoder, s: "g0010203-0405-0607-0809-0a0b0c0d0e0f"},
		{name: "uuid/one digit too short", decoder: UUIDStrDecoder, s: "00010203-0405-0607-0809-0a0b0c0d0e0"},
		{name: "uuid/one digit too long", decoder: UUIDStrDecoder, s: "00010203-0405-0607-0809-0a0b0c0d0e0f0"},
		{name: "uuid/misplaced hyphens", decoder: UUIDStrDecoder, s: "0001-02030405-0607-0809-0a0b0c0d0e0f"},
		{name: "uuid/blank", decoder: UUIDStrDecoder, s: " "},
		{name: "uuid/ulid", decoder: UUIDStrDecoder, s: "00041061050R3GG28A1C60T3GF"},
		{name: "uuid/base64", decoder: UUIDStrDecoder, s: "AAECAwQFBgcICQoLDA0ODw=="},
		{name: "uuid/ip address", decoder: UUIDStrDecoder, s: "192.168.1.10"},
		{name: "uuid/number", decoder: UUIDStrDecoder, s: "42"},

		{name: "ulid/one character too short", decoder: ULIDStrDecoder, s: "00041061050R3GG28A1C60T3G", wantErr: ulid.ErrDataSize},
		{name: "ulid/one character too long", decoder: ULIDStrDecoder, s: "00041061050R3GG28A1C60T3GF0", wantErr: ulid.ErrDataSize},
		// A ULID is 128 bits, so the first of its characters cannot be more than 7.
		{name: "ulid/overflow", decoder: ULIDStrDecoder, s: "80000000000000000000000000", wantErr: ulid.ErrOverflow},
		// The letters I, L, O and U are not in the alphabet of a ULID. A character
		// that is not valid must be an error and must not decode to some other PID.
		{name: "ulid/letter not in alphabet", decoder: ULIDStrDecoder, s: "0000000000000000000000000U", wantErr: ulid.ErrInvalidCharacters},
		{name: "ulid/punctuation", decoder: ULIDStrDecoder, s: "00041061050R3GG28A1C60T3G!", wantErr: ulid.ErrInvalidCharacters},
		{name: "ulid/not ascii", decoder: ULIDStrDecoder, s: "00041061050R3GG28A1C60T3\u00e9", wantErr: ulid.ErrInvalidCharacters},
		{name: "ulid/blank", decoder: ULIDStrDecoder, s: " ", wantErr: ulid.ErrDataSize},
		{name: "ulid/uuid", decoder: ULIDStrDecoder, s: seqString, wantErr: ulid.ErrDataSize},
		{name: "ulid/number", decoder: ULIDStrDecoder, s: "42", wantErr: ulid.ErrDataSize},

		{name: "bytes/not base64", decoder: BytesStrDecoder, s: "!!!!"},
		{name: "bytes/without padding", decoder: BytesStrDecoder, s: "AAECAwQFBgcICQoLDA0ODw"},
		{name: "bytes/url alphabet", decoder: BytesStrDecoder, s: "_____________________w=="},
		{name: "bytes/blank", decoder: BytesStrDecoder, s: " "},
		{name: "bytes/uuid", decoder: BytesStrDecoder, s: seqString},
		// Base64 that is valid must still be of a PID: it must not be truncated or
		// padded into one, nor decoded as none without an error.
		{name: "bytes/one byte", decoder: BytesStrDecoder, s: "AQ==", wantErr: ErrLength},
		{name: "bytes/ipv4 address", decoder: BytesStrDecoder, s: "wKgBCg==", wantErr: ErrLength},
		{name: "bytes/uint64", decoder: BytesStrDecoder, s: "AAAAAAAAACo=", wantErr: ErrLength},
		{name: "bytes/one byte too short", decoder: BytesStrDecoder, s: "AAECAwQFBgcICQoLDA0O", wantErr: ErrLength},
		{name: "bytes/one byte too long", decoder: BytesStrDecoder, s: "AAECAwQFBgcICQoLDA0ODxA=", wantErr: ErrLength},

		{name: "ip/hostname", decoder: IPStrDecoder, s: "example.com", wantErr: ErrInvalidIP},
		{name: "ip/ipv4 too short", decoder: IPStrDecoder, s: "192.168.1", wantErr: ErrInvalidIP},
		{name: "ip/ipv4 too long", decoder: IPStrDecoder, s: "192.168.1.10.1", wantErr: ErrInvalidIP},
		{name: "ip/ipv4 out of range", decoder: IPStrDecoder, s: "192.168.1.256", wantErr: ErrInvalidIP},
		{name: "ip/ipv4 with port", decoder: IPStrDecoder, s: "192.168.1.10:8080", wantErr: ErrInvalidIP},
		{name: "ip/ipv4 network", decoder: IPStrDecoder, s: "192.168.1.0/24", wantErr: ErrInvalidIP},
		{name: "ip/ipv6 too long", decoder: IPStrDecoder, s: "2001:db8:0:0:0:0:0:0:1", wantErr: ErrInvalidIP},
		{name: "ip/ipv6 in brackets", decoder: IPStrDecoder, s: "[2001:db8::1]", wantErr: ErrInvalidIP},
		// A zone is not part of the 16 bytes of an address, so it cannot be stored.
		{name: "ip/ipv6 with zone", decoder: IPStrDecoder, s: "fe80::1%eth0", wantErr: ErrInvalidIP},
		{name: "ip/blank", decoder: IPStrDecoder, s: " ", wantErr: ErrInvalidIP},
		{name: "ip/uuid", decoder: IPStrDecoder, s: seqString, wantErr: ErrInvalidIP},
		{name: "ip/number", decoder: IPStrDecoder, s: "42", wantErr: ErrInvalidIP},

		{name: "uint64/negative", decoder: Uint64StrDecoder, s: "-1", wantErr: strconv.ErrSyntax},
		{name: "uint64/signed", decoder: Uint64StrDecoder, s: "+1", wantErr: strconv.ErrSyntax},
		{name: "uint64/decimal", decoder: Uint64StrDecoder, s: "4.2", wantErr: strconv.ErrSyntax},
		{name: "uint64/hexadecimal", decoder: Uint64StrDecoder, s: "0x2a", wantErr: strconv.ErrSyntax},
		{name: "uint64/separators", decoder: Uint64StrDecoder, s: "4_2", wantErr: strconv.ErrSyntax},
		{name: "uint64/blank", decoder: Uint64StrDecoder, s: " ", wantErr: strconv.ErrSyntax},
		{name: "uint64/leading whitespace", decoder: Uint64StrDecoder, s: " 42", wantErr: strconv.ErrSyntax},
		{name: "uint64/uuid", decoder: Uint64StrDecoder, s: seqString, wantErr: strconv.ErrSyntax},
		{name: "uint64/one more than max", decoder: Uint64StrDecoder, s: "18446744073709551616", wantErr: strconv.ErrRange},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := tc.decoder(tc.s)
			if err == nil {
				t.Fatalf("expected an error decoding %q, got pid %x", tc.s, got[:])
			}

			if tc.wantErr != nil && !errors.Is(err, tc.wantErr) {
				t.Errorf("unexpected error: want %v, got %v", tc.wantErr, err)
			}

			if got != (PID{}) {
				t.Errorf("expected the zero pid on error, got %x", got[:])
			}
		})
	}
}

func TestRoundTripEncodings(t *testing.T) {
	for _, enc := range strEncodings {
		t.Run(enc.name, func(t *testing.T) {
			for _, tc := range roundTripPIDs {
				t.Run(tc.name, func(t *testing.T) {
					resetEncoding(t)
					enc.set()

					// Every byte of the PID that the encoding encodes must round trip.
					want := enc.decoded(tc.pid)

					t.Run("string", func(t *testing.T) {
						got, err := Parse(tc.pid.String())
						if err != nil {
							t.Fatalf("could not parse the string of the pid: %v", err)
						}

						if got != want {
							t.Errorf("unexpected pid: want %x, got %x", want[:], got[:])
						}
					})

					t.Run("text", func(t *testing.T) {
						data, err := tc.pid.MarshalText()
						if err != nil {
							t.Fatalf("could not marshal pid: %v", err)
						}

						got := priorPID
						if err := got.UnmarshalText(data); err != nil {
							t.Fatalf("could not unmarshal pid: %v", err)
						}

						if got != want {
							t.Errorf("unexpected pid: want %x, got %x", want[:], got[:])
						}
					})

					t.Run("json", func(t *testing.T) {
						data, err := json.Marshal(tc.pid)
						if err != nil {
							t.Fatalf("could not marshal pid: %v", err)
						}

						got := priorPID
						if err := json.Unmarshal(data, &got); err != nil {
							t.Fatalf("could not unmarshal pid: %v", err)
						}

						if got != want {
							t.Errorf("unexpected pid: want %x, got %x", want[:], got[:])
						}
					})

					t.Run("json map key", func(t *testing.T) {
						data, err := json.Marshal(map[PID]bool{tc.pid: true})
						if err != nil {
							t.Fatalf("could not marshal map: %v", err)
						}

						var got map[PID]bool
						if err := json.Unmarshal(data, &got); err != nil {
							t.Fatalf("could not unmarshal map: %v", err)
						}

						if len(got) != 1 || !got[want] {
							t.Errorf("unexpected map: want %v, got %v", map[PID]bool{want: true}, got)
						}
					})
				})
			}
		})
	}
}

func TestEncodingDefault(t *testing.T) {
	resetEncoding(t)

	// A PID is a UUID until another encoding is selected.
	if got := numPID.String(); got != numUUID {
		t.Errorf("unexpected string: want %s, got %s", numUUID, got)
	}

	got, err := Parse(numUUID)
	if err != nil {
		t.Fatalf("could not parse pid: %v", err)
	}

	if got != numPID {
		t.Errorf("unexpected pid: want %x, got %x", numPID[:], got[:])
	}
}

func TestEncodingFromConstructor(t *testing.T) {
	// The first constructor to be called selects the string encoding of its type,
	// whether it is called directly or by Parse.
	tests := []struct {
		name string
		make func() (PID, error)
		want string
	}{
		{name: "FromUUID", make: func() (PID, error) { return FromUUID(uuid.Max()), nil }, want: numUUID},
		{name: "FromULID", make: func() (PID, error) { return FromULID(ulid.ULID(maxPID)), nil }, want: numULID},
		{name: "FromBytes", make: func() (PID, error) { return FromBytes(maxPID[:]) }, want: numBytes},
		{name: "FromIP", make: func() (PID, error) { return FromIP(net.IP{192, 168, 1, 10}) }, want: numIP},
		{name: "FromUint64", make: func() (PID, error) { return FromUint64(7), nil }, want: numUint64},
		{name: "Parse uuid", make: func() (PID, error) { return Parse(uuid.Max()) }, want: numUUID},
		{name: "Parse ulid", make: func() (PID, error) { return Parse(ulid.ULID(maxPID)) }, want: numULID},
		{name: "Parse bytes", make: func() (PID, error) { return Parse(maxPID[:]) }, want: numBytes},
		{name: "Parse ip", make: func() (PID, error) { return Parse(net.IP{192, 168, 1, 10}) }, want: numIP},
		{name: "Parse uint64", make: func() (PID, error) { return Parse(uint64(7)) }, want: numUint64},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			resetEncoding(t)

			if _, err := tc.make(); err != nil {
				t.Fatalf("could not make pid: %v", err)
			}

			if got := numPID.String(); got != tc.want {
				t.Errorf("unexpected string: want %s, got %s", tc.want, got)
			}

			// The decoder is selected along with the encoder.
			got, err := Parse(tc.want)
			if err != nil {
				t.Fatalf("could not parse %s: %v", tc.want, err)
			}

			if got != numPID {
				t.Errorf("unexpected pid: want %x, got %x", numPID[:], got[:])
			}

			// Only the first constructor selects the encoding: the constructors that
			// are called after it must not change how PIDs are encoded.
			for _, other := range tests {
				if _, err := other.make(); err != nil {
					t.Fatalf("could not make pid with %s: %v", other.name, err)
				}

				if got := numPID.String(); got != tc.want {
					t.Fatalf("encoding was changed by %s: want %s, got %s", other.name, tc.want, got)
				}
			}
		})
	}
}

func TestEncodingLocked(t *testing.T) {
	// Once a PID has been encoded to or decoded from a string, the constructors must
	// not select another encoding: the strings in use would no longer be decoded.
	tests := []struct {
		name string
		use  func() error
	}{
		{name: "String", use: func() error { _ = seqPID.String(); return nil }},
		{name: "formatted", use: func() error { _ = fmt.Sprint(seqPID); return nil }},
		{name: "MarshalText", use: func() error { _, err := seqPID.MarshalText(); return err }},
		{name: "MarshalJSON", use: func() error { _, err := json.Marshal(seqPID); return err }},
		{name: "Parse", use: func() error { _, err := Parse(seqString); return err }},
		{name: "UnmarshalText", use: func() error { return new(PID).UnmarshalText([]byte(seqString)) }},
		{name: "UnmarshalJSON", use: func() error { return json.Unmarshal([]byte(`"`+seqString+`"`), new(PID)) }},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			resetEncoding(t)

			if err := tc.use(); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			callConstructors(t)

			if got := numPID.String(); got != numUUID {
				t.Errorf("encoding was changed: want %s, got %s", numUUID, got)
			}
		})
	}
}

func TestEncodingNotSelected(t *testing.T) {
	// None of these make a PID of a type or use the string encoding, so the first
	// constructor that is called after them must still select the encoding.
	tests := []struct {
		name string
		do   func()
	}{
		// A constructor that returns an error has not made a PID of its type.
		{name: "FromBytes of invalid length", do: func() { _, _ = FromBytes([]byte{0x01}) }},
		{name: "FromIP of invalid address", do: func() { _, _ = FromIP(net.IP{0x01}) }},
		{name: "Parse of invalid bytes", do: func() { _, _ = Parse([]byte{0x01}) }},
		{name: "Parse of invalid address", do: func() { _, _ = Parse(net.IP{0x01}) }},
		{name: "Parse of invalid type", do: func() { _, _ = Parse(42) }},
		{name: "Parse of pid", do: func() { _, _ = Parse(seqPID) }},
		// The zero PID is empty text whatever the encoding is.
		{name: "Parse of empty string", do: func() { _, _ = Parse("") }},
		{name: "MarshalText of none", do: func() { _, _ = None.MarshalText() }},
		{name: "MarshalJSON of none", do: func() { _, _ = json.Marshal(None) }},
		{name: "UnmarshalText of empty text", do: func() { _ = new(PID).UnmarshalText(nil) }},
		{name: "UnmarshalJSON of empty string", do: func() { _ = json.Unmarshal([]byte(`""`), new(PID)) }},
		{name: "UnmarshalJSON of null", do: func() { _ = json.Unmarshal([]byte(`null`), new(PID)) }},
		// The binary encodings are the same whatever the string encoding is.
		{name: "MarshalBinary", do: func() { _, _ = seqPID.MarshalBinary() }},
		{name: "UnmarshalBinary", do: func() { _ = new(PID).UnmarshalBinary(seqPID[:]) }},
		{name: "WriteTo", do: func() { _, _ = seqPID.WriteTo(io.Discard) }},
		{name: "ReadFrom", do: func() { _, _ = new(PID).ReadFrom(bytes.NewReader(seqPID[:])) }},
		{name: "Compare", do: func() { _ = seqPID.Compare(maxPID) }},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			resetEncoding(t)

			tc.do()
			FromUint64(7)

			if got := numPID.String(); got != numUint64 {
				t.Errorf("encoding was not selected by the constructor: want %s, got %s", numUint64, got)
			}
		})
	}
}

func TestSetStringEncoding(t *testing.T) {
	// An encoding that is set replaces whatever encoding is in use, however it was
	// selected, both with SetStringEncoding and with the function of its type.
	priors := []struct {
		name string
		do   func(t *testing.T)
	}{
		{name: "initially", do: func(t *testing.T) {}},
		{name: "after a constructor", do: func(t *testing.T) { FromUint64(7) }},
		{name: "after every constructor", do: callConstructors},
		{name: "after a pid is encoded", do: func(t *testing.T) { _ = seqPID.String() }},
		{name: "after a pid is decoded", do: func(t *testing.T) { _, _ = Parse(seqString) }},
		{name: "after SetStringEncoding", do: func(t *testing.T) { SetStringEncoding(BytesStrEncoder, BytesStrDecoder) }},
		{name: "after SetUUIDEncoding", do: func(t *testing.T) { SetUUIDEncoding() }},
		{name: "after SetULIDEncoding", do: func(t *testing.T) { SetULIDEncoding() }},
		{name: "after SetBytesEncoding", do: func(t *testing.T) { SetBytesEncoding() }},
		{name: "after SetIPEncoding", do: func(t *testing.T) { SetIPEncoding() }},
		{name: "after SetUint64Encoding", do: func(t *testing.T) { SetUint64Encoding() }},
	}

	for _, prior := range priors {
		t.Run(prior.name, func(t *testing.T) {
			for _, enc := range strEncodings {
				setters := []struct {
					name string
					set  func()
				}{
					{name: "SetStringEncoding", set: func() { SetStringEncoding(enc.encoder, enc.decoder) }},
					{name: "Set*Encoding", set: enc.set},
				}

				for _, setter := range setters {
					t.Run(enc.name+"/"+setter.name, func(t *testing.T) {
						resetEncoding(t)
						want := enc.str(numEncoded)

						prior.do(t)
						setter.set()

						if got := numPID.String(); got != want {
							t.Fatalf("encoding was not set: want %s, got %s", want, got)
						}

						got, err := Parse(want)
						if err != nil {
							t.Fatalf("could not parse %s: %v", want, err)
						}

						if got != numPID {
							t.Errorf("unexpected pid: want %x, got %x", numPID[:], got[:])
						}

						// An encoding that is set must not be changed by a constructor.
						callConstructors(t)

						if got := numPID.String(); got != want {
							t.Errorf("encoding was changed by a constructor: want %s, got %s", want, got)
						}
					})
				}
			}
		})
	}
}

var errTestDecoder = errors.New("test decoder could not decode the string")

func TestCustomEncoding(t *testing.T) {
	resetEncoding(t)

	// An encoding of the bytes in hexadecimal that counts how often it is used.
	var encoded, decoded int

	SetStringEncoding(
		func(pid PID) string {
			encoded++
			return "pid:" + hex.EncodeToString(pid[:])
		},
		func(s string) (PID, error) {
			decoded++

			b, err := hex.DecodeString(strings.TrimPrefix(s, "pid:"))
			if err != nil || len(b) != 16 {
				return PID{}, errTestDecoder
			}
			return PID(b), nil
		},
	)

	const (
		str  = "pid:000102030405060708090a0b0c0d0e0f"
		zero = "pid:00000000000000000000000000000000"
	)

	t.Run("encode", func(t *testing.T) {
		if got := seqPID.String(); got != str {
			t.Errorf("unexpected string: want %s, got %s", str, got)
		}

		text, err := seqPID.MarshalText()
		if err != nil {
			t.Fatalf("could not marshal text: %v", err)
		}

		if string(text) != str {
			t.Errorf("unexpected text: want %s, got %s", str, text)
		}

		data, err := json.Marshal(seqPID)
		if err != nil {
			t.Fatalf("could not marshal json: %v", err)
		}

		if string(data) != `"`+str+`"` {
			t.Errorf("unexpected json: want %q, got %s", str, data)
		}

		// The zero PID is still displayed in the encoding.
		if got := None.String(); got != zero {
			t.Errorf("unexpected string of none: want %s, got %s", zero, got)
		}
	})

	t.Run("decode", func(t *testing.T) {
		got, err := Parse(str)
		if err != nil {
			t.Fatalf("could not parse pid: %v", err)
		}

		if got != seqPID {
			t.Errorf("unexpected pid parsed: want %x, got %x", seqPID[:], got[:])
		}

		got = priorPID
		if err := got.UnmarshalText([]byte(str)); err != nil {
			t.Fatalf("could not unmarshal text: %v", err)
		}

		if got != seqPID {
			t.Errorf("unexpected pid from text: want %x, got %x", seqPID[:], got[:])
		}

		got = priorPID
		if err := json.Unmarshal([]byte(`"`+str+`"`), &got); err != nil {
			t.Fatalf("could not unmarshal json: %v", err)
		}

		if got != seqPID {
			t.Errorf("unexpected pid from json: want %x, got %x", seqPID[:], got[:])
		}
	})

	t.Run("none", func(t *testing.T) {
		// The zero PID is empty text in every encoding, so an encoding does not
		// have to handle it: its functions are not called to marshal the zero PID
		// or to decode an empty string, which this decoder would not decode.
		encoded, decoded = 0, 0

		text, err := None.MarshalText()
		if err != nil {
			t.Fatalf("could not marshal text: %v", err)
		}

		if len(text) != 0 {
			t.Errorf("expected empty text, got %q", text)
		}

		data, err := json.Marshal(None)
		if err != nil {
			t.Fatalf("could not marshal json: %v", err)
		}

		if string(data) != `""` {
			t.Errorf("unexpected json: want %q, got %s", "", data)
		}

		got, err := Parse("")
		if err != nil {
			t.Fatalf("could not parse the empty string: %v", err)
		}

		if got != None {
			t.Errorf("unexpected pid parsed: want none, got %x", got[:])
		}

		got = priorPID
		if err := got.UnmarshalText(nil); err != nil {
			t.Fatalf("could not unmarshal empty text: %v", err)
		}

		if got != None {
			t.Errorf("unexpected pid from text: want none, got %x", got[:])
		}

		got = priorPID
		if err := json.Unmarshal([]byte(`""`), &got); err != nil {
			t.Fatalf("could not unmarshal the empty json string: %v", err)
		}

		if got != None {
			t.Errorf("unexpected pid from json: want none, got %x", got[:])
		}

		if encoded != 0 || decoded != 0 {
			t.Errorf("expected the encoding not to be used, encoder was called %d times and decoder %d times", encoded, decoded)
		}
	})

	t.Run("error", func(t *testing.T) {
		// The error of the decoder must be returned as it is.
		got, err := Parse(seqString)
		if !errors.Is(err, errTestDecoder) {
			t.Errorf("unexpected error parsing: want %v, got %v", errTestDecoder, err)
		}

		if got != (PID{}) {
			t.Errorf("expected the zero pid on error, got %x", got[:])
		}

		// A PID that could not be decoded must not be modified.
		got = priorPID
		if err := got.UnmarshalText([]byte(seqString)); !errors.Is(err, errTestDecoder) {
			t.Errorf("unexpected error from text: want %v, got %v", errTestDecoder, err)
		}

		if got != priorPID {
			t.Errorf("pid was modified by text: want %x, got %x", priorPID[:], got[:])
		}

		if err := json.Unmarshal([]byte(`"`+seqString+`"`), &got); !errors.Is(err, errTestDecoder) {
			t.Errorf("unexpected error from json: want %v, got %v", errTestDecoder, err)
		}

		if got != priorPID {
			t.Errorf("pid was modified by json: want %x, got %x", priorPID[:], got[:])
		}
	})
}

func TestEncodingPanic(t *testing.T) {
	resetEncoding(t)

	SetStringEncoding(
		func(PID) string { panic("encoder") },
		func(string) (PID, error) { panic("decoder") },
	)

	// Whether the function panicked, with the panic recovered as a caller might.
	panics := func(f func()) (panicked bool) {
		defer func() { panicked = recover() != nil }()
		f()
		return false
	}

	if !panics(func() { _ = seqPID.String() }) {
		t.Error("expected the encoder to panic")
	}

	if !panics(func() { _, _ = Parse(seqString) }) {
		t.Error("expected the decoder to panic")
	}

	// The functions of an encoding are not called with the lock held, so one that
	// panics must not leave the package locked for everything that uses it after.
	if !mu.TryLock() {
		// The lock is replaced so that the tests that follow are not blocked by it.
		mu = sync.RWMutex{}
		t.Fatal("the package is locked after the encoding functions panicked")
	}
	mu.Unlock()

	// The encoding can still be set and used.
	SetUUIDEncoding()

	if got := seqPID.String(); got != seqString {
		t.Errorf("unexpected string: want %s, got %s", seqString, got)
	}
}

func TestEncodingConcurrent(t *testing.T) {
	const workers = 64

	t.Run("constructors", func(t *testing.T) {
		resetEncoding(t)

		// Constructors of different types race to select the encoding. Only one of
		// them can, so every PID must be encoded in the encoding that it selected.
		var (
			wg    sync.WaitGroup
			start = make(chan struct{})
			got   = make([]string, workers)
		)

		for i := range workers {
			wg.Go(func() {
				<-start

				switch i % 5 {
				case 0:
					FromUUID(uuid.Max())
				case 1:
					FromULID(ulid.ULID(maxPID))
				case 2:
					_, _ = FromBytes(maxPID[:])
				case 3:
					_, _ = FromIP(net.IP{192, 168, 1, 10})
				case 4:
					FromUint64(7)
				}

				got[i] = numPID.String()
			})
		}

		close(start)
		wg.Wait()

		if want := []string{numUUID, numULID, numBytes, numIP, numUint64}; !slices.Contains(want, got[0]) {
			t.Fatalf("unexpected string: want one of %s, got %s", want, got[0])
		}

		for i, s := range got {
			if s != got[0] {
				t.Errorf("unexpected string from worker %d: want %s, got %s", i, got[0], s)
			}
		}
	})

	t.Run("set", func(t *testing.T) {
		resetEncoding(t)
		SetUUIDEncoding()

		// The encoding may be set while PIDs are encoded and decoded, in which case
		// every string must be of the encoding before or of the encoding after.
		var (
			wg    sync.WaitGroup
			start = make(chan struct{})
			got   = make([][]string, workers)
		)

		for i := range workers {
			wg.Go(func() {
				<-start

				for range 100 {
					switch i % 4 {
					case 0:
						SetULIDEncoding()
					case 1:
						SetUUIDEncoding()
					case 2:
						// Whether this is decoded depends on the encoding at the time.
						_, _ = Parse(numUUID)
					}

					got[i] = append(got[i], numPID.String())
				}
			})
		}

		close(start)
		wg.Wait()

		for i, strs := range got {
			for _, s := range strs {
				if s != numUUID && s != numULID {
					t.Fatalf("unexpected string from worker %d: want %s or %s, got %s", i, numUUID, numULID, s)
				}
			}
		}
	})
}

func FuzzStrEncodings(f *testing.F) {
	// The first and the last 8 bytes of a PID as big endian numbers.
	f.Add(uint64(0), uint64(0))
	f.Add(uint64(math.MaxUint64), uint64(math.MaxUint64))
	f.Add(uint64(0x0001020304050607), uint64(0x08090a0b0c0d0e0f))
	f.Add(uint64(42), uint64(0))
	f.Add(uint64(0), uint64(0xffffc0a8010a))
	f.Add(uint64(0x20010db800000000), uint64(1))
	f.Add(uint64(0xf81d4fae7dec11d0), uint64(0xa76500a0c91e6bf6))

	f.Fuzz(func(t *testing.T, hi, lo uint64) {
		var pid PID
		binary.BigEndian.PutUint64(pid[:8], hi)
		binary.BigEndian.PutUint64(pid[8:], lo)

		// The string of any PID must decode to the bytes of the PID that it encodes.
		for _, enc := range strEncodings {
			s := enc.encoder(pid)

			got, err := enc.decoder(s)
			if err != nil {
				t.Fatalf("could not decode the %s string %q of %x: %v", enc.name, s, pid[:], err)
			}

			if want := enc.decoded(pid); got != want {
				t.Errorf("unexpected pid from the %s string %q: want %x, got %x", enc.name, s, want[:], got[:])
			}
		}
	})
}

func FuzzStrDecoders(f *testing.F) {
	for _, tc := range encodedPIDs {
		for _, enc := range strEncodings {
			f.Add(enc.str(tc))
		}
	}

	f.Add("")
	f.Add(" ")
	f.Add("not a pid")
	f.Add("{" + seqString + "}")
	f.Add("urn:uuid:" + seqString)
	f.Add("::ffff:192.168.1.10")
	f.Add("fe80::1%eth0")
	f.Add("0000000000000000000000000U")
	f.Add("80000000000000000000000000")
	f.Add(strings.Repeat("\xff", 26))
	f.Add("AQ==")
	f.Add("-1")
	f.Add("18446744073709551616")

	f.Fuzz(func(t *testing.T, s string) {
		// A decoder must not panic whatever the string is.
		for _, enc := range strEncodings {
			pid, err := enc.decoder(s)
			if err != nil {
				if pid != (PID{}) {
					t.Errorf("expected the zero pid on error from the %s decoder of %q, got %x", enc.name, s, pid[:])
				}
				continue
			}

			// A string that is decoded must be of the PID that it is decoded to: the
			// string that the PID is encoded as must decode to the same PID.
			again, err := enc.decoder(enc.encoder(pid))
			if err != nil {
				t.Fatalf("could not decode the %s string of %x that was decoded from %q: %v", enc.name, pid[:], s, err)
			}

			if again != pid {
				t.Errorf("unexpected pid from the %s string of %x that was decoded from %q: got %x", enc.name, pid[:], s, again[:])
			}
		}
	})
}
