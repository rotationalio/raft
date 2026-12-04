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
	"go.rtnl.ai/raft/pid"
)

// The encoding methods have pointer receivers, so only a pointer to a hard state is
// marshaled, appended, written, and encoded.
var (
	_ encoding.BinaryMarshaler   = (*HardState)(nil)
	_ encoding.BinaryUnmarshaler = (*HardState)(nil)
	_ encoding.BinaryAppender    = (*HardState)(nil)
	_ io.WriterTo                = (*HardState)(nil)
	_ io.ReaderFrom              = (*HardState)(nil)
	_ lani.Encodable             = (*HardState)(nil)
	_ lani.Decodable             = (*HardState)(nil)
	_ slog.LogValuer             = HardState{}
	_ fmt.Stringer               = HardState{}
)

var (
	// Every byte is different, so a byte that is moved or dropped is detected.
	seqVote = pid.PID{0x10, 0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18, 0x19, 0x1a, 0x1b, 0x1c, 0x1d, 0x1e, 0x1f}
	maxVote = pid.PID{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}

	// The vote of hard states that are decoded into: decoding must replace it, and
	// failing to decode must not.
	priorVote = pid.PID{0xee, 0xee, 0xee, 0xee, 0xee, 0xee, 0xee, 0xee, 0xee, 0xee, 0xee, 0xee, 0xee, 0xee, 0xee, 0xee}

	// The 16 zero bytes that a hard state without a vote is encoded with.
	noVote = make([]byte, 16)
)

// The encoding of a hard state is hand-encoded in these tests so that the expected
// bytes are independent of the implementation: a byte for the version, uvarint term,
// the 16 bytes of the vote, and then the uvarint commit index.
//
// A hard state is marshaled, appended, and written as the frame of its encoding, and
// is unmarshaled and read from it: every one of those must produce exactly the frame
// of these bytes for the hard state, or the hard state from the frame of them.
var hardStateEncodings = []struct {
	name  string
	state HardState
	want  []byte
}{
	{
		name:  "zero value",
		state: HardState{},
		want:  wire([]byte{v1, 0x00}, noVote, []byte{0x00}),
	},
	{
		name:  "no vote",
		state: HardState{Term: 1, Commit: 2},
		want:  wire([]byte{v1, 0x01}, noVote, []byte{0x02}),
	},
	{
		name:  "vote only",
		state: HardState{Vote: seqVote},
		want:  wire([]byte{v1, 0x00}, seqVote[:], []byte{0x00}),
	},
	{
		name:  "vote before anything is committed",
		state: HardState{Term: 1, Vote: seqVote},
		want:  wire([]byte{v1, 0x01}, seqVote[:], []byte{0x00}),
	},
	{
		name:  "single byte varints",
		state: HardState{Term: 1, Vote: seqVote, Commit: 2},
		want:  wire([]byte{v1, 0x01}, seqVote[:], []byte{0x02}),
	},
	{
		name:  "longest single byte varints",
		state: HardState{Term: 127, Vote: seqVote, Commit: 127},
		want:  wire([]byte{v1, 0x7f}, seqVote[:], []byte{0x7f}),
	},
	{
		name:  "shortest two byte varints",
		state: HardState{Term: 128, Vote: seqVote, Commit: 128},
		want:  wire([]byte{v1, 0x80, 0x01}, seqVote[:], []byte{0x80, 0x01}),
	},
	{
		name:  "multi byte varints",
		state: HardState{Term: 300, Vote: seqVote, Commit: 16384},
		want:  wire([]byte{v1, 0xac, 0x02}, seqVote[:], []byte{0x80, 0x80, 0x01}),
	},
	{
		name:  "max vote",
		state: HardState{Term: 7, Vote: maxVote, Commit: 42},
		want:  wire([]byte{v1, 0x07}, maxVote[:], []byte{0x2a}),
	},
	{
		name:  "max term",
		state: HardState{Term: math.MaxUint64, Vote: seqVote, Commit: 2},
		want:  wire([]byte{v1}, maxVarint, seqVote[:], []byte{0x02}),
	},
	{
		name:  "max commit",
		state: HardState{Term: 1, Vote: seqVote, Commit: math.MaxUint64},
		want:  wire([]byte{v1, 0x01}, seqVote[:], maxVarint),
	},
	{
		name:  "longest encoding",
		state: HardState{Term: math.MaxUint64, Vote: maxVote, Commit: math.MaxUint64},
		want:  wire([]byte{v1}, maxVarint, maxVote[:], maxVarint),
	},
}

// An encoding that a hard state cannot be decoded from, which is inside of a frame of
// its size, so all of it is unmarshaled and read: ReadFrom returns the same error as
// UnmarshalBinary, except that io.EOF, which is the end of the frame and not of the
// stream, is io.ErrUnexpectedEOF. The hard state that is decoded into is not modified.
var hardStateInvalid = []struct {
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
		name:    "missing vote",
		data:    []byte{v1, 0x01},
		wantErr: io.EOF,
	},
	{
		name:    "single byte of the vote",
		data:    wire([]byte{v1, 0x01}, seqVote[:1]),
		wantErr: io.ErrUnexpectedEOF,
	},
	{
		name:    "vote one byte short",
		data:    wire([]byte{v1, 0x01}, seqVote[:15]),
		wantErr: io.ErrUnexpectedEOF,
	},
	{
		name:    "missing commit",
		data:    wire([]byte{v1, 0x01}, seqVote[:]),
		wantErr: io.EOF,
	},
	{
		name:    "truncated term varint",
		data:    []byte{v1, 0x80},
		wantErr: lani.ErrParseVarInt,
	},
	{
		name:    "truncated commit varint",
		data:    wire([]byte{v1, 0x01}, seqVote[:], []byte{0x80}),
		wantErr: lani.ErrParseVarInt,
	},
	{
		name:    "term overflows uint64",
		data:    wire([]byte{v1}, overflowVarint, seqVote[:], []byte{0x02}),
		wantErr: lani.ErrParseVarInt,
	},
	{
		name:    "commit overflows uint64",
		data:    wire([]byte{v1, 0x01}, seqVote[:], overflowVarint),
		wantErr: lani.ErrParseVarInt,
	},
	{
		name:    "term varint longer than max length",
		data:    wire([]byte{v1}, bytes.Repeat([]byte{0x80}, 11), []byte{0x01}, seqVote[:], []byte{0x02}),
		wantErr: lani.ErrParseVarInt,
	},
	{
		name:    "commit varint longer than max length",
		data:    wire([]byte{v1, 0x01}, seqVote[:], bytes.Repeat([]byte{0x80}, 11), []byte{0x02}),
		wantErr: lani.ErrParseVarInt,
	},

	// The version is checked before anything else is decoded, so a hard state that is
	// valid in every other way cannot be decoded as another version.
	{
		name:    "version zero",
		data:    wire([]byte{0x00, 0x01}, seqVote[:], []byte{0x02}),
		wantErr: ErrEncodingVersion,
	},
	{
		name:    "next version",
		data:    wire([]byte{0x02, 0x01}, seqVote[:], []byte{0x02}),
		wantErr: ErrEncodingVersion,
	},
	{
		name:    "last version",
		data:    wire([]byte{0xff, 0x01}, seqVote[:], []byte{0x02}),
		wantErr: ErrEncodingVersion,
	},
	{
		name:    "another version and nothing else",
		data:    []byte{0x02},
		wantErr: ErrEncodingVersion,
	},
	{
		name:    "another version before an invalid varint",
		data:    wire([]byte{0x02}, overflowVarint, seqVote[:], []byte{0x02}),
		wantErr: ErrEncodingVersion,
	},
}

// The encoding of a hard state that is valid, which the frames that are not valid are
// made from: HardState{Term: 1, Vote: seqVote, Commit: 2}.
func hardStateEncoding() []byte {
	return wire([]byte{v1, 0x01}, seqVote[:], []byte{0x02})
}

// Returns a hard state to decode into, every field of which is different to those of
// the hard states that are decoded in these tests.
func priorHardState() HardState {
	return HardState{Term: 99, Vote: priorVote, Commit: 99}
}

// The fields are reported one by one rather than as the string of the hard state so
// that a failure does not depend on how a hard state is formatted.
func assertHardStateEqual(t testing.TB, want, got *HardState) {
	t.Helper()
	if got.Term != want.Term {
		t.Errorf("term mismatch: want %d, got %d", want.Term, got.Term)
	}
	if got.Vote != want.Vote {
		t.Errorf("vote mismatch: want %x, got %x", want.Vote[:], got.Vote[:])
	}
	if got.Commit != want.Commit {
		t.Errorf("commit mismatch: want %d, got %d", want.Commit, got.Commit)
	}
}

// The vote is formatted by the PID, whose text depends on the string encoding that is
// selected for the pid package, so the vote that is expected is formatted by the PID
// as well: %s in the string that is wanted is the vote of the hard state.
func TestHardStateString(t *testing.T) {
	tests := []struct {
		name  string
		state HardState
		want  string
	}{
		{
			name:  "zero value",
			state: HardState{},
			want:  "HardState{Term: 0, Vote: %s, Commit: 0}",
		},
		{
			name:  "term and commit",
			state: HardState{Term: 3, Commit: 17},
			want:  "HardState{Term: 3, Vote: %s, Commit: 17}",
		},
		{
			name:  "vote",
			state: HardState{Term: 3, Vote: seqVote, Commit: 17},
			want:  "HardState{Term: 3, Vote: %s, Commit: 17}",
		},
		{
			name:  "another vote",
			state: HardState{Term: 3, Vote: maxVote, Commit: 17},
			want:  "HardState{Term: 3, Vote: %s, Commit: 17}",
		},
		{
			name:  "vote without a commit",
			state: HardState{Term: 4, Vote: seqVote},
			want:  "HardState{Term: 4, Vote: %s, Commit: 0}",
		},
		{
			name:  "max term and commit",
			state: HardState{Term: math.MaxUint64, Vote: maxVote, Commit: math.MaxUint64},
			want:  "HardState{Term: 18446744073709551615, Vote: %s, Commit: 18446744073709551615}",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			want := fmt.Sprintf(tc.want, tc.state.Vote.String())
			if got := tc.state.String(); got != want {
				t.Errorf("unexpected string: want %q, got %q", want, got)
			}

			// Both a hard state and a pointer to it must format as a fmt.Stringer.
			if got := fmt.Sprint(tc.state); got != want {
				t.Errorf("unexpected formatted hard state: want %q, got %q", want, got)
			}

			if got := fmt.Sprint(&tc.state); got != want {
				t.Errorf("unexpected formatted pointer: want %q, got %q", want, got)
			}
		})
	}

	// The votes above are only told apart if the PID formats them differently.
	t.Run("votes are distinct", func(t *testing.T) {
		voted := HardState{Term: 3, Vote: seqVote, Commit: 17}
		for _, vote := range []pid.PID{pid.None, maxVote} {
			other := HardState{Term: 3, Vote: vote, Commit: 17}
			if voted.String() == other.String() {
				t.Errorf("expected the votes %x and %x to be formatted differently, got %q", seqVote[:], vote[:], other.String())
			}
		}
	})
}

// The vote is logged as the text of the PID, which is compared to the vote formatted
// by the PID for the same reason as it is in the string of a hard state.
func TestHardStateLogValue(t *testing.T) {
	tests := []struct {
		name   string
		state  HardState
		term   string
		commit string
	}{
		{
			name:   "zero value",
			state:  HardState{},
			term:   "term=0",
			commit: "commit=0",
		},
		{
			name:   "term and commit",
			state:  HardState{Term: 3, Commit: 17},
			term:   "term=3",
			commit: "commit=17",
		},
		{
			name:   "vote",
			state:  HardState{Term: 3, Vote: seqVote, Commit: 17},
			term:   "term=3",
			commit: "commit=17",
		},
		{
			name:   "another vote",
			state:  HardState{Term: 3, Vote: maxVote, Commit: 17},
			term:   "term=3",
			commit: "commit=17",
		},
		{
			name:   "vote without a commit",
			state:  HardState{Term: 4, Vote: seqVote},
			term:   "term=4",
			commit: "commit=0",
		},
		{
			name:   "large term and commit",
			state:  HardState{Term: math.MaxUint32, Vote: maxVote, Commit: 1 << 40},
			term:   "term=4294967295",
			commit: "commit=1099511627776",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			want := []string{tc.term, "vote=" + tc.state.Vote.String(), tc.commit}

			// Resolve the hard state as a handler does, both by value and by pointer.
			values := []struct {
				name  string
				value slog.Value
			}{
				{name: "value", value: slog.AnyValue(tc.state)},
				{name: "pointer", value: slog.AnyValue(&tc.state)},
			}

			for _, vc := range values {
				t.Run(vc.name, func(t *testing.T) {
					resolved := vc.value.Resolve()
					if resolved.Kind() != slog.KindGroup {
						t.Fatalf("unexpected kind of log value: want %s, got %s", slog.KindGroup, resolved.Kind())
					}

					// The attributes are compared as text so that the test does
					// not depend on the kind of value used to log each number.
					got := make([]string, 0, len(want))
					for _, attr := range resolved.Group() {
						got = append(got, attr.String())
					}

					if !slices.Equal(got, want) {
						t.Errorf("unexpected log attributes: want %v, got %v", want, got)
					}
				})
			}
		})
	}
}

func TestHardStateIsZero(t *testing.T) {
	tests := []struct {
		name  string
		state HardState
		want  bool
	}{
		{name: "zero value", state: HardState{}, want: true},
		{name: "no vote", state: HardState{Vote: pid.None}, want: true},
		{name: "term only", state: HardState{Term: 1}, want: false},
		{name: "vote only", state: HardState{Vote: seqVote}, want: false},
		{name: "commit only", state: HardState{Commit: 1}, want: false},
		{name: "term and vote", state: HardState{Term: 1, Vote: seqVote}, want: false},
		{name: "term and commit", state: HardState{Term: 1, Commit: 1}, want: false},
		{name: "vote and commit", state: HardState{Vote: seqVote, Commit: 1}, want: false},
		{name: "all fields", state: HardState{Term: 1, Vote: seqVote, Commit: 1}, want: false},

		// A vote is not zero unless every one of its bytes is.
		{name: "vote with only its first byte set", state: HardState{Vote: pid.PID{0: 0x01}}, want: false},
		{name: "vote with only its last byte set", state: HardState{Vote: pid.PID{15: 0x01}}, want: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.state.IsZero(); got != tc.want {
				t.Errorf("unexpected result: want %t, got %t", tc.want, got)
			}
		})
	}
}

func TestHardStateSize(t *testing.T) {
	// The size is exactly the number of bytes that the hard state is encoded in: a
	// byte for the version, the 16 bytes of the vote, and the varints of the term and
	// the commit index. It is counted by hand here.
	tests := []struct {
		name  string
		state HardState
		want  int
	}{
		{name: "zero value", state: HardState{}, want: 19},
		{name: "no vote", state: HardState{Term: 1, Commit: 2}, want: 19},
		{name: "single byte varints", state: HardState{Term: 1, Vote: seqVote, Commit: 2}, want: 19},
		{name: "longest single byte varints", state: HardState{Term: 127, Vote: seqVote, Commit: 127}, want: 19},
		{name: "shortest two byte varints", state: HardState{Term: 128, Vote: seqVote, Commit: 128}, want: 21},
		{name: "two byte term", state: HardState{Term: 128, Vote: seqVote, Commit: 127}, want: 20},
		{name: "two byte commit", state: HardState{Term: 127, Vote: seqVote, Commit: 128}, want: 20},
		{name: "multi byte varints", state: HardState{Term: 300, Vote: seqVote, Commit: 16384}, want: 22},
		{name: "max uint32", state: HardState{Term: math.MaxUint32, Vote: seqVote, Commit: math.MaxUint32}, want: 27},
		{name: "max term", state: HardState{Term: math.MaxUint64, Vote: seqVote, Commit: 2}, want: 28},
		{name: "max commit", state: HardState{Term: 1, Vote: seqVote, Commit: math.MaxUint64}, want: 28},
		{name: "longest encoding", state: HardState{Term: math.MaxUint64, Vote: maxVote, Commit: math.MaxUint64}, want: 37},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			size := tc.state.Size()
			if size != tc.want {
				t.Fatalf("unexpected size: want %d, got %d", tc.want, size)
			}

			// The size is written before the hard state is encoded, so the hard state
			// must be encoded in exactly that many bytes: no more and no fewer.
			encoder := lani.NewEncoder(nil)
			n, err := tc.state.Encode(encoder)
			if err != nil {
				t.Fatalf("could not encode hard state: %v", err)
			}

			if n != size {
				t.Errorf("unexpected number of bytes reported by encode: want %d, got %d", size, n)
			}

			if encoded := len(encoder.Bytes()); encoded != size {
				t.Errorf("unexpected number of bytes encoded: want %d, got %d", size, encoded)
			}

			// The hard state is marshaled as a frame: its size and then its encoding.
			data, err := tc.state.MarshalBinary()
			if err != nil {
				t.Fatalf("could not marshal hard state: %v", err)
			}

			if want := len(binary.AppendUvarint(nil, uint64(size))) + size; len(data) != want {
				t.Errorf("unexpected length of the marshaled hard state: want %d, got %d", want, len(data))
			}
		})
	}
}

func TestHardStateEqual(t *testing.T) {
	tests := []struct {
		name string
		a, b HardState
		want bool
	}{
		{
			name: "zero values",
			a:    HardState{},
			b:    HardState{},
			want: true,
		},
		{
			name: "identical",
			a:    HardState{Term: 3, Vote: seqVote, Commit: 17},
			b:    HardState{Term: 3, Vote: seqVote, Commit: 17},
			want: true,
		},
		{
			name: "identical without a vote",
			a:    HardState{Term: 3, Commit: 17},
			b:    HardState{Term: 3, Commit: 17},
			want: true,
		},
		{
			name: "identical votes that are copies",
			a:    HardState{Term: 3, Vote: seqVote, Commit: 17},
			b:    HardState{Term: 3, Vote: seqVote.Clone(), Commit: 17},
			want: true,
		},
		{
			name: "different term",
			a:    HardState{Term: 3, Vote: seqVote, Commit: 17},
			b:    HardState{Term: 4, Vote: seqVote, Commit: 17},
			want: false,
		},
		{
			name: "different commit",
			a:    HardState{Term: 3, Vote: seqVote, Commit: 17},
			b:    HardState{Term: 3, Vote: seqVote, Commit: 18},
			want: false,
		},
		{
			name: "term and commit swapped",
			a:    HardState{Term: 3, Commit: 17},
			b:    HardState{Term: 17, Commit: 3},
			want: false,
		},
		{
			name: "different vote",
			a:    HardState{Term: 3, Vote: seqVote, Commit: 17},
			b:    HardState{Term: 3, Vote: maxVote, Commit: 17},
			want: false,
		},
		{
			name: "vote and no vote",
			a:    HardState{Term: 3, Vote: seqVote, Commit: 17},
			b:    HardState{Term: 3, Commit: 17},
			want: false,
		},
		{
			name: "votes that differ in their first byte",
			a:    HardState{Term: 3, Vote: pid.PID{0: 0x01}, Commit: 17},
			b:    HardState{Term: 3, Vote: pid.PID{0: 0x02}, Commit: 17},
			want: false,
		},
		{
			name: "votes that differ in their last byte",
			a:    HardState{Term: 3, Vote: pid.PID{15: 0x01}, Commit: 17},
			b:    HardState{Term: 3, Vote: pid.PID{15: 0x02}, Commit: 17},
			want: false,
		},
		{
			name: "zero value and a vote only",
			a:    HardState{},
			b:    HardState{Vote: seqVote},
			want: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.a.Equal(&tc.b); got != tc.want {
				t.Errorf("unexpected result for a.Equal(b): want %t, got %t", tc.want, got)
			}

			// Equality must not depend on which hard state is the receiver.
			if got := tc.b.Equal(&tc.a); got != tc.want {
				t.Errorf("unexpected result for b.Equal(a): want %t, got %t", tc.want, got)
			}

			// Every hard state must be equal to itself.
			if !tc.a.Equal(&tc.a) || !tc.b.Equal(&tc.b) {
				t.Errorf("expected each hard state to be equal to itself")
			}
		})
	}
}

func TestHardStateCompare(t *testing.T) {
	tests := []struct {
		name string
		a, b HardState
		want int
	}{
		{
			name: "zero values",
			a:    HardState{},
			b:    HardState{},
			want: 0,
		},
		{
			name: "same term and commit",
			a:    HardState{Term: 3, Commit: 17},
			b:    HardState{Term: 3, Commit: 17},
			want: 0,
		},
		{
			name: "vote is not compared",
			a:    HardState{Term: 3, Vote: maxVote, Commit: 17},
			b:    HardState{Term: 3, Vote: seqVote, Commit: 17},
			want: 0,
		},
		{
			name: "vote and no vote are not compared",
			a:    HardState{Term: 3, Vote: seqVote, Commit: 17},
			b:    HardState{Term: 3, Commit: 17},
			want: 0,
		},
		{
			name: "lower term",
			a:    HardState{Term: 2, Commit: 17},
			b:    HardState{Term: 3, Commit: 17},
			want: -1,
		},
		{
			name: "lower commit in the same term",
			a:    HardState{Term: 3, Commit: 16},
			b:    HardState{Term: 3, Commit: 17},
			want: -1,
		},
		{
			name: "lower term and lower commit",
			a:    HardState{Term: 2, Commit: 16},
			b:    HardState{Term: 3, Commit: 17},
			want: -1,
		},
		{
			name: "term takes precedence over commit",
			a:    HardState{Term: 2, Commit: 99},
			b:    HardState{Term: 3, Commit: 17},
			want: -1,
		},
		{
			name: "term and commit take precedence over the vote",
			a:    HardState{Term: 2, Vote: maxVote, Commit: 16},
			b:    HardState{Term: 3, Vote: seqVote, Commit: 17},
			want: -1,
		},
		{
			name: "zero value is before any other hard state",
			a:    HardState{},
			b:    HardState{Term: 1, Commit: 1},
			want: -1,
		},
		{
			name: "zero value is before a term without a commit",
			a:    HardState{},
			b:    HardState{Term: 1},
			want: -1,
		},
		{
			name: "terms beyond the range of a signed integer",
			a:    HardState{Term: math.MaxInt64, Commit: 1},
			b:    HardState{Term: math.MaxUint64, Commit: 1},
			want: -1,
		},
		{
			name: "commits beyond the range of a signed integer",
			a:    HardState{Term: 1, Commit: math.MaxInt64},
			b:    HardState{Term: 1, Commit: math.MaxUint64},
			want: -1,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.a.Compare(&tc.b); got != tc.want {
				t.Errorf("unexpected result for a.Compare(b): want %d, got %d", tc.want, got)
			}

			// Swapping the hard states must reverse the order.
			if got := tc.b.Compare(&tc.a); got != -tc.want {
				t.Errorf("unexpected result for b.Compare(a): want %d, got %d", -tc.want, got)
			}

			// Every hard state must compare the same as itself.
			if tc.a.Compare(&tc.a) != 0 || tc.b.Compare(&tc.b) != 0 {
				t.Errorf("expected each hard state to compare the same as itself")
			}
		})
	}
}

func TestHardStateCompareSort(t *testing.T) {
	// Compare must order hard states by the progress of the replica when used to
	// sort them.
	want := []HardState{
		{},
		{Term: 1},
		{Term: 1, Commit: 1},
		{Term: 1, Commit: 2},
		{Term: 2, Commit: 2},
		{Term: 2, Commit: 4},
		{Term: 5, Commit: 4},
		{Term: 5, Commit: 5},
		{Term: math.MaxUint64, Commit: 6},
		{Term: math.MaxUint64, Commit: math.MaxUint64},
	}

	got := []HardState{want[7], want[2], want[9], want[0], want[5], want[3], want[8], want[1], want[6], want[4]}
	slices.SortFunc(got, func(a, b HardState) int { return a.Compare(&b) })

	for i := range want {
		if got[i].Term != want[i].Term || got[i].Commit != want[i].Commit {
			t.Fatalf("unexpected hard state at position %d: want term %d commit %d, got term %d commit %d", i, want[i].Term, want[i].Commit, got[i].Term, got[i].Commit)
		}
	}
}

func TestHardStateEncode(t *testing.T) {
	for _, tc := range hardStateEncodings {
		t.Run(tc.name, func(t *testing.T) {
			orig := tc.state

			// The hard state is encoded without a frame, after whatever the encoder
			// already holds, as it is when it is a field of another encoding.
			prefix := []byte("prefix")
			encoder := lani.NewEncoder(nil)
			if _, err := encoder.EncodeFixed(prefix); err != nil {
				t.Fatalf("could not encode prefix: %v", err)
			}

			n, err := tc.state.Encode(encoder)
			if err != nil {
				t.Fatalf("could not encode hard state: %v", err)
			}

			if n != len(tc.want) {
				t.Errorf("unexpected number of bytes reported: want %d, got %d", len(tc.want), n)
			}

			if want, got := wire(prefix, tc.want), encoder.Bytes(); !bytes.Equal(got, want) {
				t.Errorf("unexpected encoding:\nwant %x\ngot  %x", want, got)
			}

			// Encoding must not modify the hard state.
			assertHardStateEqual(t, &orig, &tc.state)
		})
	}
}

func TestHardStateDecode(t *testing.T) {
	for _, tc := range hardStateEncodings {
		t.Run(tc.name, func(t *testing.T) {
			// The hard state is decoded without a frame and is followed by a byte
			// that belongs to whatever is decoded after it, which must not be decoded.
			data := wire(tc.want, []byte{0x2a})
			orig := bytes.Clone(data)

			// Every field of a hard state that is decoded into must be replaced.
			got := priorHardState()
			decoder := lani.NewDecoder(data)
			if err := got.Decode(decoder); err != nil {
				t.Fatalf("could not decode hard state: %v", err)
			}

			assertHardStateEqual(t, &tc.state, &got)

			if c, err := decoder.DecodeByte(); err != nil || c != 0x2a {
				t.Errorf("unexpected byte decoded after the hard state: want 0x2a, got %#02x (%v)", c, err)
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

func TestHardStateDecodeInvalid(t *testing.T) {
	for _, tc := range hardStateInvalid {
		t.Run(tc.name, func(t *testing.T) {
			prior := priorHardState()
			got := priorHardState()

			err := got.Decode(lani.NewDecoder(tc.data))
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("unexpected error: want %v, got %v", tc.wantErr, err)
			}

			// A hard state that could not be decoded must not be modified.
			assertHardStateEqual(t, &prior, &got)
		})
	}
}

func TestHardStateMarshalBinary(t *testing.T) {
	for _, tc := range hardStateEncodings {
		t.Run(tc.name, func(t *testing.T) {
			got, err := tc.state.MarshalBinary()
			if err != nil {
				t.Fatalf("could not marshal hard state: %v", err)
			}

			// The output must be exactly the frame with no padding after it.
			if want := frame(tc.want); !bytes.Equal(got, want) {
				t.Errorf("unexpected encoding:\nwant %x\ngot  %x", want, got)
			}
		})
	}
}

func TestHardStateMarshalBinaryFrame(t *testing.T) {
	// These are written out in full, with the size of the frame, so that the bytes
	// that are stored for a hard state are in these tests without any of them computed.
	tests := []struct {
		name  string
		state HardState
		want  []byte
	}{
		{
			name:  "zero value",
			state: HardState{},
			want: []byte{
				0x13, 0x01, 0x00,
				0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
				0x00,
			},
		},
		{
			name:  "hard state",
			state: HardState{Term: 7, Vote: seqVote, Commit: 42},
			want: []byte{
				0x13, 0x01, 0x07,
				0x10, 0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18, 0x19, 0x1a, 0x1b, 0x1c, 0x1d, 0x1e, 0x1f,
				0x2a,
			},
		},
		{
			name:  "multi byte varints",
			state: HardState{Term: 300, Vote: seqVote, Commit: 16384},
			want: []byte{
				0x16, 0x01, 0xac, 0x02,
				0x10, 0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18, 0x19, 0x1a, 0x1b, 0x1c, 0x1d, 0x1e, 0x1f,
				0x80, 0x80, 0x01,
			},
		},
		{
			name:  "longest encoding",
			state: HardState{Term: math.MaxUint64, Vote: maxVote, Commit: math.MaxUint64},
			want: []byte{
				0x25, 0x01,
				0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01,
				0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
				0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01,
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := tc.state.MarshalBinary()
			if err != nil {
				t.Fatalf("could not marshal hard state: %v", err)
			}

			if !bytes.Equal(got, tc.want) {
				t.Errorf("unexpected encoding:\nwant %x\ngot  %x", tc.want, got)
			}

			var state HardState
			if err := state.UnmarshalBinary(tc.want); err != nil {
				t.Fatalf("could not unmarshal hard state: %v", err)
			}

			assertHardStateEqual(t, &tc.state, &state)
		})
	}
}

func TestHardStateAppendBinary(t *testing.T) {
	// The buffers are sized from the spare capacity that the hard state is appended
	// to without allocating: exactly the length of its frame.
	buffers := []struct {
		name string
		buf  func(required int) []byte
		// inPlace is true when the spare capacity is large enough that the
		// hard state must be appended to the backing array of the buffer.
		inPlace bool
	}{
		{name: "nil buffer", buf: func(int) []byte { return nil }},
		{name: "empty buffer without capacity", buf: func(int) []byte { return []byte{} }},
		{name: "empty buffer with capacity", buf: func(n int) []byte { return filled(0, n) }, inPlace: true},
		{name: "full buffer", buf: func(int) []byte { return filled(4, 4) }},
		{name: "spare capacity smaller than the hard state", buf: func(int) []byte { return filled(4, 6) }},
		{name: "spare capacity one byte short", buf: func(n int) []byte { return filled(4, 4+n-1) }},
		{name: "spare capacity exact", buf: func(n int) []byte { return filled(4, 4+n) }, inPlace: true},
		{name: "spare capacity ample", buf: func(n int) []byte { return filled(4, 4+2*n) }, inPlace: true},
		{name: "full buffer longer than the hard state", buf: func(n int) []byte { return filled(2*n, 2*n) }},
		{name: "buffer longer than the hard state with spare capacity", buf: func(n int) []byte { return filled(2*n, 3*n) }, inPlace: true},
	}

	for _, tc := range hardStateEncodings {
		t.Run(tc.name, func(t *testing.T) {
			encoded := frame(tc.want)

			marshaled, err := tc.state.MarshalBinary()
			if err != nil {
				t.Fatalf("could not marshal hard state: %v", err)
			}

			for _, bc := range buffers {
				t.Run(bc.name, func(t *testing.T) {
					buf := bc.buf(len(encoded))
					orig := bytes.Clone(buf)

					got, err := tc.state.AppendBinary(buf)
					if err != nil {
						t.Fatalf("could not append hard state: %v", err)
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

					// The appended bytes must be the same as the marshaled hard state.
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

func TestHardStateAppendBinarySequence(t *testing.T) {
	appendAll := func(t *testing.T, buf []byte) []byte {
		t.Helper()

		var want []byte
		for i, tc := range hardStateEncodings {
			var err error
			if buf, err = tc.state.AppendBinary(buf); err != nil {
				t.Fatalf("could not append hard state %d: %v", i, err)
			}

			// Every append must extend the buffer by exactly one frame and leave
			// the hard states appended before it intact.
			if want = append(want, frame(tc.want)...); !bytes.Equal(buf, want) {
				t.Fatalf("unexpected buffer after appending hard state %d:\nwant %x\ngot  %x", i, want, buf)
			}
		}
		return buf
	}

	buf := appendAll(t, nil)

	// The hard states must be decodable back out of the buffer in order: each one
	// from the bytes of its frame, and one after another from a stream of the buffer.
	offset, src := 0, bytes.NewReader(buf)
	for i, tc := range hardStateEncodings {
		length := len(frame(tc.want))

		got := priorHardState()
		if err := got.UnmarshalBinary(buf[offset : offset+length]); err != nil {
			t.Fatalf("could not unmarshal hard state %d: %v", i, err)
		}
		assertHardStateEqual(t, &tc.state, &got)

		got = priorHardState()
		if n, err := got.ReadFrom(src); err != nil || n != int64(length) {
			t.Fatalf("could not read hard state %d: read %d of %d bytes: %v", i, n, length, err)
		}
		assertHardStateEqual(t, &tc.state, &got)

		offset += length
	}

	// Truncating the buffer for reuse must append the same bytes without
	// allocating, since it already has the capacity for these hard states.
	reused := appendAll(t, buf[:0])
	if !sameArray(reused, buf) {
		t.Errorf("expected the reused buffer to be appended in place, got a new allocation")
	}
}

func TestHardStateUnmarshalBinary(t *testing.T) {
	for _, tc := range hardStateEncodings {
		t.Run(tc.name, func(t *testing.T) {
			data := frame(tc.want)
			orig := bytes.Clone(data)

			// Every field of a hard state that is decoded into must be replaced.
			got := priorHardState()
			if err := got.UnmarshalBinary(data); err != nil {
				t.Fatalf("could not unmarshal hard state: %v", err)
			}

			// Decoding must not modify the input.
			if !bytes.Equal(data, orig) {
				t.Errorf("input was modified by unmarshaling: want %x, got %x", orig, data)
			}

			assertHardStateEqual(t, &tc.state, &got)

			// Mutating the input after decoding must not change the hard state: its
			// vote is a copy of the bytes that it was decoded from.
			for i := range data {
				data[i] = 0xff
			}

			assertHardStateEqual(t, &tc.state, &got)
		})
	}
}

func TestHardStateUnmarshalBinaryInvalid(t *testing.T) {
	check := func(t *testing.T, data []byte, wantErr error) {
		t.Helper()
		orig := bytes.Clone(data)

		prior := priorHardState()
		got := priorHardState()

		err := got.UnmarshalBinary(data)
		if !errors.Is(err, wantErr) {
			t.Fatalf("unexpected error: want %v, got %v", wantErr, err)
		}

		// Decoding must not modify the input when it fails either.
		if !bytes.Equal(data, orig) {
			t.Errorf("input was modified by unmarshaling: want %x, got %x", orig, data)
		}

		// A hard state that could not be decoded must not be modified.
		assertHardStateEqual(t, &prior, &got)
	}

	t.Run("frame", func(t *testing.T) {
		for _, tc := range invalidFrames(hardStateEncoding()) {
			t.Run(tc.name, func(t *testing.T) {
				check(t, tc.data, tc.wantErr)
			})
		}
	})

	t.Run("encoding", func(t *testing.T) {
		for _, tc := range hardStateInvalid {
			t.Run(tc.name, func(t *testing.T) {
				check(t, frame(tc.data), tc.wantErr)
			})
		}
	})
}

func TestHardStateTrailingData(t *testing.T) {
	encoding := hardStateEncoding()
	want := HardState{Term: 1, Vote: seqVote, Commit: 2}

	// Bytes that would be decoded as another hard state, or as part of this one, if
	// they were not rejected.
	trailing := [][]byte{{0x00}, {0xff}, {0x00, 0x00, 0xff}, encoding, frame(encoding)}

	// The data that is unmarshaled must be exactly one frame: the bytes that follow
	// it are found before any of it is decoded, so the hard state is not modified.
	t.Run("after the frame", func(t *testing.T) {
		for i, extra := range trailing {
			t.Run(fmt.Sprintf("trailing %d", i), func(t *testing.T) {
				prior := priorHardState()
				got := priorHardState()

				err := got.UnmarshalBinary(wire(frame(encoding), extra))
				if !errors.Is(err, lani.ErrTrailingData) {
					t.Fatalf("unexpected error: want %v, got %v", lani.ErrTrailingData, err)
				}

				assertHardStateEqual(t, &prior, &got)
			})
		}
	})

	// A stream is one frame after another, so the bytes that follow a frame are
	// left in the reader and are not an error.
	t.Run("after the frame in a stream", func(t *testing.T) {
		for i, extra := range trailing {
			t.Run(fmt.Sprintf("trailing %d", i), func(t *testing.T) {
				src := bytes.NewReader(wire(frame(encoding), extra))

				got := priorHardState()
				n, err := got.ReadFrom(src)
				if err != nil {
					t.Fatalf("could not read hard state: %v", err)
				}

				if want := int64(len(frame(encoding))); n != want {
					t.Errorf("unexpected number of bytes read: want %d, got %d", want, n)
				}

				if src.Len() != len(extra) {
					t.Errorf("expected %d bytes to be left in the reader, got %d", len(extra), src.Len())
				}

				assertHardStateEqual(t, &want, &got)
			})
		}
	})

	// The frame must be exactly one encoding: bytes that remain inside of it after
	// the hard state is decoded are an error, and all of the frame is read from a
	// stream. They are only found once the hard state has been decoded from the
	// frame, but the hard state that was decoded is rejected with them: the hard
	// state is not modified.
	t.Run("inside of the frame", func(t *testing.T) {
		for i, extra := range trailing {
			t.Run(fmt.Sprintf("trailing %d", i), func(t *testing.T) {
				data := frame(encoding, extra)
				prior := priorHardState()

				got := priorHardState()
				if err := got.UnmarshalBinary(data); !errors.Is(err, lani.ErrTrailingData) {
					t.Fatalf("unexpected error unmarshaling: want %v, got %v", lani.ErrTrailingData, err)
				}

				assertHardStateEqual(t, &prior, &got)

				got = priorHardState()
				n, err := got.ReadFrom(bytes.NewReader(data))
				if !errors.Is(err, lani.ErrTrailingData) {
					t.Fatalf("unexpected error reading: want %v, got %v", lani.ErrTrailingData, err)
				}

				if n != int64(len(data)) {
					t.Errorf("unexpected number of bytes read: want %d, got %d", len(data), n)
				}

				assertHardStateEqual(t, &prior, &got)
			})
		}
	})
}

func TestHardStateReadFrom(t *testing.T) {
	// Continuation bytes would change the frame if any were read as part of it.
	trailing := bytes.Repeat([]byte{0xff}, 32)

	for _, tc := range hardStateEncodings {
		t.Run(tc.name, func(t *testing.T) {
			for _, rc := range streamReaders {
				t.Run(rc.name, func(t *testing.T) {
					// The hard state is followed by more of the stream, which must
					// be left in the reader for whatever reads from it next.
					encoded := frame(tc.want)
					stream := wire(encoded, trailing)

					// Every field of a hard state that is decoded into must be replaced.
					got := priorHardState()

					src := bytes.NewReader(stream)
					n, err := got.ReadFrom(rc.wrap(src))
					if err != nil {
						t.Fatalf("could not read hard state: %v", err)
					}

					if n != int64(len(encoded)) {
						t.Errorf("unexpected number of bytes read: want %d, got %d", len(encoded), n)
					}

					if consumed := int64(len(stream) - src.Len()); consumed != n {
						t.Errorf("reported %d bytes read but consumed %d bytes from the reader", n, consumed)
					}

					assertHardStateEqual(t, &tc.state, &got)
				})
			}
		})
	}
}

func TestHardStateReadFromInvalid(t *testing.T) {
	// Nothing is read after the bytes that show that the input is not a frame.
	t.Run("frame", func(t *testing.T) {
		for _, tc := range invalidFrames(hardStateEncoding()) {
			t.Run(tc.name, func(t *testing.T) {
				for _, rc := range streamReaders {
					t.Run(rc.name, func(t *testing.T) {
						prior := priorHardState()
						got := priorHardState()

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

						// A hard state that could not be decoded must not be modified.
						assertHardStateEqual(t, &prior, &got)
					})
				}
			})
		}
	})

	// All of a frame is read before its encoding is decoded, so a hard state that
	// cannot be decoded leaves the reader at the start of whatever follows it.
	t.Run("encoding", func(t *testing.T) {
		next := HardState{Term: 7, Vote: maxVote, Commit: 42}
		following, err := next.MarshalBinary()
		if err != nil {
			t.Fatalf("could not marshal hard state: %v", err)
		}

		for _, tc := range hardStateInvalid {
			t.Run(tc.name, func(t *testing.T) {
				for _, rc := range streamReaders {
					t.Run(rc.name, func(t *testing.T) {
						invalid := frame(tc.data)
						stream := wire(invalid, following)

						prior := priorHardState()
						got := priorHardState()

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

						// A hard state that could not be decoded must not be modified.
						assertHardStateEqual(t, &prior, &got)

						if n, err = got.ReadFrom(r); err != nil || n != int64(len(following)) {
							t.Fatalf("could not read the hard state that follows: read %d of %d bytes: %v", n, len(following), err)
						}

						assertHardStateEqual(t, &next, &got)
					})
				}
			})
		}
	})
}

func TestHardStateReadFromSequence(t *testing.T) {
	// The hard states that a replica persists as it votes, commits, and changes term.
	states := []HardState{
		{},
		{Term: 1, Vote: seqVote},
		{Term: 1, Vote: seqVote, Commit: 1},
		{Term: 1, Vote: seqVote, Commit: 127},
		{Term: 2, Commit: 128},
		{Term: 2, Vote: maxVote, Commit: 128},
		{Term: 300, Vote: maxVote, Commit: 16384},
		{Term: math.MaxUint64, Vote: seqVote, Commit: math.MaxUint64},
		{Term: 3, Commit: 7},
	}

	var buf bytes.Buffer
	sizes := make([]int64, len(states))
	for i := range states {
		var err error
		if sizes[i], err = states[i].WriteTo(&buf); err != nil {
			t.Fatalf("could not write hard state %d: %v", i, err)
		}
	}

	for _, rc := range streamReaders {
		t.Run(rc.name, func(t *testing.T) {
			// Every hard state must be read back in order, each read leaving the
			// reader at the start of the next hard state and replacing the hard
			// state that was read before it.
			src := bytes.NewReader(buf.Bytes())
			r := rc.wrap(src)

			var got HardState
			for i := range states {
				n, err := got.ReadFrom(r)
				if err != nil {
					t.Fatalf("could not read hard state %d: %v", i, err)
				}

				if n != sizes[i] {
					t.Errorf("unexpected number of bytes read for hard state %d: want %d, got %d", i, sizes[i], n)
				}

				assertHardStateEqual(t, &states[i], &got)
			}

			// The end of the stream is only a clean EOF on a hard state boundary.
			prior := priorHardState()
			got = priorHardState()

			n, err := got.ReadFrom(r)
			if !errors.Is(err, io.EOF) {
				t.Fatalf("unexpected error at the end of the stream: want %v, got %v", io.EOF, err)
			}

			if n != 0 {
				t.Errorf("expected no bytes read at the end of the stream, got %d", n)
			}

			assertHardStateEqual(t, &prior, &got)
		})
	}
}

func TestHardStateReadFromError(t *testing.T) {
	tests := []struct {
		name  string
		state HardState
	}{
		{name: "zero value", state: HardState{}},
		{name: "single byte varints", state: HardState{Term: 1, Vote: seqVote, Commit: 2}},
		{name: "longest encoding", state: HardState{Term: math.MaxUint64, Vote: maxVote, Commit: math.MaxUint64}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			data, err := tc.state.MarshalBinary()
			if err != nil {
				t.Fatalf("could not marshal hard state: %v", err)
			}

			// The reader fails before the hard state and after every byte of it but
			// the last: in the size of the frame and in every field of the hard state.
			for read := range len(data) {
				prior := priorHardState()
				got := priorHardState()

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

				assertHardStateEqual(t, &prior, &got)
			}
		})
	}
}

func TestHardStateWriteTo(t *testing.T) {
	for _, tc := range hardStateEncodings {
		t.Run(tc.name, func(t *testing.T) {
			orig := tc.state
			encoded := frame(tc.want)

			// The hard state is written after whatever the writer already holds.
			prefix := []byte("prefix")
			w := &recordWriter{}
			w.Buffer.Write(prefix)

			n, err := tc.state.WriteTo(w)
			if err != nil {
				t.Fatalf("could not write hard state: %v", err)
			}

			if n != int64(len(encoded)) {
				t.Errorf("unexpected number of bytes written: want %d, got %d", len(encoded), n)
			}

			// Exactly the frame must be written, with no padding after it.
			if want := wire(prefix, encoded); !bytes.Equal(w.Bytes(), want) {
				t.Errorf("unexpected bytes written:\nwant %x\ngot  %x", want, w.Bytes())
			}

			// The frame is written all at once so that a writer that is shared is
			// not given part of a hard state.
			if w.calls != 1 {
				t.Errorf("expected the hard state to be written in a single write, got %d writes", w.calls)
			}

			// Writing must not modify the hard state.
			assertHardStateEqual(t, &orig, &tc.state)
		})
	}
}

func TestHardStateWriteToError(t *testing.T) {
	tests := []struct {
		name  string
		state HardState
	}{
		{name: "zero value", state: HardState{}},
		{name: "single byte varints", state: HardState{Term: 3, Vote: seqVote, Commit: 17}},
		{name: "longest encoding", state: HardState{Term: math.MaxUint64, Vote: maxVote, Commit: math.MaxUint64}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			data, err := tc.state.MarshalBinary()
			if err != nil {
				t.Fatalf("could not marshal hard state: %v", err)
			}

			// The writer fails before the hard state, part way through it, and on
			// its last byte.
			for _, limit := range []int{0, 1, len(data) / 2, len(data) - 1} {
				t.Run(fmt.Sprintf("after %d bytes", limit), func(t *testing.T) {
					// An error from the writer must be returned as it is, along
					// with the number of bytes that were written before it.
					n, err := tc.state.WriteTo(&limitWriter{limit: limit})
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

// The ways that a hard state is encoded and then decoded into another hard state.
var hardStateCodecs = []struct {
	name      string
	roundTrip func(src, dst *HardState) error
}{
	{
		name: "binary",
		roundTrip: func(src, dst *HardState) error {
			data, err := src.MarshalBinary()
			if err != nil {
				return err
			}
			return dst.UnmarshalBinary(data)
		},
	},
	{
		name: "append",
		roundTrip: func(src, dst *HardState) error {
			data, err := src.AppendBinary(nil)
			if err != nil {
				return err
			}
			return dst.UnmarshalBinary(data)
		},
	},
	{
		name: "stream",
		roundTrip: func(src, dst *HardState) error {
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
		roundTrip: func(src, dst *HardState) error {
			encoder := lani.NewEncoder(nil)
			if _, err := src.Encode(encoder); err != nil {
				return err
			}
			return dst.Decode(lani.NewDecoder(encoder.Bytes()))
		},
	},
}

func TestHardStateRoundTrip(t *testing.T) {
	type testCase struct {
		name  string
		state HardState
	}

	tests := []testCase{
		{name: "max uint32", state: HardState{Term: math.MaxUint32, Vote: seqVote, Commit: math.MaxUint32}},
		{name: "above max uint32", state: HardState{Term: math.MaxUint32 + 1, Vote: seqVote, Commit: math.MaxUint32 + 1}},
		{name: "max int64", state: HardState{Term: math.MaxInt64, Vote: seqVote, Commit: math.MaxInt64}},
		{name: "commit greater than term", state: HardState{Term: 9, Vote: seqVote, Commit: 1 << 40}},
		{name: "vote with only its first byte set", state: HardState{Term: 3, Vote: pid.PID{0: 0x01}, Commit: 17}},
		{name: "vote with only its last byte set", state: HardState{Term: 3, Vote: pid.PID{15: 0x01}, Commit: 17}},
		{name: "vote that is the bytes of a version and varints", state: HardState{Term: 3, Vote: pid.PID{v1, 0x80, 0x80, 0x01, 0xff, 0x00}, Commit: 17}},
	}

	for _, ec := range hardStateEncodings {
		tests = append(tests, testCase{name: ec.name, state: ec.state})
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			for _, cc := range hardStateCodecs {
				t.Run(cc.name, func(t *testing.T) {
					// Every field of a hard state that is decoded into must be replaced.
					got := priorHardState()
					if err := cc.roundTrip(&tc.state, &got); err != nil {
						t.Fatalf("could not round trip hard state: %v", err)
					}

					assertHardStateEqual(t, &tc.state, &got)

					if !got.Equal(&tc.state) {
						t.Errorf("expected the decoded hard state to be equal to the hard state")
					}
				})
			}
		})
	}
}

func FuzzHardStateUnmarshalBinary(f *testing.F) {
	for _, tc := range hardStateEncodings {
		f.Add(frame(tc.want))
	}

	for _, tc := range invalidFrames(hardStateEncoding()) {
		f.Add(tc.data)
	}

	for _, tc := range hardStateInvalid {
		f.Add(frame(tc.data))
	}

	f.Fuzz(func(t *testing.T, data []byte) {
		orig := bytes.Clone(data)

		// Arbitrary input must return an error rather than panic, and must
		// never be modified.
		state := priorHardState()
		err := state.UnmarshalBinary(data)
		if !bytes.Equal(data, orig) {
			t.Fatalf("input was modified by unmarshaling: want %x, got %x", orig, data)
		}

		// A hard state is only modified by input that it is decoded from.
		if err != nil {
			prior := priorHardState()
			assertHardStateEqual(t, &prior, &state)
			return
		}

		// Anything that decodes successfully must survive a round trip.
		buf, err := state.MarshalBinary()
		if err != nil {
			t.Fatalf("could not marshal decoded hard state: %v", err)
		}

		var got HardState
		if err := got.UnmarshalBinary(buf); err != nil {
			t.Fatalf("could not unmarshal re-encoded hard state: %v", err)
		}

		assertHardStateEqual(t, &state, &got)
	})
}

func FuzzHardStateReadFrom(f *testing.F) {
	for _, tc := range hardStateEncodings {
		f.Add(frame(tc.want))
		f.Add(wire(frame(tc.want), []byte{0xff, 0xff}))
	}

	for _, tc := range invalidFrames(hardStateEncoding()) {
		f.Add(tc.data)
	}

	for _, tc := range hardStateInvalid {
		f.Add(frame(tc.data))
	}

	f.Fuzz(func(t *testing.T, data []byte) {
		got := priorHardState()
		src := bytes.NewReader(data)
		n, err := got.ReadFrom(src)

		if consumed := int64(len(data) - src.Len()); consumed != n {
			t.Fatalf("reported %d bytes read but consumed %d bytes from the reader", n, consumed)
		}

		// Reading a hard state from a stream must agree with decoding the same
		// bytes: the bytes that were read are exactly the frame that the hard state
		// is in.
		var want HardState
		if err == nil {
			if err := want.UnmarshalBinary(data[:n]); err != nil {
				t.Fatalf("read a hard state from %d bytes that could not be unmarshaled: %v", n, err)
			}

			assertHardStateEqual(t, &want, &got)
			return
		}

		// A stream that a hard state cannot be read from is not a marshaled hard state.
		if want.UnmarshalBinary(data) == nil {
			t.Fatalf("unmarshaled a hard state that could not be read from a stream: %v", err)
		}

		// A hard state is only modified by a stream that it is read from.
		prior := priorHardState()
		assertHardStateEqual(t, &prior, &got)
	})
}
