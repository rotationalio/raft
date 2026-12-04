package raft

import (
	"fmt"
	"io"
	"log/slog"

	"go.rtnl.ai/raft/lani"
	"go.rtnl.ai/raft/pid"
)

// HardState contains the persistent state of a raft node.
type HardState struct {
	Term   uint64  `json:"term"`   // The last known term of the of the replica
	Vote   pid.PID `json:"vote"`   // The vote of the replica (if made) in the term
	Commit uint64  `json:"commit"` // The index of the highest log entry known to be committed by the majority of the cluster
}

func (h HardState) String() string {
	return fmt.Sprintf("HardState{Term: %d, Vote: %s, Commit: %d}", h.Term, h.Vote, h.Commit)
}

func (h HardState) LogValue() slog.Value {
	return slog.GroupValue(
		slog.Uint64("term", h.Term),
		slog.String("vote", h.Vote.String()),
		slog.Uint64("commit", h.Commit),
	)
}

// Returns true if the term, vote, and commit index are all zero.
func (h HardState) IsZero() bool {
	return h.Term == 0 && h.Vote.IsZero() && h.Commit == 0
}

// The number of bytes that every hard state is encoded in before its varints: a
// byte for the version and the 16 bytes of the vote.
const hardStateBaseSize = 17

// Returns the exact number of bytes that Encode writes for the hard state: a byte for
// the version, the 16 bytes of the vote, and the varints of the term and the commit
// index. It does not include the size of the frame that the hard state is marshaled in.
func (h HardState) Size() int {
	return hardStateBaseSize + lani.SizeUvarint(h.Term) + lani.SizeUvarint(h.Commit)
}

// Returns true if and only if the two hard states are identical including the vote.
func (h *HardState) Equal(other *HardState) bool {
	return h.Term == other.Term && h.Vote.Equal(other.Vote) && h.Commit == other.Commit
}

// Compares the term and commit index of the two hard states to determine their
// relative order with respect to the progress of the replica. Returns -1 if h is
// earlier than other (e.g. has a lower term or commit index), 1 if h is later than
// other, and 0 if they are the same.
// NOTE: this is fundamentally different to the HardState.Equal() method because the
// vote is not compared, so a return value of 0 does not imply equality, use this
// method for sorting alone.
func (h *HardState) Compare(other *HardState) int {
	switch {
	case h.Term < other.Term:
		return -1
	case h.Term > other.Term:
		return 1
	case h.Commit < other.Commit:
		return -1
	case h.Commit > other.Commit:
		return 1
	default:
		return 0
	}
}

func (h *HardState) Encode(encoder *lani.Encoder) (n int, err error) {
	var m int
	if m, err = encoder.EncodeUint8(version); err != nil {
		return n + m, err
	}
	n += m

	if m, err = encoder.EncodeUint64(h.Term); err != nil {
		return n + m, err
	}
	n += m

	if m, err = encoder.EncodePID(h.Vote); err != nil {
		return n + m, err
	}
	n += m

	if m, err = encoder.EncodeUint64(h.Commit); err != nil {
		return n + m, err
	}
	n += m

	return n, nil
}

func (h *HardState) Decode(decoder *lani.Decoder) (err error) {
	if err = checkVersion(decoder); err != nil {
		return err
	}

	// Make a copy of the hard state to avoid modifying the original on error.
	s := HardState{}
	if s.Term, err = decoder.DecodeUint64(); err != nil {
		return err
	}
	if s.Vote, err = decoder.DecodePID(); err != nil {
		return err
	}
	if s.Commit, err = decoder.DecodeUint64(); err != nil {
		return err
	}

	*h = s
	return nil
}

func (h *HardState) MarshalBinary() ([]byte, error) {
	return lani.Marshal(h)
}

func (h *HardState) AppendBinary(buf []byte) (_ []byte, err error) {
	return lani.Append(buf, h)
}

// UnmarshalBinary decodes a hard state from data, which must be exactly the bytes of
// one marshaled hard state: lani.ErrTrailingData is returned if any bytes follow it.
// The hard state is only modified if it is decoded.
func (h *HardState) UnmarshalBinary(data []byte) error {
	// Bytes that remain in the frame are only found after the hard state is decoded
	// from it, so the hard state is restored if what was decoded has to be rejected.
	prior := *h
	if err := lani.Unmarshal(data, h); err != nil {
		*h = prior
		return err
	}
	return nil
}

// ReadFrom decodes a single hard state from r and returns the number of bytes read.
// The hard state is only modified if it is decoded.
func (h *HardState) ReadFrom(r io.Reader) (n int64, err error) {
	// Bytes that remain in the frame are only found after the hard state is decoded
	// from it, so the hard state is restored if what was decoded has to be rejected.
	prior := *h
	if n, err = lani.ReadFrom(r, h); err != nil {
		*h = prior
		return n, err
	}
	return n, nil
}

// WriteTo encodes the hard state and writes it to w, returning the number of bytes
// written. If w returns an error, it is returned along with the number of bytes that
// were written before it.
func (h *HardState) WriteTo(w io.Writer) (_ int64, err error) {
	return lani.WriteTo(w, h)
}
