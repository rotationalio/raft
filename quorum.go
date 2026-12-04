package raft

import (
	"io"
	"slices"

	"go.rtnl.ai/raft/lani"
	"go.rtnl.ai/raft/pid"
)

// Quorum represents a configuration of the peers and replicas in the cluster that
// make state machine decisions (or apply them). Since Raft supports online changes in
// configuration, the Quorum must be saved to disk and restored after a restart to
// ensure the node is behaving as expected.
type Quorum struct {
	Peers    []pid.PID `json:"peers"`    // Nodes that vote as members of the quorum (e.g. voters).
	Replicas []pid.PID `json:"replicas"` // Nodes that learn of state machine decisions but do not vote (e.g. learners).
	Outgoing []pid.PID `json:"outgoing"` // Peers that are departing the quorum and will no longer receive messages.
	Demoted  []pid.PID `json:"demoted"`  // Peers that are becoming learners and will no longer vote.
}

//============================================================================
// Quorum Methods
//============================================================================

// Returns true if there are no peers, replicas, outgoing, or demoted nodes.
func (q Quorum) IsZero() bool {
	return len(q.Peers) == 0 && len(q.Replicas) == 0 && len(q.Outgoing) == 0 && len(q.Demoted) == 0
}

// The number of bytes that every quorum is encoded in before its lists of PIDs: a
// byte for the version.
const quorumBaseSize = 1

// Returns the exact number of bytes that Encode writes for the quorum: a byte for the
// version and then, for each of the peers, replicas, outgoing, and demoted lists, the
// varint of its length and the 16 bytes of each of its PIDs. It does not include the
// size of the frame that the quorum is marshaled in.
func (q Quorum) Size() int {
	return quorumBaseSize + lani.SizePIDSlice(q.Peers) + lani.SizePIDSlice(q.Replicas) + lani.SizePIDSlice(q.Outgoing) + lani.SizePIDSlice(q.Demoted)
}

// Returns true if and only if the two quorums are identical: every list must have the
// same PIDs in the same order, though a nil list is equal to an empty one.
func (q *Quorum) Equal(other *Quorum) bool {
	return (slices.Equal(q.Peers, other.Peers) &&
		slices.Equal(q.Replicas, other.Replicas) &&
		slices.Equal(q.Outgoing, other.Outgoing) &&
		slices.Equal(q.Demoted, other.Demoted))
}

// Compares the two quorums list by list: the peers, then the replicas, the outgoing,
// and the demoted. Lists are compared PID by PID in order, and a list that is the
// prefix of another is the lesser of the two. Returns -1 if q sorts before other, 1
// if q sorts after other, and 0 if they are equal. A quorum has no position in the
// log, so the order is only meaningful for sorting quorums deterministically.
func (q *Quorum) Compare(other *Quorum) int {
	if c := slices.CompareFunc(q.Peers, other.Peers, pid.PID.Compare); c != 0 {
		return c
	}
	if c := slices.CompareFunc(q.Replicas, other.Replicas, pid.PID.Compare); c != 0 {
		return c
	}
	if c := slices.CompareFunc(q.Outgoing, other.Outgoing, pid.PID.Compare); c != 0 {
		return c
	}
	return slices.CompareFunc(q.Demoted, other.Demoted, pid.PID.Compare)
}

func (q *Quorum) Encode(encoder *lani.Encoder) (n int, err error) {
	var m int
	if m, err = encoder.EncodeUint8(version); err != nil {
		return n + m, err
	}
	n += m

	if m, err = encoder.EncodePIDSlice(q.Peers); err != nil {
		return n + m, err
	}
	n += m

	if m, err = encoder.EncodePIDSlice(q.Replicas); err != nil {
		return n + m, err
	}
	n += m

	if m, err = encoder.EncodePIDSlice(q.Outgoing); err != nil {
		return n + m, err
	}
	n += m

	if m, err = encoder.EncodePIDSlice(q.Demoted); err != nil {
		return n + m, err
	}
	n += m

	return n, nil
}

func (q *Quorum) Decode(decoder *lani.Decoder) (err error) {
	if err = checkVersion(decoder); err != nil {
		return err
	}

	// Make a copy of the quorum to avoid modifying the original quorum on error. The
	// lists are decoded into new slices so that the lists of the original quorum
	// are not written to either.
	r := Quorum{}
	if r.Peers, err = decoder.DecodePIDSlice(); err != nil {
		return err
	}
	if r.Replicas, err = decoder.DecodePIDSlice(); err != nil {
		return err
	}
	if r.Outgoing, err = decoder.DecodePIDSlice(); err != nil {
		return err
	}
	if r.Demoted, err = decoder.DecodePIDSlice(); err != nil {
		return err
	}

	*q = r
	return nil
}

func (q *Quorum) MarshalBinary() ([]byte, error) {
	return lani.Marshal(q)
}

func (q *Quorum) AppendBinary(buf []byte) (_ []byte, err error) {
	return lani.Append(buf, q)
}

// UnmarshalBinary decodes a quorum from data, which must be exactly the bytes of one
// marshaled quorum: lani.ErrTrailingData is returned if any bytes follow it. The
// quorum is only modified if it is decoded.
func (q *Quorum) UnmarshalBinary(data []byte) error {
	// Bytes that remain in the frame are only found after the quorum is decoded
	// from it, so the quorum is restored if what was decoded has to be rejected.
	prior := *q
	if err := lani.Unmarshal(data, q); err != nil {
		*q = prior
		return err
	}
	return nil
}

// ReadFrom decodes a single quorum from r and returns the number of bytes read.
// The quorum is only modified if it is decoded.
func (q *Quorum) ReadFrom(r io.Reader) (n int64, err error) {
	// Bytes that remain in the frame are only found after the quorum is decoded
	// from it, so the quorum is restored if what was decoded has to be rejected.
	prior := *q
	if n, err = lani.ReadFrom(r, q); err != nil {
		*q = prior
		return n, err
	}
	return n, nil
}

// WriteTo encodes the quorum and writes it to w, returning the number of bytes
// written. If w returns an error, it is returned along with the number of bytes that
// were written before it.
func (q *Quorum) WriteTo(w io.Writer) (_ int64, err error) {
	return lani.WriteTo(w, q)
}
