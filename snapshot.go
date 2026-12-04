package raft

import (
	"bytes"
	"fmt"
	"io"
	"log/slog"
	"time"

	"go.rtnl.ai/raft/lani"
	"go.rtnl.ai/raft/pid"
)

type Snapshot struct {
	Term    uint64    `json:"term"`    // Term of the last entry in the snapshot (last committed entry before the snapshot)
	Index   uint64    `json:"index"`   // Index of the last entry in the snapshot (last committed entry before the snapshot)
	Leader  pid.PID   `json:"leader"`  // Leader ID of the node that created the snapshot
	Created time.Time `json:"created"` // Timestamp when the snapshot was created
	Data    []byte    `json:"data"`    // Snapshot data (should be the state machines total state)
}

func (s Snapshot) String() string {
	return fmt.Sprintf("Snapshot{Term: %d, Index: %d}", s.Term, s.Index)
}

func (s Snapshot) LogValue() slog.Value {
	return slog.GroupValue(
		slog.Uint64("term", s.Term),
		slog.Uint64("index", s.Index),
		slog.Uint64("length", uint64(len(s.Data))),
	)
}

// Returns true if the term, index, and data are all zero. Ignores secondary metadata.
func (s Snapshot) IsZero() bool {
	return s.Term == 0 && s.Index == 0 && len(s.Data) == 0
}

// The number of bytes that every snapshot is encoded in before its varints and its
// data: a byte for the version and the 16 bytes of the leader.
const snapshotBaseSize = 17

// Returns the exact number of bytes that Encode writes for the snapshot: a byte for the
// version, the 16 bytes of the leader, the varints of the term, index, created
// timestamp, and data length, and the data. It does not include the size of the frame
// that the snapshot is marshaled in.
func (s Snapshot) Size() int {
	return snapshotBaseSize + lani.SizeUvarint(s.Term) + lani.SizeUvarint(s.Index) + lani.SizeTime(s.Created) + lani.SizeUvarint(uint64(len(s.Data))) + len(s.Data)
}

// Returns true if and only if the two snapshots are identical including the secondary
// metadata (so two non-zero snapshots may not be equal).
func (s *Snapshot) Equal(other *Snapshot) bool {
	return (s.Term == other.Term &&
		s.Index == other.Index &&
		s.Leader.Equal(other.Leader) &&
		s.Created.Equal(other.Created) &&
		bytes.Equal(s.Data, other.Data))
}

// Compares the term and index of the two snapshots to determine their relative order
// with respect to the distributed log. Returns -1 if s is earlier in the log than other,
// 1 if s is later in the log than other, and 0 if they are the same.
// NOTE: this is fundamentally different to the Snapshot.Equal() method because a
// return value of 0 does not imply equality, use this method for sorting alone.
func (s *Snapshot) Compare(other *Snapshot) int {
	switch {
	case s.Term < other.Term:
		return -1
	case s.Term > other.Term:
		return 1
	case s.Index < other.Index:
		return -1
	case s.Index > other.Index:
		return 1
	default:
		return 0
	}
}

func (s *Snapshot) Encode(encoder *lani.Encoder) (n int, err error) {
	var m int
	if m, err = encoder.EncodeUint8(version); err != nil {
		return n + m, err
	}
	n += m

	if m, err = encoder.EncodeUint64(s.Term); err != nil {
		return n + m, err
	}
	n += m

	if m, err = encoder.EncodeUint64(s.Index); err != nil {
		return n + m, err
	}
	n += m

	if m, err = encoder.EncodePID(s.Leader); err != nil {
		return n + m, err
	}
	n += m

	if m, err = encoder.EncodeTime(s.Created); err != nil {
		return n + m, err
	}
	n += m

	// TODO: stream encoding of the snapshot data rather than byte copy.
	if m, err = encoder.Encode(s.Data); err != nil {
		return n + m, err
	}
	n += m

	return n, nil
}

func (s *Snapshot) Decode(decoder *lani.Decoder) (err error) {
	if err = checkVersion(decoder); err != nil {
		return err
	}

	t := Snapshot{}
	if t.Term, err = decoder.DecodeUint64(); err != nil {
		return err
	}
	if t.Index, err = decoder.DecodeUint64(); err != nil {
		return err
	}
	if t.Leader, err = decoder.DecodePID(); err != nil {
		return err
	}
	if t.Created, err = decoder.DecodeTime(); err != nil {
		return err
	}
	if t.Data, err = decoder.Decode(); err != nil {
		return err
	}

	*s = t
	return nil
}

func (s *Snapshot) MarshalBinary() ([]byte, error) {
	return lani.Marshal(s)
}

func (s *Snapshot) AppendBinary(buf []byte) (_ []byte, err error) {
	return lani.Append(buf, s)
}

// UnmarshalBinary decodes a snapshot from data, which must be exactly the bytes of one
// marshaled snapshot: lani.ErrTrailingData is returned if any bytes follow it. The
// snapshot is only modified if it is decoded.
func (s *Snapshot) UnmarshalBinary(data []byte) error {
	// Bytes that remain in the frame are only found after the snapshot is decoded
	// from it, so the snapshot is restored if what was decoded has to be rejected.
	prior := *s
	if err := lani.Unmarshal(data, s); err != nil {
		*s = prior
		return err
	}
	return nil
}

// ReadFrom decodes a single snapshot from r and returns the number of bytes read.
// The snapshot is only modified if it is decoded.
func (s *Snapshot) ReadFrom(r io.Reader) (n int64, err error) {
	// Bytes that remain in the frame are only found after the snapshot is decoded
	// from it, so the snapshot is restored if what was decoded has to be rejected.
	prior := *s
	if n, err = lani.ReadFrom(r, s); err != nil {
		*s = prior
		return n, err
	}
	return n, nil
}

// WriteTo encodes the snapshot and writes it to w, returning the number of bytes
// written. If w returns an error, it is returned along with the number of bytes that
// were written before it.
func (s *Snapshot) WriteTo(w io.Writer) (_ int64, err error) {
	return lani.WriteTo(w, s)
}
