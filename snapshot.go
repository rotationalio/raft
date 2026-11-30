package raft

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"log/slog"
	"time"

	"go.rtnl.ai/raft/pid"
)

const (
	snapshotBaseSize = 16 + (binary.MaxVarintLen64 * 4)

	// The most data that ReadFrom allocates before any of it has been received.
	snapshotReadChunk = 1 << 20
)

type Snapshot struct {
	Term    uint64    // Term of the last entry in the snapshot (last committed entry before the snapshot)
	Index   uint64    // Index of the last entry in the snapshot (last committed entry before the snapshot)
	Leader  pid.PID   // Leader ID of the node that created the snapshot
	Created time.Time // Timestamp when the snapshot was created
	Data    []byte    // Snapshot data (should be the state machines total state)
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

// Returns the maximum size of the snapshot in bytes, though the actual size may be less
// because the integers written are varints rather than fixed-width integers.
func (s Snapshot) Size() int {
	return snapshotBaseSize + len(s.Data)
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

func (s Snapshot) MarshalBinary() ([]byte, error) {
	buf := make([]byte, s.Size())
	n, err := s.MarshalBinaryTo(buf)
	if err != nil {
		return nil, err
	}
	return buf[:n], nil
}

func (s Snapshot) MarshalBinaryTo(buf []byte) (i int, _ error) {
	if len(buf) < s.Size() {
		return 0, io.ErrShortBuffer
	}

	// Header order: leader, term, index, created timestamp, data length

	// Write the leader as a PID
	if n, err := s.Leader.MarshalBinaryTo(buf[i:]); err != nil {
		return i + n, err
	} else {
		i += n
	}

	// Write the term, index, created time stamp, and data length as varints
	i += binary.PutUvarint(buf[i:], s.Term)
	i += binary.PutUvarint(buf[i:], s.Index)

	// Write the created timestamp as a varint; see encodeTimestamp for its encoding.
	i += binary.PutUvarint(buf[i:], encodeTimestamp(s.Created))

	// Write the data length as a varint
	i += binary.PutUvarint(buf[i:], uint64(len(s.Data)))

	// Copy the data after the header
	i += copy(buf[i:], s.Data)

	return i, nil
}

func (s Snapshot) AppendBinary(buf []byte) (_ []byte, err error) {
	// extend the buffer by the required size, allocating only if necessary
	off := len(buf)
	if buf, err = grow(buf, s.Size()); err != nil {
		return nil, err
	}

	// encode after the existing contents and trim the unused space
	var n int
	if n, err = s.MarshalBinaryTo(buf[off:]); err != nil {
		return nil, err
	}
	return buf[:off+n], nil
}

func (s *Snapshot) UnmarshalBinary(data []byte) error {
	var i, j, k, l int

	// Decode the leader as a PID
	if j+16 > len(data) {
		return io.ErrUnexpectedEOF
	}

	// Decode the leader as a PID
	leader := make([]byte, 16)
	copy(leader, data[j:j+16])
	j += 16

	// Decode the term, index, created timestamp, and data length as varints
	header := [4]uint64{}
	for i = range header {
		if j >= len(data) {
			return io.ErrUnexpectedEOF
		}

		k = j + binary.MaxVarintLen64
		if k > len(data) {
			k = len(data)
		}

		header[i], l = binary.Uvarint(data[j:k])
		if l <= 0 {
			return ErrParseVarint
		}

		j += l
	}

	// The data length is untrusted, so check it against the input before allocating
	if header[3] > uint64(len(data)-j) {
		return io.ErrUnexpectedEOF
	}

	s.Term = header[0]
	s.Index = header[1]
	s.Leader = pid.PID(leader)
	s.Created = decodeTimestamp(header[2])
	s.Data = make([]byte, header[3])
	copy(s.Data, data[j:j+int(header[3])])

	return nil
}

func (s *Snapshot) ReadFrom(r io.Reader) (n int64, err error) {
	var (
		buf    [binary.MaxVarintLen64]byte
		header [4]uint64
		m, end int
	)

	// Decode the leader as a PID
	leader := make([]byte, 16)
	m, err = io.ReadFull(r, leader[:])
	n += int64(m)

	if err != nil {
		return n, err
	}

	// Decode the term and index as varints; buf[:end] holds the bytes that have been
	// read from r but have not been decoded yet.
	for i := range header {
		for {
			var l int
			if header[i], l = binary.Uvarint(buf[:end]); l > 0 {
				// Keep the bytes that follow this varint for the next one.
				end = copy(buf[:], buf[l:end])
				break
			}

			// Uvarint reports a full buffer of continuation bytes as incomplete.
			if l < 0 || end == len(buf) {
				return n, ErrParseVarint
			}

			// This varint needs at least one more byte, as does every varint after
			// it; reading any more than that could read past the end of the entry.
			need := min(len(header)-i, len(buf)-end)
			m, err = io.ReadFull(r, buf[end:end+need])
			n += int64(m)
			end += m

			if err != nil {
				if err == io.EOF && n > 0 {
					err = io.ErrUnexpectedEOF
				}
				return n, err
			}
		}
	}

	// The data length is untrusted and cannot be checked against a stream, so the
	// allocation grows as the data is received instead of being made up front.
	length := header[3]
	data := make([]byte, min(length, snapshotReadChunk))

	for off := 0; ; {
		m, err = io.ReadFull(r, data[off:])
		n += int64(m)

		if err != nil {
			if err == io.EOF {
				err = io.ErrUnexpectedEOF
			}
			return n, err
		}

		if off = len(data); uint64(off) == length {
			break
		}

		// Double the allocation, but never beyond the remaining length of the data.
		if data, err = grow(data, int(min(length-uint64(off), uint64(off)))); err != nil {
			return n, err
		}
	}

	s.Term = header[0]
	s.Index = header[1]
	s.Leader = pid.PID(leader)
	s.Created = decodeTimestamp(header[2])
	s.Data = data
	return n, nil
}

// WriteTo encodes the snapshot and writes it to w, returning the number of bytes
// written. If w returns an error, it is returned along with the number of bytes that
// were written before it.
func (s Snapshot) WriteTo(w io.Writer) (_ int64, err error) {
	var buf []byte
	if buf, err = s.MarshalBinary(); err != nil {
		return 0, err
	}

	var n int
	n, err = w.Write(buf)
	return int64(n), err
}
