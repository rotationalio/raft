package raft

import (
	"encoding/binary"
	"fmt"
	"io"
)

const (
	entryBaseSize = binary.MaxVarintLen64 * 3
)

type Entry struct {
	Term  uint64
	Index uint64
	Data  []byte
}

func (e *Entry) String() string {
	return fmt.Sprintf("Entry{Term: %d, Index: %d}", e.Term, e.Index)
}

func (e *Entry) MarshalBinary() ([]byte, error) {
	buf := make([]byte, entryBaseSize+len(e.Data))
	n, err := e.MarshalBinaryTo(buf)
	if err != nil {
		return nil, err
	}
	return buf[:n], nil
}

// MarshalBinaryTo encodes the entry into buf and returns the number of bytes
// written; bytes in buf after the encoded entry are not modified.
func (e *Entry) MarshalBinaryTo(buf []byte) (int, error) {
	if len(buf) < entryBaseSize+len(e.Data) {
		return 0, io.ErrShortBuffer
	}

	i := 0

	// Write the term and index as varints
	i += binary.PutUvarint(buf[i:], e.Term)
	i += binary.PutUvarint(buf[i:], e.Index)

	// Write the data length as a varint
	i += binary.PutUvarint(buf[i:], uint64(len(e.Data)))

	// Copy the data after the header
	i += copy(buf[i:], e.Data)

	return i, nil
}

func (e *Entry) UnmarshalBinary(data []byte) error {
	var i, j, k, l int

	// Decode three uint64 varints from the buffer
	decoded := [3]uint64{}
	for i = range decoded {
		if j >= len(data) {
			return io.ErrUnexpectedEOF
		}

		k = j + binary.MaxVarintLen64
		if k > len(data) {
			k = len(data)
		}

		decoded[i], l = binary.Uvarint(data[j:k])
		if l <= 0 {
			return ErrParseVarint
		}

		j += l
	}

	// The data length is untrusted, so check it against the input before allocating
	if decoded[2] > uint64(len(data)-j) {
		return io.ErrUnexpectedEOF
	}

	e.Term = decoded[0]
	e.Index = decoded[1]
	e.Data = make([]byte, decoded[2])
	copy(e.Data, data[j:j+int(decoded[2])])

	return nil
}
