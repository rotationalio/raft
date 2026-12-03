package raft

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"log/slog"
)

const (
	entryBaseSize = 1 + (binary.MaxVarintLen64 * 3)
)

type EntryType uint8

const (
	EntryNormal EntryType = iota
	EntryConfiguration
	numEntryTypes
)

// Returns true if the type is one of the entry types that are defined above.
func (t EntryType) valid() bool {
	return t < numEntryTypes
}

type Entry struct {
	Type  EntryType `json:"type"`  // Entry can either be normal - e.g. a command for the state machine - or a quorum configuration change.
	Term  uint64    `json:"term"`  // Term of the leader that created this entry.
	Index uint64    `json:"index"` // Index of this entry in the log.
	Data  []byte    `json:"data"`  // Data of the entry.
}

func (e Entry) String() string {
	if e.Type == EntryConfiguration {
		return fmt.Sprintf("Configuration{Term: %d, Index: %d}", e.Term, e.Index)
	}
	return fmt.Sprintf("Entry{Term: %d, Index: %d}", e.Term, e.Index)
}

func (e Entry) LogValue() slog.Value {
	if e.Type == EntryConfiguration {
		return slog.GroupValue(
			slog.Bool("configuration", true),
			slog.Uint64("term", e.Term),
			slog.Uint64("index", e.Index),
		)
	}

	return slog.GroupValue(
		slog.Uint64("term", e.Term),
		slog.Uint64("index", e.Index),
		slog.Uint64("length", uint64(len(e.Data))),
	)
}

func (e Entry) IsZero() bool {
	return e.Type == 0 && e.Term == 0 && e.Index == 0 && len(e.Data) == 0
}

// Returns the maximum size of the entry in bytes, though the actual size may be less
// because the integers written are varints rather than fixed-width integers.
func (e Entry) Size() int {
	return entryBaseSize + len(e.Data)
}

// Returns true if and only if the two entries are identical including the type and
// the data value.
func (e *Entry) Equal(other *Entry) bool {
	return e.Type == other.Type && e.Term == other.Term && e.Index == other.Index && bytes.Equal(e.Data, other.Data)
}

// Compares the term and index of the two entries, not the data. Returns -1 if e is
// earlier in the log than other (e.g. has a lower term or index). Returns 1 if e is
// later in the log than other. Returns 0 if the entries are identical.
func (e *Entry) Compare(other *Entry) int {
	switch {
	case e.Term < other.Term:
		return -1
	case e.Term > other.Term:
		return 1
	case e.Index < other.Index:
		return -1
	case e.Index > other.Index:
		return 1
	default:
		return 0
	}
}

func (e Entry) Clone() *Entry {
	return &Entry{
		Type:  e.Type,
		Term:  e.Term,
		Index: e.Index,
		Data:  bytes.Clone(e.Data),
	}
}

func (e Entry) MarshalBinary() ([]byte, error) {
	buf := make([]byte, e.Size())
	n, err := e.MarshalBinaryTo(buf)
	if err != nil {
		return nil, err
	}
	return buf[:n], nil
}

// MarshalBinaryTo encodes the entry into buf and returns the number of bytes
// written; bytes in buf after the encoded entry are not modified.
func (e Entry) MarshalBinaryTo(buf []byte) (i int, _ error) {
	if len(buf) < entryBaseSize+len(e.Data) {
		return 0, io.ErrShortBuffer
	}

	if !e.Type.valid() {
		return 0, ErrUnknownEntryType
	}

	// Write the type as a byte
	buf[i] = byte(e.Type)
	i++

	// Write the term and index as varints
	i += binary.PutUvarint(buf[i:], e.Term)
	i += binary.PutUvarint(buf[i:], e.Index)

	// Write the data length as a varint
	i += binary.PutUvarint(buf[i:], uint64(len(e.Data)))

	// Copy the data after the header
	i += copy(buf[i:], e.Data)

	return i, nil
}

func (e Entry) AppendBinary(buf []byte) (_ []byte, err error) {
	// extend the buffer by the required size, allocating only if necessary
	off := len(buf)
	if buf, err = grow(buf, entryBaseSize+len(e.Data)); err != nil {
		return nil, err
	}

	// encode after the existing contents and trim the unused space
	var n int
	if n, err = e.MarshalBinaryTo(buf[off:]); err != nil {
		return nil, err
	}
	return buf[:off+n], nil
}

// UnmarshalBinary decodes an entry from data, ignoring any bytes that follow it. The
// entry is only modified if it is decoded.
func (e *Entry) UnmarshalBinary(data []byte) error {
	var i, j, k, l int

	// Decode the type as a byte
	if len(data) < 1 {
		return io.ErrUnexpectedEOF
	}

	etype := EntryType(data[0])
	if !etype.valid() {
		return ErrUnknownEntryType
	}
	j++

	// Decode three uint64 varints from the buffer
	header := [3]uint64{}
	for i = range header {
		if j >= len(data) {
			return io.ErrUnexpectedEOF
		}

		k = min(j+binary.MaxVarintLen64, len(data))
		header[i], l = binary.Uvarint(data[j:k])
		if l <= 0 {
			return ErrParseHeader
		}

		j += l
	}

	// The data length is untrusted, so check it against the input before allocating
	if header[2] > uint64(len(data)-j) {
		return io.ErrUnexpectedEOF
	}

	e.Type = etype
	e.Term = header[0]
	e.Index = header[1]
	e.Data = make([]byte, header[2])
	copy(e.Data, data[j:j+int(header[2])])

	return nil
}

// ReadFrom decodes a single entry from r and returns the number of bytes read.
//
// Exactly the bytes of the entry are read and no more, so r is left at the start of
// whatever follows the entry and does not have to be buffered. If r is at EOF before
// any bytes are read, io.EOF is returned; if r ends part way through the entry,
// io.ErrUnexpectedEOF is returned. The entry is only modified if it is decoded.
func (e *Entry) ReadFrom(r io.Reader) (n int64, err error) {
	var (
		buf    [binary.MaxVarintLen64]byte
		header [3]uint64
		m, end int
	)

	one := [1]byte{}
	if _, err = io.ReadFull(r, one[:]); err != nil {
		return n, err
	}
	n++

	// An entry of an unknown type cannot be decoded, so nothing more of it is read.
	etype := EntryType(one[0])
	if !etype.valid() {
		return n, ErrUnknownEntryType
	}

	// Decode the term, index, and data length varints; buf[:end] holds the bytes
	// that have been read from r but have not been decoded yet.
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
				return n, ErrParseHeader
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
	length := header[2]
	data := make([]byte, min(length, readChunk))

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

	e.Type = etype
	e.Term = header[0]
	e.Index = header[1]
	e.Data = data
	return n, nil
}

// WriteTo encodes the entry and writes it to w, returning the number of bytes written.
// If w returns an error, it is returned along with the number of bytes that were
// written before it.
func (e Entry) WriteTo(w io.Writer) (_ int64, err error) {
	var buf []byte
	if buf, err = e.MarshalBinary(); err != nil {
		return 0, err
	}

	var n int
	n, err = w.Write(buf)
	return int64(n), err

}
