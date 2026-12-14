package raft

import (
	"bytes"
	"fmt"
	"io"
	"log/slog"

	"go.rtnl.ai/raft/lani"
)

type EntryType uint8

const (
	EntryNormal EntryType = iota
	EntryConfiguration
	entryTypeTerminator
)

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

// The number of bytes that every entry is encoded in before its varints and its
// data: a byte for the version and a byte for the type.
const entryBaseSize = 2

// Returns the exact number of bytes that Encode writes for the entry: a byte for the
// version, a byte for the type, the varints of the term, index, and data length, and
// the data. It does not include the size of the frame that the entry is marshaled in.
func (e Entry) Size() int {
	return entryBaseSize + lani.SizeUvarint(e.Term) + lani.SizeUvarint(e.Index) + lani.SizeUvarint(uint64(len(e.Data))) + len(e.Data)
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

func (e *Entry) Encode(encoder *lani.Encoder) (n int, err error) {
	// An entry of an unknown type cannot be decoded, so it must not be encoded.
	if !e.Type.Valid() {
		return 0, ErrUnknownEntryType
	}

	var m int
	if m, err = encoder.EncodeUint8(version); err != nil {
		return n + m, err
	}
	n += m

	if m, err = encoder.EncodeUint8(byte(e.Type)); err != nil {
		return n + m, err
	}
	n += m

	if m, err = encoder.EncodeUint64(e.Term); err != nil {
		return n + m, err
	}
	n += m

	if m, err = encoder.EncodeUint64(e.Index); err != nil {
		return n + m, err
	}
	n += m

	if m, err = encoder.Encode(e.Data); err != nil {
		return n + m, err
	}
	n += m

	return n, nil
}

func (e *Entry) Decode(decoder *lani.Decoder) (err error) {
	if err = checkVersion(decoder); err != nil {
		return err
	}

	var etype uint8
	if etype, err = decoder.DecodeUint8(); err != nil {
		return err
	}

	// Make a copy of the entry to avoid modifying the original entry on error.
	f := Entry{}

	f.Type = EntryType(etype)
	if !f.Type.Valid() {
		return ErrUnknownEntryType
	}

	if f.Term, err = decoder.DecodeUint64(); err != nil {
		return err
	}

	if f.Index, err = decoder.DecodeUint64(); err != nil {
		return err
	}

	if f.Data, err = decoder.Decode(); err != nil {
		return err
	}

	*e = f
	return nil
}

func (e *Entry) MarshalBinary() ([]byte, error) {
	return lani.Marshal(e)
}

func (e *Entry) AppendBinary(buf []byte) (_ []byte, err error) {
	return lani.Append(buf, e)
}

// UnmarshalBinary decodes an entry from data, which must be exactly the bytes of one
// marshaled entry: lani.ErrTrailingData is returned if any bytes follow it. The entry
// is only modified if it is decoded.
func (e *Entry) UnmarshalBinary(data []byte) error {
	// Bytes that remain in the frame are only found after the entry is decoded
	// from it, so the entry is restored if what was decoded has to be rejected.
	prior := *e
	if err := lani.Unmarshal(data, e); err != nil {
		*e = prior
		return err
	}
	return nil
}

// ReadFrom decodes a single entry from r and returns the number of bytes read.
//
// Exactly the bytes of the entry are read and no more, so r is left at the start of
// whatever follows the entry and does not have to be buffered. If r is at EOF before
// any bytes are read, io.EOF is returned; if r ends part way through the entry,
// io.ErrUnexpectedEOF is returned. The entry is only modified if it is decoded.
func (e *Entry) ReadFrom(r io.Reader) (n int64, err error) {
	// Bytes that remain in the frame are only found after the entry is decoded
	// from it, so the entry is restored if what was decoded has to be rejected.
	prior := *e
	if n, err = lani.ReadFrom(r, e); err != nil {
		*e = prior
		return n, err
	}
	return n, nil
}

// WriteTo encodes the entry and writes it to w, returning the number of bytes written.
// If w returns an error, it is returned along with the number of bytes that were
// written before it.
func (e *Entry) WriteTo(w io.Writer) (_ int64, err error) {
	return lani.WriteTo(w, e)
}

var entryTypeStrings = [...]string{
	"Normal", "Configuration",
}

// Returns true if the type is one of the entry types that are defined above.
func (t EntryType) Valid() bool {
	return t < entryTypeTerminator
}

func (t EntryType) String() string {
	if t >= entryTypeTerminator {
		return "Unknown"
	}
	return entryTypeStrings[t]
}
