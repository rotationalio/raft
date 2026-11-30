package pid

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"strconv"
	"sync"
	"uuid"

	"go.rtnl.ai/ulid"
)

// Identifies a replica or process in the cluster. The PID is a 16 byte array whose
// underlying data might be a UUID, ULID, an IPv4 or IPv6 address or a sequential
// number if necessary. This flexibility ensures that replicas can be easily identified
// no matter what kind of system or infrastructure is used.
type PID [16]byte

var None PID = PID{}

func IsZero(pid PID) bool {
	return pid == None
}

// Parse returns the PID of v, which must be a string in the package level string
// encoding, a slice of 16 bytes, an IP address, a uint64, a UUID, a ULID or a PID;
// ErrInvalidType is returned for any other type. Values other than a string or a PID
// are converted by the From* constructor of their type, so like those constructors
// they select the package level string encoding if it has not been selected yet.
func Parse(v any) (PID, error) {
	switch v := v.(type) {
	case string:
		return decode(v)
	case []byte:
		return FromBytes(v)
	case net.IP:
		return FromIP(v)
	case uint64:
		return FromUint64(v), nil
	case uuid.UUID:
		return FromUUID(v), nil
	case ulid.ULID:
		return FromULID(v), nil
	case PID:
		return v, nil
	default:
		return PID{}, fmt.Errorf("%w: %T", ErrInvalidType, v)
	}
}

// Returns the string representation of the PID in the package level string encoding,
// which is the UUID representation unless another encoding has been selected.
func (pid PID) String() string {
	return encode(pid)
}

func (pid PID) Equal(other PID) bool {
	return pid.Compare(other) == 0
}

func (pid PID) IsZero() bool {
	return IsZero(pid)
}

func (pid PID) Compare(other PID) int {
	return bytes.Compare(pid[:], other[:])
}

func (pid PID) Clone() PID {
	return PID(pid)
}

func (pid PID) MarshalBinary() ([]byte, error) {
	return pid[:], nil
}

// MarshalBinaryTo writes the 16 bytes of the PID to the start of buf and returns the
// number of bytes written. If buf is shorter than 16 bytes, io.ErrShortBuffer is
// returned and nothing is written.
func (pid PID) MarshalBinaryTo(buf []byte) (int, error) {
	if len(buf) < 16 {
		return 0, io.ErrShortBuffer
	}
	copy(buf[:], pid[:])
	return 16, nil
}

func (pid *PID) UnmarshalBinary(data []byte) error {
	if len(data) != 16 {
		return ErrLength
	}

	copy(pid[:], data)
	return nil
}

func (pid PID) WriteTo(w io.Writer) (_ int64, err error) {
	n, err := w.Write(pid[:])
	if err == nil && n != 16 {
		err = io.ErrShortWrite
	}
	return int64(n), err
}

// ReadFrom decodes a PID from r and returns the number of bytes read.
//
// Exactly 16 bytes are read and no more. If r is at EOF before any bytes are read,
// io.EOF is returned; if r ends part way through the PID, io.ErrUnexpectedEOF is
// returned. The PID is only modified if it is decoded.
func (pid *PID) ReadFrom(r io.Reader) (int64, error) {
	// Reading into the PID avoids an allocation, so it is restored if the read fails.
	prior := *pid

	n, err := io.ReadFull(r, pid[:])
	if err != nil {
		*pid = prior
		return int64(n), err
	}

	return int64(n), nil
}

//============================================================================
// Text and JSON marshaling and unmarshaling
//============================================================================

// MarshalText encodes the PID in the package level string encoding. Unlike String,
// the zero PID is encoded as empty text rather than as the encoding of 16 zero bytes.
func (pid PID) MarshalText() ([]byte, error) {
	if pid.IsZero() {
		return nil, nil
	}
	return []byte(pid.String()), nil
}

// UnmarshalText decodes a PID from the package level string encoding. Empty text is
// the zero PID, and the PID is only modified if it is decoded.
func (pid *PID) UnmarshalText(data []byte) (err error) {
	if len(data) == 0 {
		*pid = None
		return nil
	}

	var parsed PID
	if parsed, err = decode(string(data)); err != nil {
		return err
	}
	*pid = parsed
	return nil
}

var nullBytes = []byte("null")

// MarshalJSON encodes the PID as the JSON string of its text, so like MarshalText the
// zero PID is encoded as the empty string. It is not encoded as null, which
// UnmarshalJSON ignores and so would not decode back to the zero PID.
func (pid PID) MarshalJSON() ([]byte, error) {
	if pid.IsZero() {
		return []byte(`""`), nil
	}
	return json.Marshal(encode(pid))
}

// UnmarshalJSON decodes a PID from the JSON string of its representation in the
// package level string encoding, where the empty string is the zero PID. By
// convention a JSON null is a no-op, and the PID is only modified if it is decoded.
func (pid *PID) UnmarshalJSON(data []byte) (err error) {
	if bytes.Equal(data, nullBytes) {
		return nil
	}

	var s string
	if err := json.Unmarshal(data, &s); err != nil {
		return err
	}

	var parsed PID
	if parsed, err = decode(s); err != nil {
		return err
	}

	*pid = parsed
	return nil
}

//============================================================================
// Constructors
//============================================================================

// The From* constructors select the package level string encoding of their type if no
// encoding has been selected yet (see SetStringEncoding), which a constructor that
// returns an error does not do.

func FromUUID(id uuid.UUID) PID {
	setEncoding(UUIDStrEncoder, UUIDStrDecoder)
	return fromUUID(id)
}

func fromUUID(id uuid.UUID) PID {
	return PID(id)
}

func FromULID(id ulid.ULID) PID {
	setEncoding(ULIDStrEncoder, ULIDStrDecoder)
	return fromULID(id)
}

func fromULID(id ulid.ULID) PID {
	return PID(id)
}

// Returns the PID of exactly 16 bytes, or ErrLength if b is of any other length.
func FromBytes(b []byte) (PID, error) {
	pid, err := fromBytes(b)
	if err != nil {
		return PID{}, err
	}

	setEncoding(BytesStrEncoder, BytesStrDecoder)
	return pid, nil
}

func fromBytes(b []byte) (PID, error) {
	if len(b) != 16 {
		return PID{}, ErrLength
	}
	return PID(b), nil
}

// Returns the PID of an IPv4 or IPv6 address. An IPv4 address is stored in its IPv4
// mapped IPv6 form, so its 4 byte and 16 byte representations have the same PID.
// Returns ErrInvalidIP if ip is not a valid address, e.g. if it is nil or of any other
// length.
func FromIP(ip net.IP) (PID, error) {
	pid, err := fromIP(ip)
	if err != nil {
		return PID{}, err
	}

	setEncoding(IPStrEncoder, IPStrDecoder)
	return pid, nil
}

func fromIP(ip net.IP) (PID, error) {
	addr := ip.To16()
	if addr == nil {
		return PID{}, ErrInvalidIP
	}

	return PID(addr), nil
}

// Returns the PID of a number, which is stored big endian in the first 8 bytes of the
// PID so that PIDs sort in the order of their numbers.
func FromUint64(n uint64) PID {
	setEncoding(Uint64StrEncoder, Uint64StrDecoder)
	return fromUint64(n)
}

func fromUint64(n uint64) PID {
	var pid PID
	binary.BigEndian.PutUint64(pid[:], n)
	return pid
}

//============================================================================
// Default String encoding and decoding functions
//============================================================================

// Stringifies a PID to a string representation.
type StrEncoder func(pid PID) string

// Decodes a string representation of a PID to a PID.
type StrDecoder func(s string) (PID, error)

// Package level string encoding and decoding functions
var (
	mu        sync.RWMutex
	encoder   StrEncoder = UUIDStrEncoder
	decoder   StrDecoder = UUIDStrDecoder
	setOnFrom bool       = true
)

// Sets the package level string encoding and decoding functions. This fundamentally
// changes the behavior of how PID strings are represented in JSON. We recommend that
// users set this once in an init function to ensure consistency when using JSON; note
// that it should not affect binary encoding and decoding, which is the Raft default.
//
// Note also that if you use one of the From* constructors, the string encoding and
// decoding functions will be set automatically unless specified directly using this
// function. The automatic encoding is that of the first constructor that is called,
// unless a PID was encoded to or decoded from a string before it, in which case the
// default UUID encoding is kept. This function always replaces the encoding.
//
// The zero PID is always empty text and the empty JSON string, whatever the encoding,
// so the functions are not called to marshal the zero PID or to decode an empty string.
func SetStringEncoding(e StrEncoder, d StrDecoder) {
	mu.Lock()
	encoder = e
	decoder = d
	setOnFrom = false
	mu.Unlock()
}

// Sets the package level string encoding and decoding functions unless they have
// already been selected. The From* constructors use this so that the encoding is that
// of the first constructor that is called, and so that it is not changed after it was
// set with SetStringEncoding or after a PID was encoded to or decoded from a string.
func setEncoding(e StrEncoder, d StrDecoder) {
	mu.RLock()
	if setOnFrom {
		mu.RUnlock()
		mu.Lock()
		if setOnFrom {
			encoder = e
			decoder = d
			setOnFrom = false
		}
		mu.Unlock()
	} else {
		mu.RUnlock()
	}
}

// Returns the package level string encoding and decoding functions and prevents the
// From* constructors from changing them after this function is called, so that every
// PID is encoded and decoded consistently.
//
// The functions are returned rather than called here so that they are called without
// the lock held: a function that panics then cannot leave the package locked, and one
// that uses this package cannot deadlock.
func codec() (e StrEncoder, d StrDecoder) {
	mu.RLock()
	if setOnFrom {
		mu.RUnlock()
		mu.Lock()
		setOnFrom = false
		e, d = encoder, decoder
		mu.Unlock()
	} else {
		e, d = encoder, decoder
		mu.RUnlock()
	}
	return e, d
}

// Encodes a PID to the package level string representation and prevents the From*
// constructors from changing the encoding after this function is called.
func encode(pid PID) string {
	e, _ := codec()
	return e(pid)
}

// Decodes a PID from the package level string representation and prevents the From*
// constructors from changing the encoding after this function is called. The empty
// string is the zero PID in every encoding, so it is not passed to the decoder.
func decode(s string) (PID, error) {
	if s == "" {
		return None, nil
	}

	_, d := codec()
	return d(s)
}

//============================================================================
// Type Encoders and Decoders
//============================================================================

// Each Set*Encoding function is SetStringEncoding with the encoder and decoder of its
// type. Every decoder decodes the empty string as the zero PID.

// Encodes the PID as a UUID, e.g. f81d4fae-7dec-11d0-a765-00a0c91e6bf6.
func UUIDStrEncoder(pid PID) string {
	return uuid.UUID(pid).String()
}

func UUIDStrDecoder(s string) (PID, error) {
	if s == "" {
		return None, nil
	}

	uu, err := uuid.Parse(s)
	if err != nil {
		return PID{}, err
	}
	return fromUUID(uu), nil
}

func SetUUIDEncoding() {
	SetStringEncoding(UUIDStrEncoder, UUIDStrDecoder)
}

// Encodes the PID as a ULID, e.g. 01ARZ3NDEKTSV4RRFFQ69G5FAV.
func ULIDStrEncoder(pid PID) string {
	return ulid.ULID(pid).String()
}

func ULIDStrDecoder(s string) (PID, error) {
	if s == "" {
		return None, nil
	}

	// A strict parse is required: otherwise invalid characters are not an error and
	// are decoded to an undefined ULID.
	uu, err := ulid.ParseStrict(s)
	if err != nil {
		return PID{}, err
	}
	return fromULID(uu), nil
}

func SetULIDEncoding() {
	SetStringEncoding(ULIDStrEncoder, ULIDStrDecoder)
}

// Encodes the PID as the standard, padded base64 of its 16 bytes.
func BytesStrEncoder(pid PID) string {
	return base64.StdEncoding.EncodeToString(pid[:])
}

func BytesStrDecoder(s string) (PID, error) {
	if s == "" {
		return None, nil
	}

	b, err := base64.StdEncoding.DecodeString(s)
	if err != nil {
		return PID{}, err
	}

	return fromBytes(b)
}

func SetBytesEncoding() {
	SetStringEncoding(BytesStrEncoder, BytesStrDecoder)
}

// Encodes the PID as an IP address: an IPv4 address in dotted decimal form if the PID
// is an IPv4 mapped IPv6 address, e.g. 192.168.1.10, otherwise an IPv6 address, e.g.
// 2001:db8::1. The zero PID is the unspecified IPv6 address, which is encoded as "::".
func IPStrEncoder(pid PID) string {
	return net.IP(pid[:]).String()
}

// Decodes an IPv4 or IPv6 address, returning ErrInvalidIP if s is not an address.
func IPStrDecoder(s string) (PID, error) {
	if s == "" {
		return None, nil
	}

	return fromIP(net.ParseIP(s))
}

func SetIPEncoding() {
	SetStringEncoding(IPStrEncoder, IPStrDecoder)
}

// Encodes the number in the first 8 bytes of the PID in decimal. The last 8 bytes are
// not encoded, so only a PID that was made from a number, e.g. by FromUint64, can be
// decoded from its string; use another encoding if PIDs are not made from numbers.
func Uint64StrEncoder(pid PID) string {
	return strconv.FormatUint(binary.BigEndian.Uint64(pid[:]), 10)
}

func Uint64StrDecoder(s string) (PID, error) {
	if s == "" {
		return None, nil
	}

	n, err := strconv.ParseUint(s, 10, 64)
	if err != nil {
		return PID{}, err
	}
	return fromUint64(n), nil
}

func SetUint64Encoding() {
	SetStringEncoding(Uint64StrEncoder, Uint64StrDecoder)
}
