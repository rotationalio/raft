/*
Lani is sky or heavens in Hawaiian and also sounds like line; we've chosen this word to
represent Rafts's byte serialization format for data storage; encoding in a serial or
single skyward direction and decoding in a landward direction.
*/
package lani

import (
	"math/bits"
	"time"
)

// Specifies the interface for objects that can be encoded using lani.
type Encodable interface {
	Size() int
	Encode(*Encoder) (int, error)
}

// Specifies the interface for objects that can be decoded using lani.
type Decodable interface {
	Decode(*Decoder) error
}

// Marshal an encodable type into a byte slice for storage or serialization.
func Marshal(v Encodable) (out []byte, err error) {
	encoder := &Encoder{}
	encoder.Grow(v.Size())
	if _, err = v.Encode(encoder); err != nil {
		return nil, err
	}
	return encoder.Bytes(), nil
}

// Unmarshal a decodable type from a byte slice for deserialization. The data must
// be exactly the encoding of v: ErrTrailingData is returned if any bytes remain
// after v has been decoded.
func Unmarshal(data []byte, v Decodable) (err error) {
	decoder := NewDecoder(data)
	if err = v.Decode(decoder); err != nil {
		return err
	}

	if decoder.i < len(decoder.buf) {
		return ErrTrailingData
	}
	return nil
}

//============================================================================
// Helper Functions
//============================================================================

// LenUvarint returns the number of bytes that binary.PutUvarint writes for x.
func LenUvarint(x uint64) int {
	return (bits.Len64(x|1) + 6) / 7
}

// LenVarint returns the number of bytes that binary.PutVarint writes for x, which
// is the length of the uvarint of the zig-zag encoding of x.
func LenVarint(x int64) int {
	return LenUvarint(uint64(x<<1 ^ x>>63))
}

// LenTime returns the number of bytes that Encoder.EncodeTime writes for t: one
// byte for the zero time and otherwise the length of the varint of its unix
// nanoseconds. Nothing is written for a time that EncodeTime rejects with
// ErrUnrepresentableTime, for which the length returned is from 1 to 10 bytes.
func LenTime(t time.Time) int {
	if t.IsZero() {
		return 1
	}
	return LenVarint(t.UnixNano())
}
