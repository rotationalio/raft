package lani

import "errors"

var (
	ErrGrowNegative        = errors.New("cannot grow encoder by negative value")
	ErrTooLarge            = errors.New("cannot allocate more space for encoding")
	ErrNoLength            = errors.New("field not written with length value")
	ErrNegativeLength      = errors.New("cannot decode a negative number of bytes")
	ErrParseBoolean        = errors.New("could not parse boolean value")
	ErrParseVarInt         = errors.New("could not parse varint")
	ErrTrailingData        = errors.New("data remains after the value was decoded")
	ErrUnrepresentableTime = errors.New("time cannot be represented as unix nanoseconds")
)
