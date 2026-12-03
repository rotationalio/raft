package raft

import (
	"bytes"
	"math"
	"time"
)

const (
	readChunk = 1 << 20
)

func grow(b []byte, n int) (buf []byte, err error) {
	var ok bool
	if buf, ok = tryGrowByReslice(b, n); ok {
		return buf, nil
	}
	return growSlice(b, n)
}

// An inlineable version of grow for the fast-case where the internal buffer only needs
// to be resliced rather than re-allocated.
func tryGrowByReslice(b []byte, n int) ([]byte, bool) {
	if l := len(b); n >= 0 && n <= cap(b)-l {
		return b[:l+n], true
	}
	return nil, false
}

// Grows b by n, preserving the original content of b without doubling the capacity
// as the buffer in the standard library does.
func growSlice(b []byte, n int) (buf []byte, err error) {
	if n < 0 || len(b) > math.MaxInt-n {
		return nil, bytes.ErrTooLarge
	}

	defer func() {
		if recover() != nil {
			err = bytes.ErrTooLarge
		}
	}()

	buf = append([]byte(nil), make([]byte, len(b)+n)...)
	copy(buf, b)
	return buf, nil
}

// Returns the created timestamp as it is encoded: its nanoseconds since the Unix
// epoch, with zero reserved for the zero time so that a snapshot without a timestamp
// is decoded without one.
//
// NOTE: a timestamp of exactly the Unix epoch is zero nanoseconds, so it is decoded
// as the zero time, however as this library was written after the Unix epoch, we
// don't expect any snapshots to be created at the Unix epoch. Timestamps before the
// Unix epoch are negative and so are encoded as the longest varint, but they are
// decoded correctly. Other than the zero time, a timestamp before the year 1678 or
// after the year 2262 cannot be encoded, as its nanoseconds overflow an int64.
func encodeTimestamp(ts time.Time) uint64 {
	if ts.IsZero() {
		return 0
	}
	return uint64(ts.UnixNano())
}

// Returns the created timestamp that was encoded by encodeTimestamp, which is the
// zero time if it is zero. The time zone is not encoded, so any other timestamp is
// returned in the local time zone.
func decodeTimestamp(ns uint64) time.Time {
	if ns == 0 {
		return time.Time{}
	}
	return time.Unix(0, int64(ns))
}
