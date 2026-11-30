package raft

import (
	"bytes"
	"errors"
	"math"
	"math/bits"
	"testing"
)

// sameArray reports whether a and b start at the same element of the same
// backing array, which is how these tests tell a reslice from a reallocation.
func sameArray(a, b []byte) bool {
	return cap(a) > 0 && cap(b) > 0 && &a[:1][0] == &b[:1][0]
}

// filled returns a slice whose length is filled with 0xaa and whose spare
// capacity is filled with 0x55, so that stale bytes in the spare capacity
// cannot be mistaken for zeroed or newly written bytes.
func filled(length, capacity int) []byte {
	buf := make([]byte, capacity)
	for i := range buf {
		buf[i] = 0x55
	}

	buf = buf[:length]
	for i := range buf {
		buf[i] = 0xaa
	}
	return buf
}

func TestGrow(t *testing.T) {
	tests := []struct {
		name string
		buf  []byte
		n    int
		// reslice is true when the growth fits in the spare capacity, so the
		// fast path must be taken without allocating a new backing array.
		reslice bool
	}{
		{name: "nil slice", buf: nil, n: 8},
		{name: "nil slice with no growth", buf: nil, n: 0, reslice: true},
		{name: "empty slice without capacity", buf: []byte{}, n: 8},
		{name: "empty slice with capacity", buf: filled(0, 16), n: 8, reslice: true},
		{name: "full slice with no growth", buf: filled(4, 4), n: 0, reslice: true},
		{name: "full slice", buf: filled(4, 4), n: 8},
		{name: "growth fits in spare capacity", buf: filled(4, 16), n: 8, reslice: true},
		{name: "growth exactly fills spare capacity", buf: filled(4, 12), n: 8, reslice: true},
		{name: "growth one byte over spare capacity", buf: filled(4, 11), n: 8},
		{name: "growth larger than the slice", buf: filled(4, 16), n: 1 << 16},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// Compare the whole backing array so writes to the spare capacity are caught.
			full := tc.buf[:cap(tc.buf)]
			orig := bytes.Clone(full)

			got, err := grow(tc.buf, tc.n)
			if err != nil {
				t.Fatalf("could not grow slice: %v", err)
			}

			// Both paths must return the slice extended by n.
			if len(got) != len(tc.buf)+tc.n {
				t.Fatalf("unexpected length: want %d, got %d", len(tc.buf)+tc.n, len(got))
			}

			// The original content must be preserved in the grown slice.
			if !bytes.Equal(got[:len(tc.buf)], orig[:len(tc.buf)]) {
				t.Errorf("content was not preserved: want %x, got %x", orig[:len(tc.buf)], got[:len(tc.buf)])
			}

			// Growing must not write to the original slice or its spare capacity.
			if !bytes.Equal(full, orig) {
				t.Errorf("original slice was modified: want %x, got %x", orig, full)
			}

			if tc.reslice {
				if cap(got) != cap(tc.buf) || (cap(tc.buf) > 0 && !sameArray(got, tc.buf)) {
					t.Errorf("expected the slice to be resliced, got a new allocation with capacity %d", cap(got))
				}
				return
			}

			if sameArray(got, tc.buf) {
				t.Fatal("expected a new allocation, got a reslice of the original")
			}

			// Writing to the full capacity of the new allocation must not
			// change the original slice.
			got = got[:cap(got)]
			for i := range got {
				got[i] = 0xff
			}

			if !bytes.Equal(full, orig) {
				t.Errorf("grown slice aliases the original: want %x, got %x", orig, full)
			}
		})
	}
}

func TestGrowTooLarge(t *testing.T) {
	tests := []struct {
		name string
		buf  []byte
		n    int
		// only64 marks sizes that a 32 bit platform would try to allocate.
		only64 bool
	}{
		{name: "negative growth of nil slice", buf: nil, n: -1},
		{name: "negative growth within length", buf: filled(4, 16), n: -1},
		{name: "negative growth below zero length", buf: filled(4, 16), n: -8},
		{name: "min int growth", buf: filled(4, 16), n: math.MinInt},
		{name: "length overflows int", buf: filled(4, 4), n: math.MaxInt},
		{name: "length overflows int with spare capacity", buf: filled(4, 16), n: math.MaxInt},
		{name: "length exceeds max allocation", buf: nil, n: math.MaxInt, only64: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if tc.only64 && bits.UintSize < 64 {
				t.Skip("size is allocatable on 32 bit platforms")
			}

			full := tc.buf[:cap(tc.buf)]
			orig := bytes.Clone(full)

			// An impossible size must be returned as an error rather than a panic.
			got, err := grow(tc.buf, tc.n)
			if !errors.Is(err, bytes.ErrTooLarge) {
				t.Fatalf("unexpected error: want %v, got %v", bytes.ErrTooLarge, err)
			}

			if got != nil {
				t.Errorf("expected nil slice on error, got slice with length %d and capacity %d", len(got), cap(got))
			}

			if !bytes.Equal(full, orig) {
				t.Errorf("original slice was modified: want %x, got %x", orig, full)
			}
		})
	}
}

func TestGrowCapacity(t *testing.T) {
	// The standard library buffer at least doubles its capacity when it
	// reallocates. grow must only allocate what is required, though the runtime
	// may round the allocation up to the next size class.
	buf := filled(1024, 1024)

	got, err := grow(buf, 1)
	if err != nil {
		t.Fatalf("could not grow slice: %v", err)
	}

	if cap(got) < len(buf)+1 {
		t.Errorf("capacity is too small: want at least %d, got %d", len(buf)+1, cap(got))
	}

	if cap(got) >= 2*cap(buf) {
		t.Errorf("capacity was doubled: want less than %d, got %d", 2*cap(buf), cap(got))
	}
}
