package lani

import (
	"bytes"
	crand "crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"reflect"
	"slices"
	"testing"
	"time"
	"uuid"

	"go.rtnl.ai/ulid"
)

//============================================================================
// Mock Data
//============================================================================

type MockData struct {
	F1    []byte
	F2    string
	F3    []string
	F4    byte
	F5    bool
	F6    uint8
	F7    uint32
	F8    uint64
	F9    int64
	F10   [64]byte
	F11   ulid.ULID
	F12   uuid.UUID
	F13   time.Time
	F14   *MockData
	order []int
}

// Sizes of F4-F5 (3 bytes) + F10 (64 bytes) + F11 (16 bytes) + F12 (16 bytes) + F14 isNil (1 byte)
const mockFixedSize = 3 + 64 + 16 + 16 + 1

func (m *MockData) Size() int {
	size := mockFixedSize +
		LenUvarint(uint64(len(m.F1))) + len(m.F1) +
		LenUvarint(uint64(len(m.F2))) + len(m.F2) +
		LenUvarint(uint64(m.F7)) + LenUvarint(m.F8) + LenVarint(m.F9) +
		LenTime(m.F13)

	if m.F14 != nil {
		size += m.F14.Size()
	}

	size += LenUvarint(uint64(len(m.F3)))
	for _, s := range m.F3 {
		size += LenUvarint(uint64(len(s))) + len(s)
	}

	return size
}

func (m *MockData) Encode(e *Encoder) (n int, err error) {
	var p int
	for _, o := range m.order {
		switch o {
		case 1:
			p, err = e.Encode(m.F1)
		case 2:
			p, err = e.EncodeString(m.F2)
		case 3:
			p, err = e.EncodeStringSlice(m.F3)
		case 4:
			p, err = e.EncodeByte(m.F4)
		case 5:
			p, err = e.EncodeBool(m.F5)
		case 6:
			p, err = e.EncodeUint8(m.F6)
		case 7:
			p, err = e.EncodeUint32(m.F7)
		case 8:
			p, err = e.EncodeUint64(m.F8)
		case 9:
			p, err = e.EncodeInt64(m.F9)
		case 10:
			p, err = e.EncodeFixed(m.F10[:])
		case 11:
			p, err = e.EncodeULID(m.F11)
		case 12:
			p, err = e.EncodeUUID(m.F12)
		case 13:
			p, err = e.EncodeTime(m.F13)
		case 14:
			p, err = e.EncodeStruct(m.F14)
		default:
			err = fmt.Errorf("invalid order: %d", o)
		}

		if err != nil {
			return n + p, err
		}
		n += p
	}

	return n, nil
}

func (m *MockData) Decode(d *Decoder) (err error) {
	for _, o := range m.order {
		switch o {
		case 1:
			m.F1, err = d.Decode()
		case 2:
			m.F2, err = d.DecodeString()
		case 3:
			m.F3, err = d.DecodeStringSlice()
		case 4:
			m.F4, err = d.DecodeByte()
		case 5:
			m.F5, err = d.DecodeBool()
		case 6:
			m.F6, err = d.DecodeUint8()
		case 7:
			m.F7, err = d.DecodeUint32()
		case 8:
			m.F8, err = d.DecodeUint64()
		case 9:
			m.F9, err = d.DecodeInt64()
		case 10:
			var buf []byte
			if buf, err = d.DecodeFixed(64); err == nil {
				copy(m.F10[:], buf)
			}
		case 11:
			m.F11, err = d.DecodeULID()
		case 12:
			m.F12, err = d.DecodeUUID()
		case 13:
			m.F13, err = d.DecodeTime()
		case 14:
			var isNil bool
			m.F14 = &MockData{order: m.order}
			if isNil, err = d.DecodeStruct(m.F14); isNil {
				m.F14 = nil
			}
		default:
			err = fmt.Errorf("invalid order: %d", o)
		}

		if err != nil {
			return err
		}
	}
	return nil
}

// Returns a mock data struct with random values in every field; F14 has an 80%
// chance of being another random mock data struct whose own F14 is always nil
// and which shares the order of its parent, as Decode expects.
func randomMockData() *MockData {
	m := randomMockLeaf()
	if rand.IntN(5) != 0 {
		m.F14 = randomMockLeaf()
		m.F14.order = m.order
	}
	return m
}

// Returns a random mock data struct with a nil F14.
func randomMockLeaf() *MockData {
	m := &MockData{
		F1:  make([]byte, 32+rand.IntN(1024-32+1)),
		F2:  randomString(),
		F3:  make([]string, rand.IntN(43)),
		F4:  byte(rand.UintN(256)),
		F5:  rand.IntN(2) == 0,
		F6:  uint8(rand.UintN(256)),
		F7:  rand.Uint32(),
		F8:  rand.Uint64(),
		F9:  int64(rand.Uint64()),
		F11: ulid.Make(),
		F12: uuid.New(),
		// Any int64 of unix nanoseconds is a time between minTime and maxTime; it
		// is in UTC because that is what the decoder returns.
		F13: time.Unix(0, int64(rand.Uint64())).In(time.UTC),
		// A permutation of 0-13 that is shifted below to the field numbers 1-14.
		order: rand.Perm(14),
	}

	crand.Read(m.F1)
	crand.Read(m.F10[:])

	for i := range m.F3 {
		m.F3[i] = randomString()
	}

	if len(m.F3) == 0 {
		m.F3 = nil
	}

	for i := range m.order {
		m.order[i]++
	}

	return m
}

// Returns a random string of 5 to 12 printable ASCII characters (space to tilde).
func randomString() string {
	s := make([]byte, 5+rand.IntN(12-5+1))
	for i := range s {
		s[i] = byte(' ' + rand.IntN('~'-' '+1))
	}
	return string(s)
}

// The orders that the fields of the fixed mock data structs are encoded in.
var (
	naturalOrder  = []int{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14}
	reversedOrder = []int{14, 13, 12, 11, 10, 9, 8, 7, 6, 5, 4, 3, 2, 1}

	// F14 is neither first nor last, so the fields of a parent are encoded on
	// both sides of its nested struct.
	shuffledOrder = []int{9, 3, 12, 1, 6, 14, 10, 2, 13, 5, 8, 11, 4, 7}
)

// Returns a mock data struct with a value in every field but F14, which is nil,
// and the encoding of each of its fields, where fields[i] is the encoding of
// field i+1. The encodings are written out by hand so that they are independent
// of the encoder.
func fullMock() (m *MockData, fields [14][]byte) {
	m = &MockData{
		F1:  []byte{0xde, 0xad, 0xbe, 0xef},
		F2:  "héllo",
		F3:  []string{"a", "", "bc"},
		F4:  0x7f,
		F5:  true,
		F6:  200,
		F7:  300,
		F8:  1 << 32,
		F9:  -2,
		F11: ulid.ULID{0x01, 0x93, 0x8a, 0x4c, 0x5e, 0x00, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10, 0x11, 0x12, 0x13},
		F12: uuid.UUID{0xf8, 0x1d, 0x4f, 0xae, 0x7d, 0xec, 0x41, 0xd0, 0xa7, 0x65, 0x00, 0xa0, 0xc9, 0x1e, 0x6b, 0xf6},
		F13: time.Unix(0, 300).In(time.UTC),
	}
	copy(m.F10[:], seq(64))

	fields = [14][]byte{
		{0x04, 0xde, 0xad, 0xbe, 0xef},          // F1: the length and then the bytes
		{0x06, 'h', 0xc3, 0xa9, 'l', 'l', 'o'},  // F2: the length in bytes, é is two
		{0x03, 0x01, 'a', 0x00, 0x02, 'b', 'c'}, // F3: the count and then a frame per string
		{0x7f},                                  // F4
		{0x01},                                  // F5
		{0xc8},                                  // F6
		{0xac, 0x02},                            // F7: the uvarint of 300
		{0x80, 0x80, 0x80, 0x80, 0x10},          // F8: the uvarint of 1<<32
		{0x03},                                  // F9: the zig-zag varint of -2
		seq(64),                                 // F10: the bytes without a length
		{0x01, 0x93, 0x8a, 0x4c, 0x5e, 0x00, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10, 0x11, 0x12, 0x13}, // F11
		{0xf8, 0x1d, 0x4f, 0xae, 0x7d, 0xec, 0x41, 0xd0, 0xa7, 0x65, 0x00, 0xa0, 0xc9, 0x1e, 0x6b, 0xf6}, // F12
		{0xd8, 0x04}, // F13: the zig-zag varint of 300 nanoseconds
		{0x00},       // F14: nil
	}

	return m, fields
}

// Returns a mock data struct with the zero value in every field and the encoding
// of each of its fields, as fullMock does. A nil frame, a nil string slice, the
// zero time and a nil struct are each encoded as a single zero byte.
func zeroMock() (m *MockData, fields [14][]byte) {
	for i := range fields {
		fields[i] = []byte{0x00}
	}

	fields[9] = fill(0x00, 64)
	fields[10] = fill(0x00, 16)
	fields[11] = fill(0x00, 16)
	return &MockData{}, fields
}

// A mock data struct and the bytes that it must be marshaled to and unmarshaled
// from.
type mockTest struct {
	name string
	mock *MockData
	wire []byte
}

// Returns a test of the mock data structs that are made by the given functions,
// each of which is nested in F14 of the one before it; all of them encode their
// fields in the given order. The expected encoding is the encodings of the fields
// joined in that order, where a nested struct is preceded by 0x01.
func newMockTest(name string, order []int, mocks ...func() (*MockData, [14][]byte)) mockTest {
	tc := mockTest{name: name}
	for _, mock := range slices.Backward(mocks) {
		m, fields := mock()
		m.order = order

		if tc.mock != nil {
			m.F14 = tc.mock
			fields[13] = wire([]byte{0x01}, tc.wire)
		}

		tc.mock, tc.wire = m, nil
		for _, field := range order {
			tc.wire = append(tc.wire, fields[field-1]...)
		}
	}
	return tc
}

func mockTests() []mockTest {
	return []mockTest{
		newMockTest("zero value", naturalOrder, zeroMock),
		newMockTest("all fields", naturalOrder, fullMock),
		newMockTest("reversed order", reversedOrder, fullMock),
		newMockTest("shuffled order", shuffledOrder, fullMock),
		newMockTest("nested", naturalOrder, fullMock, zeroMock),
		newMockTest("nested in shuffled order", shuffledOrder, fullMock, zeroMock),
		newMockTest("nested twice", reversedOrder, zeroMock, fullMock, fullMock),
	}
}

// sized is an Encodable that reports a size other than the number of bytes that
// it encodes.
type sized struct {
	Encodable
	size int
}

func (s sized) Size() int { return s.size }

// Returns the order of the fields of a mock data struct for a fuzz seed: a
// permutation of the field numbers 1-14 that is always the same for a seed.
func fuzzOrder(seed uint64) []int {
	order := rand.New(rand.NewPCG(seed, seed)).Perm(14)
	for i := range order {
		order[i]++
	}
	return order
}

//============================================================================
// Fuzz Test Encoding and Decoding
//============================================================================

func TestMarshal(t *testing.T) {
	t.Run("wire format", func(t *testing.T) {
		type test struct {
			name string
			v    Encodable
			want []byte
		}

		tests := []test{
			{"pointer receiver", &person{id: 300, name: "ada"}, []byte{0xac, 0x02, 0x03, 'a', 'd', 'a'}},
			{"value receiver", flag(0x2a), []byte{0x2a}},
			{"slice", blob("ab"), []byte{0x02, 'a', 'b'}},
		}

		for _, tc := range mockTests() {
			tests = append(tests, test{"mock data/" + tc.name, tc.mock, tc.wire})
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				data, err := Marshal(tc.v)
				if err != nil {
					t.Fatalf("could not marshal: %v", err)
				}

				if !bytes.Equal(data, tc.want) {
					t.Errorf("unexpected data marshaled:\nwant %x\ngot  %x", tc.want, data)
				}

				// Every Encodable in these tests reports its exact size.
				if size := tc.v.Size(); size != len(data) {
					t.Errorf("expected Size() to be the %d bytes marshaled, got %d", len(data), size)
				}
			})
		}
	})

	// Size() only reserves space in the encoder: the data is what Encode writes,
	// with nothing missing when Size() is too small and no padding when it is
	// too large.
	t.Run("size hint", func(t *testing.T) {
		tc := newMockTest("", shuffledOrder, fullMock, zeroMock)
		for _, size := range []int{0, 1, smallBufferSize, len(tc.wire) - 1, len(tc.wire) + 1, 2 * len(tc.wire), 1 << 16} {
			t.Run(fmt.Sprintf("size=%d", size), func(t *testing.T) {
				data, err := Marshal(sized{Encodable: tc.mock, size: size})
				if err != nil {
					t.Fatalf("could not marshal: %v", err)
				}

				if !bytes.Equal(data, tc.wire) {
					t.Errorf("unexpected data marshaled:\nwant %x\ngot  %x", tc.wire, data)
				}
			})
		}

		t.Run("nothing encoded", func(t *testing.T) {
			// A mock without an order has a size but does not encode any fields.
			data, err := Marshal(&MockData{})
			if err != nil {
				t.Fatalf("could not marshal: %v", err)
			}

			if len(data) != 0 {
				t.Errorf("expected no data to be marshaled, got %x", data)
			}
		})
	})

	t.Run("encode error", func(t *testing.T) {
		// The error is returned after the fields of the parent have been encoded.
		nested, _ := fullMock()
		nested.order = naturalOrder
		nested.F14 = &MockData{F13: time.Unix(0, 0), order: naturalOrder}

		tests := []struct {
			name string
			v    Encodable
			want error
		}{
			{"first field", &MockData{F13: time.Unix(0, 0), order: []int{13}}, ErrUnrepresentableTime},
			{"after bytes are encoded", failing{}, errTestEncode},
			{"nested struct", nested, ErrUnrepresentableTime},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				data, err := Marshal(tc.v)
				if !errors.Is(err, tc.want) {
					t.Errorf("unexpected error: want %v, got %v", tc.want, err)
				}

				// The bytes encoded before the error are not returned.
				if data != nil {
					t.Errorf("expected no data to be returned with an error, got %x", data)
				}
			})
		}
	})

	// Every call encodes into a buffer of its own, unlike Encoder.Bytes whose
	// data is only valid until the encoder is written to again.
	t.Run("data is not reused", func(t *testing.T) {
		tc := newMockTest("", naturalOrder, fullMock)

		first, err := Marshal(tc.mock)
		if err != nil {
			t.Fatalf("could not marshal: %v", err)
		}

		second, err := Marshal(tc.mock)
		if err != nil {
			t.Fatalf("could not marshal: %v", err)
		}

		if !bytes.Equal(first, tc.wire) {
			t.Errorf("data was modified by the next call to marshal:\nwant %x\ngot  %x", tc.wire, first)
		}

		for i := range first {
			first[i] = 0xff
		}

		if !bytes.Equal(second, tc.wire) {
			t.Errorf("data was modified by writing to earlier data:\nwant %x\ngot  %x", tc.wire, second)
		}
	})
}

func TestUnmarshal(t *testing.T) {
	t.Run("wire format", func(t *testing.T) {
		for _, tc := range mockTests() {
			t.Run(tc.name, func(t *testing.T) {
				got := &MockData{order: tc.mock.order}
				if err := Unmarshal(tc.wire, got); err != nil {
					t.Fatalf("could not unmarshal: %v", err)
				}

				if !reflect.DeepEqual(got, tc.mock) {
					t.Errorf("unexpected mock data unmarshaled:\nwant %+v\ngot  %+v", tc.mock, got)
				}
			})
		}
	})

	// The mock decodes only the fields in its order, so the data of each test
	// is the encoding of the fields that are listed.
	t.Run("decode error", func(t *testing.T) {
		tests := []struct {
			name  string
			order []int
			data  []byte
			want  error
		}{
			{"no data", []int{1}, nil, io.EOF},
			{"frame without a length", []int{1}, []byte{0x80}, ErrNoLength},
			{"frame longer than the data", []int{1}, []byte{0x03, 'a', 'b'}, io.ErrUnexpectedEOF},
			{"string longer than the data", []int{2}, []byte{0x03, 'a', 'b'}, io.ErrUnexpectedEOF},
			{"string slice without its last string", []int{3}, []byte{0x02, 0x01, 'a'}, io.EOF},
			{"byte without data", []int{6, 4}, []byte{0x07}, io.EOF},
			{"invalid bool", []int{5}, []byte{0x02}, ErrParseBoolean},
			{"unterminated uint32", []int{7}, []byte{0xff}, ErrParseVarInt},
			{"uint32 over 32 bits", []int{7}, []byte{0x80, 0x80, 0x80, 0x80, 0x10}, ErrParseVarInt},
			{"unterminated uint64", []int{8}, []byte{0xff, 0xff}, ErrParseVarInt},
			{"unterminated int64", []int{9}, []byte{0xff, 0xff, 0xff}, ErrParseVarInt},
			{"short fixed bytes", []int{10}, seq(63), io.ErrUnexpectedEOF},
			{"short ulid", []int{11}, seq(15), io.ErrUnexpectedEOF},
			{"short uuid", []int{12}, seq(15), io.ErrUnexpectedEOF},
			{"unterminated time", []int{13}, []byte{0x80}, ErrParseVarInt},
			{"invalid struct marker", []int{14}, []byte{0x02}, ErrParseBoolean},
			{"nested struct", []int{5, 14}, []byte{0x01, 0x01, 0x02}, ErrParseBoolean},
			{"after fields are decoded", []int{4, 2, 5}, []byte{0x7f, 0x01, 'a', 0x02}, ErrParseBoolean},
			{"byte after the last field", []int{4, 5}, []byte{0x7f, 0x01, 0x00}, ErrTrailingData},
			{"byte after a nil struct", []int{14}, []byte{0x00, 0x00}, ErrTrailingData},
			{"data without fields to decode", nil, []byte{0x00}, ErrTrailingData},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				err := Unmarshal(slices.Clip(tc.data), &MockData{order: tc.order})
				if !errors.Is(err, tc.want) {
					t.Errorf("unexpected error: want %v, got %v", tc.want, err)
				}
			})
		}
	})

	// Every prefix of an encoding is missing data that the mock decodes, so
	// unmarshaling it must be an error and never a panic or a partial success.
	t.Run("truncated", func(t *testing.T) {
		truncated := []error{io.EOF, io.ErrUnexpectedEOF, ErrNoLength, ErrParseVarInt}

		for _, tc := range mockTests() {
			t.Run(tc.name, func(t *testing.T) {
				for n := range len(tc.wire) {
					// The capacity is limited to the prefix so that reading past
					// the end of it panics instead of reading the rest of the data.
					err := Unmarshal(tc.wire[:n:n], &MockData{order: tc.mock.order})

					if !slices.ContainsFunc(truncated, func(target error) bool { return errors.Is(err, target) }) {
						t.Errorf("expected an error for the first %d of %d bytes, got %v", n, len(tc.wire), err)
					}
				}
			})
		}
	})

	// The data must be exactly one encoding: bytes that follow it are an error
	// and are not ignored, even when they are an encoding themselves.
	t.Run("trailing data", func(t *testing.T) {
		for _, tc := range mockTests() {
			t.Run(tc.name, func(t *testing.T) {
				for _, trailing := range [][]byte{{0x00}, {0xff}, seq(300), tc.wire} {
					data := wire(tc.wire, trailing)
					err := Unmarshal(data, &MockData{order: tc.mock.order})
					if !errors.Is(err, ErrTrailingData) {
						t.Errorf("expected ErrTrailingData for %d bytes after the encoding, got %v", len(trailing), err)
					}
				}
			})
		}
	})

	// The data can be reused by the caller once it is unmarshaled: it is not
	// modified and the mock data does not refer to it.
	t.Run("data is not retained", func(t *testing.T) {
		for _, tc := range mockTests() {
			t.Run(tc.name, func(t *testing.T) {
				data := bytes.Clone(tc.wire)
				got := &MockData{order: tc.mock.order}
				if err := Unmarshal(data, got); err != nil {
					t.Fatalf("could not unmarshal: %v", err)
				}

				if !bytes.Equal(data, tc.wire) {
					t.Errorf("data was modified by unmarshal:\nwant %x\ngot  %x", tc.wire, data)
				}

				for i := range data {
					data[i] = 0xff
				}

				if !reflect.DeepEqual(got, tc.mock) {
					t.Errorf("mock data was modified by writing to the data:\nwant %+v\ngot  %+v", tc.mock, got)
				}
			})
		}
	})
}

// Random mock data structs, whose fields are encoded in a random order, must be
// marshaled to exactly Size() bytes and unmarshaled as the same struct.
func TestMarshalUnmarshal(t *testing.T) {
	for range 256 {
		want := randomMockData()

		data, err := Marshal(want)
		if err != nil {
			t.Fatalf("could not marshal %+v: %v", want, err)
		}

		if size := want.Size(); size != len(data) {
			t.Fatalf("expected Size() to be the %d bytes marshaled, got %d for %+v", len(data), size, want)
		}

		got := &MockData{order: want.order}
		if err = Unmarshal(data, got); err != nil {
			t.Fatalf("could not unmarshal %+v from %x: %v", want, data, err)
		}

		if !reflect.DeepEqual(got, want) {
			t.Fatalf("unexpected mock data unmarshaled from %x:\nwant %+v\ngot  %+v", data, want, got)
		}
	}
}

// Unmarshals the data into a mock data struct whose fields are in an order that
// is chosen by the seed. Data that is malformed must return an error without a
// panic, and no data may be modified. Data that is unmarshaled must not be
// unmarshaled when a byte follows it, and must be marshaled again to exactly
// Size() bytes that are unmarshaled as the same mock data struct; those bytes
// may differ from the data, which need not be encoded as the encoder writes it
// (a varint may be longer than it needs to be).
func FuzzMarshalUnmarshal(f *testing.F) {
	// The fixed mocks, each encoded in the order of a different seed, and the
	// first half of each encoding.
	for seed, tc := range mockTests() {
		order := fuzzOrder(uint64(seed))
		for m := tc.mock; m != nil; m = m.F14 {
			m.order = order
		}

		data, err := Marshal(tc.mock)
		if err != nil {
			f.Fatalf("could not marshal seed %d: %v", seed, err)
		}

		f.Add(data, uint64(seed))
		f.Add(data[:len(data)/2], uint64(seed))
	}

	// Lengths that are longer than the data, bools that are neither true nor
	// false and varints that do not end.
	f.Add([]byte{}, uint64(0))
	f.Add(fill(0xff, 256), uint64(1))
	f.Add(fill(0x80, 256), uint64(2))
	f.Add(fill(0x7f, 256), uint64(3))

	f.Fuzz(func(t *testing.T, data []byte, seed uint64) {
		var (
			order = fuzzOrder(seed)
			orig  = bytes.Clone(data)
			mock  = &MockData{order: order}
		)

		// The capacity is limited to the data so that reading past the end of
		// it panics instead of reading bytes that are not part of it.
		err := Unmarshal(slices.Clip(data), mock)
		if !bytes.Equal(data, orig) {
			t.Fatalf("data was modified by unmarshal:\nwant %x\ngot  %x", orig, data)
		}

		if err != nil {
			return
		}

		// All of the data was decoded, so one more byte must be trailing data.
		if err = Unmarshal(append(orig, 0x00), &MockData{order: order}); !errors.Is(err, ErrTrailingData) {
			t.Fatalf("expected ErrTrailingData for a byte after %x, got %v", data, err)
		}

		out, err := Marshal(mock)
		if err != nil {
			t.Fatalf("could not marshal the mock data unmarshaled from %x: %v", data, err)
		}

		if size := mock.Size(); size != len(out) {
			t.Fatalf("expected Size() to be the %d bytes marshaled, got %d", len(out), size)
		}

		got := &MockData{order: order}
		if err = Unmarshal(out, got); err != nil {
			t.Fatalf("could not unmarshal the marshaled data %x: %v", out, err)
		}

		if !reflect.DeepEqual(got, mock) {
			t.Fatalf("unexpected mock data unmarshaled from %x:\nwant %+v\ngot  %+v", out, mock, got)
		}
	})
}

//============================================================================
// Test Helper Functions
//============================================================================

// A uvarint holds 7 bits of the number in each byte, so a number needs another
// byte every time that it needs 7 more bits: k bytes hold numbers below 2^(7k).
func TestLenUvarint(t *testing.T) {
	tests := []struct {
		x    uint64
		want int
	}{
		// Zero is one byte, not zero bytes.
		{0, 1},
		{1, 1},
		{2, 1},
		{100, 1},
		{127, 1},
		{128, 2},
		{255, 2},
		{256, 2},
		{300, 2},
		{16383, 2},
		{16384, 3},
		{math.MaxUint16, 3},
		{math.MaxUint32, 5},
		{math.MaxUint32 + 1, 5},
		{math.MaxInt64, 9},
		{math.MaxInt64 + 1, 10},
		{math.MaxUint64 - 1, 10},
		{math.MaxUint64, 10},
	}

	// The largest number of each length and the smallest number of the next;
	// those of one and two bytes are written out above.
	for k := 3; k <= 9; k++ {
		tests = append(tests,
			struct {
				x    uint64
				want int
			}{1<<(7*k) - 1, k},
			struct {
				x    uint64
				want int
			}{1 << (7 * k), k + 1},
		)
	}

	for _, tc := range tests {
		t.Run(fmt.Sprintf("%d", tc.x), func(t *testing.T) {
			if got := LenUvarint(tc.x); got != tc.want {
				t.Errorf("unexpected length of uvarint %d: want %d, got %d", tc.x, tc.want, got)
			}
		})
	}
}

// A varint is zig-zag encoded, which uses one bit for the sign: k bytes hold the
// numbers from -2^(7k-1) up to but not including 2^(7k-1).
func TestLenVarint(t *testing.T) {
	tests := []struct {
		x    int64
		want int
	}{
		// Zero and minus one are one byte, not zero bytes.
		{0, 1},
		{-1, 1},
		{1, 1},
		{-2, 1},
		{2, 1},
		{63, 1},
		{-64, 1},
		{64, 2},
		{-65, 2},
		{100, 2},
		{-100, 2},
		{127, 2},
		{-128, 2},
		{8191, 2},
		{-8192, 2},
		{8192, 3},
		{-8193, 3},
		{math.MaxInt32, 5},
		{math.MinInt32, 5},
		{math.MaxInt64 - 1, 10},
		{math.MaxInt64, 10},
		{math.MinInt64 + 1, 10},
		{math.MinInt64, 10},
	}

	// The largest and smallest numbers of each length and the numbers after
	// them, which are the smallest and largest of the next length; those of one
	// and two bytes are written out above.
	for k := 3; k <= 9; k++ {
		limit := int64(1) << (7*k - 1)
		tests = append(tests,
			struct {
				x    int64
				want int
			}{limit - 1, k},
			struct {
				x    int64
				want int
			}{limit, k + 1},
			struct {
				x    int64
				want int
			}{-limit, k},
			struct {
				x    int64
				want int
			}{-limit - 1, k + 1},
		)
	}

	for _, tc := range tests {
		t.Run(fmt.Sprintf("%d", tc.x), func(t *testing.T) {
			if got := LenVarint(tc.x); got != tc.want {
				t.Errorf("unexpected length of varint %d: want %d, got %d", tc.x, tc.want, got)
			}
		})
	}
}

// The lengths must be the number of bytes that encoding/binary and the Encoder
// write, which is what an Encodable relies on to return an exact Size().
func TestLenVarintMatchesEncoding(t *testing.T) {
	var (
		buf = make([]byte, binary.MaxVarintLen64)
		e   = &Encoder{}
	)

	checkUvarint := func(t *testing.T, x uint64) {
		t.Helper()
		want := binary.PutUvarint(buf, x)
		if got := LenUvarint(x); got != want {
			t.Fatalf("unexpected length of uvarint %d (%#x): binary.PutUvarint wrote %d, got %d", x, x, want, got)
		}

		e.Reset()
		if n, _ := e.EncodeUint64(x); n != want {
			t.Fatalf("unexpected length of uvarint %d (%#x): binary.PutUvarint wrote %d, encoder wrote %d", x, x, want, n)
		}
	}

	checkVarint := func(t *testing.T, x int64) {
		t.Helper()
		want := binary.PutVarint(buf, x)
		if got := LenVarint(x); got != want {
			t.Fatalf("unexpected length of varint %d (%#x): binary.PutVarint wrote %d, got %d", x, uint64(x), want, got)
		}

		e.Reset()
		if n, _ := e.EncodeInt64(x); n != want {
			t.Fatalf("unexpected length of varint %d (%#x): binary.PutVarint wrote %d, encoder wrote %d", x, uint64(x), want, n)
		}
	}

	t.Run("around powers of two", func(t *testing.T) {
		// Every number within 2 of every power of two, where lengths change.
		for shift := range 64 {
			for delta := int64(-2); delta <= 2; delta++ {
				x := uint64(1)<<shift + uint64(delta)
				checkUvarint(t, x)
				checkUvarint(t, ^x)
				checkVarint(t, int64(x))
				checkVarint(t, -int64(x))
				checkVarint(t, ^int64(x))
			}
		}
	})

	t.Run("small numbers", func(t *testing.T) {
		for x := int64(-70000); x <= 70000; x++ {
			checkVarint(t, x)
			checkUvarint(t, uint64(x+70000))
		}
	})

	t.Run("random numbers", func(t *testing.T) {
		// The numbers are random but the same in every run of the test; they
		// are shifted so that every length is as likely as any other.
		rng := rand.New(rand.NewPCG(0x6c616e69, 0x6c656e73))
		for range 100_000 {
			x := rng.Uint64() >> rng.UintN(64)
			checkUvarint(t, x)
			checkVarint(t, int64(x))
			checkVarint(t, -int64(x))
		}
	})
}

// A timestamp is the varint of its unix nanoseconds except for the zero time,
// which is a single byte even though its unix nanoseconds are not zero. The
// length must be the number of bytes that the Encoder writes, which is what an
// Encodable relies on to return an exact Size().
func TestLenTime(t *testing.T) {
	var (
		ts   = time.Date(2026, 12, 3, 18, 7, 0, 123456789, time.UTC)
		east = time.FixedZone("east", 5*60*60)
	)

	tests := []struct {
		name string
		time time.Time
		want int
	}{
		{"zero time", time.Time{}, 1},
		{"zero time in another location", time.Time{}.In(east), 1},
		{"one nanosecond after epoch", time.Unix(0, 1), 1},
		{"one nanosecond before epoch", time.Unix(0, -1), 1},
		{"63 nanoseconds after epoch", time.Unix(0, 63), 1},
		{"64 nanoseconds after epoch", time.Unix(0, 64), 2},
		{"64 nanoseconds before epoch", time.Unix(0, -64), 1},
		{"65 nanoseconds before epoch", time.Unix(0, -65), 2},
		{"one second after epoch", time.Unix(1, 0), 5},
		{"before epoch", time.Date(1969, 7, 20, 20, 17, 40, 0, time.UTC), 8},
		{"timestamp", ts, 9},
		// The location is not encoded, only the instant in time.
		{"timestamp in another location", ts.In(east), 9},
		{"local time", time.Date(2026, 12, 3, 12, 7, 0, 1, time.Local), 9},
		{"latest time", time.Unix(0, math.MaxInt64), 10},
		{"earliest time", time.Unix(0, math.MinInt64), 10},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := LenTime(tc.time)
			if got != tc.want {
				t.Errorf("unexpected length of time %s: want %d, got %d", tc.time, tc.want, got)
			}

			e := &Encoder{}
			n, err := e.EncodeTime(tc.time)
			if err != nil {
				t.Fatalf("could not encode time: %v", err)
			}

			if n != got {
				t.Errorf("unexpected length of time %s: encoder wrote %d, got %d", tc.time, n, got)
			}
		})
	}

	// The monotonic clock reading of the current time is not encoded.
	t.Run("now", func(t *testing.T) {
		now := time.Now()

		e := &Encoder{}
		n, err := e.EncodeTime(now)
		if err != nil {
			t.Fatalf("could not encode time: %v", err)
		}

		if got := LenTime(now); got != n {
			t.Errorf("unexpected length of time %s: encoder wrote %d, got %d", now, n, got)
		}
	})
}

func BenchmarkLenVarint(b *testing.B) {
	b.Run("uvarint", func(b *testing.B) {
		var n int
		for i := 0; b.Loop(); i++ {
			n += LenUvarint(uint64(i) << (i & 31))
		}
		_ = n
	})

	b.Run("varint", func(b *testing.B) {
		var n int
		for i := 0; b.Loop(); i++ {
			n += LenVarint(-int64(i) << (i & 31))
		}
		_ = n
	})
}
