package raft

import (
	"bytes"
	"encoding/gob"
	"fmt"
	"io"
	"testing"
)

// gobEntry has the same fields as Entry but none of its methods. Entry cannot be
// given to gob directly: gob defers to encoding.BinaryMarshaler when a type
// implements it, so the gob benchmarks would call Entry.MarshalBinary and
// measure this package's encoding with gob framing around it.
type gobEntry Entry

// Data sizes for a small command, a typical command, and a large batch.
var benchDataSizes = []int{64, 1024, 65536}

func benchEntry(size int) Entry {
	data := make([]byte, size)
	for i := range data {
		data[i] = byte(i)
	}
	return Entry{Term: 42, Index: 1 << 20, Data: data}
}

// repeatReader is an endless stream of the same message, used to feed a
// long-lived gob decoder without holding b.N encoded entries in memory.
type repeatReader struct {
	data []byte
	off  int
}

func (r *repeatReader) Read(p []byte) (int, error) {
	n := copy(p, r.data[r.off:])
	r.off = (r.off + n) % len(r.data)
	return n, nil
}

// BenchmarkEntryMarshal compares the Entry binary encoding to gob. The codecs
// pair up by how the output buffer is managed:
//
//   - binary and gob produce a new []byte for every entry; gob needs a new
//     encoder to do so, which writes the type definition with every entry.
//   - binary-append, binary-stream and gob-stream write into a reused buffer:
//     binary-append appends the frame that binary marshals to a reused []byte,
//     binary-stream writes it to a reused bytes.Buffer as an io.WriterTo, and
//     gob-stream uses one long-lived encoder on a reused bytes.Buffer, so the
//     type definition is only written once and is excluded from the measurement.
func BenchmarkEntryMarshal(b *testing.B) {
	for _, size := range benchDataSizes {
		entry := benchEntry(size)
		gobbed := gobEntry(entry)

		b.Run(fmt.Sprintf("size=%d", size), func(b *testing.B) {
			b.Run("codec=binary", func(b *testing.B) {
				var (
					out []byte
					err error
				)

				b.ReportAllocs()
				for b.Loop() {
					if out, err = entry.MarshalBinary(); err != nil {
						b.Fatal(err)
					}
				}
				b.ReportMetric(float64(len(out)), "wire-bytes")
			})

			b.Run("codec=gob", func(b *testing.B) {
				var n int

				b.ReportAllocs()
				for b.Loop() {
					var buf bytes.Buffer
					if err := gob.NewEncoder(&buf).Encode(&gobbed); err != nil {
						b.Fatal(err)
					}
					n = buf.Len()
				}
				b.ReportMetric(float64(n), "wire-bytes")
			})

			b.Run("codec=binary-append", func(b *testing.B) {
				// The first entry grows the buffer to the size of the frame.
				buf, err := entry.AppendBinary(nil)
				if err != nil {
					b.Fatal(err)
				}

				b.ReportAllocs()
				for b.Loop() {
					if buf, err = entry.AppendBinary(buf[:0]); err != nil {
						b.Fatal(err)
					}
				}
				b.ReportMetric(float64(len(buf)), "wire-bytes")
			})

			b.Run("codec=binary-stream", func(b *testing.B) {
				// The first entry grows the buffer to the size of the frame.
				var buf bytes.Buffer
				if _, err := entry.WriteTo(&buf); err != nil {
					b.Fatal(err)
				}

				b.ReportAllocs()
				for b.Loop() {
					buf.Reset()
					if _, err := entry.WriteTo(&buf); err != nil {
						b.Fatal(err)
					}
				}
				b.ReportMetric(float64(buf.Len()), "wire-bytes")
			})

			b.Run("codec=gob-stream", func(b *testing.B) {
				var buf bytes.Buffer
				enc := gob.NewEncoder(&buf)

				// The first value on a stream carries the type definition.
				if err := enc.Encode(&gobbed); err != nil {
					b.Fatal(err)
				}

				b.ReportAllocs()
				for b.Loop() {
					buf.Reset()
					if err := enc.Encode(&gobbed); err != nil {
						b.Fatal(err)
					}
				}
				b.ReportMetric(float64(buf.Len()), "wire-bytes")
			})
		})
	}
}

// BenchmarkEntryUnmarshal compares the Entry binary decoding to gob. Every
// codec decodes into a new entry, so each one allocates the entry data.
//
//   - binary decodes one encoded entry held in memory.
//   - gob decodes one self-contained message with a new decoder, which has to
//     read and compile the type definition for every entry.
//   - binary-stream and gob-stream decode one entry after another from a stream:
//     binary-stream reads each frame from it as an io.ReaderFrom, and gob-stream
//     uses one long-lived decoder, so the type definition is only read once and
//     is excluded from the measurement.
func BenchmarkEntryUnmarshal(b *testing.B) {
	for _, size := range benchDataSizes {
		entry := benchEntry(size)
		gobbed := gobEntry(entry)

		b.Run(fmt.Sprintf("size=%d", size), func(b *testing.B) {
			b.Run("codec=binary", func(b *testing.B) {
				data, err := entry.MarshalBinary()
				if err != nil {
					b.Fatal(err)
				}

				var check Entry
				if err := check.UnmarshalBinary(data); err != nil {
					b.Fatal(err)
				}
				requireEntryEqual(b, &entry, &check)

				b.ReportAllocs()
				for b.Loop() {
					var got Entry
					if err := got.UnmarshalBinary(data); err != nil {
						b.Fatal(err)
					}
				}
			})

			b.Run("codec=gob", func(b *testing.B) {
				var buf bytes.Buffer
				if err := gob.NewEncoder(&buf).Encode(&gobbed); err != nil {
					b.Fatal(err)
				}
				data := buf.Bytes()

				var check gobEntry
				if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&check); err != nil {
					b.Fatal(err)
				}
				requireEntryEqual(b, &entry, (*Entry)(&check))

				b.ReportAllocs()
				for b.Loop() {
					var got gobEntry
					if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&got); err != nil {
						b.Fatal(err)
					}
				}
			})

			b.Run("codec=binary-stream", func(b *testing.B) {
				data, err := entry.MarshalBinary()
				if err != nil {
					b.Fatal(err)
				}

				// The stream is the same frame over and over, held in memory.
				stream := &repeatReader{data: data}

				var check Entry
				if _, err := check.ReadFrom(stream); err != nil {
					b.Fatal(err)
				}
				requireEntryEqual(b, &entry, &check)

				b.ReportAllocs()
				for b.Loop() {
					var got Entry
					if _, err := got.ReadFrom(stream); err != nil {
						b.Fatal(err)
					}
				}
			})

			b.Run("codec=gob-stream", func(b *testing.B) {
				var buf bytes.Buffer
				enc := gob.NewEncoder(&buf)

				// The first value on a stream carries the type definition.
				if err := enc.Encode(&gobbed); err != nil {
					b.Fatal(err)
				}
				first := bytes.Clone(buf.Bytes())

				// Every value after the first is encoded without it.
				buf.Reset()
				if err := enc.Encode(&gobbed); err != nil {
					b.Fatal(err)
				}
				value := bytes.Clone(buf.Bytes())

				dec := gob.NewDecoder(io.MultiReader(bytes.NewReader(first), &repeatReader{data: value}))

				// Decode the first value to consume the type definition, and a
				// repeated value to check the steady state that is measured.
				for range 2 {
					var check gobEntry
					if err := dec.Decode(&check); err != nil {
						b.Fatal(err)
					}
					requireEntryEqual(b, &entry, (*Entry)(&check))
				}

				b.ReportAllocs()
				for b.Loop() {
					var got gobEntry
					if err := dec.Decode(&got); err != nil {
						b.Fatal(err)
					}
				}
			})
		})
	}
}

// requireEntryEqual stops the benchmark if a codec did not round trip the entry,
// so that a broken decode path cannot produce a result.
func requireEntryEqual(b *testing.B, want, got *Entry) {
	b.Helper()
	assertEntryEqual(b, want, got)
	if b.Failed() {
		b.FailNow()
	}
}
