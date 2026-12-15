package delivery

import (
	"bytes"
	"compress/gzip"
	"fmt"
	"io"
	"time"
)

// MaxBufferBytes bounds the compressed batches waiting for delivery. Telemetry compresses more than
// ten times, so hours of a large cluster fit in the pod's 64 MiB limit.
const MaxBufferBytes = 16 << 20

// maxStoredBatch bounds one decompressed batch, which this process encoded itself.
const maxStoredBatch = 4 << 20

// Buffer is a first-in, first-out queue of undelivered batches, bounded by how long a batch waits
// and by compressed size. The oldest batches are dropped first. The age is the time waiting for
// delivery, not the age of the data: a first batch can carry hours-old Kubernetes events.
type Buffer struct {
	maxAge   time.Duration
	maxBytes int
	now      func() time.Time
	items    []waiting
	size     int
	dropped  int
	writer   *gzip.Writer
}

type waiting struct {
	since time.Time
	data  []byte
}

// NewBuffer keeps a batch at most maxAge.
func NewBuffer(maxAge time.Duration) *Buffer {
	return &Buffer{maxAge: maxAge, maxBytes: MaxBufferBytes, now: time.Now}
}

// Len is the number of batches waiting.
func (b *Buffer) Len() int { return len(b.items) }

// TakeDropped returns, and resets, how many batches were dropped by age or size.
func (b *Buffer) TakeDropped() int {
	dropped := b.dropped
	b.dropped = 0
	return dropped
}

// Append queues a batch, then drops the oldest ones past the limits.
func (b *Buffer) Append(body []byte) error {
	if len(body) > maxStoredBatch {
		return fmt.Errorf("buffer batch is larger than %d bytes", maxStoredBatch)
	}
	var compressed bytes.Buffer
	if b.writer == nil {
		writer, err := gzip.NewWriterLevel(&compressed, gzip.BestSpeed)
		if err != nil {
			return fmt.Errorf("buffer batch: %w", err)
		}
		b.writer = writer
	} else {
		b.writer.Reset(&compressed)
	}
	if _, err := b.writer.Write(body); err != nil {
		return fmt.Errorf("buffer batch: %w", err)
	}
	if err := b.writer.Close(); err != nil {
		return fmt.Errorf("buffer batch: %w", err)
	}
	b.items = append(b.items, waiting{since: b.now(), data: compressed.Bytes()})
	b.size += compressed.Len()
	b.Expire()
	return nil
}

// Expire drops the oldest batches past the age or size limit.
func (b *Buffer) Expire() {
	now := b.now()
	for len(b.items) > 0 && (b.size > b.maxBytes || now.Sub(b.items[0].since) > b.maxAge) {
		b.Pop()
		b.dropped++
	}
}

// Front returns the oldest batch, which stays queued until Pop.
func (b *Buffer) Front() ([]byte, error) {
	reader, err := gzip.NewReader(bytes.NewReader(b.items[0].data))
	if err != nil {
		return nil, fmt.Errorf("read buffered batch: %w", err)
	}
	defer reader.Close()
	body, err := io.ReadAll(io.LimitReader(reader, maxStoredBatch+1))
	if err != nil {
		return nil, fmt.Errorf("read buffered batch: %w", err)
	}
	if len(body) > maxStoredBatch {
		return nil, fmt.Errorf("buffered batch is larger than %d bytes", maxStoredBatch)
	}
	return body, nil
}

// Pop removes the oldest batch.
func (b *Buffer) Pop() {
	b.size -= len(b.items[0].data)
	b.items[0] = waiting{} // release the bytes now, not when the slice is reallocated
	b.items = b.items[1:]
}
