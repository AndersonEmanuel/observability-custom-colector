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
func (buffer *Buffer) Len() int { return len(buffer.items) }

// TakeDropped returns, and resets, how many batches were dropped by age or size.
func (buffer *Buffer) TakeDropped() int {
	dropped := buffer.dropped
	buffer.dropped = 0
	return dropped
}

// Append queues a batch, then drops the oldest ones past the limits.
func (buffer *Buffer) Append(body []byte) error {
	return buffer.AppendAt(body, buffer.now())
}

// AppendAt includes time spent waiting for the sender in the age of a batch.
func (buffer *Buffer) AppendAt(body []byte, since time.Time) error {
	if len(body) > maxStoredBatch {
		return fmt.Errorf("buffer batch is larger than %d bytes", maxStoredBatch)
	}
	var compressed bytes.Buffer
	if buffer.writer == nil {
		writer, err := gzip.NewWriterLevel(&compressed, gzip.BestSpeed)
		if err != nil {
			return fmt.Errorf("buffer batch: %w", err)
		}
		buffer.writer = writer
	} else {
		buffer.writer.Reset(&compressed)
	}
	if _, err := buffer.writer.Write(body); err != nil {
		return fmt.Errorf("buffer batch: %w", err)
	}
	if err := buffer.writer.Close(); err != nil {
		return fmt.Errorf("buffer batch: %w", err)
	}
	buffer.items = append(buffer.items, waiting{since: since, data: compressed.Bytes()})
	buffer.size += compressed.Len()
	buffer.Expire()
	return nil
}

// Expire drops the oldest batches past the age or size limit.
func (buffer *Buffer) Expire() {
	now := buffer.now()
	for len(buffer.items) > 0 && (buffer.size > buffer.maxBytes || now.Sub(buffer.items[0].since) > buffer.maxAge) {
		buffer.Pop()
		buffer.dropped++
	}
}

// Front returns the oldest batch, which stays queued until Pop.
func (buffer *Buffer) Front() ([]byte, error) {
	reader, err := gzip.NewReader(bytes.NewReader(buffer.items[0].data))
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
func (buffer *Buffer) Pop() {
	buffer.size -= len(buffer.items[0].data)
	buffer.items[0] = waiting{} // release the bytes now, not when the slice is reallocated
	buffer.items = buffer.items[1:]
}
