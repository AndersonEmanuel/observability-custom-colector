package logship

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"time"
)

const (
	// maxLineBytes is what is kept of one physical line, after its timestamp; the rest is discarded
	// as it is read, so a line without an end never grows in memory.
	maxLineBytes = 8 * 1024
	// maxStampBytes bounds the timestamp prefix; RFC 3339 with nanoseconds takes 35 bytes.
	maxStampBytes   = 64
	readBufferBytes = 16 * 1024
	// maxFutureSkew refuses timestamps far in the future, which would move the position past every
	// later line.
	maxFutureSkew = 24 * time.Hour
)

// physicalLine is one line of the kubelet's answer: "<RFC 3339 timestamp> <text>".
type physicalLine struct {
	stamp     time.Time // zero when the line has no usable timestamp
	content   []byte
	truncated bool
}

// readEnd says how a read stopped.
type readEnd int

const (
	readEndOfFile readEnd = iota // the server ended the answer
	readFailed                   // a transport error or a stop: the unfinished line is not used
	readStopped                  // emit asked to stop
)

// readLines splits body into bounded physical lines. A last line without a newline is used only
// when the answer ended cleanly and was not cut at a byte limit (cut is asked at the end).
func readLines(body io.Reader, now func() time.Time, cut func() bool, emit func(physicalLine) bool) readEnd {
	reader := bufio.NewReaderSize(body, readBufferBytes)
	limit := maxStampBytes + 1 + maxLineBytes
	pending := make([]byte, 0, limit)
	truncated := false
	for {
		fragment, err := reader.ReadSlice('\n')
		if room := limit - len(pending); len(fragment) > room {
			pending, truncated = append(pending, fragment[:room]...), true
		} else {
			pending = append(pending, fragment...)
		}
		switch {
		case err == nil:
			if !emit(frame(pending, truncated, now())) {
				return readStopped
			}
			pending, truncated = pending[:0], false
		case errors.Is(err, bufio.ErrBufferFull):
		case errors.Is(err, io.EOF):
			if len(pending) > 0 && (cut == nil || !cut()) && !emit(frame(pending, truncated, now())) {
				return readStopped
			}
			return readEndOfFile
		default:
			return readFailed
		}
	}
}

// frame separates the timestamp from the text and copies at most maxLineBytes of text.
func frame(raw []byte, truncated bool, now time.Time) physicalLine {
	raw = bytes.TrimSuffix(bytes.TrimSuffix(raw, []byte("\n")), []byte("\r"))
	line := physicalLine{truncated: truncated}
	content := raw
	if stamp, rest, found := bytes.Cut(raw, []byte(" ")); found && len(stamp) <= maxStampBytes {
		if moment, err := time.Parse(time.RFC3339Nano, string(stamp)); err == nil &&
			moment.Year() >= 1971 && !moment.After(now.Add(maxFutureSkew)) {
			line.stamp, content = moment.UTC(), rest
		}
	}
	if len(content) > maxLineBytes {
		content, line.truncated = content[:maxLineBytes], true
	}
	line.content = bytes.Clone(content)
	return line
}

// countingReader tells whether a limited read reached its limit.
type countingReader struct {
	reader io.Reader
	read   int
}

func (counting *countingReader) Read(buffer []byte) (int, error) {
	count, err := counting.reader.Read(buffer)
	counting.read += count
	return count, err
}
