package export

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
)

const (
	queueSegmentBytes  = 1 << 20
	queueRecordHeader  = 8
	maxQueuePathBytes  = 4096
	maxDiskRecordBytes = 4 << 20
)

type queueLock struct{ path string }

func acquireQueueLock(directory string) (*queueLock, error) {
	if len(directory) == 0 || len(directory) > maxQueuePathBytes || strings.IndexByte(directory, 0) >= 0 {
		return nil, errors.New("COLLECTOR_EXPORT_QUEUE_DIRECTORY is invalid")
	}
	info, err := os.Lstat(directory)
	if os.IsNotExist(err) {
		if err = os.MkdirAll(directory, 0o700); err != nil {
			return nil, errors.New("COLLECTOR_EXPORT_QUEUE_DIRECTORY cannot be created")
		}
		info, err = os.Lstat(directory)
	}
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return nil, errors.New("COLLECTOR_EXPORT_QUEUE_DIRECTORY must be a real directory")
	}
	if err = os.Chmod(directory, 0o700); err != nil {
		return nil, errors.New("COLLECTOR_EXPORT_QUEUE_DIRECTORY permissions cannot be set")
	}
	path := filepath.Join(directory, ".lock")
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return nil, errors.New("COLLECTOR_EXPORT_QUEUE_DIRECTORY is already in use")
	}
	if err = file.Close(); err != nil {
		_ = os.Remove(path)
		return nil, errors.New("COLLECTOR_EXPORT_QUEUE_DIRECTORY lock cannot be closed")
	}
	return &queueLock{path: path}, nil
}

func (lock *queueLock) release() {
	if lock != nil {
		_ = os.Remove(lock.path)
	}
}

type diskRecord struct {
	item
	id      uint64
	segment string
}

type diskQueue struct {
	directory string
	maxBytes  int
	records   []diskRecord
	reserved  map[uint64]bool
	nextID    uint64
	sequence  int
	bytes     int
	corrupt   int
	lastSync  time.Time
}

func openDiskQueue(root, signal string, index, maxBytes int) (*diskQueue, error) {
	directory := filepath.Join(root, signal+"-"+strconv.Itoa(index))
	if info, err := os.Lstat(directory); err == nil {
		if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return nil, errors.New("COLLECTOR_EXPORT_QUEUE_DIRECTORY contains a symlink")
		}
	} else if os.IsNotExist(err) {
		if err := os.Mkdir(directory, 0o700); err != nil {
			return nil, errors.New("COLLECTOR_EXPORT_QUEUE_DIRECTORY signal directory cannot be created")
		}
	} else {
		return nil, errors.New("COLLECTOR_EXPORT_QUEUE_DIRECTORY signal directory cannot be read")
	}
	queue := &diskQueue{directory: directory, maxBytes: maxBytes, reserved: map[uint64]bool{}}
	entries, err := os.ReadDir(directory)
	if err != nil {
		return nil, errors.New("COLLECTOR_EXPORT_QUEUE_DIRECTORY signal directory cannot be read")
	}
	paths := make([]string, 0, len(entries))
	for _, entry := range entries {
		if !strings.HasPrefix(entry.Name(), "segment-") {
			continue
		}
		if _, parseError := strconv.Atoi(strings.TrimPrefix(entry.Name(), "segment-")); parseError != nil {
			continue
		}
		info, infoError := os.Lstat(filepath.Join(directory, entry.Name()))
		if infoError != nil || !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 {
			return nil, errors.New("COLLECTOR_EXPORT_QUEUE_DIRECTORY contains an invalid segment")
		}
		paths = append(paths, filepath.Join(directory, entry.Name()))
	}
	sort.Strings(paths)
	for _, path := range paths {
		sequenceText := strings.TrimPrefix(filepath.Base(path), "segment-")
		sequence, parseError := strconv.Atoi(sequenceText)
		if parseError != nil || sequence < 0 {
			return nil, errors.New("COLLECTOR_EXPORT_QUEUE_DIRECTORY contains an invalid segment name")
		}
		if sequence >= queue.sequence {
			queue.sequence = sequence + 1
		}
		if err := queue.readSegment(path); err != nil {
			return nil, err
		}
	}
	if queue.bytes > maxBytes {
		return nil, errors.New("COLLECTOR_EXPORT_QUEUE_DIRECTORY exceeds COLLECTOR_EXPORT_QUEUE_MAX_SIZE")
	}
	return queue, nil
}

func (queue *diskQueue) readSegment(path string) error {
	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return errors.New("COLLECTOR_EXPORT_QUEUE_DIRECTORY segment cannot be read")
	}
	defer func() { _ = file.Close() }()
	for {
		validOffset, offsetError := file.Seek(0, io.SeekCurrent)
		if offsetError != nil {
			return errors.New("COLLECTOR_EXPORT_QUEUE_DIRECTORY segment cannot be read")
		}
		var header [4]byte
		_, readError := io.ReadFull(file, header[:])
		if readError == io.EOF {
			return nil
		}
		if readError != nil {
			queue.corrupt++
			_ = file.Truncate(validOffset)
			return nil
		}
		length := int(binary.BigEndian.Uint32(header[:]))
		if length < 4 || length > queue.maxBytes || length > maxDiskRecordBytes+4 {
			queue.corrupt++
			_ = file.Truncate(validOffset)
			return nil
		}
		payload := make([]byte, length+4)
		if _, readError = io.ReadFull(file, payload); readError != nil {
			queue.corrupt++
			_ = file.Truncate(validOffset)
			return nil
		}
		body := payload[:length]
		if crc32.Checksum(body, crc32.MakeTable(crc32.Castagnoli)) != binary.BigEndian.Uint32(payload[length:]) {
			queue.corrupt++
			_ = file.Truncate(validOffset)
			return nil
		}
		count := int(binary.BigEndian.Uint32(body[:4]))
		if count < 0 || count > 1<<30 {
			queue.corrupt++
			_ = file.Truncate(validOffset)
			return nil
		}
		data := append([]byte(nil), body[4:]...)
		queue.nextID++
		queue.records = append(queue.records, diskRecord{item: item{body: data, count: count, id: queue.nextID}, id: queue.nextID, segment: path})
		queue.bytes += len(payload) + 4
	}
}

func (queue *diskQueue) append(body []byte, count int) (item, error) {
	if len(body) > maxDiskRecordBytes || len(body)+queueRecordHeader+4 > queue.maxBytes {
		return item{}, errors.New("queue record is too large")
	}
	record := make([]byte, 4+4+len(body))
	binary.BigEndian.PutUint32(record[:4], uint32(len(body)+4))
	binary.BigEndian.PutUint32(record[4:8], uint32(count))
	copy(record[8:], body)
	checksum := crc32.Checksum(record[4:], crc32.MakeTable(crc32.Castagnoli))
	encoded := make([]byte, len(record)+4)
	copy(encoded, record)
	binary.BigEndian.PutUint32(encoded[len(record):], checksum)
	if queue.bytes+len(encoded) > queue.maxBytes {
		return item{}, errors.New("queue is full")
	}
	newSegment := len(queue.records) == 0 || queue.bytesInSegment(queue.records[len(queue.records)-1].segment)+len(encoded) > queueSegmentBytes
	if newSegment && len(queue.records) > 0 {
		if err := queue.syncSegments(); err != nil {
			return item{}, errors.New("COLLECTOR_EXPORT_QUEUE_DIRECTORY segment cannot be synced")
		}
	}
	if newSegment {
		queue.sequence++
	}
	path := filepath.Join(queue.directory, fmt.Sprintf("segment-%06d", queue.sequence-1))
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600)
	if err != nil {
		return item{}, errors.New("COLLECTOR_EXPORT_QUEUE_DIRECTORY segment cannot be written")
	}
	_, writeError := file.Write(encoded)
	if writeError == nil && (newSegment || queue.lastSync.IsZero() || time.Since(queue.lastSync) >= time.Second) {
		writeError = file.Sync()
		queue.lastSync = time.Now()
	}
	closeError := file.Close()
	if writeError != nil || closeError != nil {
		return item{}, errors.New("COLLECTOR_EXPORT_QUEUE_DIRECTORY segment cannot be written")
	}
	queue.nextID++
	queued := item{body: append([]byte(nil), body...), count: count, id: queue.nextID}
	queue.records = append(queue.records, diskRecord{item: queued, id: queue.nextID, segment: path})
	queue.bytes += len(encoded)
	return queued, nil
}

func (queue *diskQueue) syncSegments() error {
	entries, err := os.ReadDir(queue.directory)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if !strings.HasPrefix(entry.Name(), "segment-") {
			continue
		}
		file, openError := os.OpenFile(filepath.Join(queue.directory, entry.Name()), os.O_WRONLY, 0)
		if openError != nil {
			return openError
		}
		syncError := file.Sync()
		closeError := file.Close()
		if syncError != nil {
			return syncError
		}
		if closeError != nil {
			return closeError
		}
	}
	return nil
}

func (queue *diskQueue) bytesInSegment(path string) int {
	total := 0
	for _, record := range queue.records {
		if record.segment == path {
			total += len(record.body) + queueRecordHeader + 4
		}
	}
	return total
}

func (queue *diskQueue) reserve(id uint64) { queue.reserved[id] = true }

func (queue *diskQueue) acknowledge(id uint64) error {
	delete(queue.reserved, id)
	index := -1
	for recordIndex, record := range queue.records {
		if record.id == id {
			index = recordIndex
			break
		}
	}
	if index < 0 {
		return nil
	}
	segment := queue.records[index].segment
	queue.records = append(queue.records[:index], queue.records[index+1:]...)
	if queue.bytesInSegment(segment) == 0 {
		if err := os.Remove(segment); err != nil && !os.IsNotExist(err) {
			return errors.New("COLLECTOR_EXPORT_QUEUE_DIRECTORY segment cannot be removed")
		}
	} else if err := queue.rewriteSegment(segment); err != nil {
		return err
	}
	queue.recalculateBytes()
	return nil
}

func (queue *diskQueue) rewriteSegment(path string) error {
	temporary := path + ".tmp"
	file, err := os.OpenFile(temporary, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return errors.New("COLLECTOR_EXPORT_QUEUE_DIRECTORY segment cannot be rewritten")
	}
	for _, record := range queue.records {
		if record.segment != path {
			continue
		}
		encoded := encodeQueueRecord(record.body, record.count)
		if _, err = file.Write(encoded); err != nil {
			_ = file.Close()
			_ = os.Remove(temporary)
			return errors.New("COLLECTOR_EXPORT_QUEUE_DIRECTORY segment cannot be rewritten")
		}
	}
	if err = file.Sync(); err == nil {
		err = file.Close()
	} else {
		_ = file.Close()
	}
	if err != nil || os.Rename(temporary, path) != nil {
		_ = os.Remove(temporary)
		return errors.New("COLLECTOR_EXPORT_QUEUE_DIRECTORY segment cannot be rewritten")
	}
	_ = os.Chmod(path, 0o600)
	return nil
}

func encodeQueueRecord(body []byte, count int) []byte {
	record := make([]byte, 8+len(body))
	binary.BigEndian.PutUint32(record[:4], uint32(len(body)+4))
	binary.BigEndian.PutUint32(record[4:8], uint32(count))
	copy(record[8:], body)
	checksum := crc32.Checksum(record[4:], crc32.MakeTable(crc32.Castagnoli))
	result := append(record, make([]byte, 4)...)
	binary.BigEndian.PutUint32(result[len(record):], checksum)
	return result
}

func (queue *diskQueue) recalculateBytes() {
	queue.bytes = 0
	for _, record := range queue.records {
		queue.bytes += len(record.body) + queueRecordHeader + 4
	}
}
