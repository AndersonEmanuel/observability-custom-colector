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
	maxQueueRecords    = 65536
)

var queueChecksumTable = crc32.MakeTable(crc32.Castagnoli)

type diskRecord struct {
	id       uint64
	segment  string
	offset   int64
	length   int
	count    int
	reserved bool
	acked    bool
}

type diskQueue struct {
	directory string
	setting   string
	maxBytes  int
	records   []diskRecord
	nextID    uint64
	sequence  int
	bytes     int
	corrupt   int
	lastSync  time.Time
}

func (queue *diskQueue) error(message string) error {
	return errors.New(queue.setting + " " + message)
}

func queueSettingName(signal string, index int) string {
	return fmt.Sprintf("COLLECTOR_%s_EXPORT_%d_QUEUE_DIRECTORY", strings.ToUpper(signal), index)
}

func openDiskQueue(root, signal string, index, maxBytes int) (*diskQueue, error) {
	directory := filepath.Join(root, signal+"-"+strconv.Itoa(index))
	setting := queueSettingName(signal, index)
	if info, err := os.Lstat(directory); err == nil {
		if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return nil, errors.New(setting + " contains a symlink")
		}
	} else if os.IsNotExist(err) {
		if err := os.Mkdir(directory, 0o700); err != nil {
			return nil, errors.New(setting + " signal directory cannot be created")
		}
	} else {
		return nil, errors.New(setting + " signal directory cannot be read")
	}
	queue := &diskQueue{directory: directory, setting: setting, maxBytes: maxBytes}
	entries, err := os.ReadDir(directory)
	if err != nil {
		return nil, errors.New(setting + " signal directory cannot be read")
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
			return nil, errors.New(setting + " contains an invalid segment")
		}
		paths = append(paths, filepath.Join(directory, entry.Name()))
	}
	sort.Strings(paths)
	for _, path := range paths {
		sequence, parseError := strconv.Atoi(strings.TrimPrefix(filepath.Base(path), "segment-"))
		if parseError != nil || sequence < 0 {
			return nil, errors.New(setting + " contains an invalid segment name")
		}
		if sequence >= queue.sequence {
			queue.sequence = sequence + 1
		}
		if err := queue.readSegment(path); err != nil {
			return nil, err
		}
	}
	if queue.bytes > maxBytes {
		return nil, errors.New(setting + " exceeds COLLECTOR_EXPORT_QUEUE_MAX_SIZE")
	}
	return queue, nil
}

func (queue *diskQueue) readSegment(path string) error {
	// Read and write: a damaged tail is truncated so that later appends are not hidden behind it.
	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return queue.error("segment cannot be read")
	}
	defer func() { _ = file.Close() }()
	for {
		offset, offsetError := file.Seek(0, io.SeekCurrent)
		if offsetError != nil {
			return queue.error("segment cannot be read")
		}
		var header [4]byte
		_, readError := io.ReadFull(file, header[:])
		if readError == io.EOF {
			return nil
		}
		if readError != nil {
			queue.corrupt++
			_ = truncateQueueSegment(file, offset)
			return nil
		}
		length := int(binary.BigEndian.Uint32(header[:]))
		if length < 4 || length > queue.maxBytes || length > maxDiskRecordBytes+4 {
			queue.corrupt++
			_ = truncateQueueSegment(file, offset)
			return nil
		}
		if len(queue.records) >= maxQueueRecords {
			return errors.New("COLLECTOR_EXPORT_QUEUE_MAX_SIZE index capacity is exceeded")
		}
		var countBytes [4]byte
		if _, readError = io.ReadFull(file, countBytes[:]); readError != nil {
			queue.corrupt++
			_ = truncateQueueSegment(file, offset)
			return nil
		}
		bodyLength := length - 4
		fileInfo, statError := file.Stat()
		if statError != nil || offset+4+int64(length)+4 > fileInfo.Size() {
			queue.corrupt++
			_ = truncateQueueSegment(file, offset)
			return nil
		}
		if _, readError = file.Seek(int64(bodyLength+4), io.SeekCurrent); readError != nil {
			return queue.error("segment cannot be read")
		}
		count := int(binary.BigEndian.Uint32(countBytes[:]))
		if count > 1<<30 {
			queue.corrupt++
			_ = truncateQueueSegment(file, offset)
			return nil
		}
		queue.nextID++
		queue.records = append(queue.records, diskRecord{id: queue.nextID, segment: path, offset: offset, length: bodyLength, count: count})
		queue.bytes += length + 4
	}
}

func truncateQueueSegment(file *os.File, offset int64) error {
	if err := file.Truncate(offset); err != nil {
		return err
	}
	_, err := file.Seek(offset, io.SeekStart)
	return err
}

func (queue *diskQueue) append(body []byte, count int) (item, error) {
	if len(body) > maxDiskRecordBytes || len(body)+queueRecordHeader+4 > queue.maxBytes {
		return item{}, errors.New("queue record is too large")
	}
	if len(queue.records) >= maxQueueRecords {
		return item{}, errors.New("queue is full")
	}
	encoded := encodeQueueRecord(body, count)
	if queue.bytes+len(encoded) > queue.maxBytes {
		return item{}, errors.New("queue is full")
	}
	newSegment := len(queue.records) == 0 || queue.bytesInSegment(queue.records[len(queue.records)-1].segment)+len(encoded) > queueSegmentBytes
	if newSegment && len(queue.records) > 0 {
		if err := queue.syncSegments(); err != nil {
			return item{}, queue.error("segment cannot be synced")
		}
	}
	if newSegment {
		queue.sequence++
	}
	path := filepath.Join(queue.directory, fmt.Sprintf("segment-%06d", queue.sequence-1))
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600)
	if err != nil {
		return item{}, queue.error("segment cannot be written")
	}
	offset, seekError := file.Seek(0, io.SeekEnd)
	_, writeError := file.Write(encoded)
	if seekError == nil && writeError == nil && (newSegment || queue.lastSync.IsZero() || time.Since(queue.lastSync) >= time.Second) {
		writeError = file.Sync()
		queue.lastSync = time.Now()
	}
	closeError := file.Close()
	if seekError != nil || writeError != nil || closeError != nil {
		return item{}, queue.error("segment cannot be written")
	}
	queue.nextID++
	length := len(body) + 4
	queue.records = append(queue.records, diskRecord{id: queue.nextID, segment: path, offset: offset, length: length - 4, count: count})
	queue.bytes += len(encoded)
	return item{id: queue.nextID, count: count}, nil
}

func (queue *diskQueue) readRecord(record diskRecord) ([]byte, error) {
	file, err := os.Open(record.segment)
	if err != nil {
		return nil, queue.error("segment cannot be read")
	}
	defer func() { _ = file.Close() }()
	if _, err = file.Seek(record.offset, io.SeekStart); err != nil {
		return nil, queue.error("segment cannot be read")
	}
	var header [4]byte
	if _, err = io.ReadFull(file, header[:]); err != nil {
		return nil, queue.error("segment cannot be read")
	}
	length := int(binary.BigEndian.Uint32(header[:]))
	if length != record.length+4 || length < 4 || length > maxDiskRecordBytes+4 {
		return nil, queue.error("segment cannot be read")
	}
	payload := make([]byte, length+4)
	if _, err = io.ReadFull(file, payload); err != nil {
		return nil, queue.error("segment cannot be read")
	}
	if crc32.Checksum(payload[:length], queueChecksumTable) != binary.BigEndian.Uint32(payload[length:]) {
		return nil, queue.error("record checksum is invalid")
	}
	return append([]byte(nil), payload[4:length]...), nil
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
		if record.segment == path && !record.acked {
			total += record.length + queueRecordHeader + 4
		}
	}
	return total
}

func (queue *diskQueue) reserve(id uint64) (diskRecord, bool) {
	for index := range queue.records {
		if queue.records[index].id == id && !queue.records[index].acked && !queue.records[index].reserved {
			queue.records[index].reserved = true
			return queue.records[index], true
		}
	}
	return diskRecord{}, false
}

func (queue *diskQueue) acknowledge(id uint64) error {
	for index := range queue.records {
		if queue.records[index].id != id {
			continue
		}
		queue.records[index].reserved = false
		queue.records[index].acked = true
		segment := queue.records[index].segment
		allAcknowledged := true
		for _, record := range queue.records {
			if record.segment == segment && !record.acked {
				allAcknowledged = false
				break
			}
		}
		if allAcknowledged {
			if err := os.Remove(segment); err != nil && !os.IsNotExist(err) {
				return queue.error("segment cannot be removed")
			}
		}
		queue.removeAcknowledged()
		return nil
	}
	return nil
}

func (queue *diskQueue) dropCorrupt(id uint64) {
	queue.corrupt++
	for index := range queue.records {
		if queue.records[index].id == id {
			queue.records[index].acked = true
			queue.records[index].reserved = false
			break
		}
	}
	queue.removeAcknowledged()
}

func (queue *diskQueue) removeAcknowledged() {
	remaining := queue.records[:0]
	for _, record := range queue.records {
		if !record.acked {
			remaining = append(remaining, record)
		}
	}
	queue.records = remaining
	queue.bytes = 0
	for _, record := range queue.records {
		queue.bytes += record.length + queueRecordHeader + 4
	}
}

func encodeQueueRecord(body []byte, count int) []byte {
	record := make([]byte, 8+len(body))
	binary.BigEndian.PutUint32(record[:4], uint32(len(body)+4))
	binary.BigEndian.PutUint32(record[4:8], uint32(count))
	copy(record[8:], body)
	checksum := crc32.Checksum(record[4:], queueChecksumTable)
	result := append(record, make([]byte, 4)...)
	binary.BigEndian.PutUint32(result[len(record):], checksum)
	return result
}
