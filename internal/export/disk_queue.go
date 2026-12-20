package export

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// The disk queue keeps one file per admitted fragment: an atomic write (temporary file, fsync,
// rename, directory fsync) is the admission, and the unlink is the acknowledgement. Its physical
// size is therefore exactly the sum of its files, nothing acknowledged stays on disk, and a restart
// replays only what was never acknowledged.
const (
	maxQueuePathBytes  = 4096
	maxDiskRecordBytes = 4 << 20
	maxQueueRecords    = 16384
	recordHeaderBytes  = 24
	recordOverhead     = recordHeaderBytes + 4
	maxManifestBytes   = 1024
	maxQueueDirEntries = 256
	queueFormat        = "log-sentinel-export-queue 2"
)

var (
	recordMagic        = []byte("LSQ2")
	queueChecksumTable = crc32.MakeTable(crc32.Castagnoli)
	errCorrupt         = errors.New("corrupt record")
	errStorage         = errors.New("storage failure") // temporary: the disk may recover
	errDirectorySync   = errors.New("directory sync failure")
	recordName         = regexp.MustCompile(`^record-[0-9]{20}$`)
	legacyQueueName    = regexp.MustCompile(`^(logs|traces|metrics)-[0-9]$`)
)

type diskQueue struct {
	directory     string
	mu            sync.Mutex // serializes file creation and removal
	nextSequence  uint64
	syncDirectory bool
}

// queueIdentity is the stable, non-secret name of a destination's queue: the configured NAME, or
// the URL and tenant as Alloy's WAL does. Only a hash of it reaches the disk.
func queueIdentity(signal int, name, url, tenant string) string {
	identity := "url\x00" + url + "\x00" + tenant
	if name != "" {
		identity = "name\x00" + name
	}
	return fmt.Sprintf("%s-%016x", signalName(signal), hashOf(identity))
}

// queueManifest binds a backlog to what it may be sent to: a different tenant, protocol, shard
// count or (without NAME) URL must not replay it.
func queueManifest(signal int, protocol, name, url, tenant string, shards int) []byte {
	binding := tenant
	if name == "" {
		binding = url + "\x00" + tenant
	}
	return fmt.Appendf(nil, "%s\nsignal %s\nprotocol %s\nshards %d\nbinding %016x\n", queueFormat, signalName(signal), protocol, shards, hashOf(binding))
}

// checkQueueRoot refuses a queue directory that still holds a backlog of the previous format.
func checkQueueRoot(root, setting string) error {
	entries, err := readDirectoryBounded(root, maxQueueDirEntries)
	if err != nil {
		return errors.New(setting + " cannot be read within limits")
	}
	for _, entry := range entries {
		if !legacyQueueName.MatchString(entry.Name()) {
			continue
		}
		inside, readError := readDirectoryBounded(filepath.Join(root, entry.Name()), 1)
		if readError != nil || len(inside) > 0 {
			return errors.New(setting + " holds a queue of an earlier collector version: deliver it with that version or remove its subdirectory")
		}
	}
	return nil
}

func readDirectoryBounded(path string, limit int) ([]os.DirEntry, error) {
	directory, err := os.Open(path) // #nosec G304 -- a directory from the settings
	if err != nil {
		return nil, err
	}
	defer func() { _ = directory.Close() }()
	entries, err := directory.ReadDir(limit + 1)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	if len(entries) > limit {
		return nil, errors.New("too many entries")
	}
	return entries, nil
}

func privateDirectory(path string) error {
	if err := os.Mkdir(path, 0o700); err != nil && !os.IsExist(err) {
		return err
	}
	info, err := os.Lstat(path)
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return errors.New("not a real directory")
	}
	return nil
}

// openDestinationQueues opens the shard queues of one destination and returns their backlog.
func openDestinationQueues(root, identity string, manifest []byte, shards int, setting string) ([]*diskQueue, [][]*fragment, int, error) {
	directory := filepath.Join(root, identity)
	if err := privateDirectory(directory); err != nil {
		return nil, nil, 0, errors.New(setting + " cannot hold the queue: its subdirectory is not a private directory")
	}
	entries, err := readDirectoryBounded(directory, maxQueueDirEntries)
	if err != nil {
		return nil, nil, 0, errors.New(setting + " cannot be read within limits")
	}
	backlog := false
	for _, entry := range entries {
		if entry.Name() == ".pending-manifest" {
			// A manifest write that a crash interrupted; writeAtomically needs the name free.
			if !entry.Type().IsRegular() || os.Remove(filepath.Join(directory, entry.Name())) != nil {
				return nil, nil, 0, errors.New(setting + " cannot remove an unfinished manifest")
			}
			continue
		}
		number, isShard := strings.CutPrefix(entry.Name(), "shard-")
		if !isShard {
			continue
		}
		inside, readError := readDirectoryBounded(filepath.Join(directory, entry.Name()), maxQueueRecords+8)
		if readError != nil {
			return nil, nil, 0, errors.New(setting + " cannot be read within limits")
		}
		hasRecords := slices.ContainsFunc(inside, func(item os.DirEntry) bool { return recordName.MatchString(item.Name()) })
		index, parseError := strconv.Atoi(number)
		if hasRecords && (parseError != nil || index >= shards) {
			return nil, nil, 0, errors.New(setting + " holds records of more senders than configured: restore the previous SENDERS until the queue is empty")
		}
		backlog = backlog || hasRecords
	}
	manifestPath := filepath.Join(directory, "manifest")
	previous, readError := boundedFile(manifestPath, maxManifestBytes)
	if backlog && (readError != nil || !bytes.Equal(previous, manifest)) {
		return nil, nil, 0, errors.New(setting + " holds records for another URL, tenant, protocol or sender count: restore the previous settings until the queue is empty, or remove the subdirectory")
	}
	if !bytes.Equal(previous, manifest) {
		if err := writeAtomically(directory, manifestPath, manifest); err != nil {
			return nil, nil, 0, errors.New(setting + " is not writable")
		}
	}
	queues := make([]*diskQueue, shards)
	backlogs := make([][]*fragment, shards)
	corrupt := 0
	for shard := range shards {
		queue, fragments, damaged, openError := openDiskQueue(filepath.Join(directory, "shard-"+strconv.Itoa(shard)), setting)
		if openError != nil {
			return nil, nil, 0, openError
		}
		queues[shard], backlogs[shard], corrupt = queue, fragments, corrupt+damaged
	}
	return queues, backlogs, corrupt, nil
}

// openDiskQueue scans one shard directory in admission order. A record whose header is damaged
// is removed and counted; an I/O error fails the start, so a valid record is never discarded.
func openDiskQueue(directory, setting string) (*diskQueue, []*fragment, int, error) {
	if err := privateDirectory(directory); err != nil {
		return nil, nil, 0, errors.New(setting + " cannot hold the queue: a shard is not a private directory")
	}
	entries, err := readDirectoryBounded(directory, maxQueueRecords+8)
	if err != nil {
		return nil, nil, 0, errors.New(setting + " holds more records than the queue allows")
	}
	queue := &diskQueue{directory: directory, nextSequence: 1, syncDirectory: runtime.GOOS != "windows"}
	var names []string
	for _, entry := range entries {
		name := entry.Name()
		path := filepath.Join(directory, name)
		switch {
		case strings.HasPrefix(name, ".pending-"):
			if os.Remove(path) != nil {
				return nil, nil, 0, errors.New(setting + " cannot remove an unfinished write")
			}
		case recordName.MatchString(name):
			if !entry.Type().IsRegular() {
				return nil, nil, 0, errors.New(setting + " contains a record that is not a regular file")
			}
			names = append(names, name)
		default:
			return nil, nil, 0, errors.New(setting + " contains an unexpected file")
		}
	}
	slices.Sort(names)
	var fragments []*fragment
	corrupt := 0
	for _, name := range names {
		sequence, _ := strconv.ParseUint(strings.TrimPrefix(name, "record-"), 10, 64)
		queue.nextSequence = max(queue.nextSequence, sequence+1)
		item, readError := readRecordHeader(filepath.Join(directory, name))
		if errors.Is(readError, errCorrupt) {
			if os.Remove(filepath.Join(directory, name)) != nil {
				return nil, nil, 0, errors.New(setting + " cannot remove a damaged record")
			}
			corrupt++
			continue
		}
		if readError != nil {
			return nil, nil, 0, errors.New(setting + " cannot be read")
		}
		item.sequence = sequence
		fragments = append(fragments, item)
	}
	return queue, fragments, corrupt, nil
}

func readRecordHeader(path string) (*fragment, error) {
	file, err := os.Open(path) // #nosec G304 -- a name matched by recordName
	if err != nil {
		return nil, errStorage
	}
	defer func() { _ = file.Close() }()
	info, err := file.Stat()
	if err != nil {
		return nil, errStorage
	}
	header := make([]byte, recordHeaderBytes)
	if _, err = io.ReadFull(file, header); err != nil {
		if errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) {
			return nil, errCorrupt
		}
		return nil, errStorage
	}
	item, err := decodeHeader(header)
	if err != nil || int64(item.size+recordOverhead) != info.Size() {
		return nil, errCorrupt
	}
	return item, nil
}

func decodeHeader(header []byte) (*fragment, error) {
	if !bytes.Equal(header[:4], recordMagic) {
		return nil, errCorrupt
	}
	admitted := int64(binary.BigEndian.Uint64(header[4:])) // #nosec G115 -- a stored timestamp
	count, streams, size := binary.BigEndian.Uint32(header[12:]), binary.BigEndian.Uint32(header[16:]), binary.BigEndian.Uint32(header[20:])
	if size == 0 || size > maxDiskRecordBytes || count > 1<<24 || streams > 1<<24 || admitted <= 0 {
		return nil, errCorrupt
	}
	return &fragment{admitted: time.Unix(0, admitted), count: int(count), streams: int(streams), size: int(size), physical: int(size) + recordOverhead}, nil
}

func (queue *diskQueue) path(sequence uint64) string {
	return filepath.Join(queue.directory, fmt.Sprintf("record-%020d", sequence))
}

// append writes one fragment durably and assigns its sequence.
func (queue *diskQueue) append(item *fragment) error {
	if item.size == 0 || item.size > maxDiskRecordBytes {
		return errTooLarge
	}
	record := make([]byte, recordHeaderBytes, item.size+recordOverhead)
	copy(record, recordMagic)
	binary.BigEndian.PutUint64(record[4:], uint64(item.admitted.UnixNano())) // #nosec G115 -- after 1970
	binary.BigEndian.PutUint32(record[12:], uint32(item.count))              // #nosec G115 -- bounded
	binary.BigEndian.PutUint32(record[16:], uint32(item.streams))            // #nosec G115 -- bounded
	binary.BigEndian.PutUint32(record[20:], uint32(item.size))               // #nosec G115 -- bounded
	record = append(record, item.body...)
	record = binary.BigEndian.AppendUint32(record, crc32.Checksum(record, queueChecksumTable))
	queue.mu.Lock()
	defer queue.mu.Unlock()
	sequence := queue.nextSequence
	if err := writeAtomically(queue.directory, queue.path(sequence), record); err != nil {
		return errStorage
	}
	queue.nextSequence++
	item.sequence = sequence
	return nil
}

// writeAtomically creates the file through a temporary name, with fsync before and after the rename.
func writeAtomically(directory, path string, data []byte) error {
	pending := filepath.Join(directory, ".pending-"+filepath.Base(path))
	file, err := os.OpenFile(pending, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600) // #nosec G304 -- our own name
	if err != nil {
		return err
	}
	_, writeError := file.Write(data)
	syncError := file.Sync()
	closeError := file.Close()
	if err = errors.Join(writeError, syncError, closeError); err == nil {
		err = os.Rename(pending, path)
	}
	if err != nil {
		_ = os.Remove(pending)
		return err
	}
	return syncDirectory(directory)
}

func syncDirectory(path string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	directory, err := os.Open(path) // #nosec G304 -- our own directory
	if err != nil {
		return err
	}
	defer func() { _ = directory.Close() }()
	return directory.Sync()
}

// read loads a fragment's payload and checks its checksum. A temporary I/O error keeps the record.
func (queue *diskQueue) read(item *fragment) ([]byte, error) {
	path := queue.path(item.sequence)
	info, err := os.Lstat(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, errCorrupt
		}
		return nil, errStorage
	}
	if !info.Mode().IsRegular() || info.Size() != int64(item.size+recordOverhead) {
		return nil, errCorrupt
	}
	raw, err := boundedFile(path, item.size+recordOverhead)
	if err != nil {
		return nil, errStorage
	}
	if len(raw) != item.size+recordOverhead {
		return nil, errCorrupt
	}
	end := len(raw) - 4
	if crc32.Checksum(raw[:end], queueChecksumTable) != binary.BigEndian.Uint32(raw[end:]) {
		return nil, errCorrupt
	}
	if _, err = decodeHeader(raw[:recordHeaderBytes]); err != nil {
		return nil, errCorrupt
	}
	return raw[recordHeaderBytes:end], nil
}

// remove acknowledges a record. A missing file is already acknowledged. errStorage means that the
// file is still there; errDirectorySync that it is gone but its removal may not survive a crash.
func (queue *diskQueue) remove(item *fragment) error {
	queue.mu.Lock()
	defer queue.mu.Unlock()
	if err := os.Remove(queue.path(item.sequence)); err != nil && !os.IsNotExist(err) {
		return errStorage
	}
	if queue.syncDirectory && syncDirectory(queue.directory) != nil {
		return errDirectorySync
	}
	return nil
}

// orphanQueues counts the queue subdirectories of a root that no configured destination uses.
func orphanQueues(root string, used map[string]bool) int {
	entries, err := readDirectoryBounded(root, maxQueueDirEntries)
	if err != nil {
		return 0
	}
	orphans := 0
	for _, entry := range entries {
		if entry.IsDir() && !used[entry.Name()] && !legacyQueueName.MatchString(entry.Name()) &&
			(strings.HasPrefix(entry.Name(), "logs-") || strings.HasPrefix(entry.Name(), "traces-") || strings.HasPrefix(entry.Name(), "metrics-")) {
			orphans++
		}
	}
	return orphans
}
