package logship

import (
	"container/list"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/telemetry"
)

const (
	// maxPositions bounds the store, twice maxTargets so that churn does not evict live targets.
	maxPositions = 2 * maxTargets
	// maxPositionsFileBytes bounds the file read at start: 20,000 entries take about 3 MiB.
	maxPositionsFileBytes = 8 << 20
	// positionLifetime forgets the containers not seen for a day.
	positionLifetime  = 24 * time.Hour
	positionsFileName = "positions.json"
	positionsVersion  = 1
)

var errPositionsDirectory = errors.New("COLLECTOR_LOGS_POSITIONS_DIRECTORY cannot be used to keep log positions")

// position is where a container's log has been read up to. Kubernetes timestamps have nanoseconds
// but sinceTime only seconds, so count says how many lines with exactly that timestamp are behind it.
type position struct {
	last     time.Time // zero: nothing read yet
	count    uint64
	restarts int64
	finished bool // clean EOF for this restart generation
	inKey    bool // inside a private key, whose lines are never sent
}

// advance moves past one line with a valid timestamp. An older line, which stdout and stderr can
// produce, returns zero without moving the position back. Otherwise return the line ordinal.
func (at *position) advance(stamp time.Time) uint64 {
	switch {
	case stamp.After(at.last):
		at.last, at.count = stamp, 1
	case stamp.Equal(at.last):
		at.count++
	default:
		return 0
	}
	return at.count
}

// entry is one saved position. The identifier is a SHA-256 of cluster, namespace, pod UID and
// container: the file holds no name and no log text.
type entry struct {
	ID        string `json:"id"`
	Timestamp int64  `json:"timestamp"`
	Count     uint64 `json:"count"`
	Restarts  int64  `json:"restarts"`
	InKey     bool   `json:"inKey,omitempty"`
	Finished  bool   `json:"finished,omitempty"`
	Updated   int64  `json:"updated"`
}

type positionsFile struct {
	Version   int     `json:"version"`
	Positions []entry `json:"positions"`
}

// positionStore holds the committed positions: those of lines that the destinations accepted. It
// is safe for concurrent use. Like Alloy's positions file it is saved every sync interval and at
// shutdown, but it keeps nanoseconds and the count at the last timestamp.
type positionStore struct {
	mu      sync.Mutex
	path    string // empty: memory only
	entries map[string]*list.Element
	order   list.List // least recently updated first
	now     func() time.Time
}

func newPositionStore() *positionStore {
	return &positionStore{entries: map[string]*list.Element{}, now: time.Now}
}

// openPositions loads the file of directory. A file that cannot be read as positions is set
// aside, so that one bad file does not stop the collector; the caller counts it.
func openPositions(directory string) (store *positionStore, setAside bool, err error) {
	store = newPositionStore()
	if directory == "" {
		return store, false, nil
	}
	if os.MkdirAll(directory, 0o700) != nil {
		return nil, false, errPositionsDirectory
	}
	store.path = filepath.Join(directory, positionsFileName)
	info, err := os.Lstat(store.path)
	switch {
	case errors.Is(err, os.ErrNotExist):
		return store, false, store.save()
	case err != nil:
		return nil, false, errPositionsDirectory
	case !info.Mode().IsRegular():
		return nil, false, errPositionsDirectory // a link or a device is never followed
	}
	if store.load(info.Size()) != nil {
		if os.Rename(store.path, store.path+".invalid") != nil {
			return nil, false, errPositionsDirectory
		}
		store.entries, store.order = map[string]*list.Element{}, list.List{}
		setAside = true
	}
	return store, setAside, store.save()
}

func (store *positionStore) load(size int64) error {
	if size > maxPositionsFileBytes {
		return errPositionsDirectory
	}
	file, err := os.Open(store.path)
	if err != nil {
		return err
	}
	defer func() { _ = file.Close() }()
	return store.decodePositions(io.LimitReader(file, maxPositionsFileBytes))
}

func delimiter(decoder *json.Decoder, want json.Delim) bool {
	token, err := decoder.Token()
	return err == nil && token == want
}

func (store *positionStore) decodePositions(reader io.Reader) error {
	decoder := json.NewDecoder(reader)
	decoder.DisallowUnknownFields()
	if !delimiter(decoder, '{') {
		return errPositionsDirectory
	}
	var version int
	seenPositions := false
	for decoder.More() {
		field, err := decoder.Token()
		if err != nil {
			return errPositionsDirectory
		}
		switch field {
		case "version":
			if version != 0 || decoder.Decode(&version) != nil || version != positionsVersion {
				return errPositionsDirectory
			}
		case "positions":
			if seenPositions || !delimiter(decoder, '[') {
				return errPositionsDirectory
			}
			seenPositions = true
			now := store.now()
			for count := 0; decoder.More(); count++ {
				var item entry
				if count >= maxPositions || decoder.Decode(&item) != nil || !validEntry(item, now) || store.entries[item.ID] != nil {
					return errPositionsDirectory
				}
				if time.Unix(item.Updated, 0).After(now.Add(-positionLifetime)) {
					store.put(item)
				}
			}
			if !delimiter(decoder, ']') {
				return errPositionsDirectory
			}
		default:
			return errPositionsDirectory
		}
	}
	if !delimiter(decoder, '}') || version != positionsVersion || !seenPositions {
		return errPositionsDirectory
	}
	if _, err := decoder.Token(); err != io.EOF {
		return errPositionsDirectory
	}
	return nil
}

func validEntry(item entry, now time.Time) bool {
	decoded, err := hex.DecodeString(item.ID)
	future := now.Add(24 * time.Hour)
	return err == nil && len(decoded) == 32 && item.Restarts >= 0 && item.Restarts <= telemetry.MaxRestarts &&
		item.Timestamp >= 0 && item.Timestamp <= future.UnixNano() && item.Updated >= 0 &&
		item.Updated <= future.Unix() && item.Count <= 1<<40 && (item.Timestamp != 0 || item.Count == 0)
}

// put stores an entry as the most recent; the caller holds the lock.
func (store *positionStore) put(item entry) {
	if previous := store.entries[item.ID]; previous != nil {
		store.order.Remove(previous)
	}
	store.entries[item.ID] = store.order.PushBack(item)
	for store.order.Len() > maxPositions {
		oldest := store.order.Front()
		delete(store.entries, oldest.Value.(entry).ID)
		store.order.Remove(oldest)
	}
}

// commit records the position of lines that the destinations accepted.
func (store *positionStore) commit(id string, at position) {
	store.mu.Lock()
	defer store.mu.Unlock()
	item := entry{ID: id, Count: at.count, Restarts: at.restarts, InKey: at.inKey, Finished: at.finished, Updated: store.now().Unix()}
	if !at.last.IsZero() {
		item.Timestamp = at.last.UnixNano()
	}
	store.put(item)
}

// touch keeps the positions of the containers that still exist from expiring.
func (store *positionStore) touch(ids []string) {
	store.mu.Lock()
	defer store.mu.Unlock()
	now := store.now().Unix()
	for _, id := range ids {
		if element := store.entries[id]; element != nil {
			item := element.Value.(entry)
			item.Updated = now
			store.put(item)
		}
	}
}

func (store *positionStore) get(id string) (position, bool) {
	store.mu.Lock()
	defer store.mu.Unlock()
	element := store.entries[id]
	if element == nil {
		return position{}, false
	}
	item := element.Value.(entry)
	if !time.Unix(item.Updated, 0).After(store.now().Add(-positionLifetime)) {
		return position{}, false
	}
	at := position{count: item.Count, restarts: item.Restarts, inKey: item.InKey, finished: item.Finished}
	if item.Timestamp != 0 {
		at.last = time.Unix(0, item.Timestamp).UTC()
	}
	return at, true
}

func (store *positionStore) size() int {
	store.mu.Lock()
	defer store.mu.Unlock()
	return store.order.Len()
}

func (store *positionStore) persistent() bool { return store.path != "" }

// save writes a copy of the positions to a new file and renames it over the old one, so that a
// crash leaves either file whole. The lock is not held during the disk I/O.
func (store *positionStore) save() error {
	if store.path == "" {
		return nil
	}
	store.mu.Lock()
	saved := positionsFile{Version: positionsVersion, Positions: make([]entry, 0, store.order.Len())}
	cutoff := store.now().Add(-positionLifetime)
	for element := store.order.Front(); element != nil; element = element.Next() {
		if item := element.Value.(entry); time.Unix(item.Updated, 0).After(cutoff) {
			saved.Positions = append(saved.Positions, item)
		}
	}
	store.mu.Unlock()
	file, err := os.CreateTemp(filepath.Dir(store.path), ".positions-*")
	if err != nil {
		return errPositionsDirectory
	}
	defer func() { _ = os.Remove(file.Name()) }()
	err = json.NewEncoder(file).Encode(saved)
	if err == nil {
		err = file.Sync()
	}
	if closeError := file.Close(); err != nil || closeError != nil {
		return errPositionsDirectory
	}
	if os.Rename(file.Name(), store.path) != nil {
		return errPositionsDirectory
	}
	return nil
}
