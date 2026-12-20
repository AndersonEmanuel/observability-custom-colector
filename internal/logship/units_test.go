package logship

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestPositionsAreSavedAndLoadedWithNanosecondsAndCounts(t *testing.T) {
	directory := filepath.Join(t.TempDir(), "positions")
	store, setAside, err := openPositions(directory)
	if err != nil || setAside {
		t.Fatal(err, setAside)
	}
	id := identity("c", testPod("pay", 0), "app")
	store.commit(id, position{last: start.Add(123), count: 3, restarts: 2, inKey: true})
	store.commit(identity("c", testPod("cart", 0), "app"), position{})
	if err := store.save(); err != nil {
		t.Fatal(err)
	}
	if info, err := os.Stat(filepath.Join(directory, positionsFileName)); err != nil || info.Size() == 0 {
		t.Fatal(err)
	}
	loaded, setAside, err := openPositions(directory)
	if err != nil || setAside {
		t.Fatal(err, setAside)
	}
	at, known := loaded.get(id)
	if !known || !at.last.Equal(start.Add(123)) || at.count != 3 || at.restarts != 2 || !at.inKey {
		t.Errorf("got %+v %v", at, known)
	}
	if loaded.size() != 2 || !loaded.persistent() {
		t.Errorf("size %d", loaded.size())
	}
	data, _ := os.ReadFile(filepath.Join(directory, positionsFileName))
	if strings.Contains(string(data), "pay") {
		t.Error("the file holds a name")
	}
}

func TestSecurityAnInvalidPositionsFileIsSetAside(t *testing.T) {
	future := time.Now().Add(48 * time.Hour).UnixNano()
	for _, content := range []string{
		"not json",
		`{"version":2,"positions":[]}`,
		`{"version":1,"positions":[{}],"positions":[]}`,
		`{"version":1,"positions":[],"extra":1}`,
		`{"version":1,"positions":[{"id":"zz","timestamp":1,"count":1,"restarts":0,"updated":1}]}`,
		`{"version":1,"positions":[{"id":"` + strings.Repeat("a", 64) + `","timestamp":` + strconv.FormatInt(future, 10) + `,"count":1,"restarts":0,"updated":1}]}`,
		`{"version":1,"positions":[{"id":"` + strings.Repeat("a", 64) + `","timestamp":0,"count":5,"restarts":0,"updated":1}]}`,
		`{"version":1,"positions":[]} {"version":1}`,
	} {
		directory := t.TempDir()
		path := filepath.Join(directory, positionsFileName)
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		store, setAside, err := openPositions(directory)
		if err != nil || !setAside || store.size() != 0 {
			t.Errorf("%s: %v %v", content, err, setAside)
		}
		if _, err := os.Stat(path + ".invalid"); err != nil {
			t.Errorf("%s: not set aside", content)
		}
	}
	directory := t.TempDir()
	big := make([]byte, maxPositionsFileBytes+1)
	if err := os.WriteFile(filepath.Join(directory, positionsFileName), big, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, setAside, err := openPositions(directory); err != nil || !setAside {
		t.Errorf("oversized file: %v %v", err, setAside)
	}
	directory = t.TempDir()
	if err := os.Mkdir(filepath.Join(directory, positionsFileName), 0o700); err != nil {
		t.Fatal(err)
	}
	if _, _, err := openPositions(directory); err == nil {
		t.Error("a directory was used as the positions file")
	}
	file := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := openPositions(filepath.Join(file, "below")); err == nil || !strings.Contains(err.Error(), "COLLECTOR_LOGS_POSITIONS_DIRECTORY") {
		t.Errorf("got %v", err)
	}
}

func TestPositionsExpireAndAreBounded(t *testing.T) {
	store := newPositionStore()
	now := start
	store.now = func() time.Time { return now }
	store.commit("old", position{last: start})
	store.commit("live", position{last: start})
	now = now.Add(positionLifetime - time.Minute)
	store.touch([]string{"live", "unknown"})
	now = now.Add(2 * time.Minute)
	if _, known := store.get("old"); known {
		t.Error("an old position did not expire")
	}
	if _, known := store.get("live"); !known {
		t.Error("a touched position expired")
	}
	for index := range maxPositions + 10 {
		store.commit(strconv.Itoa(index+1), position{})
	}
	if store.size() != maxPositions {
		t.Errorf("size %d", store.size())
	}
	if _, known := store.get("live"); known {
		t.Error("the least recently used position was kept")
	}
	if store.save() != nil {
		t.Error("a memory store cannot fail to save")
	}
}

func TestLimiterBackoffAndBudget(t *testing.T) {
	bucket := newLimiter(100, 2)
	began := time.Now()
	for range 4 {
		if !bucket.wait(t.Context()) {
			t.Fatal("no token")
		}
	}
	if elapsed := time.Since(began); elapsed < 15*time.Millisecond {
		t.Errorf("4 requests at 100 per second with a burst of 2 took %v", elapsed)
	}
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	slow := newLimiter(1, 1)
	slow.wait(t.Context())
	if slow.wait(cancelled) {
		t.Error("a cancelled wait got a token")
	}

	retry := newBackoff(10*time.Millisecond, 40*time.Millisecond)
	for _, maximum := range []time.Duration{10, 20, 40, 40} {
		if delay := retry.delay(); delay < maximum*time.Millisecond/2 || delay > maximum*time.Millisecond {
			t.Errorf("delay %v outside %v", delay, maximum*time.Millisecond)
		}
	}
	retry.reset()
	if retry.next != 10*time.Millisecond || retry.wait(cancelled) {
		t.Error("reset or cancelled wait")
	}

	pool := newBudget(100)
	if !pool.acquire(t.Context(), 60) || pool.used() != 60 {
		t.Fatal("first acquire")
	}
	granted := make(chan bool)
	go func() { granted <- pool.acquire(t.Context(), 1000) }() // bounded to the capacity
	time.Sleep(5 * time.Millisecond)
	pool.release(60)
	if !<-granted || pool.used() != 100 {
		t.Errorf("used %d", pool.used())
	}
	waiting, stop := context.WithTimeout(t.Context(), 5*time.Millisecond)
	defer stop()
	if pool.acquire(waiting, 1) {
		t.Error("acquired beyond the capacity")
	}
	pool.release(100)
	if pool.used() != 0 {
		t.Errorf("used %d", pool.used())
	}
}

// endless is a line without end: it must be read in constant memory.
type endless struct{ left int }

func (reader *endless) Read(buffer []byte) (int, error) {
	if reader.left <= 0 {
		return 0, io.EOF
	}
	count := min(len(buffer), reader.left)
	for index := range count {
		buffer[index] = 'x'
	}
	reader.left -= count
	return count, nil
}

func TestSecurityAnEndlessLineIsReadInBoundedMemory(t *testing.T) {
	var lines []physicalLine
	end := readLines(io.MultiReader(strings.NewReader(stamp(0)+" "), &endless{left: 64 << 20}, strings.NewReader("\nnext\n")),
		time.Now, nil, func(line physicalLine) bool { lines = append(lines, line); return true })
	if end != readEndOfFile || len(lines) != 2 || len(lines[0].content) != maxLineBytes || !lines[0].truncated ||
		!lines[0].stamp.Equal(start) || string(lines[1].content) != "next" || !lines[1].stamp.IsZero() {
		t.Fatalf("got %v %d", end, len(lines))
	}
}

func TestReadLinesEndings(t *testing.T) {
	collect := func(text string, cut func() bool) ([]string, readEnd) {
		var result []string
		end := readLines(strings.NewReader(text), time.Now, cut, func(line physicalLine) bool {
			result = append(result, string(line.content))
			return len(result) < 3
		})
		return result, end
	}
	if got, end := collect(line(0, "a")+stamp(1)+" unfinished", nil); end != readEndOfFile || len(got) != 2 || got[1] != "unfinished" {
		t.Errorf("clean end: %q", got)
	}
	if got, _ := collect(line(0, "a")+stamp(1)+" cut", func() bool { return true }); len(got) != 1 {
		t.Errorf("cut end: %q", got)
	}
	if got, _ := collect(line(0, "crlf\r"), nil); got[0] != "crlf" {
		t.Errorf("crlf: %q", got)
	}
	if _, end := collect(line(0, "a")+line(0, "b")+line(0, "c")+line(0, "d"), nil); end != readStopped {
		t.Errorf("stop: %v", end)
	}
	failing := io.MultiReader(strings.NewReader(line(0, "a")+"partial"), failingReader{})
	var got []string
	if end := readLines(failing, time.Now, nil, func(line physicalLine) bool {
		got = append(got, string(line.content))
		return true
	}); end != readFailed || len(got) != 1 {
		t.Errorf("failure: %v %q", end, got)
	}
	if line := frame([]byte("1970-01-01T00:00:00Z old"), false, time.Now()); !line.stamp.IsZero() {
		t.Error("a timestamp before 1971 was used")
	}
}

type failingReader struct{}

func (failingReader) Read([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }

func TestLevelsAndContinuations(t *testing.T) {
	for text, want := range map[string]string{
		`{"level":"error"}`: "error", `{"severity":"WARN"}`: "WARN", `{"other":1}`: "", "level=debug x": "debug",
		"2026 INFO started": "INFO", "nothing": "", `{"level":`: "",
	} {
		if got := levelOf([]byte(text)); got != want {
			t.Errorf("%s: got %q", text, got)
		}
	}
	for level, want := range map[string]int32{"trace": 1, "debug": 5, "info": 9, "warning": 13, "error": 17, "panic": 21, "": 0} {
		if got := severityNumber(level); got != want {
			t.Errorf("%s: got %d", level, got)
		}
	}
	for text, want := range map[string]bool{"\tat x": true, " frame": true, "Caused by: y": true, "": false, "new": false,
		"Suppressed: z": true, "created by main.main": true} {
		if got := continues([]byte(text)); got != want {
			t.Errorf("%q: got %v", text, got)
		}
	}
	for text, want := range map[string]bool{"MIIBOgIBAAJBAKj34GkxFhD9": true, "": true, "Proc-Type: 4,ENCRYPTED": true,
		"a sentence": false, strings.Repeat("A", maxKeyLineBytes+1): false} {
		if got := keyMaterial([]byte(text)); got != want {
			t.Errorf("%q: got %v", text, got)
		}
	}
	if !validUID("0d9e-AB") || validUID("") || validUID("a/b") || validUID(strings.Repeat("a", maxUIDBytes+1)) {
		t.Error("validUID")
	}
}

func TestArrivalsEstimateTheUsualGap(t *testing.T) {
	var gaps arrivals
	if gaps.silenceLimit(time.Hour, time.Second) != 3*time.Hour {
		t.Error("default before enough lines")
	}
	moment := start
	for range rotationMinimumSamples {
		gaps.add(moment)
		moment = moment.Add(10 * time.Second)
	}
	gaps.add(moment)
	if limit := gaps.silenceLimit(time.Hour, time.Second); limit != 30*time.Second {
		t.Errorf("limit %v", limit)
	}
}

func TestSecurityPositionsStopBeforeExcessEntries(t *testing.T) {
	// Expired entries count against the file limit even though the store discards them.
	item := "{\"id\":\"" + strings.Repeat("a", 64) + "\"}"
	prefix := "{\"positions\":[" + strings.Repeat(item+",", maxPositions-1) + item
	store := newPositionStore()
	if err := store.decodePositions(strings.NewReader(prefix + "],\"version\":1}")); err != nil {
		t.Fatal(err)
	}
	tail := strings.NewReader(strings.Repeat(","+item, 1000) + "],\"version\":1}")
	if err := store.decodePositions(io.MultiReader(strings.NewReader(prefix), tail)); err == nil || tail.Len() == 0 {
		t.Fatal("decoded excess entries")
	}
}
