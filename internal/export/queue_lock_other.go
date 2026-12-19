//go:build !linux

package export

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
)

// Development-only fallback: Windows and other development builds retain the old lock-file behavior.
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
	// The mount point of a volume belongs to root, as Alloy's storage directories do: it is not
	// changed. The queue keeps its data in subdirectories that it creates with mode 0700.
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
