//go:build linux

package export

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
)

type queueLock struct{ file *os.File }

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
	file, err := os.OpenFile(filepath.Join(directory, ".lock"), os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, errors.New("COLLECTOR_EXPORT_QUEUE_DIRECTORY is not writable")
	}
	if syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB) != nil {
		_ = file.Close()
		return nil, errors.New("COLLECTOR_EXPORT_QUEUE_DIRECTORY is already in use")
	}
	return &queueLock{file: file}, nil
}

func (lock *queueLock) release() {
	if lock != nil && lock.file != nil {
		_ = lock.file.Close()
		lock.file = nil
	}
}
