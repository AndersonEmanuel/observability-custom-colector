//go:build linux

package export

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

func TestSecurityQueueLockRejectsAnotherOpenFileDescriptor(t *testing.T) {
	root := t.TempDir()
	lockPath := filepath.Join(root, ".lock")
	file, err := os.OpenFile(lockPath, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	if err = syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		t.Fatal(err)
	}
	if _, err = acquireQueueLock(root); err == nil {
		t.Fatal("lock acquired while another descriptor held it")
	}
}
