//go:build windows

package checkpoint

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"golang.org/x/sys/windows"
)

const lockPollInterval = 10 * time.Millisecond

func acquireFileLock(path string, timeout time.Duration) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("checkpoint: open lock file %s: %w", path, err)
	}

	flags := uint32(windows.LOCKFILE_EXCLUSIVE_LOCK | windows.LOCKFILE_FAIL_IMMEDIATELY)
	deadline := time.Now().Add(timeout)
	for {
		err = windows.LockFileEx(windows.Handle(f.Fd()), flags, 0, 1, 0, &windows.Overlapped{})
		if err == nil {
			return f, nil
		}
		if !errors.Is(err, windows.ERROR_LOCK_VIOLATION) {
			_ = f.Close()
			return nil, fmt.Errorf("checkpoint: lock file %s: %w", path, err)
		}
		if timeout <= 0 || !time.Now().Before(deadline) {
			_ = f.Close()
			return nil, fmt.Errorf("%w: %s", ErrLocked, path)
		}
		time.Sleep(lockPollInterval)
	}
}

func releaseFileLock(f *os.File) error {
	if f == nil {
		return nil
	}
	unlockErr := windows.UnlockFileEx(windows.Handle(f.Fd()), 0, 1, 0, &windows.Overlapped{})
	closeErr := f.Close()
	if unlockErr != nil {
		return unlockErr
	}
	return closeErr
}

func syncDir(string) error {
	return nil
}

func isDiskFullPlatform(err error) bool {
	if errors.Is(err, windows.ERROR_DISK_FULL) ||
		errors.Is(err, windows.ERROR_HANDLE_DISK_FULL) {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, strings.ToLower(windows.ERROR_DISK_FULL.Error())) ||
		strings.Contains(msg, strings.ToLower(windows.ERROR_HANDLE_DISK_FULL.Error()))
}
