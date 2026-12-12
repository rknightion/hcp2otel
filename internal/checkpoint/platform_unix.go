//go:build unix

package checkpoint

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

const lockPollInterval = 10 * time.Millisecond

func acquireFileLock(path string, timeout time.Duration) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("checkpoint: open lock file %s: %w", path, err)
	}

	deadline := time.Now().Add(timeout)
	for {
		err = unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB)
		if err == nil {
			return f, nil
		}
		if !errors.Is(err, unix.EWOULDBLOCK) && !errors.Is(err, unix.EAGAIN) {
			_ = f.Close()
			return nil, fmt.Errorf("checkpoint: flock %s: %w", path, err)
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
	unlockErr := unix.Flock(int(f.Fd()), unix.LOCK_UN)
	closeErr := f.Close()
	if unlockErr != nil {
		return unlockErr
	}
	return closeErr
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	syncErr := d.Sync()
	closeErr := d.Close()
	if syncErr != nil {
		// Some filesystems (e.g. virtual/overlayfs) may return EINVAL on dir fsync.
		if errors.Is(syncErr, syscall.EINVAL) {
			return closeErr
		}
		return syncErr
	}
	return closeErr
}

func isDiskFullPlatform(err error) bool {
	if errors.Is(err, syscall.ENOSPC) ||
		errors.Is(err, syscall.EDQUOT) ||
		errors.Is(err, syscall.EFBIG) {
		return true
	}
	// bbolt formats file resize/sync errors with %s instead of %w, breaking
	// errors.Is on the underlying syscall.Errno.
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, strings.ToLower(syscall.ENOSPC.Error())) ||
		strings.Contains(msg, strings.ToLower(syscall.EDQUOT.Error())) ||
		strings.Contains(msg, strings.ToLower(syscall.EFBIG.Error()))
}
