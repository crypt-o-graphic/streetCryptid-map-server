//go:build unix

package tilesync

import (
	"errors"
	"os"
	"syscall"
)

const (
	shared    = syscall.LOCK_SH
	exclusive = syscall.LOCK_EX
)

// tryLock takes a flock on f, shared or exclusive, and reports whether it got it.
func tryLock(f *os.File, mode int) (bool, error) {
	for {
		err := syscall.Flock(int(f.Fd()), mode|syscall.LOCK_NB)
		switch {
		case err == nil:
			return true, nil
		case errors.Is(err, syscall.EWOULDBLOCK):
			return false, nil
		case !errors.Is(err, syscall.EINTR):
			return false, err
		}
	}
}

// removeUnlessHeld deletes the release in dir, unless a pod holds it.
func removeUnlessHeld(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer f.Close()
	if free, err := tryLock(f, exclusive); err != nil || !free {
		return err
	}
	return os.RemoveAll(dir)
}
