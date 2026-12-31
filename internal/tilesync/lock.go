package tilesync

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"time"
)

// The pods, their updaters and the import jobs all work on one tile volume, and
// take turns by locking these files on it. Neither is ever removed. Whoever needs
// both takes installLock first.
const (
	// installLock is held to download or import a release, which can take hours.
	// A pod that starts waits for it only if it has nothing to serve.
	installLock = ".install.lock"
	// startLock is held by a pod while it checks the release it will serve, and
	// by whoever changes which release that is.
	startLock = ".start.lock"
)

const lockRetry = 200 * time.Millisecond

// FileLock is an exclusive lock between processes, on one node or in different
// containers. The kernel drops it when its holder dies, so a lock that is held
// has a live owner: waiting for it is always right, and breaking it never is.
// It is also dropped with the last reference to it, so keep one until Unlock.
type FileLock struct {
	f *os.File
}

// Lock takes the named lock on the volume at root. While another process has it,
// Lock waits, until ctx is done.
func Lock(ctx context.Context, root, name string) (*FileLock, error) {
	f, err := os.OpenFile(filepath.Join(root, name), os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	for waiting := false; ; waiting = true {
		locked, err := tryLock(f, exclusive)
		if err != nil {
			f.Close()
			return nil, fmt.Errorf("lock %s: %w", name, err)
		}
		if locked {
			return &FileLock{f: f}, nil
		}
		if !waiting {
			slog.Info("waiting for another process on the tile volume", "lock", name)
		}
		select {
		case <-ctx.Done():
			f.Close()
			return nil, fmt.Errorf("lock %s is held by another process: %w", name, ctx.Err())
		case <-time.After(lockRetry):
		}
	}
}

// Unlock releases the lock.
func (l *FileLock) Unlock() error { return l.f.Close() }

// Hold marks the release in dir as in use, by any number of processes, until
// Unlock: Prune keeps it.
func Hold(dir string) (*FileLock, error) {
	f, err := os.Open(dir)
	if err != nil {
		return nil, err
	}
	locked, err := tryLock(f, shared)
	if err == nil && !locked {
		err = fmt.Errorf("release %s is being removed", filepath.Base(dir))
	}
	if err != nil {
		f.Close()
		return nil, err
	}
	return &FileLock{f: f}, nil
}
