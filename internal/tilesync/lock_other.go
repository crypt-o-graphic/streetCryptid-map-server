//go:build !unix

package tilesync

import "os"

const (
	shared = iota
	exclusive
)

// The server runs in Linux containers. Elsewhere nothing shares the volume.
func tryLock(*os.File, int) (bool, error) { return true, nil }

func removeUnlessHeld(dir string) error { return os.RemoveAll(dir) }
