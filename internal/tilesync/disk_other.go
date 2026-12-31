//go:build !unix

package tilesync

import "os"

// ensureFreeSpace is a no-op on non-unix platforms (used only for local dev and
// tests). Production runs on Linux where the unix implementation enforces the
// free-space check before downloading.
func ensureFreeSpace(dir string, need int64) error { return nil }

// inodeOf has no portable answer; size and mtime identify the file by themselves.
func inodeOf(os.FileInfo) uint64 { return 0 }
