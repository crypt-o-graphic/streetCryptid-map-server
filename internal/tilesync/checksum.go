package tilesync

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
)

// recordName is the block checksum kept beside a release's archive.
const recordName = "blocks.json"

// The planet is tens of GB on a network volume, and every check reads all of
// it. One small read at a time mostly waits for round trips: io.Copy's 32 KiB
// reads got 32 MB/s from a volume that gives 99 MB/s, about all a 1 Gbit/s link
// carries, to 8 reads of 1 MiB at once. 16 were no faster, and made everything
// else on that link wait three times as long.
const (
	hashBlock = 1 << 20
	hashReads = 8
)

// checksums are what one pass over a file yields.
type checksums struct {
	Size int64
	// SHA256 is the checksum a manifest names. It has to be computed front to
	// back, so on one core. Empty unless asked for.
	SHA256 string
	// Blocks is the SHA-256 of the SHA-256s of each hashBlock of the file, in
	// order. The blocks are hashed independently, so on every core.
	Blocks string
}

// hashFile reads all of path once. whole also computes its plain SHA-256.
func hashFile(path string, whole bool) (checksums, error) {
	f, err := os.Open(path)
	if err != nil {
		return checksums{}, err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return checksums{}, err
	}
	sums, err := hashBlocks(f, fi.Size(), whole)
	if err != nil {
		return checksums{}, fmt.Errorf("hash %s: %w", filepath.Base(path), err)
	}
	return sums, nil
}

// hashBlocks keeps hashReads reads in flight and takes their results in file
// order. The buffers are the bound: a block is read only once one is free.
func hashBlocks(r io.ReaderAt, size int64, whole bool) (checksums, error) {
	type block struct {
		data []byte
		sum  [sha256.Size]byte
		err  error
	}
	free := make(chan []byte, hashReads)
	for range hashReads {
		free <- make([]byte, hashBlock)
	}
	inOrder := make(chan chan block, hashReads)
	stop := make(chan struct{})
	defer close(stop)

	go func() {
		defer close(inOrder)
		for off := int64(0); off < size; off += hashBlock {
			var buf []byte
			select {
			case buf = <-free:
			case <-stop:
				return
			}
			done := make(chan block, 1)
			inOrder <- done
			go func() {
				b := block{data: buf[:min(hashBlock, size-off)]}
				if _, err := r.ReadAt(b.data, off); err != nil {
					b.err = fmt.Errorf("read at %d: %w", off, err)
				} else {
					b.sum = sha256.Sum256(b.data)
				}
				done <- b
			}()
		}
	}()

	plain, blocks := sha256.New(), sha256.New()
	for done := range inOrder {
		b := <-done
		if b.err != nil {
			return checksums{}, b.err
		}
		blocks.Write(b.sum[:])
		if whole {
			plain.Write(b.data)
		}
		free <- b.data[:hashBlock]
	}
	sums := checksums{Size: size, Blocks: hex.EncodeToString(blocks.Sum(nil))}
	if whole {
		sums.SHA256 = hex.EncodeToString(plain.Sum(nil))
	}
	return sums, nil
}

// verifyDigest checks the file's SHA-256 against m.
func verifyDigest(path string, m *Manifest) (checksums, error) {
	sums, err := hashFile(path, true)
	if err != nil {
		return checksums{}, err
	}
	if !strings.EqualFold(sums.SHA256, m.SHA256) {
		return checksums{}, fmt.Errorf("verify: sha256 %s != manifest %s", sums.SHA256, m.SHA256)
	}
	return sums, nil
}

// blockRecord is the block checksum of an archive whose SHA-256 matched its
// manifest. It names that SHA-256, so it never speaks for a different archive.
type blockRecord struct {
	SHA256    string `json:"sha256"`
	Size      int64  `json:"size"`
	BlockSize int64  `json:"block_size"`
	Blocks    string `json:"blocks_sha256"`
}

// verifyArtifact reads all of a release's archive and checks it against m.
//
// A release that passed before has a record of its block checksum, which every
// core helps to check. The record can only pass a release, never fail one: if it
// is missing, damaged or does not match, the manifest's SHA-256 decides. A bad
// record costs time, not a planet that takes days to bake again.
//
// A signature vouches for the manifest's SHA-256 and for nothing else on the
// volume, so a signed release is always checked against that.
func (s *Store) verifyArtifact(dir string, m *Manifest) error {
	path := filepath.Join(dir, pmtilesName)
	fi, err := os.Stat(path)
	if err != nil {
		return err
	}
	if fi.Size() != m.Size {
		return fmt.Errorf("verify: size %d != manifest %d", fi.Size(), m.Size)
	}
	signed := s.pub != nil
	if want := readRecord(dir, m); want != "" && !signed {
		sums, err := hashFile(path, false)
		if err != nil {
			return err
		}
		if sums.Blocks == want {
			return nil
		}
		slog.Warn("archive does not match its block checksum; checking its SHA-256", "version", m.Version)
	}
	sums, err := verifyDigest(path, m)
	if err != nil {
		return err
	}
	if !signed {
		if err := writeRecord(dir, m, sums); err != nil {
			slog.Warn("block checksum not saved; the next check hashes on one core again", "err", err.Error())
		}
	}
	return nil
}

// readRecord returns the block checksum recorded for m's archive, or "" when
// there is none this build can use.
func readRecord(dir string, m *Manifest) string {
	raw, err := os.ReadFile(filepath.Join(dir, recordName))
	if err != nil {
		return ""
	}
	var rec blockRecord
	if json.Unmarshal(raw, &rec) != nil || !strings.EqualFold(rec.SHA256, m.SHA256) ||
		rec.Size != m.Size || rec.BlockSize != hashBlock {
		return ""
	}
	return rec.Blocks
}

func writeRecord(dir string, m *Manifest, sums checksums) error {
	raw, err := json.MarshalIndent(blockRecord{
		SHA256: m.SHA256, Size: sums.Size, BlockSize: hashBlock, Blocks: sums.Blocks,
	}, "", "  ")
	if err != nil {
		return err
	}
	return writeFileAtomic(filepath.Join(dir, recordName), raw)
}
