package tilesync

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// verifiedName is the record, beside a release's artifact, of the last time all
// of it was hashed and matched its manifest.
const verifiedName = "verified.json"

const (
	verifiedByDigest     = "digest"     // this build hashed the artifact
	verifiedByActivation = "activation" // see adoptActive
)

// fingerprint identifies the file that was hashed without reading it. ctime is
// left out on purpose: kubelet's fsGroup pass can change it on every mount.
type fingerprint struct {
	Size    int64  `json:"size"`
	MTimeNS int64  `json:"mtime_ns"`
	Inode   uint64 `json:"inode"`
}

// verifiedRecord ties a manifest digest to the file that had it.
type verifiedRecord struct {
	SHA256     string `json:"sha256"`
	VerifiedAt string `json:"verified_at"`
	Method     string `json:"method"`
	fingerprint
}

// errHasRecord means a release has a record, so adoption does not apply to it.
var errHasRecord = errors.New("release already has a verification record")

func fingerprintOf(path string) (fingerprint, error) {
	fi, err := os.Stat(path)
	if err != nil {
		return fingerprint{}, err
	}
	return fingerprint{Size: fi.Size(), MTimeNS: fi.ModTime().UnixNano(), Inode: inodeOf(fi)}, nil
}

func (s *Store) verifiedPath(safe string) string {
	return filepath.Join(s.releaseDir(safe), verifiedName)
}

// TrustRelease checks everything about a release except the artifact's digest,
// for which it relies on the record of an earlier full pass over the same file.
// It fails when there is no such record; ValidateRelease then decides.
//
// What it cannot see is damage that leaves size, mtime and inode alone, such as
// a disk going bad. CheckDigest looks for that while the server runs.
func (s *Store) TrustRelease(safe string) (*Manifest, error) {
	m, err := s.readManifest(safe)
	if err != nil {
		return nil, err
	}
	raw, err := os.ReadFile(s.verifiedPath(safe))
	if err != nil {
		return nil, fmt.Errorf("no verification record: %w", err)
	}
	var rec verifiedRecord
	if err := json.Unmarshal(raw, &rec); err != nil {
		return nil, fmt.Errorf("verification record: %w", err)
	}
	if !strings.EqualFold(rec.SHA256, m.SHA256) {
		return nil, errors.New("verification record is for a different digest")
	}
	art := s.PMTilesPathFor(safe)
	fp, err := fingerprintOf(art)
	if err != nil {
		return nil, err
	}
	if fp != rec.fingerprint || fp.Size != m.Size {
		return nil, errors.New("artifact is not the file that was verified")
	}
	if err := VerifyPMTilesAgainstManifest(art, m); err != nil {
		return nil, err
	}
	return m, nil
}

// trustActive is TrustRelease for the active release.
func (s *Store) trustActive() (*Manifest, error) {
	ptr, err := s.ReadActivePointer()
	if err != nil {
		return nil, err
	}
	return s.TrustRelease(ptr.SafeDir)
}

// adoptActive writes the record for a release activated by a build that kept
// none. Every build has hashed a release in full before activating it, so the
// active pointer itself shows that the file had the manifest's digest at
// ActivatedAt. It is still that file if it was last written no later than that.
//
// A release that has a record, even one that no longer matches, is refused: only
// a full pass can replace a record.
func (s *Store) adoptActive(ptr *ActivePointer) (*Manifest, error) {
	if _, err := os.Lstat(s.verifiedPath(ptr.SafeDir)); err == nil {
		return nil, errHasRecord
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	m, err := s.readManifest(ptr.SafeDir)
	if err != nil {
		return nil, err
	}
	if m.Version != ptr.Version {
		return nil, errors.New("active pointer names a different version")
	}
	activated, err := time.Parse(time.RFC3339, ptr.ActivatedAt)
	if err != nil {
		return nil, fmt.Errorf("active pointer: activated_at: %w", err)
	}
	art := s.PMTilesPathFor(ptr.SafeDir)
	fp, err := fingerprintOf(art)
	if err != nil {
		return nil, err
	}
	if fp.Size != m.Size {
		return nil, fmt.Errorf("size %d != manifest %d", fp.Size, m.Size)
	}
	if time.Unix(0, fp.MTimeNS).After(activated) {
		return nil, errors.New("artifact was written after it was activated")
	}
	if err := VerifyPMTilesAgainstManifest(art, m); err != nil {
		return nil, err
	}
	s.recordVerified(ptr.SafeDir, m, fp, verifiedByActivation)
	return m, nil
}

// recordVerified saves that the artifact with this fingerprint has m's digest.
// Failing to save costs the next start a full pass, not this one its release.
func (s *Store) recordVerified(safe string, m *Manifest, fp fingerprint, method string) {
	err := func() error {
		// The hash may have read pages that are not on disk yet. The record must
		// not outlive them across a power loss.
		if err := syncFile(s.PMTilesPathFor(safe)); err != nil {
			return err
		}
		raw, err := json.MarshalIndent(verifiedRecord{
			SHA256: strings.ToLower(m.SHA256), VerifiedAt: nowRFC3339(), Method: method, fingerprint: fp,
		}, "", "  ")
		if err != nil {
			return err
		}
		return writeFileAtomic(s.verifiedPath(safe), raw)
	}()
	if err != nil {
		slog.Warn("could not record the verified release; the next start will read all of it again", "release", safe, "err", err.Error())
	}
}

// markUnverified comes before anything that replaces a release's artifact. It
// leaves a record that matches nothing rather than no record, because an active
// release with no record is taken for one an older build verified.
func (s *Store) markUnverified(safe string) error {
	return writeFileAtomic(s.verifiedPath(safe), []byte("{}"))
}

func syncFile(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	return errors.Join(f.Sync(), f.Close())
}

// CheckDigest reads an open artifact at no more than bytesPerSec and compares
// it with its manifest. It is the check a start no longer waits for, slow enough
// to share the disk with the requests being served. A mismatch is ErrDigest.
func CheckDigest(ctx context.Context, r io.Reader, m *Manifest, bytesPerSec int64) error {
	h := sha256.New()
	buf := make([]byte, min(max(bytesPerSec/4, 1), 1<<20))
	var read int64
	for {
		start := time.Now()
		n, err := r.Read(buf)
		h.Write(buf[:n])
		read += int64(n)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		due := time.Duration(float64(n) / float64(bytesPerSec) * float64(time.Second))
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(due - time.Since(start)):
		}
	}
	if got := hex.EncodeToString(h.Sum(nil)); read != m.Size || !strings.EqualFold(got, m.SHA256) {
		return fmt.Errorf("%w: %d bytes with sha256 %s, manifest has %d and %s", ErrDigest, read, got, m.Size, m.SHA256)
	}
	return nil
}
