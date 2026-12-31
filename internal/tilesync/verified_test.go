package tilesync

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// importedRelease is a volume in bake mode with one release imported and active.
func importedRelease(t *testing.T, version string) (*Syncer, string) {
	t.Helper()
	s := NewSyncer(Config{DataDir: t.TempDir(), RetainReleases: 2, AllowEmpty: true}, nil)
	if err := s.st.EnsureLayout(); err != nil {
		t.Fatal(err)
	}
	baked := filepath.Join(s.st.stagingPath(), "planet.pmtiles")
	if err := os.WriteFile(baked, synthPMTiles(0, 14), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ImportLocal(context.Background(), baked, version); err != nil {
		t.Fatal(err)
	}
	return s, s.st.PMTilesPathFor(safeVersion(version))
}

// damage flips the last byte and restores the mtime: what a failing disk does,
// and what tells a start that trusted the record from one that read the file.
func damage(t *testing.T, path string) {
	t.Helper()
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt([]byte{0x00}, fi.Size()-1); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(path, fi.ModTime(), fi.ModTime()); err != nil {
		t.Fatal(err)
	}
}

func readRecord(t *testing.T, s *Syncer, safe string) verifiedRecord {
	t.Helper()
	raw, err := os.ReadFile(s.st.verifiedPath(safe))
	if err != nil {
		t.Fatal(err)
	}
	var rec verifiedRecord
	if err := json.Unmarshal(raw, &rec); err != nil {
		t.Fatal(err)
	}
	return rec
}

func TestImportLeavesARecordTheNextStartUses(t *testing.T) {
	s, path := importedRelease(t, "v1")
	if rec := readRecord(t, s, "v1"); rec.Method != verifiedByDigest || rec.SHA256 == "" {
		t.Fatalf("record %+v", rec)
	}
	damage(t, path)
	if _, err := s.st.trustActive(); err != nil {
		t.Fatalf("the start read the whole artifact: %v", err)
	}
	if _, err := s.st.ReadActive(); !errors.Is(err, ErrDigest) {
		t.Fatalf("full verification missed the damage: %v", err)
	}
	// Having failed once, the file is not trusted again.
	if _, err := s.st.trustActive(); err == nil {
		t.Fatal("a release that failed its digest is still trusted")
	}
	if _, err := s.activeRelease(); !errors.Is(err, ErrDigest) {
		t.Fatalf("a failed release was adopted: %v", err)
	}
}

// The usual restart must not wait for a lock an import or a killed container has.
func TestVerifiedRestartIgnoresTheLock(t *testing.T) {
	s, _ := importedRelease(t, "v1")
	lock, err := Lock(s.cfg.DataDir, time.Second, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Unlock()
	done := make(chan error, 1)
	go func() { done <- s.Bootstrap(context.Background()) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("bootstrap waited for the volume lock")
	}
}

func TestChangedArtifactIsVerifiedInFull(t *testing.T) {
	for name, change := range map[string]func(*testing.T, string){
		"mtime": func(t *testing.T, path string) {
			later := time.Now().Add(time.Hour)
			if err := os.Chtimes(path, later, later); err != nil {
				t.Fatal(err)
			}
		},
		"replaced": func(t *testing.T, path string) {
			fi, err := os.Stat(path)
			if err != nil {
				t.Fatal(err)
			}
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path+".new", raw, 0o644); err != nil {
				t.Fatal(err)
			}
			if err := os.Chtimes(path+".new", fi.ModTime(), fi.ModTime()); err != nil {
				t.Fatal(err)
			}
			if err := os.Rename(path+".new", path); err != nil {
				t.Fatal(err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			s, path := importedRelease(t, "v1")
			change(t, path)
			if _, err := s.st.trustActive(); err == nil {
				t.Fatal("a changed file was trusted")
			}
			// The bytes are still right, so a full pass accepts and records them.
			if err := s.Bootstrap(context.Background()); err != nil {
				t.Fatal(err)
			}
			if _, err := s.st.trustActive(); err != nil {
				t.Fatalf("the full pass left no usable record: %v", err)
			}
		})
	}
	t.Run("manifest", func(t *testing.T) {
		s, _ := importedRelease(t, "v1")
		path := filepath.Join(s.st.releaseDir("v1"), manifestName)
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		sum := readRecord(t, s, "v1").SHA256
		other := hex.EncodeToString(make([]byte, 32))
		if err := os.WriteFile(path, bytes.Replace(raw, []byte(sum), []byte(other), 1), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := s.st.trustActive(); err == nil {
			t.Fatal("the record of one digest vouched for another")
		}
	})
}

// legacy turns the volume into one an older build left: active, no record.
func legacy(t *testing.T, s *Syncer, path string, written time.Duration) {
	t.Helper()
	if err := os.Remove(s.st.verifiedPath("v1")); err != nil {
		t.Fatal(err)
	}
	ptr, err := s.st.ReadActivePointer()
	if err != nil {
		t.Fatal(err)
	}
	activated, err := time.Parse(time.RFC3339, ptr.ActivatedAt)
	if err != nil {
		t.Fatal(err)
	}
	at := activated.Add(written)
	if err := os.Chtimes(path, at, at); err != nil {
		t.Fatal(err)
	}
}

// The first start of this build on an existing volume: it must not read the
// planet, and it must leave a record so that no later start does.
func TestFirstStartAdoptsTheActiveRelease(t *testing.T) {
	s, path := importedRelease(t, "v1")
	legacy(t, s, path, -time.Minute)
	damage(t, path) // fails the start if it hashes
	if _, err := s.activeRelease(); err != nil {
		t.Fatalf("first start read the whole artifact: %v", err)
	}
	if rec := readRecord(t, s, "v1"); rec.Method != verifiedByActivation {
		t.Fatalf("record %+v", rec)
	}
	if _, err := s.st.trustActive(); err != nil {
		t.Fatalf("second start: %v", err)
	}
}

func TestAdoptionNeedsAnUntouchedArtifact(t *testing.T) {
	s, path := importedRelease(t, "v1")
	legacy(t, s, path, time.Minute) // written after activation
	damage(t, path)
	if _, err := s.activeRelease(); !errors.Is(err, ErrDigest) {
		t.Fatalf("file written after activation was not verified: %v", err)
	}
}

// An import that dies after replacing the active version's file must not leave a
// volume that looks like an older build's.
func TestInterruptedReplacementIsNotAdopted(t *testing.T) {
	s, path := importedRelease(t, "v1")
	if err := s.st.markUnverified("v1"); err != nil {
		t.Fatal(err)
	}
	damage(t, path)
	if _, err := s.activeRelease(); !errors.Is(err, ErrDigest) {
		t.Fatalf("unverified replacement accepted: %v", err)
	}
}

// Activating a staged release for the first time takes a record or a full pass;
// being named by the pending marker is not evidence.
func TestPendingWithoutRecordIsVerifiedInFull(t *testing.T) {
	for _, recorded := range []bool{true, false} {
		s, _ := importedRelease(t, "v1")
		staged := filepath.Join(s.st.stagingPath(), "next.pmtiles")
		if err := os.WriteFile(staged, synthPMTiles(0, 14), 0o644); err != nil {
			t.Fatal(err)
		}
		m, err := s.st.ImportLocalRelease(staged, "v2")
		if err != nil {
			t.Fatal(err)
		}
		if err := s.st.WritePending(m); err != nil {
			t.Fatal(err)
		}
		if !recorded {
			if err := os.Remove(s.st.verifiedPath("v2")); err != nil {
				t.Fatal(err)
			}
		}
		damage(t, s.st.PMTilesPathFor("v2"))
		if err := s.Bootstrap(context.Background()); err != nil {
			t.Fatal(err)
		}
		ptr, err := s.st.ReadActivePointer()
		if err != nil {
			t.Fatal(err)
		}
		if want := map[bool]string{true: "v2", false: "v1"}[recorded]; ptr.Version != want {
			t.Fatalf("recorded=%v: active %s, want %s", recorded, ptr.Version, want)
		}
	}
}

func TestImportRetryKeepsTheRecord(t *testing.T) {
	s, path := importedRelease(t, "v1")
	m, err := s.st.readManifest("v1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.ImportLocal(context.Background(), path, "v1"); err != nil {
		t.Fatal(err)
	}
	if rec := readRecord(t, s, "v1"); rec.SHA256 != m.SHA256 {
		t.Fatalf("record %+v", rec)
	}
}

func TestCheckDigest(t *testing.T) {
	data := bytes.Repeat([]byte("planet"), 1000)
	sum := sha256.Sum256(data)
	m := &Manifest{SHA256: hex.EncodeToString(sum[:]), Size: int64(len(data))}
	start := time.Now()
	if err := CheckDigest(context.Background(), bytes.NewReader(data), m, 60_000); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(start); took < 80*time.Millisecond {
		t.Fatalf("6000 bytes at 60000 B/s took %s", took)
	}
	for name, bad := range map[string][]byte{"changed": append([]byte("x"), data[1:]...), "short": data[1:]} {
		if err := CheckDigest(context.Background(), bytes.NewReader(bad), m, 1<<30); !errors.Is(err, ErrDigest) {
			t.Fatalf("%s: %v", name, err)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := CheckDigest(ctx, bytes.NewReader(data), m, 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("shutdown: %v", err)
	}
}
