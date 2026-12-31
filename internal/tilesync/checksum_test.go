package tilesync

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func randomBytes(t *testing.T, n int) []byte {
	t.Helper()
	data := make([]byte, n)
	if _, err := rand.Read(data); err != nil {
		t.Fatal(err)
	}
	return data
}

func TestHashBlocksMatchesPlainHashing(t *testing.T) {
	for _, size := range []int{0, 1, hashBlock - 1, hashBlock, hashBlock + 1, (hashReads+3)*hashBlock + 5} {
		data := randomBytes(t, size)
		plain := sha256.Sum256(data)
		var list []byte
		for off := 0; off < size; off += hashBlock {
			sum := sha256.Sum256(data[off:min(off+hashBlock, size)])
			list = append(list, sum[:]...)
		}
		blocks := sha256.Sum256(list)
		want := checksums{Size: int64(size), SHA256: hex.EncodeToString(plain[:]), Blocks: hex.EncodeToString(blocks[:])}

		got, err := hashBlocks(bytes.NewReader(data), int64(size), true)
		if err != nil || got != want {
			t.Errorf("size %d: got %+v, %v; want %+v", size, got, err, want)
		}
		want.SHA256 = ""
		if got, err = hashBlocks(bytes.NewReader(data), int64(size), false); err != nil || got != want {
			t.Errorf("size %d, blocks only: got %+v, %v; want %+v", size, got, err, want)
		}
	}
}

// slowReader is a volume whose every read takes a round trip.
type slowReader struct {
	io.ReaderAt
	trip          time.Duration
	inFlight, max atomic.Int64
}

func (r *slowReader) ReadAt(p []byte, off int64) (int, error) {
	n := r.inFlight.Add(1)
	defer r.inFlight.Add(-1)
	for old := r.max.Load(); n > old && !r.max.CompareAndSwap(old, n); old = r.max.Load() {
	}
	time.Sleep(r.trip)
	return r.ReaderAt.ReadAt(p, off)
}

func TestHashBlocksWaitsForRoundTripsTogether(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const blocks = 4 * hashReads
		r := &slowReader{ReaderAt: bytes.NewReader(make([]byte, blocks*hashBlock)), trip: time.Second}
		start := time.Now()
		if _, err := hashBlocks(r, blocks*hashBlock, true); err != nil {
			t.Fatal(err)
		}
		if took, want := time.Since(start), blocks/hashReads*time.Second; took != want {
			t.Errorf("%d blocks took %s of round trips, want %s", blocks, took, want)
		}
		if got := r.max.Load(); got != hashReads {
			t.Errorf("%d reads in flight, want %d", got, hashReads)
		}
	})
}

type failingReader struct {
	io.ReaderAt
	at int64
}

var errDisk = errors.New("disk error")

func (r failingReader) ReadAt(p []byte, off int64) (int, error) {
	if off == r.at {
		return 0, errDisk
	}
	return r.ReaderAt.ReadAt(p, off)
}

func TestHashBlocksReportsFailedReads(t *testing.T) {
	const size = 3 * hashReads * hashBlock
	data := bytes.NewReader(make([]byte, size))
	for _, block := range []int64{0, hashReads, 3*hashReads - 1} {
		// In a bubble, a goroutine left behind by the early return fails the test.
		synctest.Test(t, func(t *testing.T) {
			if _, err := hashBlocks(failingReader{data, block * hashBlock}, size, true); !errors.Is(err, errDisk) {
				t.Errorf("block %d: got %v, want the read error", block, err)
			}
		})
	}
	// A file that lost its end since it was measured is an error, not a hash.
	if _, err := hashBlocks(data, size+1, true); !errors.Is(err, io.EOF) {
		t.Errorf("short file: got %v, want EOF", err)
	}
}

// bakedStore holds one imported release, as the in-cluster bake leaves it.
func bakedStore(t *testing.T) (s *Syncer, dir string) {
	t.Helper()
	s = NewSyncer(Config{DataDir: t.TempDir(), AllowEmpty: true}, nil)
	baked := filepath.Join(t.TempDir(), "planet.pmtiles")
	if err := os.WriteFile(baked, append(synthPMTiles(0, 14), randomBytes(t, 2*hashBlock)...), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ImportLocal(context.Background(), baked, "planet-1"); err != nil {
		t.Fatal(err)
	}
	return s, s.st.releaseDir("planet-1")
}

func flipLastByte(t *testing.T, path string) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)-1] ^= 1
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestImportRecordsBlockChecksum(t *testing.T) {
	s, dir := bakedStore(t)
	m, err := s.st.ReadActive()
	if err != nil {
		t.Fatal(err)
	}
	sums, err := hashFile(filepath.Join(dir, pmtilesName), true)
	if err != nil {
		t.Fatal(err)
	}
	if got := readRecord(dir, m); got == "" || got != sums.Blocks || sums.SHA256 != m.SHA256 {
		t.Fatalf("record %q does not describe the archive %+v", got, sums)
	}
}

// Whatever is wrong with the record, a good release stays valid (the planet
// takes days to bake again) and the next check gets a good record.
func TestBadRecordNeverFailsAGoodRelease(t *testing.T) {
	s, dir := bakedStore(t)
	path := filepath.Join(dir, recordName)
	good, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	edit := func(change func(*blockRecord)) []byte {
		var rec blockRecord
		if err := json.Unmarshal(good, &rec); err != nil {
			t.Fatal(err)
		}
		change(&rec)
		raw, _ := json.Marshal(rec)
		return raw
	}
	for name, raw := range map[string][]byte{
		"missing, as on a volume from before the record": nil,
		"empty":                []byte{},
		"torn":                 good[:len(good)/2],
		"wrong checksum":       edit(func(r *blockRecord) { r.Blocks = strings.Repeat("0", 64) }),
		"no checksum":          edit(func(r *blockRecord) { r.Blocks = "" }),
		"of another archive":   edit(func(r *blockRecord) { r.SHA256 = strings.Repeat("0", 64) }),
		"of another size":      edit(func(r *blockRecord) { r.Size++ }),
		"of another blocksize": edit(func(r *blockRecord) { r.BlockSize *= 2 }),
	} {
		t.Run(name, func(t *testing.T) {
			if err := os.Remove(path); err != nil {
				t.Fatal(err)
			}
			if raw != nil {
				if err := os.WriteFile(path, raw, 0o644); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := s.st.ReadActive(); err != nil {
				t.Fatalf("good release rejected: %v", err)
			}
			if got, err := os.ReadFile(path); err != nil || !bytes.Equal(got, good) {
				t.Fatalf("record not restored: %s, %v", got, err)
			}
		})
	}
}

func TestRecordDoesNotHideDamage(t *testing.T) {
	s, dir := bakedStore(t)
	archive := filepath.Join(dir, pmtilesName)
	flipLastByte(t, archive)
	if _, err := s.st.ReadActive(); err == nil {
		t.Fatal("damaged archive accepted because it has a record")
	}
	flipLastByte(t, archive)
	if _, err := s.st.ReadActive(); err != nil {
		t.Fatalf("repaired archive rejected: %v", err)
	}
	if err := os.Truncate(archive, 1000); err != nil {
		t.Fatal(err)
	}
	if _, err := s.st.ReadActive(); err == nil {
		t.Fatal("truncated archive accepted because it has a record")
	}
}

func TestReleaseIsValidWhenItsRecordCannotBeSaved(t *testing.T) {
	s, dir := bakedStore(t)
	// A directory in its place: neither readable as a record nor replaceable.
	path := filepath.Join(dir, recordName)
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(path, "x"), 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := s.st.ReadActive(); err != nil {
		t.Fatalf("release rejected: %v", err)
	}
}

func TestSignedReleaseIgnoresTheRecord(t *testing.T) {
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	as := newArtifactServer(t, priv, "v-1", 0, 14)
	defer as.srv.Close()
	s := newSyncerFor(t, as, pub)
	if err := s.Bootstrap(context.Background()); err != nil {
		t.Fatal(err)
	}
	dir := s.st.releaseDir("v-1")
	if _, err := os.Stat(filepath.Join(dir, recordName)); !os.IsNotExist(err) {
		t.Fatalf("signed release has a record: %v", err)
	}

	// Someone who can write the volume swaps the archive and records the swap.
	m, err := s.st.ReadActive()
	if err != nil {
		t.Fatal(err)
	}
	archive := filepath.Join(dir, pmtilesName)
	flipLastByte(t, archive)
	sums, err := hashFile(archive, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := writeRecord(dir, m, sums); err != nil {
		t.Fatal(err)
	}
	if _, err := s.st.ReadActive(); err == nil {
		t.Fatal("unsigned record vouched for an archive the signature does not cover")
	}
}
