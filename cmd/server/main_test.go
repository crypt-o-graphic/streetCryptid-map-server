package main

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/junephilip/streetcryptid-map-server/internal/pmtiles"
	"github.com/junephilip/streetcryptid-map-server/internal/tilesync"
)

func installTestDataset(t *testing.T) (string, string) {
	t.Helper()
	root := t.TempDir()
	path := installTestRelease(t, root, "release-1")
	setActive(t, root, "release-1")
	return root, path
}

func setActive(t *testing.T, root, version string) {
	t.Helper()
	pointer := fmt.Sprintf(`{"version":%q,"safe_dir":%q}`, version, version)
	if err := os.WriteFile(filepath.Join(root, "active.json"), []byte(pointer), 0o600); err != nil {
		t.Fatal(err)
	}
}

func installTestRelease(t *testing.T, root, version string) string {
	t.Helper()
	release := filepath.Join(root, "releases", version)
	if err := os.MkdirAll(release, 0o755); err != nil {
		t.Fatal(err)
	}
	directory := []byte{1, 0, 1, 1, 1}
	meta := []byte(`{"name":"OpenMapTiles","vector_layers":[]}`)
	h := make([]byte, 127)
	copy(h, "PMTiles")
	h[7], h[97], h[98], h[99], h[101] = 3, 1, 1, 1, 14
	offset := uint64(127)
	for i, b := range [][]byte{directory, meta, nil, {42}} {
		binary.LittleEndian.PutUint64(h[8+i*16:], offset)
		binary.LittleEndian.PutUint64(h[16+i*16:], uint64(len(b)))
		offset += uint64(len(b))
	}
	artifact := append(append(append(h, directory...), meta...), 42)
	hash := sha256.Sum256(artifact)
	m := tilesync.Manifest{SchemaVersion: 1, Version: version, URL: "local:planet.pmtiles", SHA256: hex.EncodeToString(hash[:]), Size: int64(len(artifact)), MinZoom: 0, MaxZoom: 14, TileSchema: "openmaptiles", CreatedAt: "2026-09-01T00:00:00Z"}
	manifest, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(release, "planet.pmtiles")
	for file, raw := range map[string][]byte{
		path:                                    artifact,
		filepath.Join(release, "manifest.json"): manifest,
	} {
		if err := os.WriteFile(file, raw, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return path
}

func TestServedDatasetPinsRelease(t *testing.T) {
	root, path := installTestDataset(t)
	m, got, err := servedDataset(root, "")
	if err != nil || got != path || m.Version != "release-1" {
		t.Fatalf("%v %s %v", m, got, err)
	}
	// No "current" symlink is needed; both version and file come from one pointer.
	r, err := pmtiles.Open(got)
	if err != nil {
		t.Fatal(err)
	}
	r.Close()

	// A pod keeps to its release when another one becomes active.
	pod := t.TempDir()
	if err := tilesync.NewStore(root, nil).Pin(pod, m); err != nil {
		t.Fatal(err)
	}
	next := installTestRelease(t, root, "release-2")
	setActive(t, root, "release-2")
	if m, got, err = servedDataset(root, pod); err != nil || got != path || m.Version != "release-1" {
		t.Fatalf("after another release became active: %v %s %v", m, got, err)
	}
	if real, err := filepath.EvalSymlinks(filepath.Join(pod, "current", "planet.pmtiles")); err != nil || !sameFile(t, real, path) {
		t.Fatalf("Martin would open %s, %v, want %s", real, err, path)
	}

	// Damage is an error. But if its release has been removed, any is better.
	if err := os.Truncate(path, 1); err != nil {
		t.Fatal(err)
	}
	if m, got, err := servedDataset(root, pod); err == nil {
		t.Fatalf("a damaged release was passed over: %v %s", m, got)
	}
	if err := os.RemoveAll(filepath.Dir(path)); err != nil {
		t.Fatal(err)
	}
	if m, got, err = servedDataset(root, pod); err != nil || got != next || m.Version != "release-2" {
		t.Fatalf("after its release was removed: %v %s %v", m, got, err)
	}
}

func TestPruneCommand(t *testing.T) {
	root := t.TempDir()
	for i, version := range []string{"release-1", "release-2", "release-3"} {
		dir := filepath.Dir(installTestRelease(t, root, version))
		if at := time.Now().Add(time.Duration(i-3) * time.Hour); os.Chtimes(dir, at, at) != nil {
			t.Fatal("cannot age", dir)
		}
	}
	setActive(t, root, "release-3")
	t.Setenv("TILE_DATA_DIR", root)
	if err := runTiles(slog.Default(), []string{"prune"}); err != nil {
		t.Fatal(err)
	}
	for version, kept := range map[string]bool{"release-1": false, "release-2": true, "release-3": true} {
		if _, err := os.Stat(filepath.Join(root, "releases", version)); kept != (err == nil) || !kept && !errors.Is(err, os.ErrNotExist) {
			t.Errorf("%s kept: %v, want %v", version, err == nil, kept)
		}
	}
}

func sameFile(t *testing.T, a, b string) bool {
	t.Helper()
	fa, err := os.Stat(a)
	if err != nil {
		t.Fatal(err)
	}
	fb, err := os.Stat(b)
	if err != nil {
		t.Fatal(err)
	}
	return os.SameFile(fa, fb)
}

func TestServedDatasetFailsClosed(t *testing.T) {
	if _, _, err := servedDataset("", ""); err == nil {
		t.Fatal("unknown dataset accepted")
	}
	if _, _, err := servedDataset(t.TempDir(), ""); err == nil {
		t.Fatal("missing pointer accepted")
	}
	for _, pointer := range []string{
		`{"version":"release-1","safe_dir":"../release-1"}`,
		`{"version":"release-1","safe_dir":".."}`,
		`{"version":"release-1","safe_dir":""}`,
		`{"version":"other","safe_dir":"release-1"}`,
		`broken`,
	} {
		root, _ := installTestDataset(t)
		if err := os.WriteFile(filepath.Join(root, "active.json"), []byte(pointer), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, _, err := servedDataset(root, ""); err == nil {
			t.Fatal("invalid pointer accepted", pointer)
		}
	}

	root, path := installTestDataset(t)
	if err := os.WriteFile(path, []byte("partial"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := servedDataset(root, ""); err == nil {
		t.Fatal("partial artifact accepted")
	}
	root, path = installTestDataset(t)
	f, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt([]byte{13}, 101); err != nil {
		t.Fatal(err)
	}
	f.Close()
	if _, _, err := servedDataset(root, ""); err == nil {
		t.Fatal("header/manifest mismatch accepted")
	}
}

func TestGoMemoryLimitFollowsContainerLimit(t *testing.T) {
	const gib = int64(1) << 30
	for _, tc := range []struct {
		explicit  string
		container int64
		want      int64
	}{
		{"", 6 * gib, 6 * gib / 5 * 4}, // the chart's 6Gi: 4.8 GiB of heap
		{"", 0, 0},                     // no container limit: leave the runtime alone
		{"3GiB", 6 * gib, 0},           // an explicit GOMEMLIMIT wins
	} {
		if got := goMemoryLimit(tc.explicit, tc.container); got != tc.want {
			t.Errorf("goMemoryLimit(%q, %d) = %d, want %d", tc.explicit, tc.container, got, tc.want)
		}
	}
}
