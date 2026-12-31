package cache

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// Pods share nothing but the directory, so caches opened on the same one stand
// in for them.
func openPods(t *testing.T, dir string, budget int64, n int) []*Cache {
	t.Helper()
	pods := make([]*Cache, n)
	for i := range pods {
		var err error
		if pods[i], err = New(dir, budget); err != nil {
			t.Fatal(err)
		}
	}
	return pods
}

func put(t *testing.T, c *Cache, key string, size int) {
	t.Helper()
	if err := c.Put(key, bytes.Repeat([]byte(key[:1]), size)); err != nil {
		t.Fatalf("put %s: %v", key, err)
	}
}

func stored(t *testing.T, dir, suffix string) (names []string) {
	t.Helper()
	files, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range files {
		if strings.HasSuffix(f.Name(), suffix) {
			names = append(names, f.Name())
		}
	}
	return names
}

func TestPodsShareBundles(t *testing.T) {
	pods := openPods(t, t.TempDir(), 1<<20, 2)
	put(t, pods[0], "k", 1000)
	if got, ok := pods[1].Get("k"); !ok || len(got) != 1000 {
		t.Fatalf("the other pod's bundle is a miss: %v, %d bytes", ok, len(got))
	}
	// Both may build one at the same time. The bytes are the same, so storing
	// them again is fine; other bytes under the same key are not.
	put(t, pods[0], "twice", 10)
	put(t, pods[1], "twice", 10)
	if err := pods[1].Put("twice", []byte("other")); err == nil {
		t.Fatal("different bytes accepted under a key another pod stored")
	}
	if n := pods[1].Bytes(); n != 1010 {
		t.Fatalf("counted %d bytes, want 1010", n)
	}
}

func TestPodsShareOneBudget(t *testing.T) {
	const size, budget = 1000, 10 * 1000
	dir := t.TempDir()
	pods := openPods(t, dir, budget, 2)
	start := time.Now()
	for i := range 50 {
		key := fmt.Sprint(i)
		put(t, pods[i%2], key, size)
		// A second apart. Linux stamps files every few milliseconds only, so the
		// order of these writes would be lost.
		at := start.Add(time.Duration(i) * time.Second)
		if err := os.Chtimes(filepath.Join(dir, fileFor(key)), at, at); err != nil {
			t.Fatal(err)
		}
		if n := len(stored(t, dir, ".bundle")) * size; n > budget {
			t.Fatalf("%d bytes stored after %d writes, budget %d", n, i+1, budget)
		}
	}
	for i := 40; i < 50; i++ {
		if _, ok := pods[(i+1)%2].Get(fmt.Sprint(i)); !ok {
			t.Errorf("bundle %d is among the newest ten, but gone", i)
		}
	}
}

func TestUseByOnePodCountsForAll(t *testing.T) {
	pods := openPods(t, t.TempDir(), 2000, 2)
	put(t, pods[0], "a", 1000)
	put(t, pods[0], "b", 1000)
	if _, ok := pods[1].Get("a"); !ok {
		t.Fatal("missing a")
	}
	put(t, pods[0], "c", 1000)
	if _, ok := pods[0].Get("a"); !ok {
		t.Error("evicted what the other pod had just served")
	}
	if _, ok := pods[0].Get("b"); ok {
		t.Error("kept the least recently used bundle")
	}
}

func TestUnreadableBundleAffectsOnlyItself(t *testing.T) {
	dir := t.TempDir()
	c := openPods(t, dir, 1<<20, 1)[0]
	// A link to itself cannot be opened, not even by root.
	name := fileFor("damaged")
	if err := os.Symlink(name, filepath.Join(dir, name)); err != nil {
		t.Fatal(err)
	}
	put(t, c, "k", 1000)
	if _, ok := c.Get("k"); !ok {
		t.Error("missing the bundle stored beside an unreadable one")
	}
	if _, err := c.Open("damaged"); err == nil || errors.Is(err, os.ErrNotExist) {
		t.Errorf("unreadable bundle: %v, want its error", err)
	}
}

func TestEvictionByAnotherPod(t *testing.T) {
	dir := t.TempDir()
	pods := openPods(t, dir, 1000, 2)
	put(t, pods[0], "a", 1000)
	reader, err := pods[1].Open("a")
	if err != nil {
		t.Fatal(err)
	}
	put(t, pods[0], "b", 1000)
	if got, err := io.ReadAll(reader); err != nil || len(got) != 1000 {
		t.Fatalf("eviction by another pod broke a transfer: %d bytes, %v", len(got), err)
	}
	if err := reader.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := pods[1].Open("a"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("evicted bundle: %v, want a miss", err)
	}
	put(t, pods[1], "a", 1000)
	if n := pods[1].Bytes(); n != 1000 || len(stored(t, dir, ".bundle")) != 1 {
		t.Fatalf("counted %d bytes in %v", n, stored(t, dir, ".bundle"))
	}

	// Neither has looked for its bundle since the other one evicted it.
	for i, key := range []string{"b", "a"} {
		put(t, pods[i], key, 1000)
		if _, ok := pods[1-i].Get(key); !ok {
			t.Fatalf("bundle %s was not stored again after its eviction", key)
		}
	}
}

func TestStartupLeavesAnotherPodsWriteAlone(t *testing.T) {
	dir := t.TempDir()
	live := filepath.Join(dir, tempPrefix+"live")
	if err := os.WriteFile(live, make([]byte, 600), 0o600); err != nil {
		t.Fatal(err)
	}
	c := openPods(t, dir, 1000, 1)[0]
	if _, err := os.Stat(live); err != nil {
		t.Fatalf("removed a write in flight: %v", err)
	}
	if err := c.Put("a", make([]byte, 500)); !errors.Is(err, ErrPinned) {
		t.Fatalf("ignored the space another pod reserved: %v", err)
	}
	// Its writer died: nobody has touched the file for a while.
	if at := time.Now().Add(-staleWrite); os.Chtimes(live, at, at) != nil {
		t.Fatal("cannot age the write")
	}
	put(t, c, "a", 500)
	if left := stored(t, dir, "live"); len(left) != 0 {
		t.Fatalf("abandoned write still there: %v", left)
	}
}

// Everything at once: pods that read, write and evict, and one that keeps
// restarting. Only a miss, or a budget full of open readers, is acceptable.
func TestPodsUnderLoad(t *testing.T) {
	const size, keys = 4 << 10, 40
	const budget = 16 * size
	dir := t.TempDir()
	value := func(k int) []byte { return bytes.Repeat([]byte{byte(k)}, size) }
	pods := openPods(t, dir, budget, 3)
	var wg sync.WaitGroup
	for p, c := range pods {
		for w := range 6 {
			wg.Go(func() {
				for i := range 60 {
					k := (i*7 + w*11 + p*3) % keys
					key := fmt.Sprint(k)
					f, err := c.Open(key)
					if errors.Is(err, os.ErrNotExist) {
						if err := c.Put(key, value(k)); err != nil && !errors.Is(err, ErrPinned) {
							t.Errorf("put: %v", err)
						}
						continue
					}
					if err != nil {
						t.Errorf("open: %v", err)
						continue
					}
					if got, err := io.ReadAll(f); err != nil || !bytes.Equal(got, value(k)) {
						t.Errorf("read %s: %d bytes, %v", key, len(got), err)
					}
					f.Close()
				}
			})
		}
	}
	wg.Go(func() {
		for range 20 {
			if _, err := New(dir, budget); err != nil {
				t.Errorf("start beside running pods: %v", err)
			}
		}
	})
	wg.Wait()
	put(t, pods[0], "last", size)
	// Each other pod may have reserved one write at the same moment as the last.
	if n := len(stored(t, dir, ".bundle")) * size; n > budget {
		t.Errorf("%d bytes stored, budget %d", n, budget)
	}
	files, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range files {
		if strings.HasPrefix(f.Name(), tempPrefix) {
			t.Errorf("temporary file left behind: %s", f.Name())
		}
	}
}
