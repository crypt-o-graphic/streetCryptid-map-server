package httpapi

import (
	"context"
	"fmt"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/junephilip/streetcryptid-map-server/internal/privacy"
)

// A cold map region asks for several bundles at once. With one build slot they
// must take turns, not fail: on 2026-12-30 the live server shed 29 of 87 such
// v1 requests in a second or two each, every one a build of under 100 ms.
func TestConcurrentBundlesQueueForBuildSlot(t *testing.T) {
	f := newFakeMartin()
	defer f.close()
	s := newTestServer(t, f)
	var active, peak atomic.Int64
	anchors := sync.Map{} // anchor -> tiles in flight, to count concurrent builds
	s.source = tileFunc(func(_ context.Context, tc privacy.TileCoord) ([]byte, error) {
		shift := uint(tc.Z - privacy.PrivacyAnchorZoom)
		anchor := [2]int{tc.X >> shift, tc.Y >> shift}
		n, _ := anchors.LoadOrStore(anchor, new(atomic.Int64))
		if n.(*atomic.Int64).Add(1) == 1 {
			if now := active.Add(1); now > peak.Load() {
				peak.Store(now)
			}
		}
		time.Sleep(2 * time.Millisecond)
		if n.(*atomic.Int64).Add(-1) == 0 {
			active.Add(-1)
		}
		return fakeTileRaw(tc.Z, tc.X, tc.Y), nil
	})
	h := s.Handler()

	// Nine distinct anchors over three routes, and each one asked for twice.
	var paths []string
	for i := range 9 {
		version := []string{"v1", "v2", "v3"}[i%3]
		if version == "v3" && s.stored == nil {
			version = "v1"
		}
		p := fmt.Sprintf("/planet/bundle/%s/%d/357/%d", version, 160+i, 11+i%2)
		paths = append(paths, p, p)
	}
	codes := make([]int, len(paths))
	retry := make([]string, len(paths))
	var wg sync.WaitGroup
	for i, p := range paths {
		wg.Add(1)
		go func() {
			defer wg.Done()
			w := httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequest("GET", p, nil))
			codes[i], retry[i] = w.Code, w.Header().Get("Retry-After")
		}()
	}
	wg.Wait()
	failed := 0
	for i, code := range codes {
		if code != 200 {
			failed++
			t.Errorf("%s: %d (Retry-After %q)", paths[i], code, retry[i])
		}
	}
	if failed > 0 {
		t.Fatalf("%d of %d concurrent bundle requests failed", failed, len(paths))
	}
	if peak.Load() > int64(cap(s.builds)) {
		t.Fatalf("%d builds ran at once, limit %d", peak.Load(), cap(s.builds))
	}
	if len(s.builds) != 0 || s.queued.Load() != 0 {
		t.Fatal("admission state leaked")
	}

	// Built once, so the retry of any of them is a cache hit.
	hits := s.metrics.render()
	for _, p := range paths {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", p, nil))
		if w.Code != 200 {
			t.Fatalf("retry %s: %d", p, w.Code)
		}
	}
	if s.metrics.render() == hits {
		t.Fatal("retries did not count cache hits")
	}
}

// The wait is bounded twice: by time, and by how many may wait.
func TestBuildQueueIsBounded(t *testing.T) {
	f := newFakeMartin()
	defer f.close()
	s := newTestServer(t, f)
	s.cfg.BundleQueue = 1
	s.cfg.BundleQueueWait = 5 * time.Second
	release := make(chan struct{})
	entered := make(chan struct{})
	var once sync.Once
	s.source = tileFunc(func(_ context.Context, tc privacy.TileCoord) ([]byte, error) {
		once.Do(func() { close(entered) })
		<-release
		return fakeTileRaw(tc.Z, tc.X, tc.Y), nil
	})
	h := s.Handler()
	get := func(path string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		return w
	}
	results := make(chan int, 2)
	go func() { results <- get("/planet/bundle/v1/164/357/11").Code }()
	<-entered
	go func() { results <- get("/planet/bundle/v1/165/357/11").Code }()
	for s.queued.Load() != 1 {
		time.Sleep(time.Millisecond)
	}
	// The queue is full: shed at once, and say when to come back.
	start := time.Now()
	w := get("/planet/bundle/v1/166/357/11")
	if w.Code != 503 || w.Header().Get("Retry-After") == "" || w.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("over the queue bound: %d %v", w.Code, w.Header())
	}
	if time.Since(start) > time.Second {
		t.Fatal("a request over the queue bound waited")
	}
	close(release)
	for range 2 {
		if code := <-results; code != 200 {
			t.Fatalf("queued request: %d", code)
		}
	}
}
