package httpapi

import (
	"context"
	"fmt"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/junephilip/streetcryptid-map-server/internal/cache"
	"github.com/junephilip/streetcryptid-map-server/internal/martin"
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

// Builds run side by side up to BundleBuilds and never beyond it. Each build
// holds its first tile until the limit's worth of builds are inside, so the
// test only finishes if that many really overlap.
func TestBuildsRunInParallelUpToTheLimit(t *testing.T) {
	const limit, requests = 6, 20
	f := newFakeMartin()
	defer f.close()
	c := martin.New(martin.Config{BaseURL: f.srv.URL + "/planet"})
	cch, err := cache.New(t.TempDir(), 8<<20)
	if err != nil {
		t.Fatal(err)
	}
	var (
		mu       sync.Mutex
		inside   = map[int]int{} // anchor x -> tile reads in flight
		peak     int
		together = make(chan struct{})
		once     sync.Once
	)
	s := New(Config{
		DatasetVersion: "test-v1",
		BundleBuilds:   limit,
		// Every tile of every build waits here, so the tile-read bound must not
		// be what stops the builds from overlapping.
		BundleWorkers: limit * 4,
		BundleSource: tileFunc(func(ctx context.Context, tc privacy.TileCoord) ([]byte, error) {
			anchor := tc.X >> uint(tc.Z-privacy.PrivacyAnchorZoom)
			mu.Lock()
			inside[anchor]++
			if len(inside) > peak {
				peak = len(inside)
			}
			if len(inside) == limit {
				once.Do(func() { close(together) })
			}
			mu.Unlock()
			select {
			case <-together:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			time.Sleep(time.Millisecond)
			mu.Lock()
			if inside[anchor]--; inside[anchor] == 0 {
				delete(inside, anchor)
			}
			mu.Unlock()
			return fakeTileRaw(tc.Z, tc.X, tc.Y), nil
		}),
	}, c, cch)
	if cap(s.builds) != limit {
		t.Fatalf("build slots: %d", cap(s.builds))
	}
	h := s.Handler()
	codes := make(chan int, requests)
	for i := range requests {
		go func() {
			w := httptest.NewRecorder()
			version := []string{"v1", "v2"}[i%2]
			h.ServeHTTP(w, httptest.NewRequest("GET", fmt.Sprintf("/planet/bundle/%s/%d/357/11", version, 200+i), nil))
			codes <- w.Code
		}()
	}
	for range requests {
		select {
		case code := <-codes:
			if code != 200 {
				t.Fatalf("status %d", code)
			}
		case <-time.After(10 * time.Second):
			mu.Lock()
			defer mu.Unlock()
			t.Fatalf("builds did not overlap: peak %d of %d", peak, limit)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if peak != limit {
		t.Fatalf("%d builds ran at once, limit %d", peak, limit)
	}
}

func TestDefaultBuildLimit(t *testing.T) {
	f := newFakeMartin()
	defer f.close()
	s := New(Config{}, martin.New(martin.Config{BaseURL: f.srv.URL + "/planet"}), nil)
	if cap(s.builds) != DefaultBundleBuilds || DefaultBundleBuilds != 24 {
		t.Fatalf("default build slots: %d", cap(s.builds))
	}
}

// The rate-limit key is the client a trusted proxy reported, and only then.
func TestClientKeyTrustsOnlyConfiguredProxies(t *testing.T) {
	trusted, err := ParseTrustedProxies("10.0.0.0/8, 192.0.2.7")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ParseTrustedProxies("10.0.0.0/8,nonsense"); err == nil {
		t.Fatal("bad CIDR accepted")
	}
	for _, tc := range []struct {
		name, peer string
		trusted    bool
		xff        []string
		want       string
	}{
		{"no proxies configured", "10.0.0.70:1234", false, []string{"203.0.113.9"}, "10.0.0.70"},
		{"direct client cannot choose its key", "198.51.100.4:1234", true, []string{"203.0.113.9"}, "198.51.100.4"},
		{"ingress reports the client", "10.0.0.70:1234", true, []string{"203.0.113.9"}, "203.0.113.9"},
		{"client-sent entries are to the left", "10.0.0.70:1234", true, []string{"1.2.3.4, 203.0.113.9"}, "203.0.113.9"},
		{"two trusted hops", "10.0.0.70:1234", true, []string{"1.2.3.4, 203.0.113.9, 192.0.2.7"}, "203.0.113.9"},
		{"split header lines", "10.0.0.70:1234", true, []string{"203.0.113.9", "192.0.2.7"}, "203.0.113.9"},
		{"no header", "10.0.0.70:1234", true, nil, "10.0.0.70"},
		{"garbage", "10.0.0.70:1234", true, []string{"203.0.113.9, unknown"}, "10.0.0.70"},
		{"only proxies", "10.0.0.70:1234", true, []string{"10.1.2.3"}, "10.0.0.70"},
		{"ipv6 client", "10.0.0.70:1234", true, []string{"2001:db8::1"}, "2001:db8::1"},
	} {
		s := &Server{}
		if tc.trusted {
			s.cfg.TrustedProxies = trusted
		}
		r := httptest.NewRequest("GET", "/planet/0/0/0", nil)
		r.RemoteAddr = tc.peer
		for _, v := range tc.xff {
			r.Header.Add("X-Forwarded-For", v)
		}
		if got := s.clientKey(r); got != tc.want {
			t.Errorf("%s: key %q, want %q", tc.name, got, tc.want)
		}
	}
}

// Two users behind one ingress have a bucket each once the ingress is trusted.
func TestRateLimitIsPerForwardedClient(t *testing.T) {
	f := newFakeMartin()
	defer f.close()
	trusted, _ := ParseTrustedProxies("10.0.0.0/8")
	now := time.Unix(0, 0)
	s := New(Config{
		MartinBaseURL: f.srv.URL + "/planet", DatasetVersion: "test-v1",
		RatePerSec: 1, Burst: 2, TrustedProxies: trusted, Now: func() time.Time { return now },
	}, martin.New(martin.Config{BaseURL: f.srv.URL + "/planet"}), nil)
	h := s.Handler()
	get := func(client string) int {
		r := httptest.NewRequest("GET", "/planet/3/1/1", nil)
		r.RemoteAddr = "10.0.0.70:999"
		r.Header.Set("X-Forwarded-For", client)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w.Code
	}
	if get("203.0.113.1") == 429 || get("203.0.113.1") == 429 {
		t.Fatal("limited inside the burst")
	}
	if get("203.0.113.1") != 429 {
		t.Fatal("first client not limited")
	}
	if get("203.0.113.2") == 429 {
		t.Fatal("second client shares the first one's bucket")
	}
}
