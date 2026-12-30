package httpapi

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"runtime/metrics"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/junephilip/streetcryptid-map-server/internal/cache"
	"github.com/junephilip/streetcryptid-map-server/internal/martin"
	"github.com/junephilip/streetcryptid-map-server/internal/replay"
)

// TestBuildCost measures what one bundle build costs, from real tiles. It is
// skipped unless MAPAPI_COST_STREAMS names a directory of SCB3 streams saved
// from a server (any anchor): z11.scb3, z12.scb3 and z14.scb3, e.g.
//
//	curl -o z14.scb3 <tile-url>/bundle/v3/909/403/14
//	MAPAPI_COST_STREAMS=dir MAPAPI_COST_PARALLEL=24 go test ./internal/httpapi -run TestBuildCost -v
//
// The tiles are replayed under any anchor asked for, as stored gzip members,
// through the real handlers and a real disk cache. Only the archive read is
// replaced (by one allocation and copy per tile, which is what it does).
func TestBuildCost(t *testing.T) {
	dir := os.Getenv("MAPAPI_COST_STREAMS")
	if dir == "" {
		t.Skip("MAPAPI_COST_STREAMS not set")
	}
	src := &replay.Source{AnyAnchor: true}
	for _, z := range []int{11, 12, 14} {
		stream, err := os.ReadFile(filepath.Join(dir, fmt.Sprintf("z%d.scb3", z)))
		if err != nil {
			t.Fatal(err)
		}
		if err := src.Load(stream); err != nil {
			t.Fatal(err)
		}
	}
	parallel, _ := strconv.Atoi(os.Getenv("MAPAPI_COST_PARALLEL"))
	if parallel <= 0 {
		parallel = 1
	}
	builds, _ := strconv.Atoi(os.Getenv("MAPAPI_COST_BUILDS"))
	if builds <= 0 {
		builds = parallel
	}
	t.Logf("GOMAXPROCS=%d GOGC=%s GOMEMLIMIT=%s parallel=%d builds=%d", runtime.GOMAXPROCS(0), os.Getenv("GOGC"), os.Getenv("GOMEMLIMIT"), parallel, builds)
	t.Logf("%-8s %9s %10s %10s %9s %8s %8s", "route", "response", "peak heap", "allocated", "cpu", "wall", "per-build")
	for _, z := range []int{11, 12, 14} {
		for _, version := range []string{"v1", "v2", "v3", "v4"} {
			f := newFakeMartin()
			c := martin.New(martin.Config{BaseURL: f.srv.URL + "/planet"})
			cch, err := cache.New(t.TempDir(), 16<<30)
			if err != nil {
				t.Fatal(err)
			}
			s := New(Config{DatasetVersion: "cost", BundleBuilds: builds, BundleSource: src}, c, cch)
			h := s.Handler()
			runtime.GC()
			debug.FreeOSMemory()
			base := heapBytes()
			var peak atomic.Uint64
			stop := make(chan struct{})
			var sampler sync.WaitGroup
			sampler.Add(1)
			go func() {
				defer sampler.Done()
				for {
					select {
					case <-stop:
						return
					default:
					}
					if now := heapBytes(); now > peak.Load() {
						peak.Store(now)
					}
					time.Sleep(200 * time.Microsecond)
				}
			}()
			allocated, cpu, start := allocBytes(), cpuTime(), time.Now()
			var wg sync.WaitGroup
			var size atomic.Int64
			for i := range parallel {
				wg.Add(1)
				go func() {
					defer wg.Done()
					w := &discard{header: http.Header{}}
					h.ServeHTTP(w, httptest.NewRequest("GET", fmt.Sprintf("/planet/bundle/%s/%d/400/%d", version, 100+i, z), nil))
					if w.code != 0 && w.code != 200 {
						t.Errorf("%s z%d: %d", version, z, w.code)
					}
					size.Store(w.n)
				}()
			}
			wg.Wait()
			wall := time.Since(start)
			close(stop)
			sampler.Wait()
			f.close()
			over := int64(peak.Load()) - int64(base)
			t.Logf("%s z%-5d %7.1fMB %8.1fMB %8.1fMB %8.2fs %7.2fs %7.1fMB",
				version, z, mb(size.Load()), mb(over), mb(int64(allocBytes()-allocated)),
				(cpuTime() - cpu).Seconds(), wall.Seconds(), mb(over)/float64(parallel))
		}
	}
}

func mb(n int64) float64 { return float64(n) / (1 << 20) }

func heapBytes() uint64 {
	s := []metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}}
	metrics.Read(s)
	return s[0].Value.Uint64()
}

func allocBytes() uint64 {
	s := []metrics.Sample{{Name: "/gc/heap/allocs:bytes"}}
	metrics.Read(s)
	return s[0].Value.Uint64()
}

func cpuTime() time.Duration {
	var ru syscall.Rusage
	syscall.Getrusage(syscall.RUSAGE_SELF, &ru)
	return time.Duration(ru.Utime.Nano() + ru.Stime.Nano())
}

type discard struct {
	header http.Header
	code   int
	n      int64
}

func (d *discard) Header() http.Header { return d.header }
func (d *discard) WriteHeader(code int) {
	if d.code == 0 {
		d.code = code
	}
}
func (d *discard) Write(b []byte) (int, error) { d.n += int64(len(b)); return len(b), nil }
func (d *discard) Flush()                      {}
