package httpapi

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/binary"
	"fmt"
	"io"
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
	"github.com/junephilip/streetcryptid-map-server/internal/privacy"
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
	src := costSource{}
	for _, z := range []int{11, 12, 14} {
		stream, err := os.ReadFile(filepath.Join(dir, fmt.Sprintf("z%d.scb3", z)))
		if err != nil {
			t.Fatal(err)
		}
		if err := src.load(stream); err != nil {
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
		for _, version := range []string{"v1", "v2", "v3"} {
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

// costSource replays stored tiles by zoom and position under the anchor.
type costSource map[int][][]byte

func (c costSource) load(stream []byte) error {
	if len(stream) < 20 || string(stream[:4]) != "SCB3" {
		return fmt.Errorf("not an SCB3 stream")
	}
	stages := int(binary.BigEndian.Uint32(stream[16:]))
	rest := stream[20:]
	parts := map[byte][][]byte{}
	for range stages {
		n := int(binary.BigEndian.Uint32(rest))
		zoom, part, payload := int(rest[4]), rest[5], rest[40:40+n]
		rest = rest[40+n:]
		count := int(binary.BigEndian.Uint32(payload[16:]))
		body := payload[20:]
		entries := make([][]byte, count)
		for i := range entries {
			size := binary.BigEndian.Uint32(body)
			body = body[4:]
			if size != 0xFFFFFFFF {
				entries[i], body = body[:size], body[size:]
			}
		}
		if part == 0 {
			c[zoom] = entries
			continue
		}
		parts[part] = entries
		if len(parts) < 2 {
			continue
		}
		// A stored z14 tile is both parts' layers in one gzip member.
		full := make([][]byte, count)
		for i := range full {
			var raw bytes.Buffer
			for _, p := range []byte{1, 2} {
				if parts[p][i] == nil {
					continue
				}
				zr, err := gzip.NewReader(bytes.NewReader(parts[p][i]))
				if err != nil {
					return err
				}
				if _, err := io.Copy(&raw, zr); err != nil {
					return err
				}
			}
			if raw.Len() == 0 {
				continue
			}
			member, err := gzipMember(raw.Bytes())
			if err != nil {
				return err
			}
			full[i] = member
		}
		c[zoom] = full
	}
	return nil
}

func (c costSource) GetTileStored(_ context.Context, t privacy.TileCoord) ([]byte, bool, error) {
	shift := uint(t.Z - privacy.PrivacyAnchorZoom)
	side := 1 << shift
	stored := c[t.Z][(t.Y&(side-1))*side+t.X&(side-1)]
	if stored == nil {
		return nil, false, nil
	}
	return append(make([]byte, 0, len(stored)), stored...), true, nil
}

func (c costSource) GetTileBytes(ctx context.Context, t privacy.TileCoord) ([]byte, error) {
	stored, gzipped, err := c.GetTileStored(ctx, t)
	if err != nil || stored == nil {
		return nil, err
	}
	return inflateStored(stored, gzipped)
}
