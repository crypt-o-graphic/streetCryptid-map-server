//go:build unix

package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

// TestMain lets a test start this binary again as the server itself.
func TestMain(m *testing.M) {
	if os.Getenv("RUN_AS_MAP_SERVER") != "" {
		main()
		os.Exit(0)
	}
	os.Exit(m.Run())
}

// slowTile is a coarse tile that Martin answers only once the test lets it.
const slowTile = "/planet/3/1/1"

type fakePods struct {
	t           *testing.T
	data, cache string
	martin      *httptest.Server
	asked, send chan struct{}
}

// newFakePods prepares what the pods of one node share: a dataset and a bundle
// cache. Each pod has its own Martin in the cluster; one is enough here.
func newFakePods(t *testing.T) *fakePods {
	data, _ := installTestDataset(t)
	n := &fakePods{t: t, data: data, cache: t.TempDir(), asked: make(chan struct{}), send: make(chan struct{})}
	n.martin = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/catalog":
			io.WriteString(w, `{"tiles":{"planet":{}}}`)
			return
		case slowTile:
			n.asked <- struct{}{}
			<-n.send
		}
		io.WriteString(w, "tile "+r.URL.Path)
	}))
	t.Cleanup(n.martin.Close)
	return n
}

func (n *fakePods) command(podDir string, args ...string) *exec.Cmd {
	cmd := exec.Command(os.Args[0], args...)
	cmd.Env = append(os.Environ(), "RUN_AS_MAP_SERVER=1", "TILE_DATA_DIR="+n.data, "TILE_POD_DIR="+podDir,
		"BUNDLE_CACHE_DIR="+n.cache, "MARTIN_URL="+n.martin.URL+"/planet", "MARTIN_CATALOG_URL="+n.martin.URL+"/catalog",
		"RATE_LIMIT_PER_SEC=1000000", "RATE_LIMIT_BURST=1000000")
	return cmd
}

type pod struct {
	t    *testing.T
	cmd  *exec.Cmd
	log  *bytes.Buffer
	addr string
}

// start runs a pod's containers in order, and returns once it is ready.
func (n *fakePods) start() *pod {
	n.t.Helper()
	podDir := n.t.TempDir()
	if out, err := n.command(podDir, "tiles", "bootstrap").CombinedOutput(); err != nil {
		n.t.Fatalf("bootstrap: %v\n%s", err, out)
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		n.t.Fatal(err)
	}
	p := &pod{t: n.t, cmd: n.command(podDir, "serve"), log: new(bytes.Buffer), addr: l.Addr().String()}
	l.Close()
	p.cmd.Env = append(p.cmd.Env, "LISTEN_ADDR="+p.addr)
	p.cmd.Stderr = p.log
	if err := p.cmd.Start(); err != nil {
		n.t.Fatal(err)
	}
	n.t.Cleanup(func() { p.cmd.Process.Kill() })
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		if _, err := p.get("/readyz"); err == nil {
			return p
		}
		if time.Now().After(deadline) {
			p.cmd.Process.Kill()
			p.cmd.Wait()
			n.t.Fatalf("not ready:\n%s", p.log)
		}
	}
}

// client opens a connection per request, as if each came from another user.
var client = &http.Client{
	Transport: &http.Transport{DisableKeepAlives: true},
	Timeout:   20 * time.Second,
}

func (p *pod) get(path string) ([]byte, error) {
	resp, err := client.Get("http://" + p.addr + path)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err == nil && resp.StatusCode != http.StatusOK {
		err = fmt.Errorf("%s: %s", resp.Status, body)
	}
	return body, err
}

func (p *pod) terminate() {
	p.t.Helper()
	if err := p.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		p.t.Fatal(err)
	}
}

func (p *pod) wait() {
	p.t.Helper()
	done := make(chan error, 1)
	go func() { done <- p.cmd.Wait() }()
	select {
	case err := <-done:
		if err != nil {
			p.t.Errorf("exit: %v\n%s", err, p.log)
		}
	case <-time.After(20 * time.Second):
		p.t.Fatal("still running 20 s after SIGTERM")
	}
}

func TestShutdownFinishesResponses(t *testing.T) {
	n := newFakePods(t)
	p := n.start()
	type answer struct {
		body []byte
		err  error
	}
	got := make(chan answer, 1)
	go func() {
		body, err := p.get(slowTile)
		got <- answer{body, err}
	}()
	<-n.asked
	p.terminate()
	for { // until it takes no more connections
		c, err := net.Dial("tcp", p.addr)
		if errors.Is(err, syscall.ECONNREFUSED) {
			break
		}
		if err == nil {
			c.Close()
		}
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(100 * time.Millisecond) // time enough to exit too early
	close(n.send)
	if a := <-got; a.err != nil || string(a.body) != "tile "+slowTile {
		t.Errorf("the response in flight was lost: %q, %v", a.body, a.err)
	}
	p.wait()
}

// Two pods are replaced one by one, the way the Deployment does it, while users
// keep asking for tiles and bundles.
func TestRollingRestartLosesNoRequest(t *testing.T) {
	n := newFakePods(t)
	var mu sync.Mutex
	endpoints := []*pod{n.start(), n.start()} // the pods behind the Service
	pick := func(i int) *pod {
		mu.Lock()
		defer mu.Unlock()
		return endpoints[i%len(endpoints)]
	}
	paths := []string{"/planet/2/1/1"}
	for _, version := range []string{"v1", "v2", "v3", "v4"} {
		paths = append(paths, fmt.Sprintf("/planet/bundle/%s/164/357/14", version))
	}
	want := map[string][]byte{}
	for _, path := range paths {
		body, err := pick(0).get(path)
		if err != nil {
			t.Fatal(err)
		}
		want[path] = body
	}

	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	var users sync.WaitGroup
	requests := make([]int, 6)
	for u := range requests {
		users.Go(func() {
			for i := u; ctx.Err() == nil; i++ {
				path := paths[i%len(paths)]
				// Every so often an anchor that no pod has cached yet.
				cold := i%7 == 0
				if cold {
					path = fmt.Sprintf("/planet/bundle/v4/%d/%d/12", 100+u, i%1000)
				}
				body, err := pick(i / 2).get(path)
				if err != nil || !cold && !bytes.Equal(body, want[path]) {
					t.Errorf("%s: %d bytes, %v", path, len(body), err)
				}
				requests[u]++
			}
		})
	}
	for range 2 {
		next := n.start()
		mu.Lock()
		old := endpoints[0]
		endpoints = append(endpoints[1:], next)
		mu.Unlock()
		time.Sleep(200 * time.Millisecond) // preStop: until no proxy picks it any more
		old.terminate()
		old.wait()
	}
	stop()
	users.Wait()
	total := 0
	for _, r := range requests {
		total += r
	}
	t.Logf("%d requests", total)
	if total < 100 {
		t.Errorf("only %d requests: too few to mean anything", total)
	}

	// What one pod builds, the other one serves from the cache.
	const fresh = "/planet/bundle/v4/500/500/14"
	before := pick(1).cacheHits()
	for i := range 2 {
		if _, err := pick(i).get(fresh); err != nil {
			t.Fatal(err)
		}
	}
	if hits := pick(1).cacheHits() - before; hits != 1 {
		t.Errorf("%d cache hits for a bundle the other pod had just built, want 1", hits)
	}
}

func (p *pod) cacheHits() (hits int) {
	p.t.Helper()
	metrics, err := p.get("/metrics")
	if err != nil {
		p.t.Fatal(err)
	}
	const name = "\nmapapi_bundle_cache_hit_total "
	if _, rest, ok := strings.Cut(string(metrics), name); ok {
		if _, err := fmt.Sscan(rest, &hits); err != nil {
			p.t.Fatal(err)
		}
	}
	return hits
}
