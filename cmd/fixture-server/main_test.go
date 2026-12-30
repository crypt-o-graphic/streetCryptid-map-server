package main

import (
	"bytes"
	"compress/gzip"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/junephilip/streetcryptid-map-server/internal/privacy"
	"github.com/junephilip/streetcryptid-map-server/internal/scb1"
	"github.com/junephilip/streetcryptid-map-server/internal/scb3"
)

func TestFixtureProductionHandlerMatchesGoldenAndResume(t *testing.T) {
	dir := t.TempDir()
	handler, cleanup, err := newFixture(dir, filepath.Join(dir, "cache"))
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	server := httptest.NewServer(handler)
	defer server.Close()
	golden, err := os.ReadFile(filepath.Join("..", "..", "testdata", "scb2-z11-empty.scb2"))
	if err != nil {
		t.Fatal(err)
	}
	url := server.URL + "/planet/bundle/v2/164/357/11"
	for range 2 {
		resp, err := http.Get(url)
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil || resp.StatusCode != 200 || !bytes.Equal(body, golden) {
			t.Fatalf("golden mismatch: %d %x %v", resp.StatusCode, body, err)
		}
		etag := resp.Header.Get("ETag")
		for _, offset := range []int{1, 19, 20, 39, 60, 106, 107} {
			request, err := http.NewRequest("GET", url, nil)
			if err != nil {
				t.Fatal(err)
			}
			request.Header.Set("Range", fmt.Sprintf("bytes=%d-", offset))
			request.Header.Set("If-Range", etag)
			r, err := http.DefaultClient.Do(request)
			if err != nil {
				t.Fatal(err)
			}
			b, err := io.ReadAll(r.Body)
			r.Body.Close()
			if err != nil {
				t.Fatal(err)
			}
			if r.Header.Get("ETag") != etag || r.Header.Get("Content-Encoding") != "" {
				t.Fatal("range validator/encoding mismatch", r.Header)
			}
			if offset == len(golden) {
				if r.StatusCode != 416 || r.Header.Get("Content-Range") != "bytes */107" {
					t.Fatal("complete-prefix recovery failed", r.StatusCode, r.Header)
				}
			} else if r.StatusCode != 206 || !bytes.Equal(b, golden[offset:]) {
				t.Fatal("arbitrary prefix resume failed", offset, r.StatusCode)
			}
		}
	}
}

func TestFixtureRejectsPublicBind(t *testing.T) {
	for _, addr := range []string{":8089", "0.0.0.0:8089", "[::]:8089", "192.168.1.1:8089", "example.com:8089"} {
		if err := loopbackAddress(addr); err == nil {
			t.Fatal("accepted public bind", addr)
		}
	}
	for _, addr := range []string{"127.0.0.1:8089", "[::1]:8089"} {
		if err := loopbackAddress(addr); err != nil {
			t.Fatal(err)
		}
	}
}

func TestFixtureServesV3AndV4Goldens(t *testing.T) {
	dir := t.TempDir()
	handler, cleanup, err := newFixture(dir, filepath.Join(dir, "cache"))
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	server := httptest.NewServer(handler)
	defer server.Close()
	for _, version := range []string{"3", "4"} {
		for _, z := range []int{11, 14} {
			golden, err := os.ReadFile(filepath.Join("..", "..", "testdata", fmt.Sprintf("scb%s-z%d-empty.scb%s", version, z, version)))
			if err != nil {
				t.Fatal(err)
			}
			url := fmt.Sprintf("%s/planet/bundle/v%s/164/357/%d", server.URL, version, z)
			for range 2 {
				resp, err := http.Get(url)
				if err != nil {
					t.Fatal(err)
				}
				body, err := io.ReadAll(resp.Body)
				resp.Body.Close()
				if err != nil || resp.StatusCode != 200 || !bytes.Equal(body, golden) {
					t.Fatalf("v%s z%d golden mismatch: %d %v", version, z, resp.StatusCode, err)
				}
			}
		}
	}
}

// -replay serves the tiles of a saved v3 stream through the real handlers: v3
// gives the saved stream back, v4 the same tiles slimmed.
func TestFixtureReplaysSavedStreams(t *testing.T) {
	req, _ := privacy.ValidateBundle(909, 403, 11)
	name := func(s string) []byte { return append([]byte{0x0a, byte(len(s))}, s...) }
	layer := func(body []byte) []byte { return append([]byte{0x1a, byte(len(body))}, body...) }
	point := []byte{0x12, 0x02, 0x18, 0x01}
	tile := append(layer(append(name("building"), point...)), layer(append(name("park"), point...))...)
	var member bytes.Buffer
	zw := gzip.NewWriter(&member)
	zw.Write(tile)
	zw.Close()
	entries := make([]scb1.Entry, 4)
	entries[2].Bytes = member.Bytes()
	payload, err := scb1.EncodeFlags(req, scb1.FlagGzipEntries, entries)
	if err != nil {
		t.Fatal(err)
	}
	frame, err := scb3.Frame(scb3.Stage{Req: req}, payload)
	if err != nil {
		t.Fatal(err)
	}
	saved := append(scb3.Header(req), frame...)
	streams := t.TempDir()
	if err := os.WriteFile(filepath.Join(streams, "tokyo-11.scb3"), saved, 0o600); err != nil {
		t.Fatal(err)
	}

	replayPath = streams
	defer func() { replayPath = "" }()
	dir := t.TempDir()
	handler, cleanup, err := newFixture(dir, filepath.Join(dir, "cache"))
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	server := httptest.NewServer(handler)
	defer server.Close()
	get := func(path string) (*http.Response, []byte) {
		resp, err := http.Get(server.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil || resp.StatusCode != 200 {
			t.Fatal(path, resp.StatusCode, err)
		}
		return resp, body
	}
	if _, body := get("/planet/bundle/v3/909/403/11"); !bytes.Equal(body, saved) {
		t.Fatal("v3 replay is not the saved stream")
	}
	resp, body := get("/planet/bundle/v4/909/403/11")
	if string(body[:4]) != "SCB4" || !strings.Contains(resp.Header.Get("ETag"), ":fixture-replay-v1:") {
		t.Fatal("v4 replay", resp.Header)
	}
	// The one tile, without its building layer.
	zr, err := gzip.NewReader(bytes.NewReader(body[20+40+20+4+4+4:]))
	if err != nil {
		t.Fatal(err)
	}
	zr.Multistream(false)
	raw, err := io.ReadAll(zr)
	if err != nil || !bytes.Equal(raw, layer(append(name("park"), point...))) {
		t.Fatalf("slimmed tile %x %v", raw, err)
	}
	// Another anchor is empty, not an error.
	if _, body := get("/planet/bundle/v4/164/357/11"); len(body) != 96 {
		t.Fatal("uncovered anchor", len(body))
	}

	replayPath = t.TempDir()
	if _, _, err := newFixture(t.TempDir(), filepath.Join(dir, "none")); err == nil {
		t.Fatal("a replay directory without streams was accepted")
	}
}
