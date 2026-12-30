package httpapi

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/junephilip/streetcryptid-map-server/internal/cache"
	"github.com/junephilip/streetcryptid-map-server/internal/mvt"
	"github.com/junephilip/streetcryptid-map-server/internal/privacy"
	"github.com/junephilip/streetcryptid-map-server/internal/scb1"
	"github.com/junephilip/streetcryptid-map-server/internal/scb2"
	"github.com/junephilip/streetcryptid-map-server/internal/scb3"
	"github.com/junephilip/streetcryptid-map-server/internal/scb4"
)

func pbBytes(b []byte, number byte, payload []byte) []byte {
	b = append(b, number<<3|2)
	b = binary.AppendUvarint(b, uint64(len(payload)))
	return append(b, payload...)
}

// taggedLayer is a layer of point features; each feature is its key/value
// string pairs. Every feature has the same geometry, which names the layer.
func taggedLayer(name string, features ...[]string) []byte {
	var keys, values []string
	l := pbBytes(nil, 1, []byte(name))
	for _, pairs := range features {
		var tags []byte
		for i := 0; i < len(pairs); i += 2 {
			k, v := slices.Index(keys, pairs[i]), slices.Index(values, pairs[i+1])
			if k < 0 {
				k, keys = len(keys), append(keys, pairs[i])
			}
			if v < 0 {
				v, values = len(values), append(values, pairs[i+1])
			}
			tags = append(tags, byte(k), byte(v))
		}
		f := pbBytes(nil, 2, tags)
		f = append(f, 0x18, 0x01)
		f = pbBytes(f, 4, []byte{9, byte(len(name)), 7})
		l = pbBytes(l, 2, f)
	}
	for _, k := range keys {
		l = pbBytes(l, 3, []byte(k))
	}
	for _, v := range values {
		l = pbBytes(l, 4, pbBytes(nil, 1, []byte(v)))
	}
	return pbBytes(nil, 3, l)
}

// richTile has a layer of every kind v4 treats differently.
func richTile() []byte {
	var t []byte
	t = append(t, taggedLayer("water", []string{"class", "lake"})...)
	t = append(t, taggedLayer("boundary", []string{"admin_level", "4"})...)
	t = append(t, taggedLayer("transportation", []string{"class", "primary", "surface", "paved", "name", "Main St"})...)
	t = append(t, taggedLayer("building", []string{"colour", "#fff"})...)
	t = append(t, taggedLayer("water_name", []string{"name", "Bay"})...)
	t = append(t, taggedLayer("housenumber", []string{"housenumber", "12", "street", "Main St"})...)
	t = append(t, taggedLayer("poi", []string{"class", "cafe"}, []string{"class", "cafe", "name", "Blue", "level", "1"})...)
	t = append(t, taggedLayer("aerodrome_label", []string{"name", "HND"})...)
	return t
}

// richSource serves richTile gzip-stored, leaving tiles with x%5 == 0 empty,
// and counts reads.
func richSource(calls *atomic.Int64) storedFunc {
	return func(_ context.Context, t privacy.TileCoord) ([]byte, bool, error) {
		calls.Add(1)
		if t.X%5 == 0 {
			return nil, false, nil
		}
		gz, err := gzipBytes(richTile())
		return gz, true, err
	}
}

type v4Stage struct {
	stage   scb4.Stage
	entries [][]byte // nil entry = empty sentinel
}

// checkStream4 strictly parses an SCB4 stream against the fixed stage list.
func checkStream4(t *testing.T, req privacy.BundleRequest, stream []byte) []v4Stage {
	t.Helper()
	if len(stream) < scb4.HeaderBytes || !bytes.Equal(stream[:scb4.HeaderBytes], scb4.Header(req)) {
		t.Fatalf("invalid header %x", stream[:min(len(stream), 20)])
	}
	off := scb4.HeaderBytes
	var out []v4Stage
	for _, stage := range scb4.Stages(req) {
		if len(stream)-off < scb4.FrameBytes {
			t.Fatal("missing frame")
		}
		n := int(binary.BigEndian.Uint32(stream[off:]))
		if int(stream[off+4]) != stage.Req.TileZoom || scb4.Part(stream[off+5]) != stage.Part || stream[off+6] != 0 || stream[off+7] != 0 {
			t.Fatalf("frame %x, want %v", stream[off:off+8], stage)
		}
		if n > len(stream)-off-scb4.FrameBytes {
			t.Fatal("truncated payload")
		}
		payload := stream[off+scb4.FrameBytes : off+scb4.FrameBytes+n]
		hash := sha256.Sum256(payload)
		if !bytes.Equal(hash[:], stream[off+8:off+40]) {
			t.Fatal("bad payload hash")
		}
		if err := scb1.ValidateFlags(stage.Req, payload, scb1.FlagGzipEntries); err != nil {
			t.Fatal(err)
		}
		out = append(out, v4Stage{stage, scb1Entries(payload)})
		off += scb4.FrameBytes + n
	}
	if off != len(stream) {
		t.Fatal("trailing bytes")
	}
	return out
}

// entryKeys inflates an entry and lists "layer:key,key" per layer, in order.
func entryKeys(t *testing.T, entry []byte) []string {
	t.Helper()
	raw, err := inflateStored(entry, true)
	if err != nil {
		t.Fatal(err)
	}
	layers, err := mvt.Inspect(raw)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, l := range layers {
		for _, f := range l.Features {
			if !bytes.Equal(f.Geometry, []byte{9, byte(len(l.Name)), 7}) || f.Type != 1 {
				t.Fatalf("%s geometry changed: %x", l.Name, f.Geometry)
			}
		}
		out = append(out, fmt.Sprintf("%s/%d:%s", l.Name, len(l.Features), strings.Join(l.Keys, ",")))
	}
	return out
}

func TestV4GoldenEmpty(t *testing.T) {
	f := newFakeMartin()
	defer f.close()
	s := newV3Server(t, f, emptyStored)
	for _, z := range []int{11, 14} {
		golden, err := os.ReadFile(filepath.Join("..", "..", "testdata", fmt.Sprintf("scb4-z%d-empty.scb4", z)))
		if err != nil {
			t.Fatal(err)
		}
		w := streamRequest(s.Handler(), fmt.Sprintf("/planet/bundle/v4/164/357/%d", z), "", "")
		if w.Code != 200 || !bytes.Equal(w.Body.Bytes(), golden) {
			t.Fatalf("z%d: %d, golden mismatch", z, w.Code)
		}
		h := w.Header()
		if h.Get("Content-Type") != "application/vnd.streetcryptid.tile-stream4" || h.Get("Content-Encoding") != "" ||
			h.Get("Cache-Control") != "public, max-age=86400, no-transform" || h.Get("Accept-Ranges") != "bytes" ||
			h.Get("Access-Control-Allow-Origin") != "*" || h.Get("X-Accel-Buffering") != "no" {
			t.Fatalf("headers %v", h)
		}
		// Codec with the slimming rules revision, release, digest, anchor, zoom.
		if want := fmt.Sprintf(`"v4-scb1gz-go1.26-r1-slim%s:test-v1::10:164:357:%d"`, mvt.SlimRevision, z); h.Get("ETag") != want {
			t.Fatalf("ETag %s, want %s", h.Get("ETag"), want)
		}
	}
	if atomic.LoadInt64(&f.calls) != 0 {
		t.Fatal("v4 fanned out to Martin")
	}
	rr := httptest.NewRecorder()
	s.Handler().ServeHTTP(rr, httptest.NewRequest("GET", "/metrics", nil))
	if !strings.Contains(rr.Body.String(), "mapapi_bundle_v4_total 2") {
		t.Fatalf("metrics missing v4 counter:\n%s", rr.Body.String())
	}
}

func TestV4Z14StagesInOrder(t *testing.T) {
	f := newFakeMartin()
	defer f.close()
	var calls atomic.Int64
	s := newV3Server(t, f, richSource(&calls))
	req := privacy.BundleRequest{AnchorX: 164, AnchorY: 357, TileZoom: 14}
	w := streamRequest(s.Handler(), "/planet/bundle/v4/164/357/14", "", "")
	stages := checkStream4(t, req, w.Body.Bytes())
	type zp struct {
		zoom, entries int
		part          byte
	}
	var got []zp
	for _, st := range stages {
		got = append(got, zp{st.stage.Req.TileZoom, len(st.entries), byte(st.stage.Part)})
	}
	if !slices.Equal(got, []zp{{13, 64, 3}, {14, 256, 3}, {14, 256, 4}, {14, 256, 2}}) {
		t.Fatalf("stages %v", got)
	}
	want := [][]string{
		{"water/1:", "transportation/1:class,name"},
		{"water/1:", "transportation/1:class,name"},
		{"building/1:"},
		{"housenumber/1:housenumber", "poi/1:class,name"},
	}
	for i, st := range stages {
		for j, coord := range st.stage.Req.Descendants() {
			e := st.entries[j]
			if coord.X%5 == 0 {
				if e != nil {
					t.Fatal("empty tile not empty in every part")
				}
				continue
			}
			if keys := entryKeys(t, e); !slices.Equal(keys, want[i]) {
				t.Fatalf("stage %d: %v, want %v", i, keys, want[i])
			}
		}
	}
	// 64 overview reads plus one pass of 256 for all three z14 parts.
	if calls.Load() != 64+256 {
		t.Fatalf("read the archive %d times", calls.Load())
	}
	// Cached: no further reads, identical bytes.
	again := streamRequest(s.Handler(), "/planet/bundle/v4/164/357/14", "", "")
	if !bytes.Equal(again.Body.Bytes(), w.Body.Bytes()) || calls.Load() != 64+256 {
		t.Fatal("cache reuse or deterministic bytes failed")
	}
}

func TestV4LowerZoomsAreOneStageWithoutBuildings(t *testing.T) {
	f := newFakeMartin()
	defer f.close()
	var calls atomic.Int64
	s := newV3Server(t, f, richSource(&calls))
	for z := 11; z <= 13; z++ {
		req := privacy.BundleRequest{AnchorX: 164, AnchorY: 357, TileZoom: z}
		w := streamRequest(s.Handler(), fmt.Sprintf("/planet/bundle/v4/164/357/%d", z), "", "")
		stages := checkStream4(t, req, w.Body.Bytes())
		if len(stages) != 1 || stages[0].stage.Part != 0 || stages[0].stage.Req.TileZoom != z || w.Body.Bytes()[16+3] != 1 {
			t.Fatalf("z%d stages %v", z, stages)
		}
		for j, coord := range req.Descendants() {
			if coord.X%5 == 0 {
				continue
			}
			keys := entryKeys(t, stages[0].entries[j])
			if !slices.Equal(keys, []string{"water/1:", "transportation/1:class,name", "housenumber/1:housenumber", "poi/1:class,name"}) {
				t.Fatalf("z%d: %v", z, keys)
			}
		}
	}
}

func TestV4RebuildsDeterministicallyWithoutCache(t *testing.T) {
	f := newFakeMartin()
	defer f.close()
	var calls atomic.Int64
	s := newV3Server(t, f, richSource(&calls))
	s.cache, _ = cache.New("", 0)
	first := streamRequest(s.Handler(), "/planet/bundle/v4/164/357/14", "", "")
	checkStream4(t, privacy.BundleRequest{AnchorX: 164, AnchorY: 357, TileZoom: 14}, first.Body.Bytes())
	if calls.Load() != 64+256 {
		t.Fatalf("a z14 part rebuilt the pass without a cache: %d reads", calls.Load())
	}
	// A second build, on another server, is the same representation.
	other := newV3Server(t, f, richSource(&calls))
	second := streamRequest(other.Handler(), "/planet/bundle/v4/164/357/14", "", "")
	if !bytes.Equal(first.Body.Bytes(), second.Body.Bytes()) || first.Header().Get("ETag") != second.Header().Get("ETag") {
		t.Fatal("rebuild is not byte-identical under the same ETag")
	}
}

func TestV4MalformedTileAbortsAndIsNotCached(t *testing.T) {
	f := newFakeMartin()
	defer f.close()
	s := newV3Server(t, f, storedFunc(func(_ context.Context, c privacy.TileCoord) ([]byte, bool, error) {
		if c.Z == 14 {
			// A poi layer holding a group: fine to copy, not to re-encode.
			return pbBytes(nil, 3, append(pbBytes(nil, 1, []byte("poi")), 0x0b)), false, nil
		}
		return nil, false, nil
	}))
	ts := httptest.NewServer(s.Handler())
	defer ts.Close()
	resp, err := http.Get(ts.URL + "/planet/bundle/v4/164/357/14")
	if err != nil {
		t.Fatal(err)
	}
	_, err = io.ReadAll(resp.Body)
	resp.Body.Close()
	if err == nil {
		t.Fatal("stream with malformed detail ended successfully")
	}
	req := privacy.BundleRequest{AnchorX: 164, AnchorY: 357, TileZoom: 14}
	for _, st := range scb4.Stages(req)[1:] {
		if _, ok := s.cache.Get(s.v4StageKey(st)); ok {
			t.Fatal("failed stage cached")
		}
	}
}

func TestV4EachStageFlushedBeforeTheNextIsRead(t *testing.T) {
	f := newFakeMartin()
	defer f.close()
	var flushed atomic.Int64
	s := newV3Server(t, f, storedFunc(func(_ context.Context, c privacy.TileCoord) ([]byte, bool, error) {
		if c.Z == 14 && flushed.Load() < 1 {
			return nil, false, errors.New("detail read before overview flush")
		}
		gz, err := gzipBytes(richTile())
		return gz, true, err
	}))
	w := &chunkRecorder{ResponseRecorder: httptest.NewRecorder(), onFlush: func(n int) { flushed.Store(int64(n)) }}
	s.Handler().ServeHTTP(w, httptest.NewRequest("GET", "/planet/bundle/v4/164/357/14", nil))
	req := privacy.BundleRequest{AnchorX: 164, AnchorY: 357, TileZoom: 14}
	stages := checkStream4(t, req, w.Body.Bytes())
	if len(w.chunks) != 4 {
		t.Fatalf("%d flushes, want header+z13 ground, z14 ground, buildings, labels", len(w.chunks))
	}
	// Each flush ends exactly on a frame boundary, in stage order.
	off := scb4.HeaderBytes
	for i, chunk := range w.chunks {
		start := off
		if i == 0 {
			start = 0
		}
		n := int(binary.BigEndian.Uint32(w.Body.Bytes()[off:]))
		off += scb4.FrameBytes + n
		if !bytes.Equal(chunk, w.Body.Bytes()[start:off]) {
			t.Fatalf("flush %d is not stage %v", i, stages[i].stage)
		}
	}
}

func TestV4RangesAndConditions(t *testing.T) {
	f := newFakeMartin()
	defer f.close()
	path := "/planet/bundle/v4/164/357/14"
	var calls atomic.Int64
	for _, cold := range []bool{false, true} {
		s := newV3Server(t, f, richSource(&calls))
		base := streamRequest(s.Handler(), path, "", "")
		body := bytes.Clone(base.Body.Bytes())
		etag := base.Header().Get("ETag")
		for _, tc := range []struct {
			span, ifRange string
			status        int
			start, end    int
		}{
			{"bytes=100-", etag, 206, 100, len(body)},
			{"bytes=20-59", etag, 206, 20, 60},
			{"bytes=-10", etag, 206, len(body) - 10, len(body)},
			{"bytes=20-59", `"old-dataset"`, 200, 0, len(body)},
			{"bytes=20-59", strings.Replace(etag, "slim"+mvt.SlimRevision, "slim0", 1), 200, 0, len(body)},
			{"bytes=20-59", "W/" + etag, 200, 0, len(body)},
			{"bytes=0-1,3-4", etag, 200, 0, len(body)},
			{"bytes=3-2", etag, 416, 0, 0},
		} {
			if cold {
				s = newV3Server(t, f, richSource(&calls))
			}
			w := streamRequest(s.Handler(), path, tc.span, tc.ifRange)
			if w.Code != tc.status {
				t.Fatalf("cold=%v %s %s got %d", cold, tc.span, tc.ifRange, w.Code)
			}
			if tc.status == 416 {
				continue
			}
			if !bytes.Equal(w.Body.Bytes(), body[tc.start:tc.end]) {
				t.Fatal("wrong range bytes")
			}
			if tc.status == 206 && w.Header().Get("Content-Range") != fmt.Sprintf("bytes %d-%d/%d", tc.start, tc.end-1, len(body)) {
				t.Fatal(w.Header())
			}
			if w.Header().Get("Content-Encoding") != "" || w.Header().Get("Accept-Ranges") != "bytes" || w.Header().Get("Content-Type") != scb4.MediaType {
				t.Fatal("range representation transformed")
			}
		}
		for _, tag := range []string{etag, "W/" + etag, "*"} {
			r := httptest.NewRequest("GET", path, nil)
			r.Header.Set("If-None-Match", tag)
			w := httptest.NewRecorder()
			s.Handler().ServeHTTP(w, r)
			if w.Code != 304 || w.Body.Len() != 0 {
				t.Fatal("conditional GET failed", w.Code)
			}
		}
		s.cfg.DatasetDigest = "changed"
		w := streamRequest(s.Handler(), path, "bytes=20-59", etag)
		if w.Code != 200 || w.Header().Get("ETag") == etag {
			t.Fatal("changed dataset range not replaced")
		}
	}
}

func TestV4FullySavedTransfer416(t *testing.T) {
	f := newFakeMartin()
	defer f.close()
	s := newV3Server(t, f, emptyStored)
	path := "/planet/bundle/v4/164/357/11"
	base := streamRequest(s.Handler(), path, "", "")
	etag := base.Header().Get("ETag")
	n := base.Body.Len()
	w := streamRequest(s.Handler(), path, fmt.Sprintf("bytes=%d-", n), etag)
	if w.Code != 416 || w.Header().Get("Content-Range") != fmt.Sprintf("bytes */%d", n) ||
		w.Header().Get("ETag") != etag || w.Header().Get("Cache-Control") != "no-store, no-transform" {
		t.Fatal("complete transfer not recognisable", w.Code, w.Header())
	}
}

func TestV4PrivacyAndCORS(t *testing.T) {
	f := newFakeMartin()
	defer f.close()
	var calls atomic.Int64
	s := newV3Server(t, f, richSource(&calls))
	for _, path := range []string{
		"/planet/bundle/v4/164/357/10", "/planet/bundle/v4/164/357/15",
		"/planet/bundle/v4/1024/357/11", "/planet/bundle/v4/-1/357/11",
		"/planet/bundle/v4/164/357/11?child=1", "/planet/bundle/v4/164/357/11?",
		"/planet/bundle/v4/164/357/14?part=ground",
	} {
		w := streamRequest(s.Handler(), path, "", "")
		if w.Code != 400 {
			t.Fatalf("%s: %d", path, w.Code)
		}
	}
	r := httptest.NewRequest("GET", "/planet/bundle/v4/164/357/11", strings.NewReader("child"))
	w := httptest.NewRecorder()
	s.Handler().ServeHTTP(w, r)
	if w.Code != 400 {
		t.Fatal("body accepted")
	}
	if calls.Load() != 0 || atomic.LoadInt64(&f.calls) != 0 {
		t.Fatal("invalid request reached source")
	}
	r = httptest.NewRequest("OPTIONS", "/planet/bundle/v4/164/357/11", nil)
	w = httptest.NewRecorder()
	s.Handler().ServeHTTP(w, r)
	if w.Code != 204 || !strings.Contains(w.Header().Get("Access-Control-Allow-Headers"), "If-Range") {
		t.Fatal("CORS range preflight")
	}
	w = streamRequest(s.Handler(), "/planet/bundle/v4/164/357/11", "", "")
	if !strings.Contains(w.Header().Get("Access-Control-Expose-Headers"), "Content-Range") {
		t.Fatal("range headers not exposed")
	}
	// The stage list is a function of the zoom alone: nothing a client sends
	// picks a part or an order.
	if w := streamRequest(s.Handler(), "/terrain/bundle/v4/164/357/11", "", ""); w.Code != 404 {
		t.Fatal("v4 exists for terrain", w.Code)
	}
}

func TestV4WithoutStoredSourceIs501(t *testing.T) {
	f := newFakeMartin()
	defer f.close()
	s := newV3Server(t, f, nil)
	if w := streamRequest(s.Handler(), "/planet/bundle/v4/164/357/11", "", ""); w.Code != http.StatusNotImplemented {
		t.Fatal(w.Code)
	}
	if w := streamRequest(s.Handler(), "/planet/bundle/v4/164/357/15", "", ""); w.Code != 400 {
		t.Fatal(w.Code)
	}
}

func TestV4CorruptStageCannotBecomeStream(t *testing.T) {
	f := newFakeMartin()
	defer f.close()
	s := newV3Server(t, f, emptyStored)
	req := privacy.BundleRequest{AnchorX: 164, AnchorY: 357, TileZoom: 11}
	// A flags-0 body is valid SCB1 but not a v4 payload.
	raw, err := scb1.Encode(req, make([]scb1.Entry, 4))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.cache.Put(s.v4StageKey(scb4.Stage{Req: req}), raw); err != nil {
		t.Fatal(err)
	}
	w := streamRequest(s.Handler(), "/planet/bundle/v4/164/357/11", "", "")
	if w.Code != 502 || w.Header().Get("Cache-Control") != "no-store" || w.Header().Get("ETag") != "" {
		t.Fatal("corrupt stage accepted", w.Code)
	}
}

func TestV4CacheSurvivesServerRestart(t *testing.T) {
	f := newFakeMartin()
	defer f.close()
	dir := t.TempDir()
	c, err := cache.New(dir, 8<<20)
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int64
	s := newV3Server(t, f, richSource(&calls))
	s.cache = c
	first := streamRequest(s.Handler(), "/planet/bundle/v4/164/357/14", "", "")
	c, err = cache.New(dir, 8<<20)
	if err != nil {
		t.Fatal(err)
	}
	restarted := newV3Server(t, f, storedFunc(func(context.Context, privacy.TileCoord) ([]byte, bool, error) {
		return nil, false, errors.New("source offline")
	}))
	restarted.cache = c
	got := streamRequest(restarted.Handler(), "/planet/bundle/v4/164/357/14", "bytes=100-", first.Header().Get("ETag"))
	if got.Code != 206 || !bytes.Equal(got.Body.Bytes(), first.Body.Bytes()[100:]) {
		t.Fatal("restart did not restore resumable representation", got.Code)
	}
}

// v1, v2 and v3 answer with the bytes, ETags and cache keys they had before
// v4 existed, whether or not v4 has been asked for the same anchor.
func TestOlderVersionsUnchangedByV4(t *testing.T) {
	f := newFakeMartin()
	defer f.close()
	var calls atomic.Int64
	for _, v4First := range []bool{false, true} {
		s := newV3Server(t, f, richSource(&calls))
		if v4First {
			for _, z := range []int{11, 14} {
				streamRequest(s.Handler(), fmt.Sprintf("/planet/bundle/v4/164/357/%d", z), "", "")
			}
		}
		// v3 over tiles with every layer kind: whole stored members at z11 and
		// z13, the untouched structure/labels split at z14.
		z14 := streamRequest(s.Handler(), "/planet/bundle/v3/164/357/14", "", "")
		stages := checkStream3(t, privacy.BundleRequest{AnchorX: 164, AnchorY: 357, TileZoom: 14}, z14.Body.Bytes())
		stored, _ := gzipBytes(richTile())
		structure, labels, err := mvt.Split(richTile())
		if err != nil {
			t.Fatal(err)
		}
		for i, coord := range stages[1].stage.Req.Descendants() {
			if coord.X%5 == 0 {
				continue
			}
			rs, _ := inflateStored(stages[1].entries[i], true)
			rl, _ := inflateStored(stages[2].entries[i], true)
			if !bytes.Equal(rs, structure) || !bytes.Equal(rl, labels) {
				t.Fatal("v3 z14 parts changed")
			}
		}
		for i, coord := range stages[0].stage.Req.Descendants() {
			if coord.X%5 != 0 && !bytes.Equal(stages[0].entries[i], stored) {
				t.Fatal("v3 overview entry is not the stored member")
			}
		}
		if want := `"v3-scb1gz-go1.26-r1:test-v1::10:164:357:14"`; z14.Header().Get("ETag") != want || z14.Header().Get("Content-Type") != scb3.MediaType {
			t.Fatalf("v3 ETag %s, want %s", z14.Header().Get("ETag"), want)
		}
		if got := s.v3StageKey(stages[1].stage); got != "v3-scb1gz-go1.26-r1:test-v1::10:164:357:14:1:stage" {
			t.Fatalf("v3 stage key %s", got)
		}
		if got := s.stageKey(stages[1].stage.Req); got != "v2-scb1-gzip-go1.26-r1:test-v1::10:164:357:14:stage" {
			t.Fatalf("v1/v2 stage key %s", got)
		}

		// The empty goldens, which predate v4.
		s = newV3Server(t, f, emptyStored)
		s.source = tileFunc(func(context.Context, privacy.TileCoord) ([]byte, error) { return nil, nil })
		if v4First {
			streamRequest(s.Handler(), "/planet/bundle/v4/164/357/11", "", "")
		}
		for _, tc := range []struct{ path, golden, mediaType, etag string }{
			{"/planet/bundle/v3/164/357/11", "scb3-z11-empty.scb3", scb3.MediaType, `"v3-scb1gz-go1.26-r1:test-v1::10:164:357:11"`},
			{"/planet/bundle/v3/164/357/14", "scb3-z14-empty.scb3", scb3.MediaType, `"v3-scb1gz-go1.26-r1:test-v1::10:164:357:14"`},
			{"/planet/bundle/v2/164/357/11", "scb2-z11-empty.scb2", scb2.MediaType, `"v2-scb1-gzip-go1.26-r1:test-v1::10:164:357:11"`},
		} {
			golden, err := os.ReadFile(filepath.Join("..", "..", "testdata", tc.golden))
			if err != nil {
				t.Fatal(err)
			}
			w := streamRequest(s.Handler(), tc.path, "", "")
			if !bytes.Equal(w.Body.Bytes(), golden) || w.Header().Get("Content-Type") != tc.mediaType || w.Header().Get("ETag") != tc.etag {
				t.Fatalf("%s changed: ETag %s", tc.path, w.Header().Get("ETag"))
			}
		}
		w := streamRequest(s.Handler(), "/planet/bundle/v1/164/357/11", "", "")
		if w.Code != 200 || w.Header().Get("ETag") != `"test-v1:10:164:357:11"` || w.Header().Get("Content-Type") != TileBundleMediaType {
			t.Fatalf("v1 changed: %d %s", w.Code, w.Header().Get("ETag"))
		}
	}
}
