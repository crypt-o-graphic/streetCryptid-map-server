package httpapi

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"testing"

	"github.com/junephilip/streetcryptid-map-server/internal/mvt"
	"github.com/junephilip/streetcryptid-map-server/internal/privacy"
	"github.com/junephilip/streetcryptid-map-server/internal/replay"
	"github.com/junephilip/streetcryptid-map-server/internal/scb4"
)

// TestV4RealTiles checks slimming against real tiles and reports what v4 saves
// over v3, stage by stage. Like TestBuildCost it is skipped unless
// MAPAPI_COST_STREAMS names a directory holding z11.scb3, z12.scb3 and
// z14.scb3 saved from a server:
//
//	MAPAPI_COST_STREAMS=dir go test ./internal/httpapi -run TestV4RealTiles -v
func TestV4RealTiles(t *testing.T) {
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
	f := newFakeMartin()
	defer f.close()
	s := newV3Server(t, f, src)
	h := s.Handler()

	unlisted := map[string]bool{}
	for _, z := range []int{11, 12, 13, 14} {
		req := privacy.BundleRequest{AnchorX: 909, AnchorY: 403, TileZoom: z}
		path := fmt.Sprintf("/planet/bundle/%%s/909/403/%d", z)
		v3 := streamRequest(h, fmt.Sprintf(path, "v3"), "", "")
		v4 := streamRequest(h, fmt.Sprintf(path, "v4"), "", "")
		if v3.Code != 200 || v4.Code != 200 {
			t.Fatalf("z%d: v3 %d, v4 %d", z, v3.Code, v4.Code)
		}
		// v3 still answers with the stream the tiles were saved from, byte for
		// byte (z13 was not saved by itself).
		if saved, err := os.ReadFile(filepath.Join(dir, fmt.Sprintf("z%d.scb3", z))); err == nil {
			t.Logf("z%d: v3 rebuilt from the saved tiles is identical to the saved stream: %v", z, bytes.Equal(saved, v3.Body.Bytes()))
			if z < 14 && !bytes.Equal(saved, v3.Body.Bytes()) {
				t.Fatalf("z%d: v3 no longer reproduces the saved stream", z)
			}
		}
		// A second server builds the same v4 bytes under the same ETag.
		other := streamRequest(newV3Server(t, f, src).Handler(), fmt.Sprintf(path, "v4"), "", "")
		if !bytes.Equal(other.Body.Bytes(), v4.Body.Bytes()) || other.Header().Get("ETag") != v4.Header().Get("ETag") {
			t.Fatalf("z%d: two v4 builds differ", z)
		}
		stages := checkStream4(t, req, v4.Body.Bytes())

		// Every tile of every v4 stage against the stored tile it came from.
		for _, st := range stages {
			for i, coord := range st.stage.Req.Descendants() {
				raw, err := src.GetTileBytes(t.Context(), coord)
				if err != nil {
					t.Fatal(err)
				}
				var got []byte
				if st.entries[i] != nil {
					if got, err = inflateStored(st.entries[i], true); err != nil {
						t.Fatal(err)
					}
				}
				checkSlimmedPart(t, st.stage.Part, raw, got, unlisted)
			}
		}

		// Sizes, v3 beside v4, with the running total a client has received.
		t.Logf("z%d request: v3 %d bytes, v4 %d bytes (%.0f%%)", z, v3.Body.Len(), v4.Body.Len(),
			100*float64(v4.Body.Len())/float64(v3.Body.Len()))
		for _, version := range []struct {
			name   string
			stream []byte
		}{{"v3", v3.Body.Bytes()}, {"v4", v4.Body.Bytes()}} {
			off, total := 20, 20
			for off < len(version.stream) {
				n := int(binary.BigEndian.Uint32(version.stream[off:]))
				zoom, part := version.stream[off+4], version.stream[off+5]
				entries := scb1Entries(version.stream[off+40 : off+40+n])
				total += 40 + n
				t.Logf("  %s z%d part %d: %9d bytes (%6.2f MB), cumulative %6.2f MB; gzip bytes by layer: %s",
					version.name, zoom, part, n, float64(n)/1e6, float64(total)/1e6, layerShares(t, entries))
				off += 40 + n
			}
		}
	}
	names := make([]string, 0, len(unlisted))
	for name := range unlisted {
		names = append(names, name)
	}
	sort.Strings(names)
	t.Logf("layers seen that have no slimming rule (sent as stored): %v", names)
}

// checkSlimmedPart compares one v4 entry with the stored tile: the layers and
// features that must be there are there, in order, with the same type and
// geometry bytes, exactly the kept tags and no id; nothing else is.
func checkSlimmedPart(t *testing.T, part scb4.Part, stored, got []byte, unlisted map[string]bool) {
	t.Helper()
	before, err := mvt.Inspect(stored)
	if err != nil {
		t.Fatal(err)
	}
	after, err := mvt.Inspect(got)
	if err != nil {
		t.Fatal(err)
	}
	belongs := func(name string) bool {
		switch part {
		case scb4.PartGround:
			return name != mvt.BuildingLayer && !mvt.LabelLayers[name]
		case scb4.PartBuildings:
			return name == mvt.BuildingLayer
		case scb4.PartLabels:
			return mvt.LabelLayers[name]
		}
		return name != mvt.BuildingLayer
	}
	type wantFeature struct {
		f    mvt.Feature
		tags []mvt.Tag
	}
	type wantLayer struct {
		name     string
		features []wantFeature
		stored   bool
	}
	var want []wantLayer
	for _, l := range before {
		if mvt.SlimDroppedLayers[l.Name] || !belongs(l.Name) {
			continue
		}
		keep, listed := mvt.SlimLayerKeys[l.Name]
		if !listed {
			unlisted[l.Name] = true
		}
		wl := wantLayer{name: l.Name, stored: !listed}
		for _, f := range l.Features {
			var tags []mvt.Tag
			named := false
			for _, tag := range l.TagsOf(f) {
				if !listed || keep[tag.Key] || mvt.SlimNameKeys[tag.Key] {
					tags = append(tags, tag)
					named = named || mvt.SlimNameKeys[tag.Key]
				}
			}
			if mvt.SlimNamedOnlyLayers[l.Name] && !named {
				continue
			}
			wl.features = append(wl.features, wantFeature{f, tags})
		}
		if len(wl.features) > 0 || wl.stored {
			want = append(want, wl)
		}
	}
	// A full part is the ground layers followed by the label layers.
	if part == scb4.PartFull {
		slices.SortStableFunc(want, func(a, b wantLayer) int {
			return btoi(mvt.LabelLayers[a.name]) - btoi(mvt.LabelLayers[b.name])
		})
	}
	if len(after) != len(want) {
		t.Fatalf("part %v: %d layers, want %d", part, len(after), len(want))
	}
	for i, wl := range want {
		l := after[i]
		if l.Name != wl.name || len(l.Features) != len(wl.features) {
			t.Fatalf("part %v layer %d: %s with %d features, want %s with %d", part, i, l.Name, len(l.Features), wl.name, len(wl.features))
		}
		usedKeys, usedValues := map[string]bool{}, map[string]bool{}
		for j, wf := range wl.features {
			f := l.Features[j]
			if f.Type != wf.f.Type || !bytes.Equal(f.Geometry, wf.f.Geometry) {
				t.Fatalf("%s feature %d: type or geometry changed", l.Name, j)
			}
			// A listed layer loses its ids; a layer sent as stored keeps them.
			if wl.stored && (f.ID != wf.f.ID || f.HasID != wf.f.HasID) || !wl.stored && f.HasID {
				t.Fatalf("%s feature %d: id %d (present %v), stored %d (%v)", l.Name, j, f.ID, f.HasID, wf.f.ID, wf.f.HasID)
			}
			tags := l.TagsOf(f)
			if len(tags) != len(wf.tags) || len(f.Tags) != 2*len(tags) {
				t.Fatalf("%s feature %d: %d tags, want %d", l.Name, j, len(tags), len(wf.tags))
			}
			for k, tag := range tags {
				if tag.Key != wf.tags[k].Key || !bytes.Equal(tag.Value, wf.tags[k].Value) {
					t.Fatalf("%s feature %d: tag %s changed", l.Name, j, tag.Key)
				}
				usedKeys[tag.Key], usedValues[string(tag.Value)] = true, true
			}
		}
		if wl.stored {
			continue
		}
		if len(l.Keys) != len(usedKeys) || len(l.Values) != len(usedValues) {
			t.Fatalf("%s: tables hold %d keys and %d values, features use %d and %d", l.Name, len(l.Keys), len(l.Values), len(usedKeys), len(usedValues))
		}
		for _, k := range l.Keys {
			if !mvt.SlimNameKeys[k] && !mvt.SlimLayerKeys[l.Name][k] {
				t.Fatalf("%s kept key %s", l.Name, k)
			}
		}
	}
	// Deterministic: slimming the stored tile again gives these bytes.
	again, err := mvt.Slim(stored)
	if err != nil || !bytes.Equal(part.Of(again), got) {
		t.Fatal("slimming is not repeatable", err)
	}
}

func btoi(b bool) int {
	if b {
		return 1
	}
	return 0
}

// layerShares divides a stage's wire bytes among its layers, in proportion to
// each layer's share of its tile's raw bytes.
func layerShares(t *testing.T, entries [][]byte) string {
	t.Helper()
	share := map[string]float64{}
	for _, e := range entries {
		if e == nil {
			continue
		}
		raw, err := inflateStored(e, true)
		if err != nil {
			t.Fatal(err)
		}
		layers, err := mvt.Inspect(raw)
		if err != nil {
			t.Fatal(err)
		}
		for _, l := range layers {
			share[l.Name] += float64(len(e)) * float64(l.Bytes) / float64(len(raw))
		}
	}
	names := make([]string, 0, len(share))
	for name := range share {
		names = append(names, name)
	}
	sort.Slice(names, func(i, j int) bool { return share[names[i]] > share[names[j]] })
	var out []string
	for _, name := range names {
		out = append(out, fmt.Sprintf("%s %.2f MB", name, share[name]/1e6))
	}
	return strings.Join(out, ", ")
}
