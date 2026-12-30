package replay

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/junephilip/streetcryptid-map-server/internal/privacy"
	"github.com/junephilip/streetcryptid-map-server/internal/scb1"
	"github.com/junephilip/streetcryptid-map-server/internal/scb3"
)

func layer(name string) []byte {
	l := append([]byte{0x0a, byte(len(name))}, name...)
	return append([]byte{0x1a, byte(len(l))}, l...)
}

// stream frames the given tiles (raw MVT, in descendant order) as a server
// would; a z14 request is the z13 overview and the two z14 parts.
func stream(t *testing.T, req privacy.BundleRequest, tiles map[scb3.Stage][][]byte) []byte {
	t.Helper()
	out := scb3.Header(req)
	for _, stage := range scb3.Stages(req) {
		entries := make([]scb1.Entry, stage.Req.EntryCount())
		for i, raw := range tiles[stage] {
			if raw != nil {
				member, err := gzipMember(raw)
				if err != nil {
					t.Fatal(err)
				}
				entries[i].Bytes = member
			}
		}
		payload, err := scb1.EncodeFlags(stage.Req, scb1.FlagGzipEntries, entries)
		if err != nil {
			t.Fatal(err)
		}
		frame, err := scb3.Frame(stage, payload)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, frame...)
	}
	return out
}

func TestReplayServesSavedTilesUnderTheirAnchor(t *testing.T) {
	z14, _ := privacy.ValidateBundle(909, 403, 14)
	z13 := z14
	z13.TileZoom = 13
	z11, _ := privacy.ValidateBundle(909, 403, 11)
	dir := t.TempDir()
	write := func(name string, b []byte) {
		if err := os.WriteFile(filepath.Join(dir, name), b, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	detail := stream(t, z14, map[scb3.Stage][][]byte{
		{Req: z13, Part: scb3.PartFull}:      {layer("water")},
		{Req: z14, Part: scb3.PartStructure}: {layer("building"), nil, layer("park")},
		{Req: z14, Part: scb3.PartLabels}:    {layer("poi"), layer("housenumber")},
	})
	write("a.scb3", detail)
	write("copy-of-a.scb3", detail)
	write("b.scb3", stream(t, z11, map[scb3.Stage][][]byte{{Req: z11}: {nil, layer("place")}}))
	write("notes.txt", []byte("ignored"))

	var s Source
	digest, err := s.LoadDir(dir)
	if err != nil || len(digest) != 64 {
		t.Fatal(digest, err)
	}
	if got := s.Coverage(); !slices.Equal(got, []string{"909/403/11", "909/403/13", "909/403/14"}) {
		t.Fatal(got)
	}
	ctx := context.Background()
	for _, tc := range []struct {
		at   privacy.TileCoord
		want []byte
	}{
		{z14.Descendants()[0], append(layer("building"), layer("poi")...)},
		{z14.Descendants()[1], layer("housenumber")},
		{z14.Descendants()[2], layer("park")},
		{z14.Descendants()[3], nil},
		{z13.Descendants()[0], layer("water")},
		{z11.Descendants()[1], layer("place")},
		{privacy.TileCoord{Z: 12, X: 909 << 2, Y: 403 << 2}, nil}, // zoom not saved
		{privacy.TileCoord{Z: 14, X: 910 << 4, Y: 403 << 4}, nil}, // another anchor
	} {
		raw, err := s.GetTileBytes(ctx, tc.at)
		if err != nil || !bytes.Equal(raw, tc.want) {
			t.Fatalf("%+v: %x %v", tc.at, raw, err)
		}
		stored, gzipped, err := s.GetTileStored(ctx, tc.at)
		if err != nil || (stored != nil) != (tc.want != nil) || gzipped != (tc.want != nil) {
			t.Fatalf("%+v stored: %v %v", tc.at, gzipped, err)
		}
	}
	// AnyAnchor replays a zoom's tiles wherever they are asked for.
	s.AnyAnchor = true
	raw, err := s.GetTileBytes(ctx, privacy.TileCoord{Z: 14, X: 100<<4 + 2, Y: 400 << 4})
	if err != nil || !bytes.Equal(raw, layer("park")) {
		t.Fatal(raw, err)
	}

	same := Source{}
	again, err := same.LoadDir(dir)
	if err != nil || again != digest {
		t.Fatal("digest is not stable")
	}
}

func TestReplayRejectsOtherInput(t *testing.T) {
	z11, _ := privacy.ValidateBundle(909, 403, 11)
	good := stream(t, z11, map[scb3.Stage][][]byte{{Req: z11}: {layer("place")}})
	v4 := bytes.Clone(good)
	v4[3] = '4'
	for name, in := range map[string][]byte{
		"empty":           nil,
		"another format":  v4,
		"truncated frame": good[:30],
		"truncated stage": good[:len(good)-1],
	} {
		var s Source
		if err := s.Load(in); err == nil {
			t.Fatalf("%s accepted", name)
		}
	}
	if _, err := new(Source).LoadDir(t.TempDir()); err == nil {
		t.Fatal("empty directory accepted")
	}
}
