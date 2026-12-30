package mvt

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// str is an encoded Value holding a string; num one holding a uint64.
func str(s string) []byte { return appendBytesField(nil, 1, []byte(s)) }
func num(n uint64) []byte { return binary.AppendUvarint([]byte{5 << 3}, n) }

type testFeature struct {
	id   uint64
	tags map[string][]byte // insertion order does not matter: see order
	keys []string          // the order the tags are written in
	geom []byte
	noID bool
}

// noID is a feature as a slimmed layer holds it: type and geometry alone.
func noID(geom []byte) testFeature { return testFeature{geom: geom, noID: true} }

func feat(id uint64, geom []byte, pairs ...any) testFeature {
	f := testFeature{id: id, geom: geom, tags: map[string][]byte{}}
	for i := 0; i < len(pairs); i += 2 {
		k := pairs[i].(string)
		f.keys = append(f.keys, k)
		f.tags[k] = pairs[i+1].([]byte)
	}
	return f
}

// fullLayer encodes a layer the way the bake does: version, name, features,
// keys, values, extent. Keys and values are deduplicated in order of first use.
func fullLayer(name string, features ...testFeature) []byte {
	var keys []string
	var values [][]byte
	var l []byte
	l = binary.AppendUvarint(l, 15<<3|wireVarint)
	l = binary.AppendUvarint(l, 2)
	l = appendBytesField(l, layerNameField, []byte(name))
	for _, f := range features {
		var tags []byte
		for _, k := range f.keys {
			ki := slices.Index(keys, k)
			if ki < 0 {
				ki, keys = len(keys), append(keys, k)
			}
			vi := slices.IndexFunc(values, func(v []byte) bool { return bytes.Equal(v, f.tags[k]) })
			if vi < 0 {
				vi, values = len(values), append(values, f.tags[k])
			}
			tags = binary.AppendUvarint(tags, uint64(ki))
			tags = binary.AppendUvarint(tags, uint64(vi))
		}
		var body []byte
		if !f.noID {
			body = binary.AppendUvarint(body, 1<<3|wireVarint)
			body = binary.AppendUvarint(body, f.id)
		}
		if len(tags) > 0 {
			body = appendBytesField(body, featureTagsField, tags)
		}
		body = append(body, 0x18, 0x01)
		body = appendBytesField(body, 4, f.geom)
		l = appendBytesField(l, layerFeatureField, body)
	}
	for _, k := range keys {
		l = appendBytesField(l, layerKeyField, []byte(k))
	}
	for _, v := range values {
		l = appendBytesField(l, layerValueField, v)
	}
	l = binary.AppendUvarint(l, 5<<3|wireVarint)
	l = binary.AppendUvarint(l, 4096)
	return appendBytesField(nil, tileLayersField, l)
}

var (
	g1 = []byte{9, 50, 34}
	g2 = []byte{9, 2, 4, 10, 6, 8}
	g3 = []byte{9, 100, 200, 18, 1, 2, 3, 4, 15}
)

func sampleTile() []byte {
	var t []byte
	t = append(t, fullLayer("water", feat(1, g3, "class", str("lake"), "intermittent", num(0)))...)
	t = append(t, fullLayer("boundary", feat(2, g2, "admin_level", num(4)))...)
	t = append(t, fullLayer("transportation",
		feat(3, g2, "class", str("primary"), "oneway", num(1), "surface", str("paved"), "name", str("Main St")),
		feat(4, g2, "class", str("rail"), "subclass", str("subway"), "brunnel", str("tunnel"), "layer", num(3)),
		feat(5, g1, "surface", str("paved")),
	)...)
	t = append(t, fullLayer("building", feat(6, g3, "render_height", num(12), "colour", str("#fff")))...)
	t = append(t, fullLayer("water_name", feat(7, g1, "name", str("Bay")))...)
	t = append(t, fullLayer("place", feat(8, g1, "name", str("京都"), "name:en", str("Kyoto"), "name:de", str("Kyoto"), "class", str("city"), "rank", num(2), "iso_a2", str("JP")))...)
	t = append(t, fullLayer("housenumber", feat(9, g1, "housenumber", str("12"), "street", str("Main St")))...)
	t = append(t, fullLayer("poi",
		feat(10, g1, "class", str("cafe"), "subclass", str("cafe"), "rank", num(7), "level", num(1), "agg_stop", num(0)),
		feat(11, g1, "name", str("Blue Bottle"), "name:ja", str("ブルーボトル"), "class", str("cafe"), "subclass", str("cafe"), "rank", num(9), "level", num(1)),
		feat(12, g1, "name:latin", str("Kissa"), "class", str("bar"), "indoor", num(1)),
		feat(13, g1, "name:ja", str("名無し"), "class", str("shop")),
	)...)
	t = append(t, fullLayer("aerodrome_label", feat(14, g1, "name", str("HND"), "iata", str("HND")))...)
	t = append(t, fullLayer("transit", feat(15, g2, "route", str("bus"), "ref", str("7")))...)
	return t
}

func layerNamed(t *testing.T, tile []byte, name string) Layer {
	t.Helper()
	layers, err := Inspect(tile)
	if err != nil {
		t.Fatal(err)
	}
	for _, l := range layers {
		if l.Name == name {
			return l
		}
	}
	t.Fatalf("no layer %s", name)
	return Layer{}
}

func TestSlimKeepsListedKeysAndGeometry(t *testing.T) {
	in := sampleTile()
	p, err := Slim(in)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		part []byte
		want []string
	}{
		{p.Ground, []string{"water", "transportation", "place", "transit"}},
		{p.Buildings, []string{"building"}},
		{p.Labels, []string{"housenumber", "poi"}},
		{p.Full(), []string{"water", "transportation", "place", "transit", "housenumber", "poi"}},
	} {
		got, err := LayerNames(tc.part)
		if err != nil || !slices.Equal(got, tc.want) {
			t.Fatalf("layers %v %v, want %v", got, err, tc.want)
		}
	}
	all := append(append(bytes.Clone(p.Ground), p.Buildings...), p.Labels...)
	type want struct {
		id   uint64 // in the stored tile; never sent
		geom []byte
		tags []Tag
	}
	for name, features := range map[string][]want{
		"water": {{1, g3, nil}},
		"transportation": {
			{3, g2, []Tag{{"class", str("primary")}, {"name", str("Main St")}}},
			{4, g2, []Tag{{"class", str("rail")}, {"subclass", str("subway")}}},
			{5, g1, nil},
		},
		"building":    {{6, g3, nil}},
		"place":       {{8, g1, []Tag{{"name", str("京都")}, {"name:en", str("Kyoto")}, {"class", str("city")}, {"rank", num(2)}}}},
		"housenumber": {{9, g1, []Tag{{"housenumber", str("12")}}}},
		"poi": {
			{11, g1, []Tag{{"name", str("Blue Bottle")}, {"class", str("cafe")}, {"subclass", str("cafe")}, {"rank", num(9)}}},
			{12, g1, []Tag{{"name:latin", str("Kissa")}, {"class", str("bar")}}},
		},
	} {
		l := layerNamed(t, all, name)
		if len(l.Features) != len(features) {
			t.Fatalf("%s: %d features, want %d", name, len(l.Features), len(features))
		}
		used := map[string]bool{}
		for i, w := range features {
			f := l.Features[i]
			if f.HasID || f.Type != 1 || !bytes.Equal(f.Geometry, w.geom) {
				t.Fatalf("%s feature %d changed: %+v", name, i, f)
			}
			got := l.TagsOf(f)
			if len(got) != len(w.tags) || len(f.Tags) != 2*len(w.tags) {
				t.Fatalf("%s feature %d tags %v", name, i, got)
			}
			for j, tag := range got {
				if tag.Key != w.tags[j].Key || !bytes.Equal(tag.Value, w.tags[j].Value) {
					t.Fatalf("%s feature %d tag %d: %s", name, i, j, tag.Key)
				}
				used[tag.Key] = true
			}
		}
		// The tables hold exactly what a kept feature refers to.
		if len(l.Keys) != len(used) {
			t.Fatalf("%s keys %v", name, l.Keys)
		}
		values := map[string]bool{}
		for _, f := range l.Features {
			for _, tag := range l.TagsOf(f) {
				values[string(tag.Value)] = true
			}
		}
		if len(l.Values) != len(values) {
			t.Fatalf("%s has %d values, %d used", name, len(l.Values), len(values))
		}
	}
	// A layer without rules is the stored bytes.
	if stored := fullLayer("transit", feat(15, g2, "route", str("bus"), "ref", str("7"))); !bytes.HasSuffix(p.Ground, stored) {
		t.Fatal("unlisted layer was re-encoded")
	}
	// Version and extent survive, in place around the features and tables.
	water := fullLayer("water", noID(g3))
	if !bytes.HasPrefix(p.Ground, water) {
		t.Fatalf("water layer %x, want %x", p.Ground[:len(water)], water)
	}
}

func TestSlimIsDeterministicAndIdempotent(t *testing.T) {
	in := sampleTile()
	a, err := Slim(in)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := Slim(bytes.Clone(in))
	if !bytes.Equal(a.Ground, b.Ground) || !bytes.Equal(a.Buildings, b.Buildings) || !bytes.Equal(a.Labels, b.Labels) {
		t.Fatal("two runs differ")
	}
	all := append(append(bytes.Clone(a.Ground), a.Buildings...), a.Labels...)
	again, err := Slim(all)
	if err != nil || !bytes.Equal(again.Ground, a.Ground) || !bytes.Equal(again.Buildings, a.Buildings) || !bytes.Equal(again.Labels, a.Labels) {
		t.Fatal("slimming a slimmed tile changed it", err)
	}
	if !bytes.Equal(in, sampleTile()) {
		t.Fatal("input was modified")
	}
}

func TestSlimEmptyParts(t *testing.T) {
	for _, empty := range [][]byte{nil, {}} {
		p, err := Slim(empty)
		if err != nil || p.Ground != nil || p.Buildings != nil || p.Labels != nil || p.Full() != nil {
			t.Fatal("empty tile", err)
		}
	}
	// Only dropped layers, and a poi layer with no named feature, leave nothing.
	in := append(fullLayer("boundary", feat(1, g1)), fullLayer("poi", feat(2, g1, "class", str("cafe")))...)
	p, err := Slim(in)
	if err != nil || p.Ground != nil || p.Buildings != nil || p.Labels != nil {
		t.Fatalf("got %x %x %x %v", p.Ground, p.Buildings, p.Labels, err)
	}
	// A non-layer field alone does not make a ground tile, but is kept with one.
	unknown := appendBytesField(nil, 9, []byte("x"))
	p, err = Slim(append(bytes.Clone(unknown), tile("building")...))
	if err != nil || p.Ground != nil || p.Buildings == nil {
		t.Fatal("unknown field alone", err)
	}
	p, err = Slim(append(bytes.Clone(unknown), fullLayer("boundary", feat(1, g1))...))
	if err != nil || p.Ground != nil {
		t.Fatal("unknown field beside a dropped layer", err)
	}
	p, err = Slim(append(bytes.Clone(unknown), tile("park")...))
	if err != nil || !bytes.HasPrefix(p.Ground, unknown) {
		t.Fatal("unknown field dropped", err)
	}
}

func TestSlimOddTables(t *testing.T) {
	// Tags pointing outside the tables, a trailing odd index, tags written
	// unpacked and in two fields, and tables written before the features.
	var l []byte
	l = appendBytesField(l, layerNameField, []byte("poi"))
	l = appendBytesField(l, layerKeyField, []byte("junk"))
	l = appendBytesField(l, layerKeyField, []byte("name"))
	l = appendBytesField(l, layerValueField, str("x"))
	l = appendBytesField(l, layerValueField, str("Cafe"))
	feature := []byte{0x10, 1, 0x10, 1} // unpacked: name = Cafe
	feature = appendBytesField(feature, featureTagsField, []byte{0, 0, 9, 0, 1, 9, 1})
	feature = appendBytesField(feature, 4, g1)
	l = appendBytesField(l, layerFeatureField, feature)
	p, err := Slim(appendBytesField(nil, tileLayersField, l))
	if err != nil {
		t.Fatal(err)
	}
	got := layerNamed(t, p.Labels, "poi")
	if !slices.Equal(got.Keys, []string{"name"}) || len(got.Values) != 1 || len(got.Features) != 1 ||
		!slices.Equal(got.Features[0].Tags, []uint64{0, 0}) || !bytes.Equal(got.Features[0].Geometry, g1) {
		t.Fatalf("%+v", got)
	}
}

func TestSlimDropsFeatureIDs(t *testing.T) {
	// An id is dropped wherever it stands in the feature and however often;
	// what is left is the stored bytes in the stored order.
	var l []byte
	l = appendBytesField(l, layerNameField, []byte("building"))
	feature := append([]byte{0x18, 0x03, 0x08, 0x07}, appendBytesField(nil, 4, g3)...)
	feature = append(feature, 0x08, 0xff, 0x01)
	l = appendBytesField(l, layerFeatureField, feature)
	p, err := Slim(appendBytesField(nil, tileLayersField, l))
	if err != nil {
		t.Fatal(err)
	}
	want := appendBytesField(nil, layerNameField, []byte("building"))
	want = appendBytesField(want, layerFeatureField, append([]byte{0x18, 0x03}, appendBytesField(nil, 4, g3)...))
	if !bytes.Equal(p.Buildings, appendBytesField(nil, tileLayersField, want)) {
		t.Fatalf("got %x", p.Buildings)
	}
}

func TestSlimRejectsMalformed(t *testing.T) {
	bad := func(inner ...byte) []byte {
		l := appendBytesField(nil, layerNameField, []byte("poi"))
		return appendBytesField(nil, tileLayersField, append(l, inner...))
	}
	for name, in := range map[string][]byte{
		"truncated tile":     sampleTile()[:40],
		"group in layer":     bad(0x0b),
		"feature not bytes":  bad(0x10, 0x01),
		"key not bytes":      bad(0x18, 0x01),
		"value not bytes":    bad(0x20, 0x01),
		"group in feature":   bad(0x12, 0x01, 0x0b),
		"tags fixed32":       bad(0x12, 0x05, 0x15, 1, 2, 3, 4),
		"truncated tag list": bad(0x12, 0x03, 0x12, 0x01, 0x80),
	} {
		t.Run(name, func(t *testing.T) {
			p, err := Slim(in)
			if !errors.Is(err, ErrMalformed) || p.Ground != nil || p.Buildings != nil || p.Labels != nil {
				t.Fatalf("got %v", err)
			}
		})
	}
	if _, err := Slim(make([]byte, MaxTileBytes+1)); !errors.Is(err, ErrTooLarge) {
		t.Fatal("size bound ignored", err)
	}
}

// The lists are the contract with the app's decoder; a change must come with a
// new SlimRevision. This pins both together.
func TestSlimRulesRevision(t *testing.T) {
	var rules []string
	set := func(prefix string, m map[string]bool) {
		for k := range m {
			rules = append(rules, prefix+k)
		}
	}
	set("drop ", SlimDroppedLayers)
	set("name ", SlimNameKeys)
	set("named-only ", SlimNamedOnlyLayers)
	set("label ", LabelLayers)
	set("feature ", map[string]bool{"id dropped": SlimDropsFeatureIDs})
	for layer, keys := range SlimLayerKeys {
		rules = append(rules, "layer "+layer)
		set("key "+layer+" ", keys)
	}
	slices.Sort(rules)
	digest := sha256.Sum256([]byte(strings.Join(rules, "\n")))
	const want = "533b6f7c61fefca1"
	if got := hex.EncodeToString(digest[:8]); SlimRevision != "2" || got != want {
		t.Fatalf("slimming rules changed (digest %s): bump SlimRevision and update this test", got)
	}
}

// The sample is the cross-language contract for slimming: the app's decoder
// must read the same features from the parts as from the input, for every key
// it reads. It holds raw tiles, so it does not depend on a compressor.
func TestSlimGoldenSample(t *testing.T) {
	in := sampleTile()
	p, err := Slim(in)
	if err != nil {
		t.Fatal(err)
	}
	fixture := struct {
		Revision  string `json:"slim_revision"`
		Tile      string `json:"tile_hex"`
		Ground    string `json:"ground_hex"`
		Buildings string `json:"buildings_hex"`
		Labels    string `json:"labels_hex"`
		Full      string `json:"full_hex"`
	}{SlimRevision, hex.EncodeToString(in), hex.EncodeToString(p.Ground), hex.EncodeToString(p.Buildings), hex.EncodeToString(p.Labels), hex.EncodeToString(p.Full())}
	want, err := json.MarshalIndent(fixture, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	want = append(want, '\n')
	path := filepath.Join("..", "..", "testdata", "mvt-slim-sample.json")
	if os.Getenv("UPDATE_SCB4_FIXTURE") == "1" {
		if err := os.WriteFile(path, want, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	got, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("slimming sample changed (%v): bump SlimRevision", err)
	}
}
