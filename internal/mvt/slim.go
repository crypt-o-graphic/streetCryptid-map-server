package mvt

import "encoding/binary"

// SlimRevision names the rules below. It is part of the v4 ETag and cache
// namespace (scb4.CodecVersion): bump it whenever a list here or the way a
// layer is re-encoded changes, so cached bundles and client resume journals
// are replaced instead of mixed.
const SlimRevision = "2"

// The rules follow what the app's decoder reads (ingest_layer and map_name in
// modules/iroh-location/rust/src/mvt.rs, and tiles/mvt-mapping.ts). A key or
// layer the app starts reading must be added here first.

// BuildingLayer is the one layer of the buildings part.
const BuildingLayer = "building"

// SlimDroppedLayers are never sent: the app draws nothing from them.
var SlimDroppedLayers = map[string]bool{"boundary": true, "water_name": true, "aerodrome_label": true}

// SlimNameKeys are kept in every slimmed layer.
var SlimNameKeys = map[string]bool{"name": true, "name:en": true, "name_en": true, "name:latin": true, "name_int": true}

// SlimLayerKeys lists the keys kept besides names, per layer. A layer that is
// neither here nor dropped is sent as stored.
var SlimLayerKeys = map[string]map[string]bool{
	"transportation":      {"class": true, "subclass": true},
	"transportation_name": {"class": true},
	"landcover":           {"class": true},
	"landuse":             {"class": true},
	"aeroway":             {"class": true},
	"place":               {"class": true, "rank": true},
	"poi":                 {"class": true, "subclass": true, "rank": true},
	"mountain_peak":       {"class": true, "rank": true, "ele": true, "ele_ft": true, "customary_ft": true},
	"housenumber":         {"housenumber": true},
	"building":            {},
	"water":               {},
	"waterway":            {},
	"park":                {},
}

// SlimNamedOnlyLayers drop every feature that carries no name key.
var SlimNamedOnlyLayers = map[string]bool{"poi": true}

// SlimDropsFeatureIDs: a feature of a listed layer is sent without its id,
// which the app's decoder skips. Revision 2 added this; ids were a tenth of
// the ground stages and a sixth of the labels stage after gzip.
const SlimDropsFeatureIDs = true

const (
	layerFeatureField = 2
	layerKeyField     = 3
	layerValueField   = 4
	featureIDField    = 1
	featureTagsField  = 2
)

// Parts is one tile slimmed and divided by layer. A part with no layers is nil.
type Parts struct {
	Ground    []byte // every layer except building and LabelLayers
	Buildings []byte // the building layer
	Labels    []byte // LabelLayers
}

// Full is the tile without buildings: the ground layers, then the labels.
func (p Parts) Full() []byte {
	if p.Ground == nil {
		return p.Labels
	}
	if p.Labels == nil {
		return p.Ground
	}
	return append(append(make([]byte, 0, len(p.Ground)+len(p.Labels)), p.Ground...), p.Labels...)
}

// Slim re-encodes a tile for the app: dropped layers are left out, the listed
// layers keep only the listed keys (their keys and values tables are pruned
// and renumbered in order of first use) and lose their feature ids, and
// nameless features of SlimNamedOnlyLayers are removed. Features keep their
// order, and every field of a feature other than its id and tags (type,
// geometry) is copied byte for byte. The output depends on the input alone. A layer left with no features
// is omitted. Any other top-level field goes to Ground, as in Split.
func Slim(tile []byte) (Parts, error) {
	var (
		p       Parts
		ground  int // layers in p.Ground, which may also hold other fields
		slimErr error
	)
	err := walk(tile, func(f field, isLayer bool, name string) {
		if slimErr != nil {
			return
		}
		if !isLayer {
			p.Ground = append(p.Ground, f.raw...)
			return
		}
		if SlimDroppedLayers[name] {
			return
		}
		dst, count := &p.Ground, &ground
		switch {
		case name == BuildingLayer:
			dst, count = &p.Buildings, new(int)
		case LabelLayers[name]:
			dst, count = &p.Labels, new(int)
		}
		keep, listed := SlimLayerKeys[name]
		if !listed {
			*dst = append(*dst, f.raw...)
			*count++
			return
		}
		body, err := slimLayer(f.payload, keep, SlimNamedOnlyLayers[name])
		if err != nil {
			slimErr = err
			return
		}
		if body != nil {
			*dst = appendBytes(*dst, tileLayersField, body)
			*count++
		}
	})
	if err == nil {
		err = slimErr
	}
	if err != nil {
		return Parts{}, err
	}
	if ground == 0 {
		p.Ground = nil
	}
	return p, nil
}

func appendBytes(b []byte, number uint64, payload []byte) []byte {
	b = binary.AppendUvarint(b, number<<3|wireBytes)
	b = binary.AppendUvarint(b, uint64(len(payload)))
	return append(b, payload...)
}

// slimLayer returns the re-encoded layer body, or nil when no feature is left.
// The new keys and values tables are written where the first old key or value
// stood; every other field keeps its place.
func slimLayer(layer []byte, keep map[string]bool, namedOnly bool) ([]byte, error) {
	var (
		keys   [][]byte
		values [][]byte
	)
	for rest := layer; len(rest) > 0; {
		f, next, err := nextField(rest)
		if err != nil {
			return nil, err
		}
		rest = next
		switch f.number {
		case layerFeatureField, layerKeyField, layerValueField:
			if f.wire != wireBytes {
				return nil, ErrMalformed
			}
		}
		switch f.number {
		case layerKeyField:
			keys = append(keys, f.payload)
		case layerValueField:
			values = append(values, f.payload)
		}
	}
	keptKey := make([]bool, len(keys))
	isName := make([]bool, len(keys))
	for i, k := range keys {
		isName[i] = SlimNameKeys[string(k)]
		keptKey[i] = isName[i] || keep[string(k)]
	}
	// Old index to new index plus one; zero is "not used yet".
	newKey := make([]uint32, len(keys))
	newValue := make([]uint32, len(values))
	var keyOrder, valueOrder []int

	out := make([]byte, 0, len(layer))
	tablesAt := -1 // offset in out where the tables go
	features := 0
	var (
		tags            []uint64
		packed, feature []byte
	)
	for rest := layer; len(rest) > 0; {
		f, next, err := nextField(rest)
		if err != nil {
			return nil, err
		}
		rest = next
		switch f.number {
		case layerKeyField, layerValueField:
			if tablesAt < 0 {
				tablesAt = len(out)
			}
			continue
		case layerFeatureField:
		default:
			out = append(out, f.raw...)
			continue
		}

		// One feature: gather its tags, keep the pairs whose key is kept.
		tags = tags[:0]
		for body := f.payload; len(body) > 0; {
			ff, n, err := nextField(body)
			if err != nil {
				return nil, err
			}
			body = n
			if ff.number != featureTagsField {
				continue
			}
			switch ff.wire {
			case wireBytes:
				for b := ff.payload; len(b) > 0; {
					v, m := binary.Uvarint(b)
					if m <= 0 {
						return nil, ErrMalformed
					}
					tags = append(tags, v)
					b = b[m:]
				}
			case wireVarint:
				_, m := binary.Uvarint(ff.raw)
				v, _ := binary.Uvarint(ff.raw[m:])
				tags = append(tags, v)
			default:
				return nil, ErrMalformed
			}
		}
		// A pair that points outside the tables carries nothing; a trailing
		// odd index has no value. Both are dropped.
		kept := func(i int) bool {
			return tags[i] < uint64(len(keys)) && tags[i+1] < uint64(len(values)) && keptKey[tags[i]]
		}
		if namedOnly {
			named := false
			for i := 0; i+1 < len(tags); i += 2 {
				named = named || (kept(i) && isName[tags[i]])
			}
			if !named {
				continue
			}
		}
		packed = packed[:0]
		for i := 0; i+1 < len(tags); i += 2 {
			if !kept(i) {
				continue
			}
			k, v := tags[i], tags[i+1]
			if newKey[k] == 0 {
				keyOrder = append(keyOrder, int(k))
				newKey[k] = uint32(len(keyOrder))
			}
			if newValue[v] == 0 {
				valueOrder = append(valueOrder, int(v))
				newValue[v] = uint32(len(valueOrder))
			}
			packed = binary.AppendUvarint(packed, uint64(newKey[k]-1))
			packed = binary.AppendUvarint(packed, uint64(newValue[v]-1))
		}
		feature = feature[:0]
		wroteTags := false
		for body := f.payload; len(body) > 0; {
			ff, n, _ := nextField(body)
			body = n
			if ff.number == featureIDField && SlimDropsFeatureIDs {
				continue
			}
			if ff.number != featureTagsField {
				feature = append(feature, ff.raw...)
				continue
			}
			if !wroteTags && len(packed) > 0 {
				feature = appendBytes(feature, featureTagsField, packed)
			}
			wroteTags = true
		}
		out = appendBytes(out, layerFeatureField, feature)
		features++
	}
	if features == 0 {
		return nil, nil
	}
	var table []byte
	for _, k := range keyOrder {
		table = appendBytes(table, layerKeyField, keys[k])
	}
	for _, v := range valueOrder {
		table = appendBytes(table, layerValueField, values[v])
	}
	if tablesAt < 0 || len(table) == 0 {
		return out, nil
	}
	joined := make([]byte, 0, len(out)+len(table))
	joined = append(joined, out[:tablesAt]...)
	joined = append(joined, table...)
	return append(joined, out[tablesAt:]...), nil
}
