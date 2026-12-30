package mvt

import "encoding/binary"

// Layer is one decoded layer, for tests and measurements. It is not on any
// serving path.
type Layer struct {
	Name     string
	Bytes    int // encoded size, including the tile's field header
	Keys     []string
	Values   [][]byte // each Value message as encoded
	Features []Feature
}

// Feature keeps the geometry as its encoded bytes, so two tiles can be
// compared without interpreting commands.
type Feature struct {
	ID       uint64
	HasID    bool
	Type     uint64
	Tags     []uint64
	Geometry []byte
}

// Tag is one property of a feature: its key and its encoded Value.
type Tag struct {
	Key   string
	Value []byte
}

// TagsOf resolves a feature's tag pairs, skipping any that point outside the
// layer's tables.
func (l Layer) TagsOf(f Feature) []Tag {
	var out []Tag
	for i := 0; i+1 < len(f.Tags); i += 2 {
		if f.Tags[i] < uint64(len(l.Keys)) && f.Tags[i+1] < uint64(len(l.Values)) {
			out = append(out, Tag{l.Keys[f.Tags[i]], l.Values[f.Tags[i+1]]})
		}
	}
	return out
}

// Inspect decodes every layer of a tile.
func Inspect(tile []byte) ([]Layer, error) {
	var (
		layers   []Layer
		firstErr error
	)
	err := walk(tile, func(f field, isLayer bool, name string) {
		if !isLayer || firstErr != nil {
			return
		}
		l := Layer{Name: name, Bytes: len(f.raw)}
		for rest := f.payload; len(rest) > 0; {
			lf, next, err := nextField(rest)
			if err != nil {
				firstErr = err
				return
			}
			rest = next
			switch lf.number {
			case layerKeyField:
				l.Keys = append(l.Keys, string(lf.payload))
			case layerValueField:
				l.Values = append(l.Values, lf.payload)
			case layerFeatureField:
				feature, err := inspectFeature(lf.payload)
				if err != nil {
					firstErr = err
					return
				}
				l.Features = append(l.Features, feature)
			}
		}
		layers = append(layers, l)
	})
	if err == nil {
		err = firstErr
	}
	return layers, err
}

func inspectFeature(b []byte) (Feature, error) {
	var out Feature
	for len(b) > 0 {
		f, rest, err := nextField(b)
		if err != nil {
			return Feature{}, err
		}
		b = rest
		var scalar uint64
		if f.wire == wireVarint {
			_, n := binary.Uvarint(f.raw)
			scalar, _ = binary.Uvarint(f.raw[n:])
		}
		switch f.number {
		case 1:
			out.ID, out.HasID = scalar, true
		case featureTagsField:
			if f.wire == wireVarint {
				out.Tags = append(out.Tags, scalar)
				continue
			}
			for p := f.payload; len(p) > 0; {
				v, n := binary.Uvarint(p)
				if n <= 0 {
					return Feature{}, ErrMalformed
				}
				out.Tags = append(out.Tags, v)
				p = p[n:]
			}
		case 3:
			out.Type = scalar
		case 4:
			out.Geometry = append(out.Geometry, f.payload...)
		}
	}
	return out, nil
}
