// Package scb4 frames SCB1 stages of slimmed tiles, ground first.
//
// The framing is SCB3's with another magic and version. What differs is what a
// stage carries: every tile is re-encoded by mvt.Slim, buildings are left out
// below z14, and a z14 request sends the ground of z13 and of z14 before the
// buildings and the labels. The stage list depends only on the requested
// zoom, so a stream reveals nothing beyond the z10 anchor.
package scb4

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"

	"github.com/junephilip/streetcryptid-map-server/internal/mvt"
	"github.com/junephilip/streetcryptid-map-server/internal/privacy"
	"github.com/junephilip/streetcryptid-map-server/internal/scb1"
)

const (
	MediaType = "application/vnd.streetcryptid.tile-stream4"
	// CodecVersion is part of the strong ETag and the persistent namespace.
	// Bump r when encoding or the compressor changes; the suffix follows
	// mvt.SlimRevision, so a change to the slimming rules replaces every cached
	// stream and every client's resume journal.
	CodecVersion    = "v4-scb1gz-go1.26-r1-slim" + mvt.SlimRevision
	HeaderBytes     = 20
	FrameBytes      = 40
	MaxPayloadBytes = scb1.MaxDecompressedBytes
	MaxStages       = 4
	MaxStreamBytes  = MaxStages*(MaxPayloadBytes+FrameBytes) + HeaderBytes
)

// Part selects which layers of a slimmed tile a stage's entries carry. The
// codes share SCB3's numbering; 1 (structure) is not used here.
type Part uint8

const (
	PartFull      Part = 0 // every kept layer except building
	PartLabels    Part = 2 // only layers in mvt.LabelLayers
	PartGround    Part = 3 // every kept layer except building and the labels
	PartBuildings Part = 4 // only the building layer
)

func (p Part) valid() bool {
	return p == PartFull || p == PartLabels || p == PartGround || p == PartBuildings
}

func (p Part) String() string {
	switch p {
	case PartFull:
		return "full"
	case PartLabels:
		return "labels"
	case PartGround:
		return "ground"
	case PartBuildings:
		return "buildings"
	}
	return fmt.Sprintf("part(%d)", uint8(p))
}

// Of returns the bytes of one slimmed tile that belong to the part, nil when
// it has none.
func (p Part) Of(tile mvt.Parts) []byte {
	switch p {
	case PartFull:
		return tile.Full()
	case PartLabels:
		return tile.Labels
	case PartGround:
		return tile.Ground
	case PartBuildings:
		return tile.Buildings
	}
	return nil
}

// Stage is one framed SCB1 body: the descendants of Req at Req.TileZoom,
// restricted to Part's layers.
type Stage struct {
	Req  privacy.BundleRequest
	Part Part
}

// Stages returns the fixed stage list for a requested zoom: one full stage
// for z11-13; for z14 the z13 ground, then the z14 ground, buildings and
// labels.
func Stages(req privacy.BundleRequest) []Stage {
	if req.TileZoom == privacy.MaxBundleZoom {
		overview := req
		overview.TileZoom = privacy.MaxBundleZoom - 1
		return []Stage{{overview, PartGround}, {req, PartGround}, {req, PartBuildings}, {req, PartLabels}}
	}
	return []Stage{{req, PartFull}}
}

func Header(req privacy.BundleRequest) []byte {
	h := make([]byte, HeaderBytes)
	copy(h, "SCB4")
	h[4], h[5], h[6] = 4, privacy.PrivacyAnchorZoom, byte(req.TileZoom)
	binary.BigEndian.PutUint32(h[8:], uint32(req.AnchorX))
	binary.BigEndian.PutUint32(h[12:], uint32(req.AnchorY))
	binary.BigEndian.PutUint32(h[16:], uint32(len(Stages(req))))
	return h
}

// Frame validates the stage payload before framing it, so a malformed cached
// stage can never be promoted into a complete stream.
func Frame(stage Stage, payload []byte) ([]byte, error) {
	prefix, err := FramePrefix(stage, payload)
	if err != nil {
		return nil, err
	}
	return append(prefix, payload...), nil
}

// FramePrefix validates the stage payload like Frame and returns only the
// frame's 40-byte prefix; the frame is the prefix followed by the payload.
func FramePrefix(stage Stage, payload []byte) ([]byte, error) {
	if !stage.Part.valid() {
		return nil, fmt.Errorf("scb4: invalid part %d", stage.Part)
	}
	if len(payload) > MaxPayloadBytes {
		return nil, fmt.Errorf("scb4: stage payload too large")
	}
	if err := scb1.ValidateFlags(stage.Req, payload, scb1.FlagGzipEntries); err != nil {
		return nil, err
	}
	hash := sha256.Sum256(payload)
	prefix := make([]byte, FrameBytes)
	binary.BigEndian.PutUint32(prefix, uint32(len(payload)))
	prefix[4] = byte(stage.Req.TileZoom)
	prefix[5] = byte(stage.Part)
	copy(prefix[8:], hash[:])
	return prefix, nil
}
