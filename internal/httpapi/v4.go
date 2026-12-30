package httpapi

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"sync"

	"github.com/junephilip/streetcryptid-map-server/internal/mvt"
	"github.com/junephilip/streetcryptid-map-server/internal/privacy"
	"github.com/junephilip/streetcryptid-map-server/internal/scb1"
	"github.com/junephilip/streetcryptid-map-server/internal/scb4"
)

func (s *Server) handleBundleV4(w http.ResponseWriter, r *http.Request) {
	req, ok := s.bundleRequest(w, r)
	if !ok {
		return
	}
	if s.stored == nil {
		http.Error(w, "stored tile source unavailable", http.StatusNotImplemented)
		return
	}
	s.metrics.inc("mapapi_bundle_v4_total")
	stages := scb4.Stages(req)
	// One pass over a zoom's tiles builds every stage of that zoom; the build
	// goroutine keeps the ones it did not ask for here so they are not rebuilt
	// when the cache is off.
	spare := make(map[scb4.Stage][]byte)
	s.serveStream(w, r, req, streamSpec{
		key:       fmt.Sprintf("%s:%s:%s:10:%d:%d:%d", scb4.CodecVersion, url.PathEscape(s.cfg.DatasetVersion), s.cfg.DatasetDigest, req.AnchorX, req.AnchorY, req.TileZoom),
		mediaType: scb4.MediaType,
		header:    scb4.Header(req),
		stages:    len(stages),
		maxBytes:  scb4.MaxStreamBytes,
		frame: func(ctx context.Context, i int) ([][]byte, error) {
			payload, err := s.v4Stage(ctx, stages, i, spare)
			if err != nil {
				return nil, err
			}
			prefix, err := scb4.FramePrefix(stages[i], payload)
			if err != nil {
				return nil, err
			}
			return [][]byte{prefix, payload}, nil
		},
	})
}

func (s *Server) v4StageKey(st scb4.Stage) string {
	return fmt.Sprintf("%s:%s:%s:10:%d:%d:%d:%d:stage", scb4.CodecVersion, url.PathEscape(s.cfg.DatasetVersion), s.cfg.DatasetDigest, st.Req.AnchorX, st.Req.AnchorY, st.Req.TileZoom, st.Part)
}

// v4Stage returns stage i's SCB1 payload, from the cache or built. A build
// covers every stage of the list at the same zoom and caches them all; a rare
// double build when two requests race on different parts is acceptable because
// Put is idempotent for the deterministic bytes.
func (s *Server) v4Stage(ctx context.Context, stages []scb4.Stage, i int, spare map[scb4.Stage][]byte) ([]byte, error) {
	st := stages[i]
	if data, ok := spare[st]; ok {
		delete(spare, st)
		return data, nil
	}
	key := s.v4StageKey(st)
	var (
		siblings    []scb4.Stage
		siblingData [][]byte
	)
	data, err := s.cache.Do(key, func() ([]byte, error) {
		if data, ok, err := s.cachedStage(key); ok || err != nil {
			return data, err
		}
		var parts []scb4.Part
		own := 0
		for _, other := range stages {
			if other.Req != st.Req {
				continue
			}
			if other == st {
				own = len(parts)
			}
			parts = append(parts, other.Part)
		}
		built, err := s.buildSlimStages(ctx, st.Req, parts)
		if err != nil {
			return nil, err
		}
		if err := s.cache.Put(key, built[own]); err != nil {
			return nil, fmt.Errorf("persist bundle stage: %w", err)
		}
		for p, part := range parts {
			if p == own {
				continue
			}
			sibling := scb4.Stage{Req: st.Req, Part: part}
			if err := s.cache.Put(s.v4StageKey(sibling), built[p]); err != nil {
				s.log.Warn("persist sibling bundle stage failed", "err", err)
			}
			siblings, siblingData = append(siblings, sibling), append(siblingData, built[p])
		}
		return built[own], nil
	})
	if err == nil && spare != nil {
		for p, sibling := range siblings {
			spare[sibling] = siblingData[p]
		}
	}
	return data, err
}

// buildSlimStages makes one pass over the descendants, slims each tile, and
// returns one payload per requested part. All cover every descendant in the
// same order; a tile with no layers in a part is the empty sentinel there.
func (s *Server) buildSlimStages(ctx context.Context, req privacy.BundleRequest, parts []scb4.Part) ([][]byte, error) {
	tiles := req.Descendants()
	entries := make([][]scb1.Entry, len(parts))
	totals := make([]int, len(parts))
	for p := range parts {
		entries[p] = make([]scb1.Entry, len(tiles))
		totals[p] = scb1.HeaderBytes + req.EntryCount()*4
	}
	var mu sync.Mutex
	err := s.eachTile(ctx, tiles, func(ctx context.Context, i int, t privacy.TileCoord) error {
		stored, gzipped, err := s.stored.GetTileStored(ctx, t)
		if err != nil {
			return err
		}
		raw, err := inflateStored(stored, gzipped)
		if err != nil {
			return err
		}
		slim, err := mvt.Slim(raw)
		if err != nil {
			return fmt.Errorf("slim z%d tile: %w", t.Z, err)
		}
		members := make([][]byte, len(parts))
		for p, part := range parts {
			if layers := part.Of(slim); layers != nil {
				if members[p], err = gzipMember(layers); err != nil {
					return err
				}
			}
		}
		mu.Lock()
		defer mu.Unlock()
		for p, member := range members {
			if len(member) > scb4.MaxPayloadBytes-totals[p] {
				return scb1.ErrTooLarge
			}
			totals[p] += len(member)
			entries[p][i] = scb1.Entry{Bytes: member}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	out := make([][]byte, len(parts))
	for p := range parts {
		if out[p], err = scb1.EncodeFlags(req, scb1.FlagGzipEntries, entries[p]); err != nil {
			return nil, err
		}
		entries[p] = nil // the encoded copy replaces the members
	}
	return out, nil
}
