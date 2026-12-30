// Package replay is a tile source for development: it serves the tiles found
// in SCB3 streams saved from a real server, so the real handlers can be
// measured and benchmarked on a machine that has no PMTiles archive. Only the
// fixture server and tests use it; the production binary does not import it.
package replay

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"

	"github.com/junephilip/streetcryptid-map-server/internal/privacy"
)

const (
	emptyEntry = 0xFFFFFFFF
	maxTile    = 16 << 20
)

// Anchor is a z10 tile some loaded stream covers.
type Anchor struct{ X, Y int }

type key struct {
	zoom int
	at   Anchor
}

// Source holds every tile of the loaded streams as one gzip member each, the
// way a gzip PMTiles archive stores them. A tile no stream covers is empty.
type Source struct {
	// AnyAnchor serves the tiles of the last stream loaded for a zoom under
	// every anchor asked for, so one saved anchor can stand in for many.
	AnyAnchor bool
	tiles     map[key][][]byte
	latest    map[int][][]byte // by zoom
}

// Load adds the stages of one SCB3 stream. A z14 stream gives z13 and z14 (its
// structure and labels parts are joined back into whole tiles); z11 to z13
// streams give their own zoom.
func (s *Source) Load(stream []byte) error {
	if len(stream) < 20 || string(stream[:4]) != "SCB3" {
		return errors.New("replay: not an SCB3 stream")
	}
	at := Anchor{int(binary.BigEndian.Uint32(stream[8:])), int(binary.BigEndian.Uint32(stream[12:]))}
	stages := int(binary.BigEndian.Uint32(stream[16:]))
	rest := stream[20:]
	parts := map[byte][][]byte{}
	if s.tiles == nil {
		s.tiles, s.latest = map[key][][]byte{}, map[int][][]byte{}
	}
	for range stages {
		if len(rest) < 40 {
			return errors.New("replay: truncated frame")
		}
		n := int(binary.BigEndian.Uint32(rest))
		zoom, part := int(rest[4]), rest[5]
		if n > len(rest)-40 {
			return errors.New("replay: truncated stage")
		}
		entries, err := scb1Entries(rest[40 : 40+n])
		if err != nil {
			return err
		}
		rest = rest[40+n:]
		if part == 0 {
			s.tiles[key{zoom, at}], s.latest[zoom] = entries, entries
			continue
		}
		parts[part] = entries
		if len(parts) < 2 {
			continue
		}
		if len(parts[1]) != len(parts[2]) {
			return errors.New("replay: structure and labels differ in length")
		}
		// A stored z14 tile is both parts' layers in one gzip member.
		full := make([][]byte, len(entries))
		for i := range full {
			var raw bytes.Buffer
			for _, p := range []byte{1, 2} {
				if parts[p][i] == nil {
					continue
				}
				zr, err := gzip.NewReader(bytes.NewReader(parts[p][i]))
				if err != nil {
					return err
				}
				if _, err := io.Copy(&raw, io.LimitReader(zr, maxTile+1)); err != nil {
					return err
				}
			}
			if raw.Len() == 0 {
				continue
			}
			if full[i], err = gzipMember(raw.Bytes()); err != nil {
				return err
			}
		}
		s.tiles[key{zoom, at}], s.latest[zoom] = full, full
	}
	return nil
}

// LoadDir loads every *.scb3 file of a directory, in name order, and returns
// a digest of what was loaded (for the dataset identity of a dev server).
func (s *Source) LoadDir(dir string) (digest string, err error) {
	names, err := filepath.Glob(filepath.Join(dir, "*.scb3"))
	if err != nil {
		return "", err
	}
	if len(names) == 0 {
		return "", fmt.Errorf("replay: no *.scb3 streams in %s", dir)
	}
	sort.Strings(names)
	sum := sha256.New()
	seen := map[[32]byte]bool{}
	for _, name := range names {
		stream, err := os.ReadFile(name)
		if err != nil {
			return "", err
		}
		// A directory may hold the same stream under two names (a symlink).
		id := sha256.Sum256(stream)
		if seen[id] {
			continue
		}
		seen[id] = true
		if err := s.Load(stream); err != nil {
			return "", fmt.Errorf("%s: %w", filepath.Base(name), err)
		}
		sum.Write(id[:])
	}
	return hex.EncodeToString(sum.Sum(nil)), nil
}

// Coverage lists what is loaded as "x/y/zoom", sorted.
func (s *Source) Coverage() []string {
	var out []string
	for k := range s.tiles {
		out = append(out, fmt.Sprintf("%d/%d/%d", k.at.X, k.at.Y, k.zoom))
	}
	sort.Strings(out)
	return out
}

func (s *Source) GetTileStored(_ context.Context, t privacy.TileCoord) ([]byte, bool, error) {
	shift := uint(t.Z - privacy.PrivacyAnchorZoom)
	if t.Z < privacy.PrivacyAnchorZoom || shift > 4 {
		return nil, false, nil
	}
	side := 1 << shift
	entries := s.tiles[key{t.Z, Anchor{t.X >> shift, t.Y >> shift}}]
	if s.AnyAnchor {
		entries = s.latest[t.Z]
	}
	i := (t.Y&(side-1))*side + t.X&(side-1)
	if i >= len(entries) || entries[i] == nil {
		return nil, false, nil
	}
	// A copy, as an archive read is: a caller owns what it is given.
	return append(make([]byte, 0, len(entries[i])), entries[i]...), true, nil
}

func (s *Source) GetTileBytes(ctx context.Context, t privacy.TileCoord) ([]byte, error) {
	stored, _, err := s.GetTileStored(ctx, t)
	if err != nil || stored == nil {
		return nil, err
	}
	zr, err := gzip.NewReader(bytes.NewReader(stored))
	if err != nil {
		return nil, err
	}
	defer zr.Close()
	raw, err := io.ReadAll(io.LimitReader(zr, maxTile+1))
	if err != nil {
		return nil, err
	}
	if len(raw) > maxTile {
		return nil, errors.New("replay: tile too large")
	}
	return raw, nil
}

func scb1Entries(payload []byte) ([][]byte, error) {
	if len(payload) < 20 || string(payload[:4]) != "SCB1" {
		return nil, errors.New("replay: stage is not SCB1")
	}
	count := int(binary.BigEndian.Uint32(payload[16:]))
	if count > 256 {
		return nil, errors.New("replay: too many entries")
	}
	body := payload[20:]
	entries := make([][]byte, count)
	for i := range entries {
		if len(body) < 4 {
			return nil, errors.New("replay: truncated entry")
		}
		size := binary.BigEndian.Uint32(body)
		body = body[4:]
		if size == emptyEntry {
			continue
		}
		if uint64(size) > uint64(len(body)) {
			return nil, errors.New("replay: truncated entry")
		}
		entries[i], body = body[:size], body[size:]
	}
	return entries, nil
}

func gzipMember(raw []byte) ([]byte, error) {
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := zw.Write(raw); err != nil {
		return nil, err
	}
	if err := zw.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}
