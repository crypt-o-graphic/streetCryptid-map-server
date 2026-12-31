// Command fixture-server runs the production API against a tiny, empty PMTiles
// archive for local cross-language conformance. It never accepts a public bind.
//
// With -replay it serves real tiles instead, read from SCB3 streams saved from
// a server, so the v3 and v4 handlers can be benchmarked locally without the
// planet archive. This command is not part of the production image.
package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/junephilip/streetcryptid-map-server/internal/cache"
	"github.com/junephilip/streetcryptid-map-server/internal/httpapi"
	"github.com/junephilip/streetcryptid-map-server/internal/martin"
	"github.com/junephilip/streetcryptid-map-server/internal/pmtiles"
	"github.com/junephilip/streetcryptid-map-server/internal/replay"
)

func main() {
	listen := flag.String("listen", "127.0.0.1:8089", "loopback address")
	cacheDir := flag.String("cache-dir", "", "optional persistent fixture cache directory")
	terrain := flag.String("terrain", "", "optional terrain.pmtiles (a bake_terrain.py output) to serve at /terrain")
	replayDir := flag.String("replay", "", "development only: serve the tiles of the saved SCB3 streams (*.scb3) in this directory instead of the empty archive")
	write := flag.String("write", "", "write the empty archive to this file, for `tiles import`, and exit")
	flag.Parse()
	if *write != "" {
		archive, err := emptyArchive()
		if err == nil {
			err = os.WriteFile(*write, archive, 0o644)
		}
		if err != nil {
			slog.Error("fixture archive not written", "err", err)
			os.Exit(1)
		}
		return
	}
	terrainPath, replayPath = *terrain, *replayDir
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, *listen, *cacheDir); err != nil {
		slog.Error("fixture server failed", "err", err)
		os.Exit(1)
	}
}

// terrainPath is the optional -terrain archive and replayPath the optional
// -replay directory; both are set once from the flags.
var terrainPath, replayPath string

func loopbackAddress(addr string) error {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return err
	}
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		return errors.New("fixture server requires a literal loopback IP")
	}
	return nil
}

func run(ctx context.Context, addr, cacheDir string) error {
	if err := loopbackAddress(addr); err != nil {
		return err
	}
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	defer listener.Close()
	work, err := os.MkdirTemp("", "scb2-fixture-")
	if err != nil {
		return err
	}
	defer func() {
		if err := os.RemoveAll(work); err != nil {
			slog.Error("fixture cleanup failed", "err", err)
		}
	}()
	if cacheDir == "" {
		cacheDir = filepath.Join(work, "cache")
	}
	handler, closeFixture, err := newFixture(work, cacheDir)
	if err != nil {
		return err
	}
	defer closeFixture()
	server := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      90 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	fmt.Printf("SCB2 fixture http://%s/planet/bundle/v2/164/357/11\n", listener.Addr())
	fmt.Printf("SCB3 fixture http://%s/planet/bundle/v3/164/357/11\n", listener.Addr())
	fmt.Printf("SCB4 fixture http://%s/planet/bundle/v4/164/357/11\n", listener.Addr())
	if replayPath == "" {
		fmt.Printf("cache=%s; all fine tiles empty; production handler, PMTiles reader and cache\n", cacheDir)
	} else {
		fmt.Printf("cache=%s; DEVELOPMENT replay of saved streams; production handler and cache\n", cacheDir)
	}
	select {
	case err := <-done:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdown); err != nil {
			server.Close()
			return err
		}
		err := <-done
		if !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	}
}

func newFixture(work, cacheDir string) (http.Handler, func(), error) {
	archive, err := emptyArchive()
	if err != nil {
		return nil, nil, err
	}
	path := filepath.Join(work, "fixture.pmtiles")
	if err := os.WriteFile(path, archive, 0o600); err != nil {
		return nil, nil, err
	}
	reader, err := pmtiles.Open(path)
	if err != nil {
		return nil, nil, err
	}
	c, err := cache.New(cacheDir, 4<<30)
	if err != nil {
		reader.Close()
		return nil, nil, err
	}
	// Only coarse/health use this local empty Martin stub. Fine requests read
	// the actual tiny archive through the production PMTiles reader.
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/catalog" {
			w.Header().Set("Content-Type", "application/json")
			w.Write([]byte(`{"tiles":{"planet":{}}}`))
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	digest := sha256.Sum256(archive)
	version, datasetDigest := "fixture-empty-v1", hex.EncodeToString(digest[:])
	var source httpapi.TileSource = reader
	if replayPath != "" {
		// Development only: real tiles out of saved SCB3 streams. Anything the
		// streams do not cover is empty. The digest of the streams stands in for
		// the archive's, so a different set of streams is a different dataset.
		saved := &replay.Source{}
		if datasetDigest, err = saved.LoadDir(replayPath); err != nil {
			reader.Close()
			upstream.Close()
			return nil, nil, err
		}
		version, source = "fixture-replay-v1", saved
		for _, covered := range saved.Coverage() {
			fmt.Printf("replay /planet/bundle/{v1,v2,v3,v4}/%s\n", covered)
		}
	}
	client := martin.New(martin.Config{BaseURL: upstream.URL + "/planet"})
	var terrain *httpapi.Terrain
	var terrainReader *pmtiles.Reader
	if terrainPath != "" {
		terrainReader, err = pmtiles.OpenRaster(terrainPath)
		if err != nil {
			reader.Close()
			upstream.Close()
			return nil, nil, fmt.Errorf("terrain: %w", err)
		}
		contentType := "image/webp"
		if terrainReader.TileType() == pmtiles.TileTypePNG {
			contentType = "image/png"
		}
		terrain = &httpapi.Terrain{Source: terrainReader, ContentType: contentType, Version: "fixture", MaxZoom: terrainReader.MaxZoom()}
		fmt.Printf("terrain http://<listen>/terrain/{z}/{x}/{y} from %s\n", terrainPath)
	}
	s := httpapi.New(httpapi.Config{
		Source:           "planet",
		MartinCatalogURL: upstream.URL + "/catalog",
		DatasetVersion:   version,
		DatasetDigest:    datasetDigest,
		BundleSource:     source,
		Terrain:          terrain,
	}, client, c)
	return s.Handler(), func() {
		if terrainReader != nil {
			terrainReader.Close()
		}
		upstream.Close()
		if err := reader.Close(); err != nil {
			slog.Error("fixture reader close failed", "err", err)
		}
	}, nil
}

func emptyArchive() ([]byte, error) {
	var tile bytes.Buffer
	zw := gzip.NewWriter(&tile)
	if err := zw.Close(); err != nil {
		return nil, err
	}
	dir := binary.AppendUvarint(nil, 1)
	for _, v := range []uint64{0, 1, uint64(tile.Len()), 1} {
		dir = binary.AppendUvarint(dir, v)
	}
	meta := []byte(`{"name":"OpenMapTiles","vector_layers":[]}`)
	header := make([]byte, 127)
	copy(header, "PMTiles")
	header[7], header[97], header[98], header[99], header[101] = 3, 1, 2, 1, 14
	offset := uint64(127)
	for i, section := range [][]byte{dir, meta, nil, tile.Bytes()} {
		binary.LittleEndian.PutUint64(header[8+i*16:], offset)
		binary.LittleEndian.PutUint64(header[16+i*16:], uint64(len(section)))
		offset += uint64(len(section))
	}
	out := append(header, dir...)
	out = append(out, meta...)
	return append(out, tile.Bytes()...), nil
}
