// Command streetcryptid-map-server is the single binary behind the map API,
// the tile bootstrap init container, and the tile updater sidecar.
//
// Subcommands:
//
//	serve            run the public HTTP API
//	tiles bootstrap  activate/verify a release on the tile volume (init container)
//	tiles watch      poll the signed manifest and stage updates (updater sidecar)
//	tiles verify     verify the active local release and exit
//
// The privacy boundary lives in package privacy as compile-time constants and is
// unreachable from configuration.
package main

import (
	"context"
	"crypto/ed25519"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"runtime/debug"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/junephilip/streetcryptid-map-server/internal/cache"
	"github.com/junephilip/streetcryptid-map-server/internal/httpapi"
	"github.com/junephilip/streetcryptid-map-server/internal/martin"
	"github.com/junephilip/streetcryptid-map-server/internal/pmtiles"
	"github.com/junephilip/streetcryptid-map-server/internal/tilesync"
)

// Injected via -ldflags at build time.
var (
	version = "dev"
	commit  = "none"
	date    = "unknown"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(log)

	args := os.Args[1:]
	if len(args) == 0 {
		fmt.Fprintln(os.Stderr, "usage: streetcryptid-map-server <serve|tiles>")
		os.Exit(2)
	}

	var err error
	switch args[0] {
	case "serve":
		err = runServe(log)
	case "tiles":
		err = runTiles(log, args[1:])
	case "version", "--version", "-v":
		fmt.Printf("streetcryptid-map-server %s (commit %s, built %s)\n", version, commit, date)
		return
	default:
		err = fmt.Errorf("unknown command %q", args[0])
	}
	if err != nil {
		log.Error("fatal", "err", err.Error())
		os.Exit(1)
	}
}

// --- serve ---

func runServe(log *slog.Logger) error {
	martinURL := mustEnv("MARTIN_URL")
	source := lastSegment(martinURL)
	catalogURL := envOr("MARTIN_CATALOG_URL", deriveCatalogURL(martinURL))

	client := martin.New(martin.Config{
		BaseURL:      martinURL,
		Timeout:      envDuration("BUNDLE_REQUEST_TIMEOUT", 60*time.Second),
		MaxTileBytes: envInt64("BUNDLE_MAX_BYTES", 64*1024*1024),
	})

	indexStart := time.Now()
	cch, err := cache.New(os.Getenv("BUNDLE_CACHE_DIR"), envInt64("BUNDLE_CACHE_MAX_BYTES", 4*1024*1024*1024))
	if err != nil {
		return fmt.Errorf("cache: %w", err)
	}
	log.Info("bundle cache indexed", "files", cch.Len(), "bytes", cch.Bytes(), "took", time.Since(indexStart).String())

	dataset, path, err := activeDataset(os.Getenv("TILE_DATA_DIR"))
	if err != nil {
		return err
	}
	bundleSource, err := pmtiles.Open(path)
	if err != nil {
		return fmt.Errorf("active PMTiles: %w", err)
	}
	defer bundleSource.Close()
	check := &datasetCheck{}
	checkFile, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("active PMTiles: %w", err)
	}
	defer checkFile.Close()

	terrain, terrainReader, err := openTerrain(os.Getenv("TILE_DATA_DIR"), log)
	if err != nil {
		return err
	}
	if terrainReader != nil {
		defer terrainReader.Close()
	}

	trusted, err := httpapi.ParseTrustedProxies(os.Getenv("TRUSTED_PROXY_CIDRS"))
	if err != nil {
		return err
	}
	if limit := goMemoryLimit(os.Getenv("GOMEMLIMIT"), envInt64("MEMORY_LIMIT_BYTES", 0)); limit > 0 {
		debug.SetMemoryLimit(limit)
		log.Info("go memory limit set from the container limit", "bytes", limit)
	}
	srv := httpapi.New(httpapi.Config{
		MartinBaseURL:    martinURL,
		MartinCatalogURL: catalogURL,
		Source:           source,
		DatasetVersion:   dataset.Version,
		DatasetDigest:    strings.ToLower(dataset.SHA256),
		BundleSource:     bundleSource,
		Terrain:          terrain,
		BundleBuilds:     int(envInt64("BUNDLE_MAX_BUILDS", httpapi.DefaultBundleBuilds)),
		TrustedProxies:   trusted,
		BundleQueueWait:  envDuration("BUNDLE_QUEUE_WAIT", 15*time.Second),
		BundleWorkers:    int(envInt64("BUNDLE_WORKERS", 16)),
		BundleTimeout:    envDuration("BUNDLE_REQUEST_TIMEOUT", 60*time.Second),
		RatePerSec:       envFloat("RATE_LIMIT_PER_SEC", 20),
		Burst:            envFloat("RATE_LIMIT_BURST", 120),
		Gauges:           check.gauges(),
		Logger:           log,
	}, client, cch)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	srv.StartSweeper(ctx)

	httpSrv := &http.Server{
		Addr:         envOr("LISTEN_ADDR", ":8080"),
		Handler:      srv.Handler(),
		ReadTimeout:  envDuration("HTTP_READ_TIMEOUT", 15*time.Second),
		WriteTimeout: envDuration("HTTP_WRITE_TIMEOUT", 90*time.Second),
		IdleTimeout:  envDuration("HTTP_IDLE_TIMEOUT", 60*time.Second),
	}

	go func() {
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
		defer cancel()
		_ = httpSrv.Shutdown(shutCtx)
	}()

	if rate := envInt64("DATASET_CHECK_BYTES_PER_SEC", defaultDatasetCheckRate); rate > 0 {
		go check.run(ctx, log, checkFile, dataset, rate)
	}

	log.Info("map api listening", "addr", httpSrv.Addr, "dataset", dataset.Version, "version", version)
	if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	log.Info("shutdown complete")
	return nil
}

// defaultDatasetCheckRate reads an 80 GB planet in under three hours, at about a
// quarter of what the disk gave the check when every start waited for it.
const defaultDatasetCheckRate = 8 << 20

// datasetCheck is the outcome of hashing the served archive in the background.
// Bootstrap accepts an archive it verified before without reading it again; this
// is what notices one that has gone bad since.
type datasetCheck struct{ ok, failed atomic.Bool }

func (c *datasetCheck) gauges() map[string]func() float64 {
	gauge := func(b *atomic.Bool) func() float64 {
		return func() float64 {
			if b.Load() {
				return 1
			}
			return 0
		}
	}
	return map[string]func() float64{
		"mapapi_dataset_check_ok":     gauge(&c.ok),
		"mapapi_dataset_check_failed": gauge(&c.failed),
	}
}

// run reports and keeps serving: most of a damaged archive is still good, and
// taking the map away from everyone is worse than a few bad tiles.
func (c *datasetCheck) run(ctx context.Context, log *slog.Logger, r io.Reader, m *tilesync.Manifest, bytesPerSec int64) {
	start := time.Now()
	err := tilesync.CheckDigest(ctx, r, m, bytesPerSec)
	switch {
	case err == nil:
		c.ok.Store(true)
		log.Info("dataset check passed", "dataset", m.Version, "took", time.Since(start).Round(time.Second).String())
	case ctx.Err() != nil: // shutting down
	default:
		c.failed.Store(true)
		log.Error("dataset check failed; the archive on disk is damaged and should be installed again", "dataset", m.Version, "err", err.Error())
	}
}

// openTerrain opens the optional terrain DEM. Absent is fine (the /terrain
// routes answer 404 and the app draws flat parkland); present but invalid is
// not, because silently dropping it would look exactly like "absent".
func openTerrain(dataDir string, log *slog.Logger) (*httpapi.Terrain, *pmtiles.Reader, error) {
	info, err := tilesync.ReadTerrain(dataDir)
	if err != nil {
		return nil, nil, err
	}
	if info == nil {
		log.Info("no terrain archive; /terrain disabled")
		return nil, nil, nil
	}
	r, err := pmtiles.OpenRaster(info.Path)
	if err != nil {
		return nil, nil, fmt.Errorf("terrain: %w", err)
	}
	log.Info("terrain archive", "version", info.Version, "maxZoom", info.MaxZoom, "type", info.ContentType)
	return &httpapi.Terrain{
		Source:      r,
		ContentType: info.ContentType,
		Version:     info.Version,
		MaxZoom:     info.MaxZoom,
	}, r, nil
}

// The bootstrap verifies the large artifact. Serve pins that exact release file
// for its lifetime, rather than following a mutable "current" symlink per read.
func activeDataset(dataDir string) (*tilesync.Manifest, string, error) {
	if dataDir == "" {
		return nil, "", errors.New("TILE_DATA_DIR is required for direct bundle reads")
	}
	st := tilesync.NewStore(dataDir, nil)
	ptr, err := st.ReadActivePointer()
	if err != nil {
		return nil, "", fmt.Errorf("active dataset pointer: %w", err)
	}
	if ptr.SafeDir == "" || ptr.SafeDir == "." || ptr.SafeDir == ".." ||
		strings.ContainsAny(ptr.SafeDir, `/\`) || filepath.IsAbs(ptr.SafeDir) {
		return nil, "", errors.New("invalid active release directory")
	}
	path := st.PMTilesPathFor(ptr.SafeDir)
	raw, err := os.ReadFile(filepath.Join(filepath.Dir(path), "manifest.json"))
	if err != nil {
		return nil, "", err
	}
	m, err := tilesync.ParseManifest(raw)
	if err != nil {
		return nil, "", err
	}
	if m.Version != ptr.Version || m.MinZoom != 0 || m.MaxZoom != 14 {
		return nil, "", errors.New("active manifest does not match pointer or required z0-14 coverage")
	}
	fi, err := os.Stat(path)
	if err != nil {
		return nil, "", err
	}
	if fi.Size() != m.Size {
		return nil, "", errors.New("active artifact size differs from verified manifest")
	}
	if err := tilesync.VerifyPMTilesAgainstManifest(path, m); err != nil {
		return nil, "", err
	}
	return m, path, nil
}

// --- tiles subcommands ---

func runTiles(log *slog.Logger, args []string) error {
	if len(args) == 0 {
		return errors.New("usage: tiles <bootstrap|watch|verify>")
	}
	cfg, err := loadTileConfig(log)
	if err != nil {
		return err
	}

	switch args[0] {
	case "bootstrap":
		s := tilesync.NewSyncer(cfg, nil)
		ctx, cancel := context.WithTimeout(context.Background(), 6*time.Hour)
		defer cancel()
		return s.Bootstrap(ctx)

	case "watch":
		kube, err := tilesync.InClusterKubeClient()
		if err != nil {
			return fmt.Errorf("watch requires in-cluster access: %w", err)
		}
		if cfg.Namespace == "" {
			cfg.Namespace = kube.Namespace()
		}
		s := tilesync.NewSyncer(cfg, kube)
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		log.Info("tile updater started", "interval", cfg.UpdateInterval.String(), "deployment", cfg.DeploymentName)
		if err := s.Watch(ctx); err != nil && !errors.Is(err, context.Canceled) {
			return err
		}
		return nil

	case "verify":
		s := tilesync.NewSyncer(cfg, nil)
		m, err := s.Store().ReadActive()
		if err != nil {
			return fmt.Errorf("verify: no valid active release: %w", err)
		}
		fmt.Printf("active release OK: version=%s zoom=%d-%d schema=%s\n", m.Version, m.MinZoom, m.MaxZoom, m.TileSchema)
		return nil

	case "import":
		// tiles import <pmtiles-path> [version]  — install a locally-baked file
		// as the active release (in-cluster bake mode). Optionally triggers a pod
		// recreate when POD_NAMESPACE/DEPLOYMENT_NAME are set.
		if len(args) < 2 {
			return errors.New("usage: tiles import <pmtiles-path> [version]")
		}
		path := args[1]
		importVersion := ""
		if len(args) >= 3 {
			importVersion = args[2]
		}
		var kube *tilesync.KubeClient
		if cfg.DeploymentName != "" {
			if k, err := tilesync.InClusterKubeClient(); err == nil {
				kube = k
				if cfg.Namespace == "" {
					cfg.Namespace = k.Namespace()
				}
			} else {
				return fmt.Errorf("import: deployment notification requires in-cluster client: %w", err)
			}
		}
		s := tilesync.NewSyncer(cfg, kube)
		ctx, cancel := context.WithTimeout(context.Background(), envDuration("TILE_IMPORT_TIMEOUT", 6*time.Hour))
		defer cancel()
		if _, err := s.ImportLocal(ctx, path, importVersion); err != nil {
			return fmt.Errorf("import: %w", err)
		}
		return nil

	case "import-terrain":
		// tiles import-terrain <pmtiles-path> [version] — install a baked
		// terrain-RGB archive as the served DEM (the terrain bake's last step).
		if len(args) < 2 {
			return errors.New("usage: tiles import-terrain <pmtiles-path> [version]")
		}
		importVersion := ""
		if len(args) >= 3 {
			importVersion = args[2]
		}
		var kube *tilesync.KubeClient
		if cfg.DeploymentName != "" {
			if k, err := tilesync.InClusterKubeClient(); err == nil {
				kube = k
				if cfg.Namespace == "" {
					cfg.Namespace = k.Namespace()
				}
			} else {
				log.Warn("import-terrain: no in-cluster client; will not trigger pod recreate", "err", err.Error())
			}
		}
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
		defer cancel()
		if _, err := tilesync.NewSyncer(cfg, kube).ImportTerrain(ctx, args[1], importVersion); err != nil {
			return fmt.Errorf("import-terrain: %w", err)
		}
		return nil

	default:
		return fmt.Errorf("unknown tiles subcommand %q", args[0])
	}
}

func loadTileConfig(log *slog.Logger) (tilesync.Config, error) {
	dataDir := mustEnv("TILE_DATA_DIR")
	var pub ed25519.PublicKey
	if keyFile := os.Getenv("TILE_MANIFEST_PUBLIC_KEY_FILE"); keyFile != "" {
		p, err := tilesync.LoadPublicKey(keyFile)
		if err != nil {
			return tilesync.Config{}, fmt.Errorf("public key: %w", err)
		}
		pub = p
	}
	var token string
	if tf := os.Getenv("TILE_AUTH_TOKEN_FILE"); tf != "" {
		b, err := os.ReadFile(tf)
		if err != nil {
			return tilesync.Config{}, fmt.Errorf("auth token: %w", err)
		}
		token = strings.TrimSpace(string(b))
	}
	return tilesync.Config{
		DataDir:        dataDir,
		ManifestURL:    os.Getenv("TILE_MANIFEST_URL"),
		PublicKey:      pub,
		AuthToken:      token,
		UpdateInterval: envDuration("TILE_UPDATE_INTERVAL", 6*time.Hour),
		RetainReleases: int(envInt64("TILE_RETAIN_RELEASES", 2)),
		Namespace:      os.Getenv("POD_NAMESPACE"),
		DeploymentName: os.Getenv("DEPLOYMENT_NAME"),
		AllowEmpty:     os.Getenv("TILE_ALLOW_EMPTY") == "true",
		Logger:         log,
	}, nil
}

// --- env helpers ---

func mustEnv(key string) string {
	v := os.Getenv(key)
	if v == "" {
		fmt.Fprintf(os.Stderr, "required env %s is not set\n", key)
		os.Exit(1)
	}
	return v
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func envDuration(key string, def time.Duration) time.Duration {
	if v := os.Getenv(key); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
	}
	return def
}

func envInt64(key string, def int64) int64 {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil {
			return n
		}
	}
	return def
}

func envFloat(key string, def float64) float64 {
	if v := os.Getenv(key); v != "" {
		if f, err := strconv.ParseFloat(v, 64); err == nil {
			return f
		}
	}
	return def
}

// goMemoryLimit is the Go heap limit for a container limited to containerBytes:
// four fifths of it, so the collector works harder as the limit nears instead
// of the kernel killing the pod. The rest is for what the heap limit does not
// count closely (goroutine stacks, the runtime, file pages held under load).
// An explicit GOMEMLIMIT wins, and no container limit means no heap limit.
func goMemoryLimit(explicit string, containerBytes int64) int64 {
	if explicit != "" || containerBytes <= 0 {
		return 0
	}
	return containerBytes / 5 * 4
}

func lastSegment(u string) string {
	u = strings.TrimRight(u, "/")
	if i := strings.LastIndex(u, "/"); i >= 0 {
		return u[i+1:]
	}
	return u
}

// deriveCatalogURL turns http://host:3000/planet into http://host:3000/catalog.
func deriveCatalogURL(martinURL string) string {
	u := strings.TrimRight(martinURL, "/")
	if i := strings.LastIndex(u, "/"); i >= 0 {
		return u[:i] + "/catalog"
	}
	return u + "/catalog"
}
