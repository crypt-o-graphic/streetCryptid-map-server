package tilesync

import (
	"context"
	"crypto/ed25519"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"time"
)

// Config holds operational settings for bootstrap and the updater. The privacy
// constants are NOT here; this package only moves map data.
type Config struct {
	DataDir string
	// PodDir is where the pod's containers find the release it serves (Pin).
	// Empty: they follow the volume's active release.
	PodDir         string
	ManifestURL    string
	PublicKey      ed25519.PublicKey
	AuthToken      string
	UpdateInterval time.Duration
	RetainReleases int
	Namespace      string
	DeploymentName string
	Logger         *slog.Logger
	HTTPClient     *http.Client
	// AllowEmpty lets bootstrap succeed with no dataset yet (in-cluster bake
	// mode, before the first bake). The pod starts but stays not-Ready until a
	// bake produces data and has the pod replaced.
	AllowEmpty bool
}

// Syncer performs bootstrap and update operations against the tile volume.
type Syncer struct {
	cfg  Config
	log  *slog.Logger
	st   *Store
	dl   *Downloader
	kube *KubeClient // may be nil outside the cluster (bootstrap does not need it)
}

// NewSyncer builds a Syncer. kube may be nil for bootstrap-only use.
func NewSyncer(cfg Config, kube *KubeClient) *Syncer {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.RetainReleases < 2 {
		cfg.RetainReleases = 2
	}
	return &Syncer{
		cfg:  cfg,
		log:  cfg.Logger,
		st:   NewStore(cfg.DataDir, cfg.PublicKey),
		dl:   NewDownloader(cfg.HTTPClient, cfg.AuthToken),
		kube: kube,
	}
}

// Store exposes the release store (the API reads the active manifest for its
// dataset version).
func (s *Syncer) Store() *Store { return s.st }

// Bootstrap runs in the init container. It activates a pending release if one is
// staged, otherwise ensures a valid active release exists — fetching and
// verifying one from the remote manifest when the volume is empty. It returns an
// error (so the pod does not start) only when there is no valid local release
// AND no valid remote release can be obtained.
//
// Pods that start together check their release one after the other. Side by side
// they would share the volume's speed and all be late; in turn, the first one
// serves while the next still checks. While there is a valid release, a start
// waits for nothing else, no matter what is being downloaded or imported.
func (s *Syncer) Bootstrap(ctx context.Context) error {
	if err := s.st.EnsureLayout(); err != nil {
		return err
	}
	// 1. A valid release on the volume means we can start immediately.
	local, activated, err := s.useLocal(ctx)
	if err != nil {
		return err
	}
	if local != nil {
		if activated {
			return nil
		}
		if err := s.tryFetchAndStage(ctx, local); err != nil {
			s.log.Warn("bootstrap refresh skipped", "err", err.Error())
		}
		return nil
	}

	// 2. In-cluster bake mode: no remote manifest, and the first bake hasn't run
	// yet. Start the pod anyway (it stays not-Ready until the bake produces data
	// and has it replaced) so the release reconciles instead of stalling.
	if s.cfg.ManifestURL == "" && s.cfg.AllowEmpty {
		s.log.Warn("no valid dataset and bake mode is on; starting not-ready until there is one")
		return nil
	}

	// 3. No valid release: we MUST obtain one from the remote manifest.
	s.log.Info("no valid active release; fetching from manifest")
	install, err := Lock(ctx, s.cfg.DataDir, installLock)
	if err != nil {
		return err
	}
	defer install.Unlock()
	// Another pod may have installed one while this one waited for its turn.
	if local, _, err := s.useLocal(ctx); err != nil || local != nil {
		return err
	}
	m, mb, sig, err := s.fetchVerifiedManifest(ctx)
	if err != nil {
		return fmt.Errorf("bootstrap: cannot obtain a valid release: %w", err)
	}
	if err := s.install(ctx, m, mb, sig, s.activateLocked); err != nil {
		return fmt.Errorf("bootstrap: %w", err)
	}
	return s.st.Pin(s.cfg.PodDir, m)
}

// useLocal pins the release that this pod should serve of those on the volume: the
// pending one, which it activates, or else the active one. If neither is valid, it
// returns nil, and the pod follows whatever becomes active.
func (s *Syncer) useLocal(ctx context.Context) (m *Manifest, activated bool, err error) {
	turn, err := Lock(ctx, s.cfg.DataDir, startLock)
	if err != nil {
		return nil, false, err
	}
	defer turn.Unlock()
	if m, err = s.activatePending(); err != nil {
		return nil, false, err
	}
	if m != nil {
		return m, true, s.st.Pin(s.cfg.PodDir, m)
	}
	started := time.Now()
	if m, err = s.st.ReadActive(); err != nil {
		s.log.Warn("no valid active release", "err", err.Error())
		return nil, false, s.st.Pin(s.cfg.PodDir, nil)
	}
	s.log.Info("active release valid", "version", m.Version, "bytes", m.Size,
		"seconds", int(time.Since(started).Seconds()))
	return m, false, s.st.Pin(s.cfg.PodDir, m)
}

// activatePending activates the release that an updater staged, if there is one,
// and returns it. The caller holds startLock.
func (s *Syncer) activatePending() (*Manifest, error) {
	pm, _ := s.st.ReadPending()
	if pm == nil {
		return nil, nil
	}
	m, err := s.st.ValidateRelease(pm.SafeDir)
	if err != nil {
		s.log.Warn("pending release invalid; ignoring", "err", err.Error())
		s.st.ClearPending()
		return nil, nil
	}
	if err := s.activateLocked(m); err != nil {
		return nil, err
	}
	s.st.ClearPending()
	return m, nil
}

// whenNoneStarts runs f once no pod is checking the release it will serve, and
// lets none begin meanwhile.
func (s *Syncer) whenNoneStarts(ctx context.Context, f func() error) error {
	start, err := Lock(ctx, s.cfg.DataDir, startLock)
	if err != nil {
		return err
	}
	defer start.Unlock()
	return f()
}

func (s *Syncer) activateLocked(m *Manifest) error {
	if err := s.st.Activate(m); err != nil {
		return err
	}
	s.log.Info("activated release", "version", m.Version)
	s.pruneLocked()
	return nil
}

// Prune removes the old releases that no pod serves. Activating a release does that
// too, but keeps one that a pod still serves at that moment. So whatever takes room
// on the volume prunes first.
func (s *Syncer) Prune(ctx context.Context) error {
	return s.whenNoneStarts(ctx, func() error { s.pruneLocked(); return nil })
}

func (s *Syncer) pruneLocked() {
	if err := s.st.Prune(s.cfg.RetainReleases); err != nil {
		s.log.Warn("prune failed", "err", err.Error())
	}
}

// install downloads m, unless the volume has it already, and passes it to use while
// no pod is checking a release. The caller holds installLock.
func (s *Syncer) install(ctx context.Context, m *Manifest, mb, sig string, use func(*Manifest) error) error {
	// An old release may be published again. Without this, a pod that activates
	// another one meanwhile would prune it.
	held, err := Hold(s.st.releaseDir(safeVersion(m.Version)))
	if err == nil {
		defer held.Unlock()
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := s.stageRelease(ctx, m, mb, sig); err != nil {
		return err
	}
	return s.whenNoneStarts(ctx, func() error { return use(m) })
}

// tryFetchAndStage checks the remote for a newer release during bootstrap and
// stages it as pending without disturbing the active release. Best-effort.
func (s *Syncer) tryFetchAndStage(ctx context.Context, active *Manifest) error {
	// Whoever holds this is installing a release already. A start does not wait.
	brief, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	install, err := Lock(brief, s.cfg.DataDir, installLock)
	if err != nil {
		return err
	}
	defer install.Unlock()
	m, mb, sig, err := s.fetchVerifiedManifest(ctx)
	if err != nil {
		return err
	}
	if m.Version == active.Version {
		return nil
	}
	return s.install(ctx, m, mb, sig, s.st.WritePending)
}

// Watch is the updater loop. Each tick it fetches the signed manifest and, if a
// newer verified release exists, stages it and patches this Deployment so its
// pods are replaced. The init container of the first new one activates it.
func (s *Syncer) Watch(ctx context.Context) error {
	interval := s.cfg.UpdateInterval
	if interval <= 0 {
		interval = 6 * time.Hour
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	// Run one check promptly on start.
	s.checkOnce(ctx)
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-t.C:
			s.checkOnce(ctx)
		}
	}
}

func (s *Syncer) checkOnce(ctx context.Context) {
	if err := s.updateStep(ctx); err != nil {
		// A failed update must leave the active release untouched. Log and retry
		// on the next tick.
		s.log.Warn("update check failed", "err", err.Error())
	}
}

func (s *Syncer) updateStep(ctx context.Context) error {
	// Every pod has an updater, and another one may be staging a release now. The
	// manifest is fetched after that: before, it could be outdated by the time.
	install, err := Lock(ctx, s.cfg.DataDir, installLock)
	if err != nil {
		return err
	}
	defer install.Unlock()
	m, mb, sig, err := s.fetchVerifiedManifest(ctx)
	if err != nil {
		return err
	}

	// In this order: a pod that starts now turns the pending release into the
	// active one.
	pm, _ := s.st.ReadPending()
	active, _ := s.st.ReadActivePointer()
	served, _ := s.st.ReadServedPointer(s.cfg.PodDir)
	installed := active != nil && active.Version == m.Version
	if installed && served != nil && served.Version == m.Version {
		return nil // already current
	}
	if !installed && (pm == nil || pm.Version != m.Version) {
		if err := s.install(ctx, m, mb, sig, s.st.WritePending); err != nil {
			return err
		}
		s.log.Info("staged pending release", "version", m.Version)
	}

	// Also for a release that was staged earlier, or that another pod activated:
	// until every pod is replaced, some serve the old one. Naming the same version
	// twice changes nothing.
	if s.kube == nil {
		return errors.New("update staged but no in-cluster client to replace the pods")
	}
	if err := s.kube.PatchDeploymentPendingVersion(ctx, s.cfg.Namespace, s.cfg.DeploymentName, m.Version); err != nil {
		return err
	}
	s.log.Info("patched deployment to replace its pods", "deployment", s.cfg.DeploymentName)
	return nil
}

// stageRelease downloads (resumable) and fully verifies m into a release dir. It
// is idempotent: an already-present valid release short-circuits the download.
// The caller holds installLock.
func (s *Syncer) stageRelease(ctx context.Context, m *Manifest, mb, sig string) error {
	safe := safeVersion(m.Version)
	if _, err := s.st.ValidateRelease(safe); err == nil {
		return nil // already have this release, verified
	}
	if err := s.Prune(ctx); err != nil {
		return err
	}
	part := s.st.StagingPart(m)
	if err := s.dl.DownloadArtifact(ctx, m, part); err != nil {
		return err
	}
	// Move into a release dir, then re-validate the release end to end.
	if err := s.st.WriteRelease(m, mb, sig, part); err != nil {
		return err
	}
	if _, err := s.st.ValidateRelease(safe); err != nil {
		return fmt.Errorf("stage: post-write validation failed: %w", err)
	}
	return nil
}

// fetchVerifiedManifest downloads manifest.json + manifest.sig and verifies the
// Ed25519 signature over the exact manifest bytes before parsing.
func (s *Syncer) fetchVerifiedManifest(ctx context.Context) (*Manifest, string, string, error) {
	if s.cfg.ManifestURL == "" {
		return nil, "", "", errors.New("no manifest URL configured")
	}
	// Two small files; other processes may be waiting for the volume meanwhile.
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	mb, err := s.dl.FetchBytes(ctx, s.cfg.ManifestURL)
	if err != nil {
		return nil, "", "", err
	}
	sig, err := s.dl.FetchBytes(ctx, sigURLFor(s.cfg.ManifestURL))
	if err != nil {
		return nil, "", "", err
	}
	if s.cfg.PublicKey == nil {
		return nil, "", "", errors.New("no manifest public key configured")
	}
	if err := VerifySignature(s.cfg.PublicKey, mb, sig); err != nil {
		return nil, "", "", err
	}
	m, err := ParseManifest(mb)
	if err != nil {
		return nil, "", "", err
	}
	return m, string(mb), string(sig), nil
}

func sigURLFor(manifestURL string) string {
	if i := strings.LastIndex(manifestURL, "/"); i >= 0 {
		return manifestURL[:i+1] + sigName
	}
	return sigName
}

// LoadPublicKey reads an Ed25519 public key from a file. It accepts either raw
// 32 bytes or a hex/base64-ish text line; here we support raw and hex for
// simplicity and determinism.
func LoadPublicKey(path string) (ed25519.PublicKey, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	raw = trimSpace(raw)
	if len(raw) == ed25519.PublicKeySize {
		return ed25519.PublicKey(raw), nil
	}
	if pk, err := decodeHexKey(raw); err == nil {
		return pk, nil
	}
	return nil, fmt.Errorf("public key: expected %d raw bytes or 64 hex chars", ed25519.PublicKeySize)
}
