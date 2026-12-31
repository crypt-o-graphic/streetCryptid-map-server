package tilesync

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

// ImportLocal installs a locally-baked PMTiles file as the active release. It is
// the in-cluster-bake counterpart to the signed-download path: the bake Job (a
// throttled Planetiler run) produces the file on the tile volume and this call
// verifies its PMTiles header, synthesizes a `local:` manifest, activates it,
// and prunes old releases. No network fetch and no signature are involved —
// trust comes from the file having been produced inside the cluster.
func (s *Syncer) ImportLocal(ctx context.Context, pmtilesPath, version string) (*Manifest, error) {
	if version == "" {
		version = nowRFC3339()
	}
	if err := s.st.EnsureLayout(); err != nil {
		return nil, err
	}
	install, err := Lock(ctx, s.cfg.DataDir, installLock)
	if err != nil {
		return nil, err
	}
	defer install.Unlock()

	source, err := s.receive(ctx, pmtilesPath)
	if err != nil {
		return nil, fmt.Errorf("import: %w", err)
	}
	defer source.Unlock()
	m, err := s.st.ImportLocalRelease(pmtilesPath, version)
	if err != nil {
		return nil, err
	}
	if err := s.whenNoneStarts(ctx, func() error { return s.activateLocked(m) }); err != nil {
		return nil, err
	}
	s.log.Info("imported and activated local release", "version", m.Version, "zoom", fmt.Sprintf("%d-%d", m.MinZoom, m.MaxZoom))

	// A failed notification is retryable even though the release is installed.
	if s.kube != nil && s.cfg.DeploymentName != "" {
		if err := s.kube.PatchDeploymentPendingVersion(ctx, s.cfg.Namespace, s.cfg.DeploymentName, m.Version); err != nil {
			return nil, fmt.Errorf("import: notify deployment: %w", err)
		} else {
			s.log.Info("patched deployment to pick up new dataset", "deployment", s.cfg.DeploymentName)
		}
	}
	return m, nil
}

// receive prepares the volume for an import of the archive at path, and keeps the
// archive from being pruned until Unlock: it may lie in a release directory already,
// as it does after a failed import. The caller holds installLock.
func (s *Syncer) receive(ctx context.Context, path string) (*FileLock, error) {
	path, err := realPath(path)
	if err != nil {
		return nil, err
	}
	root, err := realPath(s.cfg.DataDir)
	if err != nil {
		return nil, err
	}
	source, err := Hold(filepath.Dir(path))
	if err != nil {
		return nil, err
	}
	// Only an archive from elsewhere is copied and takes room.
	if rel, err := filepath.Rel(root, path); err != nil || !filepath.IsLocal(rel) {
		if err := s.Prune(ctx); err != nil {
			source.Unlock()
			return nil, err
		}
	}
	return source, nil
}

func realPath(path string) (string, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	return filepath.EvalSymlinks(abs)
}

// ImportLocalRelease verifies a baked PMTiles file, builds a `local:` manifest
// from its header, and writes it into a versioned release directory. The file is
// moved into place (or copied if it lives on another filesystem). The caller
// holds installLock.
func (s *Store) ImportLocalRelease(pmtilesPath, version string) (*Manifest, error) {
	info, err := readPMTilesInfo(pmtilesPath)
	if err != nil {
		return nil, fmt.Errorf("import: read pmtiles: %w", err)
	}
	sums, err := hashFile(pmtilesPath, true)
	if err != nil {
		return nil, err
	}
	schema := info.TileSchema
	if schema == "" {
		if info.HasVectorLayers {
			schema = "openmaptiles"
		} else {
			return nil, fmt.Errorf("import: pmtiles has no recognizable vector schema")
		}
	}
	m := &Manifest{
		SchemaVersion: SchemaVersion,
		Version:       version,
		URL:           "local:planet",
		SHA256:        sums.SHA256,
		Size:          sums.Size,
		MinZoom:       info.MinZoom,
		MaxZoom:       info.MaxZoom,
		TileSchema:    schema,
		CreatedAt:     nowRFC3339(),
	}
	if err := m.validate(); err != nil {
		return nil, fmt.Errorf("import: synthesized manifest invalid: %w", err)
	}

	safe := safeVersion(version)
	dir := s.releaseDir(safe)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	dst := filepath.Join(dir, pmtilesName)
	if err := moveOrCopy(pmtilesPath, dst); err != nil {
		return nil, fmt.Errorf("import: place artifact: %w", err)
	}
	mb, _ := json.MarshalIndent(m, "", "  ")
	if err := writeFileAtomic(filepath.Join(dir, manifestName), mb); err != nil {
		return nil, err
	}
	// Re-validate the finished release end to end (digest + PMTiles vs manifest).
	// Signature is skipped: a local release is unsigned and s.pub is nil in bake
	// mode.
	if _, err := s.ValidateRelease(safe); err != nil {
		return nil, fmt.Errorf("import: post-write validation failed: %w", err)
	}
	return m, nil
}

// moveOrCopy renames src to dst, falling back to a streaming copy when the two
// live on different filesystems (the bake scratch volume vs the tile volume).
func moveOrCopy(src, dst string) error {
	srcAbs, err := filepath.Abs(src)
	if err != nil {
		return err
	}
	dstAbs, err := filepath.Abs(dst)
	if err != nil {
		return err
	}
	if srcAbs == dstAbs {
		return nil
	}
	if err := os.Rename(src, dst); err == nil {
		return nil
	}
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	tmp := dst + ".tmp"
	out, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		out.Close()
		os.Remove(tmp)
		return err
	}
	if err := out.Sync(); err != nil {
		out.Close()
		os.Remove(tmp)
		return err
	}
	if err := out.Close(); err != nil {
		os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, dst); err != nil {
		os.Remove(tmp)
		return err
	}
	os.Remove(src)
	return nil
}
