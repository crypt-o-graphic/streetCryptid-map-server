//go:build unix

package tilesync

import (
	"bufio"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// TestMain lets a test start this binary again as another process: with
// LOCK_ROOT set it takes a lock there, says so, and keeps it until it is killed.
func TestMain(m *testing.M) {
	root := os.Getenv("LOCK_ROOT")
	if root == "" {
		os.Exit(m.Run())
	}
	l, err := Lock(context.Background(), root, installLock)
	if err != nil {
		panic(err)
	}
	os.Stdout.WriteString("locked\n")
	time.Sleep(time.Hour)
	l.Unlock()
}

// lockInAnotherProcess returns once another process holds installLock.
func lockInAnotherProcess(t *testing.T, root string) *exec.Cmd {
	t.Helper()
	cmd := exec.Command(os.Args[0])
	cmd.Env = append(os.Environ(), "LOCK_ROOT="+root)
	cmd.Stderr = os.Stderr
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cmd.Process.Kill()
		cmd.Wait()
	})
	if line, err := bufio.NewReader(out).ReadString('\n'); err != nil || line != "locked\n" {
		t.Fatalf("other process: %q, %v", line, err)
	}
	return cmd
}

func within(t *testing.T, d time.Duration) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), d)
	t.Cleanup(cancel)
	return ctx
}

func hold(t *testing.T, root, name string) *FileLock {
	t.Helper()
	l, err := Lock(within(t, 5*time.Second), root, name)
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func TestLockEndsWithItsProcess(t *testing.T) {
	root := t.TempDir()
	other := lockInAnotherProcess(t, root)
	// However old the lock is, its holder is alive.
	old := time.Now().Add(-24 * time.Hour)
	if err := os.Chtimes(filepath.Join(root, installLock), old, old); err != nil {
		t.Fatal(err)
	}
	if _, err := Lock(within(t, 300*time.Millisecond), root, installLock); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("took a lock that another process holds: %v", err)
	}
	if err := hold(t, root, startLock).Unlock(); err != nil {
		t.Fatalf("the other lock is free: %v", err)
	}
	if err := other.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	if err := hold(t, root, installLock).Unlock(); err != nil {
		t.Fatal(err)
	}
	if err := hold(t, root, installLock).Unlock(); err != nil {
		t.Fatalf("not released by Unlock: %v", err)
	}
}

// bake imports a new planet into the volume at root, as the import job does.
func bake(t *testing.T, root, version string) {
	t.Helper()
	s := NewSyncer(Config{DataDir: root}, nil)
	if err := s.st.EnsureLayout(); err != nil {
		t.Fatal(err)
	}
	baked := filepath.Join(s.st.stagingPath(), pmtilesName)
	if err := os.WriteFile(baked, synthPMTiles(0, 14), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ImportLocal(within(t, 10*time.Second), baked, version); err != nil {
		t.Fatal(err)
	}
	// In a test the next bake follows within the same few milliseconds, which is
	// all that some file systems tell apart. Their order counts, so spread them.
	all, err := s.st.ListReleases()
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range all {
		dir := s.st.releaseDir(name)
		fi, err := os.Stat(dir)
		if err != nil {
			t.Fatal(err)
		}
		if at := fi.ModTime().Add(-time.Hour); os.Chtimes(dir, at, at) != nil {
			t.Fatal("cannot age", dir)
		}
	}
}

// releases checks which ones are on the volume at root.
func releases(t *testing.T, root string, want ...string) {
	t.Helper()
	got, err := NewStore(root, nil).ListReleases()
	slices.Sort(got)
	if err != nil || !slices.Equal(got, want) {
		t.Errorf("releases %v, %v, want %v", got, err, want)
	}
}

// leftover returns a volume with one release too many: v1, which a pod still served
// when v3 was activated, and which nobody serves any more.
func leftover(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	bake(t, root, "v1")
	served, err := Hold(NewStore(root, nil).releaseDir("v1"))
	if err != nil {
		t.Fatal(err)
	}
	bake(t, root, "v2")
	bake(t, root, "v3")
	if err := served.Unlock(); err != nil {
		t.Fatal(err)
	}
	releases(t, root, "v1", "v2", "v3")
	return root
}

func TestPodsCheckThePlanetInTurn(t *testing.T) {
	s := NewSyncer(Config{DataDir: t.TempDir()}, nil)
	bake(t, s.cfg.DataDir, "v1")

	first := hold(t, s.cfg.DataDir, startLock) // a pod that is still checking
	second := make(chan error, 1)
	go func() { second <- s.Bootstrap(within(t, 10*time.Second)) }()
	select {
	case err := <-second:
		t.Fatalf("checked beside the first pod: %v", err)
	case <-time.After(3 * lockRetry):
	}
	if err := first.Unlock(); err != nil {
		t.Fatal(err)
	}
	if err := <-second; err != nil {
		t.Fatalf("start after the first pod: %v", err)
	}
}

func TestStartDoesNotWaitForADownload(t *testing.T) {
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	v1 := newArtifactServer(t, priv, "v1", 0, 14)
	defer v1.srv.Close()
	v2 := newArtifactServer(t, priv, "v2", 0, 14)
	defer v2.srv.Close()
	s := newSyncerFor(t, v1, pub)
	if err := s.Bootstrap(context.Background()); err != nil {
		t.Fatal(err)
	}

	// Two pods start on v1 while v2 is out. The first one downloads it, for hours.
	s.cfg.ManifestURL = v2.srv.URL + "/manifest.json"
	s.dl = NewDownloader(v2.srv.Client(), "")
	v2.slow = make(chan struct{})
	first := make(chan error, 1)
	go func() { first <- s.Bootstrap(within(t, 20*time.Second)) }()
	for v2.downloads.Load() == 0 {
		time.Sleep(10 * time.Millisecond)
	}
	if err := s.Bootstrap(within(t, 5*time.Second)); err != nil {
		t.Fatalf("start during a download: %v", err)
	}
	if n := v2.downloads.Load(); n != 1 {
		t.Fatalf("%d downloads of the same release at once", n)
	}
	close(v2.slow)
	if err := <-first; err != nil {
		t.Fatal(err)
	}
	if pm, err := s.st.ReadPending(); err != nil || pm == nil || pm.Version != "v2" {
		t.Fatalf("pending %+v, %v, want v2", pm, err)
	}
}

type writerFunc func([]byte)

func (f writerFunc) Write(p []byte) (int, error) { f(p); return len(p), nil }

// On an empty volume one pod downloads the first release and the others wait. They
// use that one then, even if the artifact host is gone by the time.
func TestStartUsesWhatAnotherPodInstalled(t *testing.T) {
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	v1 := newArtifactServer(t, priv, "v1", 0, 14)
	defer v1.srv.Close()
	v1.slow = make(chan struct{})
	first := newSyncerFor(t, v1, pub)

	cfg := first.cfg
	cfg.PodDir = t.TempDir()
	gone := httptest.NewServer(nil)
	gone.Close()
	cfg.ManifestURL = gone.URL + "/manifest.json"
	foundNothing := make(chan struct{})
	var once sync.Once
	cfg.Logger = slog.New(slog.NewTextHandler(writerFunc(func(line []byte) {
		if strings.Contains(string(line), "fetching from manifest") {
			once.Do(func() { close(foundNothing) })
		}
	}), nil))
	second := NewSyncer(cfg, nil)

	ctx := within(t, 20*time.Second)
	started := make(chan error, 2)
	go func() { started <- first.Bootstrap(ctx) }()
	for v1.downloads.Load() == 0 && ctx.Err() == nil {
		time.Sleep(time.Millisecond)
	}
	go func() { started <- second.Bootstrap(ctx) }()
	select {
	case <-foundNothing:
	case <-ctx.Done():
		t.Fatal("the second pod did not look at the volume")
	}
	close(v1.slow)
	for range 2 {
		if err := <-started; err != nil {
			t.Fatal(err)
		}
	}
	if ptr, err := second.st.ReadServedPointer(cfg.PodDir); err != nil || ptr.Version != "v1" {
		t.Fatalf("the second pod serves %+v, %v, want v1", ptr, err)
	}
}

func TestStartActivatesDuringAnInstall(t *testing.T) {
	root := t.TempDir()
	bake(t, root, "v2")
	bake(t, root, "v1")
	s := NewSyncer(Config{DataDir: root}, nil)
	if err := s.st.WritePending(&Manifest{Version: "v2"}); err != nil {
		t.Fatal(err)
	}
	defer hold(t, root, installLock).Unlock() // someone installs v3, for hours
	if err := s.Bootstrap(within(t, 5*time.Second)); err != nil {
		t.Fatal(err)
	}
	if ptr, err := s.st.ReadActivePointer(); err != nil || ptr.Version != "v2" {
		t.Fatalf("active %+v, %v, want v2", ptr, err)
	}
	if pm, err := s.st.ReadPending(); pm != nil || err != nil {
		t.Fatalf("pending %+v, %v, want none", pm, err)
	}
}

// Running pods keep to their release, whatever is imported meanwhile, and it
// stays on the volume for as long as one of them serves it.
func TestPodKeepsItsRelease(t *testing.T) {
	root := t.TempDir()
	start := func() *Syncer {
		t.Helper()
		pod := NewSyncer(Config{DataDir: root, PodDir: t.TempDir(), AllowEmpty: true}, nil)
		if err := pod.Bootstrap(within(t, 10*time.Second)); err != nil {
			t.Fatal(err)
		}
		return pod
	}
	serves := func(pod *Syncer, version string) {
		t.Helper()
		if ptr, err := pod.st.ReadServedPointer(pod.cfg.PodDir); err != nil || ptr.Version != version {
			t.Errorf("the API serves %+v, %v, want %s", ptr, err, version)
		}
		link := filepath.Join(pod.cfg.PodDir, currentLink)
		dir, err := filepath.EvalSymlinks(link)
		if err != nil || filepath.Base(dir) != version {
			t.Errorf("Martin serves %s, %v, want %s", dir, err, version)
		}
	}

	early := start() // before the first bake: follows whatever comes
	if _, err := early.st.ReadServedPointer(early.cfg.PodDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a release on an empty volume: %v", err)
	}
	bake(t, root, "v1")
	serves(early, "v1")

	pod := start()
	inUse, err := Hold(pod.st.releaseDir("v1"))
	if err != nil {
		t.Fatal(err)
	}
	for _, version := range []string{"v2", "v3", "v4"} {
		bake(t, root, version)
		serves(pod, "v1")
	}
	releases(t, root, "v1", "v3", "v4")
	if err := inUse.Unlock(); err != nil {
		t.Fatal(err)
	}
	serves(start(), "v4")
	bake(t, root, "v5")
	releases(t, root, "v4", "v5")
}

func TestLeftoverReleaseMakesRoom(t *testing.T) {
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	v4 := newArtifactServer(t, priv, "v4", 0, 14)
	defer v4.srv.Close()
	elsewhere := func(archive []byte) string {
		path := filepath.Join(t.TempDir(), "baked.pmtiles")
		if err := os.WriteFile(path, archive, 0o644); err != nil {
			t.Fatal(err)
		}
		return path
	}
	for _, tc := range []struct {
		name string
		run  func(*Syncer) error
		want []string
	}{
		{"prune", func(s *Syncer) error {
			return s.Prune(within(t, 10*time.Second))
		}, []string{"v2", "v3"}},
		{"download", func(s *Syncer) error {
			return s.tryFetchAndStage(within(t, 10*time.Second), &Manifest{Version: "v3"})
		}, []string{"v2", "v3", "v4"}},
		{"terrain import", func(s *Syncer) error {
			_, err := s.ImportTerrain(within(t, 10*time.Second), elsewhere(synthTerrain(12)), "t1")
			return err
		}, []string{"v2", "v3"}},
		{"planet import", func(s *Syncer) error {
			// Broken, so it is not activated: that would remove v1 as well.
			if _, err := s.ImportLocal(within(t, 10*time.Second), elsewhere([]byte("broken")), "v4"); err == nil {
				return errors.New("imported a broken archive")
			}
			return nil
		}, []string{"v2", "v3"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := newSyncerFor(t, v4, pub).cfg
			cfg.DataDir = leftover(t)
			if err := tc.run(NewSyncer(cfg, nil)); err != nil {
				t.Fatal(err)
			}
			releases(t, cfg.DataDir, tc.want...)
		})
	}
}

func TestPruneSkipsWhatItCannotRemove(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("root can remove everything")
	}
	root := leftover(t)
	s := NewStore(root, nil)
	stuck := s.releaseDir("v1b") // between v1 and v2
	if err := os.Mkdir(stuck, 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Chmod(stuck, 0o755) })
	if at := time.Now().Add(-150 * time.Minute); os.Chtimes(stuck, at, at) != nil {
		t.Fatal("cannot age", stuck)
	}
	if err := s.Prune(2); !errors.Is(err, os.ErrPermission) {
		t.Errorf("prune: %v, want a permission error", err)
	}
	releases(t, root, "v1b", "v2", "v3")
}

// What is being installed may lie in an old release directory: an import failed
// halfway, or an old release is wanted back. It must not be removed as an old one,
// not even by a pod that activates another release at that moment.
func TestInstallKeepsAnOldRelease(t *testing.T) {
	prune := func(s *Syncer) {
		t.Helper()
		if err := s.st.Prune(2); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("import", func(t *testing.T) {
		s := NewSyncer(Config{DataDir: leftover(t)}, nil)
		v1 := s.st.PMTilesPathFor("v1")
		source, err := s.receive(within(t, 10*time.Second), v1)
		if err != nil {
			t.Fatal(err)
		}
		prune(s)
		if err := source.Unlock(); err != nil {
			t.Fatal(err)
		}
		if _, err := s.ImportLocal(within(t, 10*time.Second), v1, "v1"); err != nil {
			t.Fatal(err)
		}
		if m, err := s.st.ReadActive(); err != nil || m.Version != "v1" {
			t.Fatalf("active %+v, %v, want v1", m, err)
		}
	})

	t.Run("import from a folder in one", func(t *testing.T) {
		s := NewSyncer(Config{DataDir: leftover(t)}, nil)
		dir := s.st.releaseDir("incoming")
		baked := filepath.Join(dir, "out", pmtilesName)
		if err := os.MkdirAll(filepath.Dir(baked), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(baked, synthPMTiles(0, 14), 0o644); err != nil {
			t.Fatal(err)
		}
		if at := time.Now().Add(-24 * time.Hour); os.Chtimes(dir, at, at) != nil {
			t.Fatal("cannot age", dir)
		}
		if _, err := s.ImportLocal(within(t, 10*time.Second), baked, "v4"); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("publish", func(t *testing.T) {
		s := NewSyncer(Config{DataDir: leftover(t)}, nil)
		v1, err := s.st.ValidateRelease("v1")
		if err != nil {
			t.Fatal(err)
		}
		err = s.install(within(t, 10*time.Second), v1, "", "", func(m *Manifest) error {
			prune(s)
			return s.st.WritePending(m)
		})
		if err != nil {
			t.Fatal(err)
		}
		prune(s) // from now on, the marker keeps it
		releases(t, s.cfg.DataDir, "v1", "v2", "v3")
	})
}

// deployment stands in for the API server and records the versions it is asked
// to roll out. The first failures requests get a 503.
type deployment struct {
	mu       sync.Mutex
	failures int
	versions []string
}

func (d *deployment) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var patch struct {
		Spec struct {
			Template struct {
				Metadata struct{ Annotations map[string]string }
			}
		}
	}
	err := json.NewDecoder(r.Body).Decode(&patch)
	d.mu.Lock()
	defer d.mu.Unlock()
	if err != nil || d.failures > 0 {
		d.failures--
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	d.versions = append(d.versions, patch.Spec.Template.Metadata.Annotations[PendingAnnotation])
}

func TestUpdatersOfTwoPods(t *testing.T) {
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	v1 := newArtifactServer(t, priv, "v1", 0, 14)
	defer v1.srv.Close()
	v2 := newArtifactServer(t, priv, "v2", 0, 14)
	defer v2.srv.Close()
	d := &deployment{failures: 1}
	api := httptest.NewServer(d)
	defer api.Close()

	cfg := newSyncerFor(t, v1, pub).cfg
	cfg.Namespace, cfg.DeploymentName = "tiles", "maps"
	pods := make([]*Syncer, 2)
	for i := range pods {
		cfg.PodDir = t.TempDir()
		pods[i] = NewSyncer(cfg, &KubeClient{host: api.URL, http: api.Client()})
		if err := pods[i].Bootstrap(within(t, 10*time.Second)); err != nil {
			t.Fatal(err)
		}
	}
	for _, pod := range pods {
		pod.cfg.ManifestURL = v2.srv.URL + "/manifest.json"
	}

	// Both find v2 at once. One downloads it, and one of the two notifications
	// is lost on the way.
	var wg sync.WaitGroup
	failed := make(chan error, len(pods))
	for _, pod := range pods {
		wg.Go(func() {
			if err := pod.updateStep(within(t, 20*time.Second)); err != nil {
				failed <- err
			}
		})
	}
	wg.Wait()
	if len(failed) != 1 {
		t.Fatalf("%d updaters failed, want the one whose notification was lost", len(failed))
	}
	if n := v2.downloads.Load(); n != 1 {
		t.Errorf("downloaded v2 %d times, want once", n)
	}
	if len(d.versions) != 1 || d.versions[0] != "v2" {
		t.Errorf("rolled out %v, want v2 once", d.versions)
	}

	// Only the first pod is replaced. The new one activates v2 and has nothing to
	// do; the other one still serves v1 and asks for its own replacement.
	replace := func(pod *Syncer) {
		t.Helper()
		if err := pod.Bootstrap(within(t, 10*time.Second)); err != nil {
			t.Fatal(err)
		}
	}
	replace(pods[0])
	// It has to ask even if v1 is gone from the volume by then.
	if err := os.RemoveAll(pods[1].st.releaseDir("v1")); err != nil {
		t.Fatal(err)
	}
	for i, want := range []int{1, 2} {
		if err := pods[i].updateStep(within(t, 10*time.Second)); err != nil {
			t.Fatal(err)
		}
		if len(d.versions) != want || d.versions[want-1] != "v2" {
			t.Errorf("after pod %d looked: rolled out %v, want v2 %d times", i, d.versions, want)
		}
	}
	replace(pods[1])
	for _, pod := range pods {
		if err := pod.updateStep(within(t, 10*time.Second)); err != nil {
			t.Fatal(err)
		}
	}
	if n := v2.downloads.Load(); n != 1 || len(d.versions) != 2 {
		t.Errorf("after the rollout: %d downloads and rollouts %v", n, d.versions)
	}
}
