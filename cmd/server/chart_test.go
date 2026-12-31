package main

import (
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

func TestChartCacheWiring(t *testing.T) {
	helm, err := exec.LookPath("helm")
	if err != nil {
		t.Skip("helm is not installed")
	}

	chart := filepath.Join("..", "..", "helm", "streetcryptid-map-server")
	for _, claim := range []string{"", "existing-cache"} {
		cmd := exec.Command(helm, "template", "maps", chart, "--set", "tiles.autoUpdate.enabled=false", "--set", "persistence.cache.existingClaim="+claim)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("helm: %v\n%s", err, out)
		}
		text := string(out)
		for _, want := range []string{
			"BUNDLE_CACHE_MAX_BYTES\n              value: \"4294967296\"",
			"BUNDLE_MAX_BYTES\n              value: \"67108864\"",
			"BUNDLE_MAX_BUILDS\n              value: \"24\"",
			"BUNDLE_QUEUE_WAIT\n              value: \"15s\"",
			"MEMORY_LIMIT_BYTES\n              valueFrom:\n                resourceFieldRef:\n                  containerName: map-api\n                  resource: limits.memory",
			"TILE_DATA_DIR\n              value: \"/data\"",
			"mountPath: /data\n              readOnly: true",
			"cpu: \"8\"\n              memory: 6Gi",
			"cpu: \"4\"\n              memory: 512Mi", // the bootstrap hashes on every core
		} {
			if !strings.Contains(text, want) {
				t.Errorf("missing rendered config %q", want)
			}
		}
		if claim == "" {
			if !strings.Contains(text, "storage: 6Gi") || !strings.Contains(text, "claimName: maps-streetcryptid-map-server-cache") {
				t.Fatal("cache PVC not mounted")
			}
		} else {
			if !strings.Contains(text, "claimName: existing-cache") || strings.Contains(text, "name: maps-streetcryptid-map-server-cache\n") {
				t.Fatal("existing claim not respected")
			}
		}
	}
}

// Every container finds the release that the init container pinned for the pod.
func TestChartPinsRelease(t *testing.T) {
	helm, err := exec.LookPath("helm")
	if err != nil {
		t.Skip("helm is not installed")
	}
	out, err := exec.Command(helm, "template", "maps", filepath.Join("..", "..", "helm", "streetcryptid-map-server"),
		"--show-only", "templates/deployment.yaml", "--set", "tiles.manifestURL=https://example.com/manifest.json",
		"--set", "tiles.publicKey=00").CombinedOutput()
	if err != nil {
		t.Fatalf("helm: %v\n%s", err, out)
	}
	for want, n := range map[string]int{
		"- name: TILE_POD_DIR\n              value: /release\n":                              3, // not Martin
		"- name: release\n              mountPath: /release\n":                               4,
		"- name: release\n              mountPath: /release\n              readOnly: true\n": 3, // not the init container
		"- /release/current/planet.pmtiles\n":                                                1,
		"- name: release\n          emptyDir:\n":                                             1,
	} {
		if got := strings.Count(string(out), want); got != n {
			t.Errorf("%d times %q, want %d", got, want, n)
		}
	}
}

func TestChartReplicas(t *testing.T) {
	helm, err := exec.LookPath("helm")
	if err != nil {
		t.Skip("helm is not installed")
	}
	render := func(set ...string) (string, error) {
		args := []string{"template", "maps", filepath.Join("..", "..", "helm", "streetcryptid-map-server"),
			"--show-only", "templates/deployment.yaml", "--set", "tiles.autoUpdate.enabled=false"}
		for _, value := range set {
			args = append(args, "--set", value)
		}
		out, err := exec.Command(helm, args...).CombinedOutput()
		return string(out), err
	}
	one, err := render()
	if err != nil {
		t.Fatalf("helm: %v\n%s", err, one)
	}
	two, err := render("replicaCount=2")
	if err != nil {
		t.Fatalf("helm: %v\n%s", err, two)
	}
	if !strings.Contains(two, "\n  replicas: 2\n") {
		t.Error("replicaCount=2 not rendered")
	}
	// Adding a pod must not restart the first one.
	if strings.Replace(two, "\n  replicas: 2\n", "\n  replicas: 1\n", 1) != one {
		t.Error("replicaCount changes more than the number of pods")
	}
	const affinity = "podAffinity:\n          requiredDuringSchedulingIgnoredDuringExecution:\n            - topologyKey: kubernetes.io/hostname"
	for _, want := range []string{
		"strategy:\n    type: RollingUpdate\n    rollingUpdate:\n      maxSurge: 1\n      maxUnavailable: 0\n",
		affinity,
		"terminationGracePeriodSeconds: 105\n", // 10 s of preStop, 90 s of httpWriteTimeout
		"sleep:\n                seconds: 10\n",
		"sleep:\n                seconds: 15 ",
	} {
		if !strings.Contains(one, want) {
			t.Errorf("missing %q", want)
		}
	}

	own, err := render("affinity.nodeAffinity.x=own", "strategy.type=Recreate")
	if err != nil {
		t.Fatalf("helm: %v\n%s", err, own)
	}
	if strings.Contains(own, "podAffinity") || !strings.Contains(own, "affinity:\n        nodeAffinity:\n          x: ") {
		t.Error("affinity from the values not used as it is")
	}
	// Kubernetes rejects Recreate beside rollingUpdate, which is a default here.
	if !strings.Contains(own, "type: Recreate\n") || strings.Contains(own, "rollingUpdate") {
		t.Error("strategy.type=Recreate still renders rollingUpdate")
	}
	for _, bad := range []string{"replicaCount=0", "strategy.type=OnDelete"} {
		if out, err := render(bad); err == nil {
			t.Errorf("schema accepted %s:\n%s", bad, out)
		}
	}
}

func TestChartBakeStagesAreIndependent(t *testing.T) {
	helm, err := exec.LookPath("helm")
	if err != nil {
		t.Skip("helm is not installed")
	}
	chart := filepath.Join("..", "..", "helm", "streetcryptid-map-server")
	common := []string{
		"template", "maps", chart,
		"--set", "tiles.autoUpdate.enabled=false",
		"--set", "tiles.bake.enabled=true",
		"--set", "tiles.bake.s3.endpoint=http://s3.example:8333",
		"--set", "tiles.bake.s3.bucket=scratch-map-bakes",
		"--set", "tiles.bake.s3.credentialsSecret=map-bake-s3",
	}
	stale := exec.Command(helm, append(append([]string{}, common...), "--set", "tiles.bake.image.tag=0.6.0")...)
	if out, err := stale.CombinedOutput(); err == nil || !strings.Contains(string(out), "must match chart appVersion") {
		t.Fatalf("chart accepted an older image without the checkpoint runner: %v\n%s", err, out)
	}
	for _, stage := range []struct {
		file, want, forbidden string
	}{
		{"bake-cronjob.yaml", `- "build"`, "name: tiles"},
		{"bake-import-cronjob.yaml", `args: ["import"]`, "name: scratch"},
	} {
		cmd := exec.Command(helm, append(append([]string{}, common...), "--show-only", "templates/"+stage.file)...)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("helm: %v\n%s", err, out)
		}
		text := string(out)
		if !strings.Contains(text, stage.want) || !strings.Contains(text, "backoffLimit: 6") {
			t.Fatalf("%s missing resumable stage configuration:\n%s", stage.file, text)
		}
		if strings.Contains(text, stage.forbidden) || strings.Contains(text, "initContainers:") {
			t.Fatalf("%s couples builder and serving-volume lifetimes:\n%s", stage.file, text)
		}
	}
}

// Everything that may remove releases has to know how many to keep.
func TestChartRetainsReleases(t *testing.T) {
	helm, err := exec.LookPath("helm")
	if err != nil {
		t.Skip("helm is not installed")
	}
	out, err := exec.Command(helm, "template", "maps", filepath.Join("..", "..", "helm", "streetcryptid-map-server"),
		"--set", "tiles.autoUpdate.enabled=false", "--set", "tiles.retainReleases=4",
		"--set", "tiles.terrainBake.enabled=true", "--set", "tiles.bake.enabled=true",
		"--set", "tiles.bake.s3.endpoint=http://s3.example:8333", "--set", "tiles.bake.s3.bucket=bakes",
		"--set", "tiles.bake.s3.credentialsSecret=map-bake-s3").CombinedOutput()
	if err != nil {
		t.Fatalf("helm: %v\n%s", err, out)
	}
	volume := regexp.MustCompile(`- name: TILE_DATA_DIR\n`)
	retain := regexp.MustCompile(`- name: TILE_RETAIN_RELEASES\n +value: "4"\n`)
	// The init container and both imports. The API only reads the volume.
	if v, r := len(volume.FindAll(out, -1)), len(retain.FindAll(out, -1)); v != 4 || r != 3 {
		t.Errorf("%d containers use the tile volume and %d know what to keep, want 4 and 3", v, r)
	}
}
