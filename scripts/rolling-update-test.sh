#!/usr/bin/env bash
# Runs two pods of the chart in a throwaway kind cluster, has a data update replace
# them one by one while users keep asking for tiles, and fails if a request does.
# Needs docker, kind, kubectl, helm and go. Your own kubeconfig is not touched.
set -euo pipefail
cd "$(dirname "$0")/.."

CHART=helm/streetcryptid-map-server
VERSION="$(sed -n 's/^appVersion: "\(.*\)"$/\1/p' "$CHART/Chart.yaml")"
IMAGE="localhost/map-server:$VERSION" # built here, so it cannot be pulled by mistake
WORK="$(mktemp -d)"
export KUBECONFIG="$WORK/kubeconfig"

finish() {
  local status=$?
  if [[ $status -ne 0 ]]; then
    kubectl get pods,pvc,events -o wide || true
    kubectl describe pods -l app.kubernetes.io/component=api || true
    kubectl logs -l app.kubernetes.io/component=api --all-containers --prefix --tail=30 || true
    kubectl logs import-first || true
  fi
  kind delete cluster --name map-server-test
  rm -rf "$WORK"
  exit "$status"
}
trap finish EXIT

docker build --build-arg RUN_TESTS=false -t "$IMAGE" . &
kind create cluster --name map-server-test --wait 2m
wait $!
kind load docker-image --name map-server-test "$IMAGE"

# Installed like production: bake mode, and no data until the first import.
helm install maps "$CHART" --set fullnameOverride=maps --set replicaCount=2 \
  --set image.repository=localhost/map-server --set networkPolicy.enabled=false \
  --set api.rateLimitPerSec=1000000 --set api.rateLimitBurst=1000000 \
  --set tiles.autoUpdate.enabled=false --set tiles.bake.enabled=true --set tiles.bake.import.suspend=true \
  --set tiles.bake.s3.endpoint=http://unused.invalid,tiles.bake.s3.bucket=unused,tiles.bake.s3.credentialsSecret=unused
go run ./cmd/fixture-server -write "$WORK/planet.pmtiles"
kubectl create configmap fixture --from-file="$WORK/planet.pmtiles"

pods() { kubectl get pods -l app.kubernetes.io/component=api -o name; }

# import_planet installs the fixture as a release, which replaces the pods, and
# returns once the new ones serve and the old ones are gone.
import_planet() {
  local old
  old="$(pods)"
  kubectl apply -f - <<YAML
apiVersion: v1
kind: Pod
metadata: { name: import-$1 }
spec:
  restartPolicy: Never
  serviceAccountName: maps
  securityContext: { runAsUser: 65532, runAsGroup: 65532, fsGroup: 65532 }
  containers:
    - name: import
      image: $IMAGE
      args: [tiles, import, /fixture/planet.pmtiles, $1]
      env:
        - { name: TILE_DATA_DIR, value: /data }
        - { name: POD_NAMESPACE, value: default }
        - { name: DEPLOYMENT_NAME, value: maps }
      volumeMounts:
        - { name: tiles, mountPath: /data }
        - { name: fixture, mountPath: /fixture }
  volumes:
    - { name: tiles, persistentVolumeClaim: { claimName: maps-tiles } }
    - { name: fixture, configMap: { name: fixture } }
YAML
  kubectl wait "pod/import-$1" --for=jsonpath='{.status.phase}'=Succeeded --timeout=2m
  kubectl rollout status deployment/maps --timeout=4m
  # shellcheck disable=SC2086 # one argument per pod
  kubectl wait --for=delete $old --timeout=3m
}

echo "== first import"
import_planet first

echo "== a data update under load"
ADDRESS="$(kubectl get service maps -o jsonpath='{.spec.clusterIP}'):8080"
# A new connection per request, as from different users.
kubectl run users --image=curlimages/curl:8.11.1 --restart=Never --env="ADDRESS=$ADDRESS" --command -- sh -c '
  user() {
    n=0
    until [ -e /tmp/stop ]; do
      n=$((n + 1))
      for path in planet/0/0/0 planet/bundle/v3/164/357/14 "planet/bundle/v4/$((n % 1000))/$1/12"; do
        curl -fsS --max-time 20 -o /dev/null "http://$ADDRESS/$path" && echo ok || echo "FAILED $path"
      done
    done
  }
  for u in 1 2 3 4; do user $u & done
  wait'
kubectl wait pod/users --for=condition=Ready --timeout=1m
import_planet second
kubectl exec users -- touch /tmp/stop
kubectl wait pod/users --for=jsonpath='{.status.phase}'=Succeeded --timeout=1m
kubectl logs users >"$WORK/users.log"

served="$(grep -c '^ok$' "$WORK/users.log" || true)"
failed="$(grep -vc '^ok$' "$WORK/users.log" || true)"
echo "== $served requests served, $failed lines of failures"
grep -v '^ok$' "$WORK/users.log" | head -20 || true
[[ "$failed" -eq 0 && "$served" -ge 500 ]]
