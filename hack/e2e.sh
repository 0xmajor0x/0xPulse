#!/usr/bin/env bash
# Copyright 2026.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# End-to-end test runner for node-health-engine against a kind cluster that
# already exists (`make kind-up` creates it).
#
# The kubeconfig of the user is neither trusted nor changed here. After the
# cluster check the kubeconfig of KIND_CLUSTER is exported into a private file
# and KUBECONFIG points at it for the rest of the script, so that everything
# this script runs (make install, make deploy, kubectl, the integration suite)
# reaches that cluster and nothing else, whatever the current context is.
#
#   IMG=nodehealth-engine/manager:dev \
#   PLUGIN_TAINTS_IMG=nodehealth-engine/plugin-taints:dev \
#   KIND_CLUSTER=nhe \
#   ./hack/e2e.sh
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

IMG="${IMG:-nodehealth-engine/manager:dev}"
PLUGIN_TAINTS_IMG="${PLUGIN_TAINTS_IMG:-nodehealth-engine/plugin-taints:dev}"
PLUGIN_PARAMS_IMG="${PLUGIN_PARAMS_IMG:-nodehealth-engine/plugin-params:dev}"
BUSYBOX_IMG="${BUSYBOX_IMG:-busybox:1.36}"
KIND_CLUSTER="${KIND_CLUSTER:-nhe}"
INTEGRATION_NAMESPACE="${INTEGRATION_NAMESPACE:-nhe-it}"
SYSTEM_NAMESPACE="${SYSTEM_NAMESPACE:-node-health-engine-system}"
SKIP_BUILD="${SKIP_BUILD:-false}"

dump_diagnostics() {
  echo ""
  echo "==================== E2E FAILURE DIAGNOSTICS ===================="
  echo "--- Controller manager logs (last 80 lines) ---"
  kubectl -n "$SYSTEM_NAMESPACE" logs deploy/node-health-engine-controller-manager --tail=80 2>&1 || true
  echo "--- Pods in $INTEGRATION_NAMESPACE ---"
  kubectl -n "$INTEGRATION_NAMESPACE" get pods -o wide 2>&1 || true
  echo "--- NodeTests in $INTEGRATION_NAMESPACE ---"
  kubectl -n "$INTEGRATION_NAMESPACE" get nodetests -o wide 2>&1 || true
  echo "--- CheckRuns in $INTEGRATION_NAMESPACE ---"
  kubectl -n "$INTEGRATION_NAMESPACE" get checkruns -o wide 2>&1 || true
  echo "--- NodeHealths (cluster) ---"
  kubectl get nodehealths -o wide 2>&1 || true
  echo "--- Events in $INTEGRATION_NAMESPACE ---"
  kubectl -n "$INTEGRATION_NAMESPACE" get events --sort-by=.lastTimestamp 2>&1 | tail -30 || true
  echo "================================================================="
}

# `kind get clusters` prints one name per line, and only a whole line counts:
# a cluster whose name contains KIND_CLUSTER (nhe-fresh for nhe) is another
# cluster. Without the cluster the script stops here: `make kind-up` creates
# it, this script never does, and nothing below may reach the cluster of the
# current context instead.
clusters="$(kind get clusters)"
if ! grep -qx -- "$KIND_CLUSTER" <<<"$clusters"; then
  echo "kind cluster '$KIND_CLUSTER' does not exist. Create it first: make kind-up KIND_CLUSTER=$KIND_CLUSTER" >&2
  exit 1
fi

# kind writes the kubeconfig of the cluster into the private file and nowhere
# else: the "Set kubectl context" line it prints refers to that file, not to
# the kubeconfig of the user. The file holds the credentials of the cluster: it
# is removed when the script exits, however it exits.
echo "==> Using kind cluster '$KIND_CLUSTER' through a private kubeconfig"
KUBECONFIG_DIR="$(mktemp -d "${TMPDIR:-/tmp}/nhe-e2e.XXXXXX")"
# cleanup runs on every exit of the script, also a failed one. A later block
# adds its step here and nowhere else: bash replaces an EXIT trap instead of
# stacking one, so a second trap would silently drop the steps of the first.
# The function is invoked through `trap cleanup EXIT` below; shellcheck 0.12
# loses that linkage in a script of this size, so the never-invoked finding is
# disabled for this function alone.
# shellcheck disable=SC2329
cleanup() {
  if [[ "${EXAMPLES_NS_CREATED:-0}" == "1" ]]; then
    kubectl delete namespace "$EXAMPLES_NS" --ignore-not-found >/dev/null 2>&1 || true
  fi
  rm -rf "$KUBECONFIG_DIR"
}
trap cleanup EXIT
KUBECONFIG="$KUBECONFIG_DIR/config"
kind export kubeconfig --name "$KIND_CLUSTER" --kubeconfig "$KUBECONFIG"
chmod 600 "$KUBECONFIG"
export KUBECONFIG

# SKIP_BUILD=true skips this block only. The images must then already be in the
# kind nodes: `make kind-load` builds and puts them there.
if [[ "$SKIP_BUILD" != "true" ]]; then
  echo "==> Building static binaries"
  CGO_ENABLED=0 go build -trimpath -o bin/manager ./cmd
  CGO_ENABLED=0 go build -trimpath -o bin/plugin-taints ./plugins/taints
  CGO_ENABLED=0 go build -trimpath -o bin/plugin-params ./test/plugins/params

  echo "==> Building container images"
  docker build -q -t "$IMG" . >/dev/null
  docker build -q -f plugins/taints/Dockerfile -t "$PLUGIN_TAINTS_IMG" . >/dev/null
  docker build -q -f test/plugins/params/Dockerfile -t "$PLUGIN_PARAMS_IMG" . >/dev/null

  if ! docker image inspect "$BUSYBOX_IMG" >/dev/null 2>&1; then
    docker pull -q "$BUSYBOX_IMG" >/dev/null
  fi

  echo "==> Loading images into kind cluster '$KIND_CLUSTER'"
  ./hack/kind-load.sh --cluster "$KIND_CLUSTER" "$IMG" "$PLUGIN_TAINTS_IMG" "$PLUGIN_PARAMS_IMG" "$BUSYBOX_IMG"
fi
# Runs on every invocation, whatever SKIP_BUILD is: a fresh cluster has neither
# the CRDs nor the manager, and a changed manifest must reach an existing one.
echo "==> Installing CRDs and deploying controller manager"
make install
make deploy IMG="$IMG"
# Re-trigger a rollout so mutable tags like :dev pick up the freshly loaded image.
kubectl -n "$SYSTEM_NAMESPACE" rollout restart deploy/node-health-engine-controller-manager >/dev/null

kubectl -n "$SYSTEM_NAMESPACE" patch deploy/node-health-engine-controller-manager --type=json -p='[{"op":"add","path":"/spec/template/spec/containers/0/args/-","value":"--zap-devel"}]'

# helm lint cannot tell a Kubernetes field from a typo: the rendered chart is
# validated by the API server, with strict field validation. HELM_CHART_DIR
# tells the integration suite to install the chart as well; without it that
# scenario skips itself.
HELM_CHART_DIR=""
if command -v helm >/dev/null 2>&1; then
  echo "==> Validating the rendered Helm chart against the API server"
  helm template node-health-engine charts/node-health-engine | kubectl apply --dry-run=server -f - >/dev/null
  HELM_CHART_DIR="$ROOT_DIR/charts/node-health-engine"
else
  echo "==> helm not found: the rendered chart is neither validated nor installed by the suite"
fi

echo "==> Waiting for controller manager rollout in $SYSTEM_NAMESPACE"
kubectl -n "$SYSTEM_NAMESPACE" rollout status deploy/node-health-engine-controller-manager --timeout=120s

# The examples and the samples are the YAML a user copies: a field the API
# server does not know must fail this script, with the file named, not the
# user later. Every *.yaml of examples/ and config/samples/ goes through a
# server-side dry run with strict field validation, so a renamed field or a
# changed CRD is caught here. Everything is namespaced into node-health: the
# manifests of examples/ carry that namespace themselves, the samples leave
# it to kustomize and get it from -n below. The namespace is created when it
# is missing and deleted on exit - but only when this run created it, so a
# developer who applied the samples keeps them. A namespace still
# terminating from an earlier run is not reusable and stops the script with
# a message instead of a dry-run error.
echo "==> Validating the examples and the samples against the API server"
EXAMPLES_NS="node-health"
EXAMPLES_NS_CREATED=0
if ! kubectl get namespace "$EXAMPLES_NS" >/dev/null 2>&1; then
  # Created through apply, not create: apply stamps the
  # last-applied-configuration annotation, and the Namespace document that
  # every example file carries would warn about its absence on each dry run.
  kubectl create namespace "$EXAMPLES_NS" --dry-run=client -o yaml | kubectl apply -f - >/dev/null
  EXAMPLES_NS_CREATED=1
elif [[ "$(kubectl get namespace "$EXAMPLES_NS" -o jsonpath='{.status.phase}')" != "Active" ]]; then
  echo "namespace $EXAMPLES_NS is still terminating from an earlier run; wait for it to disappear and re-run" >&2
  exit 1
fi
for manifest in examples/*.yaml config/samples/*.yaml; do
  # config/samples/kustomization.yaml is skipped on purpose: it is a
  # kustomize overlay, not a manifest - `kubectl apply -k` reads it, the API
  # server never sees it.
  if [[ "$(basename "$manifest")" == "kustomization.yaml" ]]; then
    continue
  fi
  echo "    $manifest"
  kubectl apply --dry-run=server --validate=strict -n "$EXAMPLES_NS" -f "$manifest" >/dev/null
done
# Name the API server this run targets: one line that the log of every e2e
# and matrix run carries, so a scenario that fails names the version it ran on.
# A failed read must be noticeable: the error of the read goes to stderr and
# the log line still marks the version as unknown, but the script keeps going
# - the suite decides the result.
version_err="$(mktemp "${TMPDIR:-/tmp}/nhe-e2e-version.XXXXXX")"
server_version="$(kubectl version --output=yaml 2>"$version_err" |
  awk '/^serverVersion:/{seen=1} seen && /gitVersion:/{print $2; exit}')" || true
if [ -n "$server_version" ]; then
  echo "==> Kubernetes $server_version on cluster $KIND_CLUSTER"
else
  {
    echo "==> Kubernetes version could not be read on cluster $KIND_CLUSTER:"
    if [ -s "$version_err" ]; then
      sed 's/^/    /' "$version_err"
    else
      echo "    kubectl version --output=yaml printed no serverVersion"
    fi
  } >&2
  echo "==> Kubernetes version unknown on cluster $KIND_CLUSTER"
fi
rm -f "$version_err"

echo "==> Running integration test suite"
set +e
INTEGRATION_NAMESPACE="$INTEGRATION_NAMESPACE" \
TAINTS_PLUGIN_IMAGE="$PLUGIN_TAINTS_IMG" \
PARAMS_PLUGIN_IMAGE="$PLUGIN_PARAMS_IMG" \
BUSYBOX_IMAGE="$BUSYBOX_IMG" \
HELM_CHART_DIR="$HELM_CHART_DIR" \
go test -tags=integration -v -count=1 -timeout=10m ./test/integration/...
rc=$?
set -e

if [[ "$rc" -ne 0 ]]; then
  dump_diagnostics
fi
exit "$rc"
