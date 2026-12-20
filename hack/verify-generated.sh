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

# Compares the generated files of the tree with what the kubebuilder markers
# produce: the CRDs of config/crd/bases/, their manual copies under
# charts/node-health-engine/crds/, the RBAC role and the DeepCopy methods of
# api/v1alpha1. controller-gen runs against a temporary directory; the tree
# is never written. `make verify-generated` runs this, and the job
# "Generated files" of .github/workflows/lint.yml runs it on every pull
# request.
#
#   hack/verify-generated.sh bin/controller-gen
set -euo pipefail

usage() {
  echo "usage: $0 <path to controller-gen>" >&2
  exit 2
}

[[ $# -eq 1 ]] || usage

# The argument may be relative to the directory the caller is in; the script
# itself changes to the root of the repository below.
gen="$1"
if [[ "$gen" != /* ]]; then
  gen="$PWD/$gen"
fi

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$root"

if [[ ! -x "$gen" ]]; then
  echo "controller-gen is not executable: $gen (make verify-generated builds it)" >&2
  exit 2
fi

tmp="$(mktemp -d "${TMPDIR:-/tmp}/nhe-verify-generated.XXXXXX")"
# One cleanup function, one EXIT trap: bash replaces an EXIT trap instead of
# stacking one, so a second trap anywhere below would silently drop this one.
cleanup() {
  rm -rf "$tmp"
}
trap cleanup EXIT

mkdir -p "$tmp/crd" "$tmp/rbac" "$tmp/obj"
# Exactly the arguments of the manifests and generate targets of the Makefile.
"$gen" rbac:roleName=manager-role crd:allowDangerousTypes=true webhook paths="./..." \
  output:crd:artifacts:config="$tmp/crd" output:rbac:artifacts:config="$tmp/rbac"
"$gen" object:headerFile=hack/boilerplate.go.txt,year="$(date +%Y)" paths="./..." output:dir="$tmp/obj"

drifted=0

# check_file prints the drift line and the diff when the in-tree file is not
# what controller-gen generated. A file missing on either side is drift too:
# diff says so on its own, and the exit status of either kind is 1 or 2.
check_file() {
  local path="$1" generated="$2" out
  if ! out="$(diff -u "$path" "$generated" 2>&1)"; then
    drifted=$((drifted + 1))
    echo "drift: $path is not what the markers generate"
    printf '%s\n' "$out"
  fi
}

for path in config/crd/bases/*.yaml; do
  [[ -e "$path" ]] || continue
  check_file "$path" "$tmp/crd/$(basename "$path")"
done

# The manual copies of the CRDs under the chart, against the same output. A
# copy without a generated counterpart, and a generated CRD without a copy,
# are drift as well.
for path in charts/node-health-engine/crds/*.yaml; do
  [[ -e "$path" ]] || continue
  base="$(basename "$path")"
  if [[ ! -e "$tmp/crd/$base" ]]; then
    drifted=$((drifted + 1))
    echo "drift: $path is not what the markers generate"
    echo "the markers generate no CRD of this name; delete it from charts/node-health-engine/crds/"
    continue
  fi
  check_file "$path" "$tmp/crd/$base"
done
for generated in "$tmp/crd"/*.yaml; do
  [[ -e "$generated" ]] || continue
  base="$(basename "$generated")"
  if [[ ! -e "charts/node-health-engine/crds/$base" ]]; then
    drifted=$((drifted + 1))
    echo "drift: charts/node-health-engine/crds/$base is not what the markers generate"
    echo "the markers generate this CRD; copy it to charts/node-health-engine/crds/"
  fi
done

check_file config/rbac/role.yaml "$tmp/rbac/role.yaml"
# The object generator writes one flat zz_generated.deepcopy.go into
# output:dir (a single package, api/v1alpha1, carries the object:generate
# marker); the tree file is compared against it directly.
check_file api/v1alpha1/zz_generated.deepcopy.go "$tmp/obj/zz_generated.deepcopy.go"

if [[ "$drifted" -gt 0 ]]; then
  echo "::error::${drifted} generated file(s) differ from their markers: run make manifests generate, then copy the CRDs to charts/node-health-engine/crds/ and the rules to charts/node-health-engine/templates/clusterrole.yaml"
  exit 1
fi
