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

# Copies local docker images into every node of a kind cluster.
#
#   hack/kind-load.sh --cluster nhe img1:tag img2:tag
#
# `kind load docker-image` fails with "ctr: content digest ... not found"
# on Docker installations that use the containerd image store, so the images
# are streamed into the nodes' containerd directly instead.
set -euo pipefail

CLUSTER="nhe"
while [[ $# -gt 0 ]]; do
  case "$1" in
    --cluster) CLUSTER="$2"; shift 2 ;;
    -*) echo "unknown flag: $1" >&2; exit 2 ;;
    *) break ;;
  esac
done
if [[ $# -eq 0 ]]; then
  echo "usage: $0 [--cluster name] image[:tag]..." >&2
  exit 2
fi

nodes=$(docker ps --filter "label=io.x-k8s.kind.cluster=$CLUSTER" --format '{{.Names}}')
if [[ -z "$nodes" ]]; then
  echo "no kind cluster named '$CLUSTER' is running" >&2
  exit 1
fi

for image in "$@"; do
  for node in $nodes; do
    echo "Loading $image into $node"
    docker save "$image" | docker exec -i "$node" ctr -n k8s.io images import - >/dev/null
  done
done
