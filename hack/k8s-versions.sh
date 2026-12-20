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

# Reads hack/k8s-versions.txt, the list of the Kubernetes minors this
# repository supports and is tested on.
#
#   hack/k8s-versions.sh image <minor>   Print the kind node image of that
#                                        minor; exits non-zero when the minor
#                                        is not listed.
#   hack/k8s-versions.sh minors          Print the minors, oldest first, one
#                                        per line.
set -euo pipefail

DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
FILE="$DIR/k8s-versions.txt"

usage() {
  echo "usage: $0 image <minor>" >&2
  echo "       $0 minors" >&2
  exit 2
}

if [[ ! -f "$FILE" ]]; then
  echo "missing $FILE" >&2
  exit 1
fi

case "${1:-}" in
  image)
    minor="${2:-}"
    [[ -n "$minor" ]] || usage
    # One line per minor: "<minor> <image>"; comments and blank lines are
    # skipped.
    image="$(awk -v m="$minor" '!/^#/ && NF >= 2 && $1 == m { print $2 }' "$FILE")"
    if [[ -z "$image" ]]; then
      echo "no image listed for minor $minor in $FILE" >&2
      exit 1
    fi
    echo "$image"
    ;;
  minors)
    awk '!/^#/ && NF >= 2 { print $1 }' "$FILE" | sort -V
    ;;
  *)
    usage
    ;;
esac
