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

# Prints the release notes of one tag: the merge titles of the pull requests
# merged since the previous tag.
#
#   hack/release-notes.sh <previous tag> <tag>
#   hack/release-notes.sh <tag>          # no previous tag: from the root commit
#
# Both arguments are commit-ish that git resolves in the current repository
# (tags in practice; a branch or a bare commit works too, which is what the
# dry run of the release workflow passes). The output is one "## <tag>"
# heading and one bullet per pull request merge on the first-parent chain
# between the two refs: `git log --first-parent <prev>..<tag>`, every subject
# with a trailing "(#N)" becomes "<subject without it> (#N)". A subject
# without the trailing "(#N)" is not a pull request merge and is left out.
# The script reads the local repository only: it needs no token and talks to
# nothing.
set -euo pipefail

usage() {
  echo "usage: hack/release-notes.sh [<previous tag>] <tag>" >&2
}

if [[ $# -lt 1 || $# -gt 2 ]]; then
  usage
  exit 2
fi

if [[ $# -eq 2 ]]; then
  prev="$1"
  tag="$2"
else
  prev=""
  tag="$1"
fi

if [[ -z "$tag" ]]; then
  echo "release-notes: the tag argument is empty" >&2
  usage
  exit 2
fi

if ! git rev-parse -q --verify "${tag}^{commit}" >/dev/null; then
  echo "release-notes: git resolves no commit behind '$tag'" >&2
  exit 2
fi

if [[ -n "$prev" ]] && ! git rev-parse -q --verify "${prev}^{commit}" >/dev/null; then
  echo "release-notes: git resolves no commit behind '$prev'" >&2
  exit 2
fi

printf '## %s\n' "$tag"

if [[ -n "$prev" ]]; then
  range="$prev..$tag"
else
  range="$tag"
fi

# The first-parent chain between the previous tag and this one holds the
# merge commits of the pull requests (and anything merged straight onto the
# branch); the trailing "(#N)" marks the pull request merges. The greedy
# match keeps the last number: "a (#1) (#2)" is the title "a (#1)".
while IFS= read -r subject; do
  if [[ "$subject" =~ ^(.*)\ \(#([0-9]+)\)$ ]]; then
    printf -- '- %s (#%s)\n' "${BASH_REMATCH[1]}" "${BASH_REMATCH[2]}"
  fi
done < <(git log --first-parent --format=%s "$range")
