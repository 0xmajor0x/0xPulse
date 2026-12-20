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

# Builds and publishes the daily dependency report issue.
#
#   VULN_EXIT=1 TIDY_EXIT=0 \
#   VULN_LOG="$RUNNER_TEMP/vuln.log" TIDY_LOG="$RUNNER_TEMP/tidy.log" \
#   GH_TOKEN=... GH_REPO=owner/repo \
#   hack/dependency-report.sh
#
# The inputs come through the environment: VULN_EXIT and TIDY_EXIT (the exit
# codes of govulncheck and `go mod tidy -diff`; unset reads as unknown),
# VULN_LOG and TIDY_LOG (their outputs; a missing or empty file is an empty
# log), GH_TOKEN and GH_REPO for `gh`, and REPORT_DIR for the directory the
# body is written to (default: the directory of the logs).
#
# A third check runs here: the newest released minor of
# sigs.k8s.io/controller-runtime on the module proxy (timeout 60) against
# the version go.mod requires. A newer minor, or a check that could not
# run, keeps the report issue open; the section links docs/dependencies.md,
# the document the upgrade pull request is made from.
#
# An issue body is limited to 65536 characters, and both logs go into one
# body. They therefore share one budget: the body is rendered once with
# empty logs and no notice to measure the fixed part, and what is left of
# max_body (65000 bytes) after the fixed part and the two cut notices at
# their longest is split between the logs, half each plus whatever the other
# leaves unused. A log above its share is cut at its last newline and the
# body says so. The guard before the first `gh` call keeps an oversized body
# from reaching GitHub at all: it turns a red create into a red run with an
# error annotation instead.
set -euo pipefail

title="Dependency report: vulnerabilities or drift"
max_body=65000
notice_allowance=400

vuln_log="${VULN_LOG:-}"
tidy_log="${TIDY_LOG:-}"

report_dir="${REPORT_DIR:-}"
if [[ -z "$report_dir" ]]; then
  if [[ -n "$vuln_log" ]]; then
    report_dir="$(dirname "$vuln_log")"
  elif [[ -n "$tidy_log" ]]; then
    report_dir="$(dirname "$tidy_log")"
  else
    report_dir="$PWD"
  fi
fi
body="$report_dir/report.md"
vuln_cut="$report_dir/vuln.log.cut"
tidy_cut="$report_dir/tidy.log.cut"
vuln_empty="$report_dir/vuln.log"
tidy_empty="$report_dir/tidy.log"

# A missing or empty file is an empty log: resolve_log prints the path to
# read, and creates the empty file it falls back to when the path is unset
# or names no file.
resolve_log() { # $1: the path from the environment, $2: the fallback file
  if [[ -n "$1" && -f "$1" ]]; then
    printf '%s\n' "$1"
  else
    : > "$2"
    printf '%s\n' "$2"
  fi
}
vuln_src="$(resolve_log "$vuln_log" "$vuln_empty")"
tidy_src="$(resolve_log "$tidy_log" "$tidy_empty")"

today="$(date -u +%Y-%m-%d)"

# The third check, run before the budget is measured so that the section it
# may add is part of the measured fixed part of the body: the newest
# released minor of controller-runtime on the module proxy against the
# version go.mod requires. The Kubernetes libraries move together with it
# (docs/dependencies.md), so a newer minor keeps the report issue open, and
# so does a check that could not run - a report that could not run is not a
# clean report.
cr_module="sigs.k8s.io/controller-runtime"
cr_stderr="$report_dir/cr-stderr.log"
cr_step="the list of versions"
cr_status=0
cr_versions="$(timeout 60 go list -m -versions "$cr_module" 2>"$cr_stderr")" || cr_status=$?
cr_required=""
if [[ "$cr_status" -eq 0 ]]; then
  cr_step="the required version"
  cr_required="$(timeout 60 go list -m -f '{{.Version}}' "$cr_module" 2>>"$cr_stderr")" || cr_status=$?
fi

# Final releases only: a pre-release tag does not make a minor released.
cr_newest="$(printf '%s\n' "$cr_versions" | cut -d' ' -f2- | tr ' ' '\n' |
  { grep -E '^v[0-9]+\.[0-9]+\.[0-9]+$' || true; } | LC_ALL=C sort -V | tail -n 1)"
cr_newest_minor=""
if [[ "$cr_newest" =~ ^v[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
  cr_newest_minor="${cr_newest%.*}"
fi
cr_required_minor=""
if [[ "$cr_required" =~ ^v[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
  cr_required_minor="${cr_required%.*}"
fi

cr_dirty=false
cr_summary="the check could not run"
cr_section=""
if [[ -z "$cr_newest_minor" || -z "$cr_required_minor" ]]; then
  cr_dirty=true
  if [[ "$cr_status" -ne 0 ]]; then
    reason="$(head -c 300 "$cr_stderr" | tr '\n' ' ' | awk '{$1=$1; print}')"
    reason="the go list call for $cr_step exited $cr_status: ${reason:-no output}"
  elif [[ -z "$cr_newest_minor" ]]; then
    reason="the module proxy named no released version of $cr_module"
  else
    reason="$cr_required is not a released version"
  fi
  cr_section="The controller-runtime check could not run: $reason.
A report that could not run is not a clean report, so this issue stays open until the check has run once."
elif [[ "$cr_newest_minor" != "$cr_required_minor" ]]; then
  cr_dirty=true
  cr_summary="newest minor $cr_newest_minor, this tree on $cr_required"
  cr_section="controller-runtime $cr_newest_minor is released; this tree is on $cr_required.
The Kubernetes libraries move with it: controller-runtime, k8s.io/api, k8s.io/apimachinery and k8s.io/client-go are built against one minor each and move in one step, and one library bumped alone does not compile.
The upgrade is one pull request; the work list and the acceptance live in [docs/dependencies.md](docs/dependencies.md)."
else
  cr_summary="newest minor $cr_newest_minor, this tree on $cr_required"
fi

# render_body VULN_FILE TIDY_FILE VULN_NOTICE TIDY_NOTICE CR_SUMMARY CR_SECTION
# A notice is "kept of total" for a log that was cut, empty for one that was
# not. The summary names the minors of controller-runtime; the section is
# empty when the tree is on the newest released minor and the check ran.
render_body() {
  {
    echo "Automated dependency report of $today."
    echo
    echo "- \`govulncheck ./...\` — exit ${VULN_EXIT:-unknown}"
    echo "- \`go mod tidy -diff\` — exit ${TIDY_EXIT:-unknown}"
    echo "- \`controller-runtime\` — $5"
    echo
    echo "## govulncheck output"
    echo
    echo '```'
    cat "$1"
    echo '```'
    if [[ -n "$3" ]]; then
      echo
      echo "_The govulncheck output was cut: $3 bytes kept._"
    fi
    echo
    echo "## go mod tidy -diff output"
    echo
    echo '```'
    cat "$2"
    echo '```'
    if [[ -n "$4" ]]; then
      echo
      echo "_The go mod tidy -diff output was cut: $4 bytes kept._"
    fi
    if [[ -n "$6" ]]; then
      echo
      echo "## controller-runtime"
      echo
      echo "$6"
    fi
  } > "$body"
}

# The fixed part of the body is measured, not assumed: the render with empty
# logs and no notice.
: > "$vuln_cut"
: > "$tidy_cut"
render_body "$vuln_cut" "$tidy_cut" "" "" "$cr_summary" "$cr_section"
overhead="$(wc -c < "$body")"

budget=$((max_body - overhead - notice_allowance))
if [[ "$budget" -lt 0 ]]; then
  budget=0
fi
share=$((budget / 2))

vuln_len="$(wc -c < "$vuln_src")"
tidy_len="$(wc -c < "$tidy_src")"

# cut_log SRC DST SHARE: at most SHARE bytes of SRC into DST. A log longer
# than its share is cut at the last newline of the prefix (the partial last
# line of a cut is dropped); a prefix without any newline is kept by bytes.
cut_log() {
  local src="$1" dst="$2" cut_share="$3" total tail_byte last_line kept
  total="$(wc -c < "$src")"
  if [[ "$total" -le "$cut_share" ]]; then
    cat "$src" > "$dst"
    return
  fi
  head -c "$cut_share" "$src" > "$dst"
  tail_byte="$(tail -c 1 "$dst" | od -An -tu1 | tr -d '[:space:]')"
  if [[ "$tail_byte" != "10" && "$(wc -l < "$dst")" -gt 0 ]]; then
    # The cut landed inside a line and the prefix holds complete lines:
    # drop the partial last one.
    last_line="$(LC_ALL=C awk 'END { print length($0) }' "$dst")"
    kept=$(( $(wc -c < "$dst") - last_line ))
    truncate -s "$kept" "$dst"
  fi
}

# Half of the budget each, plus whatever the other log leaves unused of its
# half.
vuln_kept_half="$vuln_len"
if [[ "$vuln_kept_half" -gt "$share" ]]; then
  vuln_kept_half="$share"
fi
tidy_kept_half="$tidy_len"
if [[ "$tidy_kept_half" -gt "$share" ]]; then
  tidy_kept_half="$share"
fi
vuln_share=$((share + share - tidy_kept_half))
tidy_share=$((share + share - vuln_kept_half))

cut_log "$vuln_src" "$vuln_cut" "$vuln_share"
cut_log "$tidy_src" "$tidy_cut" "$tidy_share"
vuln_kept="$(wc -c < "$vuln_cut")"
tidy_kept="$(wc -c < "$tidy_cut")"

vuln_notice=""
tidy_notice=""
if [[ "$vuln_kept" -lt "$vuln_len" ]]; then
  vuln_notice="$vuln_kept of $vuln_len"
fi
if [[ "$tidy_kept" -lt "$tidy_len" ]]; then
  tidy_notice="$tidy_kept of $tidy_len"
fi

render_body "$vuln_cut" "$tidy_cut" "$vuln_notice" "$tidy_notice" "$cr_summary" "$cr_section"

# The guard before every `gh` call: nothing is created or edited above the
# limit, and the message says by how much.
body_bytes="$(wc -c < "$body")"
if [[ "$body_bytes" -gt "$max_body" ]]; then
  echo "::error::the dependency report body is $body_bytes bytes, above $max_body"
  exit 1
fi

# The number of the open report issue, empty when none is open: gh prints
# one compact JSON object per issue, the first object whose title is exactly
# the title of the report wins.
number="$(gh issue list --state open --limit 200 --json number,title |
  LC_ALL=C awk -v title="$title" '
    { text = text $0 }
    END {
      while ((start = index(text, "\"number\":")) > 0) {
        text = substr(text, start + 9)
        if (!match(text, /^[0-9]+/)) { exit }
        num = substr(text, 1, RLENGTH)
        text = substr(text, RLENGTH + 1)
        if (!match(text, /^,"title":"[^"]*"/)) { exit }
        if (substr(text, 11, RLENGTH - 11) == title) { print num; exit }
        text = substr(text, RLENGTH)
      }
    }')"

dirty=false
if [[ "${VULN_EXIT:-1}" != "0" || "${TIDY_EXIT:-1}" != "0" || "$cr_dirty" == true ]]; then
  dirty=true
fi

if [[ "$dirty" == true ]]; then
  if [[ -n "$number" ]]; then
    gh issue edit "$number" --title "$title" --body-file "$body"
    echo "Updated the report issue #$number"
  else
    gh issue create --title "$title" --body-file "$body"
    echo "Opened a new report issue"
  fi
else
  if [[ -n "$number" ]]; then
    gh issue close "$number" --comment "All three checks are clean as of $today. Closing."
    echo "Closed the report issue #$number"
  else
    echo "All three checks are clean, nothing to report"
  fi
fi
