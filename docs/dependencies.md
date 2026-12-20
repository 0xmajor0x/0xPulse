# Dependencies that move together

The operator is built on `sigs.k8s.io/controller-runtime` and the three
Kubernetes libraries `k8s.io/api`, `k8s.io/apimachinery` and `k8s.io/client-go`.
The four modules move together: controller-runtime v0.25 is built against the
Kubernetes libraries v0.37, and client-go v0.37 speaks to every Kubernetes
minor of the compatibility matrix (1.36, 1.37 and 1.38, `hack/k8s-versions.txt`).
That pairing is why the four `go.mod` lines change in one pull request or not
at all: #66, #69 and #70 bumped one library each to v0.38.0 and none of them
compiled, because `sigs.k8s.io/structured-merge-diff` changes its major version
between the two pairings and controller-runtime v0.25 still wants v6.

Since #71 Dependabot ignores the minors and majors of `k8s.io/*` and of
`sigs.k8s.io/controller-runtime`, nothing opens a pull request for the move.
The reminder is the daily dependency report instead: its third check compares
the newest released minor of controller-runtime on the module proxy with the
minor `go.mod` requires, and a newer minor keeps the report issue open with a
section naming both versions. This document is the work list that the report
links; the upgrade pull request is made from it.

## The work list, when the report names a newer minor

1. Read the release notes of the new controller-runtime minor for the breaking
   changes. The API shapes that T10 in `AGENTS.md` records are the ones v0.25
   needed: `controller.Options`, `event.TypedUpdateEvent`, the recorder
   (`GetEventRecorderFor` behind `//nolint:staticcheck`), and
   `client.MergeFromWithOptimisticLock`.
2. One pull request: `go get sigs.k8s.io/controller-runtime@v0.26.x
   k8s.io/api@v0.38.x k8s.io/apimachinery@v0.38.x k8s.io/client-go@v0.38.x`
   and whatever follows it (`sigs.k8s.io/structured-merge-diff`,
   `sigs.k8s.io/json`), then `go mod tidy`. Raise the `toolchain` line of
   `go.mod` when the new modules need a newer Go; the `go` line stays where it
   is, because it is the minimum for plugin authors who import `pkg/sdk` (T32).
3. The proof is what CI already runs on the pull request: the unit tests with
   the race detector, `govulncheck ./...`, and the integration suite on every
   minor of `hack/k8s-versions.txt`, each leg against a real API server.
4. If the new controller-runtime minor drops a Kubernetes minor the matrix
   still lists, or the new client-go cannot speak to the oldest minor any
   more, the list of `hack/k8s-versions.txt` is the second change, in the same
   pull request, together with the README section "Supported Kubernetes
   versions" (`engine.SupportedKubernetesMinors` mirrors the file, and
   `TestSupportedKubernetesMinorsMatchTheVersionsFile` fails when they
   disagree).

## Acceptance

- One pull request, CI green on every leg of the matrix, `govulncheck` clean.
- The ignore rules of #71 are reviewed in the same pull request: they stay as
  long as the pairing above stays true, and they go when it breaks.
- `AGENTS.md` T10 names the API shapes the tree uses after the upgrade.

## How the daily report says when the time has come

`hack/dependency-report.sh` runs `go list -m -versions
sigs.k8s.io/controller-runtime` (bounded by `timeout 60`), keeps the final
releases (a pre-release tag does not make a minor released), and reads the
version `go.mod` requires with `go list -m -f '{{.Version}}'`. When the minors
differ, the report carries a section - "controller-runtime v0.26 is released;
this tree is on v0.25.3" - and the report issue stays open. A check that
cannot run, or that times out, keeps the issue open too: a report that could
not run is not a clean report.

The upgrade pull request closes the open report issue like any other drift:
from the merge the minors agree again, the section is gone, and a clean report
keeps the issue closed.
