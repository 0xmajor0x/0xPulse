# Contributing

Thank you for thinking about contributing to node-health-engine. This file explains how to report a defect, how to propose a change, and where the rules of the project live.

## Reporting a defect

Open an issue first, before you write a fix. Use the [issue chooser](https://github.com/0xmajor0x/0xPulse/issues/new/choose) and give the report what it needs to be replayed by someone else:

- the version or commit you run (`git rev-parse --short HEAD`, or the image tag);
- what happened, and what you expected instead;
- the exact command you ran and its exact output - logs, `kubectl get`, events - pasted verbatim, not paraphrased;
- the kind of cluster (kind, managed, distribution) and the Kubernetes version (`kubectl version`).

Security-sensitive defects do not go through public issues; see [SECURITY.md](SECURITY.md).

## Proposing a change

Every change starts from an issue, even a small one.

1. Create one branch per issue and keep the pull request scoped to it.
2. Open one pull request per issue into `main`, and reference the issue with `Fixes #N` in the body.
3. Every CI check must be green on the pull request:
   - `Lint / golangci-lint` - `make lint-config`, `make lint`;
   - `Lint / Helm chart` - `helm lint charts/node-health-engine`;
   - `Lint / Shellcheck` - `shellcheck hack/*.sh`;
   - `Tests / Unit tests` - `go test -race -count=1 ./...`, then `govulncheck`;
   - one `E2E Tests / Run on kind (<minor>)` job per Kubernetes minor of `hack/k8s-versions.txt` - each leg runs `make e2e` on its own kind cluster.
4. Never commit to `main` directly; a maintainer merges the pull request after review, and requested changes go back to the same branch.

## Where the rules live

[AGENTS.md](AGENTS.md) is the project brain: the single source of truth about how the repository is built and how work in it is done. Every contributor reads at least:

- §0 - the rules that cost the most when broken;
- §5 - the hard-won traps (symptom, cause, fix);
- §7 - the verification commands;
- §8 - the definition of done and the review checklist.

§8 is the definition of done: a task ends when its checklist passes, not when the code compiles.

## How claims are verified

A claim is a pasted command output; "it should work" is not verification. The proof of a change is a test that CI runs: whatever a fake client or a manual run against a cluster cannot show has a scenario in `test/integration`. Every report separates what was verified (with output) from what was not.

## Language

Everything in the repository is English: code, comments, Markdown, YAML comments, test data.

## Development commands

The day-to-day commands (build, lint, unit tests, e2e, kind cluster, image builds) are listed in the README under [Development and testing](README.md#development-and-testing). The full verification commands, including the drift checks for generated files, are in AGENTS.md §7.

## License

By contributing, you agree that your contributions are licensed under the Apache License 2.0; the full text is in [LICENSE](LICENSE).
