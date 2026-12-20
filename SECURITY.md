# Security policy

## Scope

In scope is everything the engine ships and runs with its own authority:

- the manager - `cmd/` and `internal/`: the controllers, the queue and the scheduler, the plugin Pod builder, the way labels and taints under the `nodehealth.io/` prefix are written to nodes;
- the plugin SDK `pkg/sdk` and the contract it implements ([docs/plugin-contract.md](docs/plugin-contract.md));
- the Helm chart `charts/node-health-engine/`;
- the scripts under `hack/`.

By default the engine hardens the plugin Pod it builds: no privilege escalation, all capabilities dropped, seccomp `RuntimeDefault`, and the ServiceAccount token mounted only when the `Plugin` names one. `docs/plugin-contract.md`, section 7, lists the exact defaults.

## Out of scope

- A `Plugin` that asks for more privileges than `docs/plugin-contract.md` grants - its own `securityContext`, a ServiceAccount with wide RBAC, `hostNetwork`, `hostPath` volumes. Whoever can create a `Plugin` in a namespace decides what its Pods run and with which ServiceAccount; the engine deliberately does not police that. The same applies to the right to create `CheckRun`s: it is the right to run every `Plugin` of the namespace on every node (see the "Manual runs" section of the README).
- A cluster where someone changed the Pod security defaults of a `Plugin` by hand after it was applied.
- Vulnerabilities of Kubernetes itself, of the container runtime, or of third-party images that a plugin references.

## Reporting a vulnerability

Use the private vulnerability reporting of this repository: <https://github.com/0xmajor0x/0xPulse/security/advisories/new> (it is enabled). Do not report security problems through a public issue, a pull request or a discussion.

A report should contain:

- the affected component, and if you know it, the code path (file and function);
- the version or commit (`git rev-parse HEAD`, or the image tag) and the cluster setup it was seen on (kind version, Kubernetes version, chart values);
- a minimal way to reproduce: manifests, commands, and their output;
- what an attacker could do with it, and the preconditions (RBAC, manager flags, chart values);
- your assessment of severity, if you have one.

No response time is promised; reports are triaged as fast as the project can. Please give the maintainers reasonable time to fix and publish before public disclosure.

## Supported versions

There is no release yet. The supported version is the `main` branch: fixes land on `main`, and there are no backports.
