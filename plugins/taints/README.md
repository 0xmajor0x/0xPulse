# taints

A [node-health-engine](../../README.md) plugin that counts the taints of the node it runs on.

The plugin only reports what it sees. Whether a number of taints is a problem is up to the
NodeTest, either through the `maxTaints` param or through an expectation on the `taints` metric.

## Params

Passed as `spec.params` of the NodeTest.

| Param            | Type       | Default | Description                                                                                   |
| ---------------- | ---------- | ------- | --------------------------------------------------------------------------------------------- |
| `ignoreKeys`     | `[]string` | `[]`    | Taint keys that are not counted.                                                              |
| `ignoreWellKnown`| `bool`     | `false` | Skip taints owned by Kubernetes itself (key prefix `node.kubernetes.io/`).                    |
| `countEffects`   | `[]string` | `[]`    | Only count these effects: `NoSchedule`, `NoExecute`, `PreferNoSchedule`. Empty means all.      |
| `maxTaints`      | `int`      | unset   | Fail when the counted taints exceed this number. Unset means report only.                      |

Unknown params are rejected, so a typo fails the run instead of being ignored.

## The engine's own taints count too

The plugin counts every taint on the node, including the ones the engine itself puts there: the
`taint` action of a NodeTest writes keys under `nodehealth.io/`. A NodeTest that fails on the
taint count (through `maxTaints` or an expectation on `taints`) **and** sets a `taint` action can
therefore never recover: once the node fails, the engine's taint keeps the count above the limit.
List the engine's keys in `ignoreKeys`:

```yaml
params:
  ignoreKeys: ["nodehealth.io/unhealthy"]
```

## Metrics

| Metric                     | Description                                    |
| -------------------------- | ---------------------------------------------- |
| `taints`                   | Taints after the ignore filters.               |
| `taints_total`             | Taints on the node before filtering.           |
| `taints_no_schedule`       | Counted taints with effect `NoSchedule`.       |
| `taints_no_execute`        | Counted taints with effect `NoExecute`.        |
| `taints_prefer_no_schedule`| Counted taints with effect `PreferNoSchedule`. |

Every counted taint is also reported as a detail: name is the key, value the effect, message the
taint value. The severity is `error` for `NoExecute`, `warning` for `NoSchedule` and `info` for
`PreferNoSchedule`.

## Requirements

The plugin reads the Node object through the Kubernetes API, so its Plugin needs
`spec.pod.serviceAccountName` with a role that allows `get` on `nodes`; see
`config/samples/rbac-plugin-taints.yaml`.

## Run locally

```sh
go run ./plugins/taints --node <node-name> --kubeconfig ~/.kube/config --params '{"maxTaints":1}'
```

## Build the image

```sh
make docker-build-plugins
```
