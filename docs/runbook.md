# node-health-engine runbook

A practical Day-2 guide for SREs: quick node diagnosis, a walkthrough of all the
`status.reason` codes, operations on the run queue, PromQL for a dashboard and
emergency operations on the taints/labels that the engine puts on nodes.

**Engine objects** (all belong to the `nodehealth` category, each has a shortName):

| shortName | Kind | Scope | What it is |
|-----------|------|-------|---------|
| `nhnode`  | `NodeHealth` | Cluster | Health aggregate of one node (name = node name) |
| `nhplug`  | `Plugin` | Namespaced | Description of a check plugin (image, container) |
| `nhtest`  | `NodeTest` | Namespaced | Binding of a plugin to a set of nodes + cron schedule |
| `nhrun`   | `CheckRun` | Namespaced | One run of a plugin on one node |

**Where the controller lives:** namespace `node-health-engine-system`, Deployment
`node-health-engine-controller-manager`, container `manager`. Health probes `:8081`
(`/healthz`, `/readyz`), metrics - HTTPS `:8443` with authn/authz.

**Triage in three steps:**

```sh
kubectl get nhnode                          # which nodes are unhealthy and why (Reason)
kubectl get nhtest -A                       # which tests are not Ready and how many Failed/Error
kubectl get nhrun -A --sort-by=.metadata.creationTimestamp   # what is in the queue and what has been failing
```

---

## 1. Quick cluster diagnosis (a kubectl cheat sheet)

```sh
# All engine CRDs in one command (the nodehealth category)
kubectl get nodehealth
kubectl get nodehealth -A
```

### 1.1 Nodes: health, failing nodes, taints

```sh
# Summary for all nodes: health, kubelet, test counters, number of taints
kubectl get nhnode -o custom-columns='NODE:.metadata.name,HEALTH:.status.health,READY:.status.kubelet.ready,PASS:.status.passing,FAIL:.status.failing,ERR:.status.errored,TAINTS:.status.kubelet.taints,REASON:.status.reason'

# Only the problem nodes (not Healthy) with the reason
kubectl get nhnode -o jsonpath='{range .items[?(@.status.health!="Healthy")]}{.metadata.name}{"\t"}{.status.health}/{.status.reason}{"\t"}{.status.message}{"\n"}{end}'

# State of each test on a specific node (verdict, failing, summary; the reason is in nhtest, §1.2)
kubectl get nhnode <node> -o jsonpath='{range .status.checks[*]}{.namespace}/{.name}{"\t"}{.verdict}{"\t"}failing={.failing}{"\t"}{.summary}{"\n"}{end}'

# Unschedulable and unhealthy conditions from NodeHealth (no access to Node needed)
kubectl get nhnode -o custom-columns='NODE:.metadata.name,TAINTS:.status.kubelet.taints,UNSCHED:.status.kubelet.unschedulable,BADCOND:.status.kubelet.conditions[*]'

# The actual taints on nodes: how many belong to the engine (nodehealth.io/*) and how many in total (needs jq)
kubectl get nodes -o json | jq -r '.items[] | [.metadata.name,
  ([.spec.taints[]? | select(.key|startswith("nodehealth.io/"))] | length),
  (.spec.taints | length)] | @tsv'

# The engine's own taints: node, key=value:effect
kubectl get nodes -o json | jq -r '.items[] | .metadata.name as $n |
  .spec.taints[]? | select(.key|startswith("nodehealth.io/")) | "\($n)  \(.key)=\(.value):\(.effect)"'
```

### 1.2 Tests and plugins

```sh
# Summary for tests: node states, active runs, schedule, Ready
kubectl get nhtest -A -o custom-columns='NS:.metadata.namespace,TEST:.metadata.name,PLUGIN:.spec.plugin,NODES:.status.summary.total,PASS:.status.summary.pass,FAIL:.status.summary.fail,ERR:.status.summary.error,FAILING:.status.summary.failing,ACTIVE:.status.active,NEXT:.status.nextScheduleTime,READY:.status.conditions[?(@.type=="Ready")].status'

# Why a test is not Ready (no plugin, no matching nodes, a broken cron)
kubectl get nhtest <name> -n <ns> -o jsonpath='{.status.conditions[*].message}'; echo

# State of the test on each node: verdict, streak, reason of the last non-passing run
kubectl get nhtest <name> -n <ns> -o jsonpath='{range .status.nodes[*]}{.name}{"\t"}{.verdict}{"\t"}failing={.failing}{"\t"}fails={.consecutiveFailures}{"\t"}{.reason}{"\n"}{end}'

# Plugins: image, how many tests use them, Ready
kubectl get nhplug -A -o custom-columns='NS:.metadata.namespace,NAME:.metadata.name,IMAGE:.spec.pod.image,TESTS:.status.tests,READY:.status.conditions[?(@.type=="Ready")].status'
```

### 1.3 The run queue (CheckRun)

```sh
# The active queue in creation order (queue depth = number of Pending)
kubectl get nhrun -A --sort-by=.metadata.creationTimestamp -o custom-columns='NS:.metadata.namespace,NAME:.metadata.name,TEST:.spec.test,NODE:.spec.node,PRIO:.status.priority,PHASE:.status.phase,REASON:.status.reason,WAIT:.status.queueDuration'

# Queue depth: count by phase
kubectl get nhrun -A -o jsonpath='{range .items[*]}{.status.phase}{"\n"}{end}' | sort | uniq -c
# Typical output:   14 Pending /   2 Running /  150 Succeeded ...

# Only Pending and Running
kubectl get nhrun -A -o jsonpath='{range .items[?(@.status.phase=="Pending")]}{.metadata.namespace}/{.metadata.name}{"\t"}{.spec.node}{"\n"}{end}'
kubectl get nhrun -A -o jsonpath='{range .items[?(@.status.phase=="Running")]}{.metadata.namespace}/{.metadata.name}{"\t"}{.spec.node}{"\t"}{.status.startedTime}{"\n"}{end}'

# All unsuccessful runs: phase, reason, message
kubectl get nhrun -A -o jsonpath='{range .items[?(@.status.phase!="Succeeded")]}{.metadata.namespace}/{.metadata.name}{"\t"}{.spec.node}{"\t"}{.status.phase}/{.status.reason}{"\t"}{.status.message}{"\n"}{end}'

# Full breakdown of one run: plugin result, expectations, exit code, number of attempts
kubectl get nhrun <run> -n <ns> -o yaml
kubectl get nhrun <run> -n <ns> -o jsonpath='{.status.result}'; echo
kubectl get nhrun <run> -n <ns> -o jsonpath='{.status.expectations}{" attempts="}{.status.attempts}{" exit="}{.status.exitCode}'; echo
```

### 1.4 Logs of failed runs

The engine stores the **output tail** of the plugin in `.status.log` of every unsuccessful
CheckRun (`Succeeded` runs do not store the log):

```sh
# Log tail of a failed run straight from the CheckRun
kubectl get nhrun <run> -n <ns> -o jsonpath='{.status.log}'

# Logs of all failed runs in one go
for r in $(kubectl get nhrun -A -o jsonpath='{range .items[?(@.status.phase!="Succeeded")]}{.metadata.namespace}{" "}{.metadata.name}{"\n"}{end}'); do
  set -- $r; echo "== $1/$2 =="; kubectl get nhrun "$2" -n "$1" -o jsonpath='{.status.log}'; echo
done
```

The full log is available only while the Pod is alive. By default the Pods of unsuccessful runs
are deleted immediately after the run is evaluated; to keep them, enable the
`--keep-failed-pods` flag of the manager (see §3.2). The plugin Pod can be found by the label
`nodehealth.io/check-run=<CheckRun name>`; the container is called `plugin`:

```sh
kubectl get pods -n <ns> -l nodehealth.io/check-run=<run>
kubectl logs -n <ns> <pod> -c plugin
kubectl describe pod -n <ns> -l nodehealth.io/check-run=<run>   # pod events
```

### 1.5 Engine events and controller logs

```sh
# Warning events of the engine
kubectl get events -A --field-selector type=Warning --sort-by=.lastTimestamp | grep -E 'CheckRun|NodeTest|NodeHealth|nodehealth'

# Controller logs
kubectl -n node-health-engine-system logs deploy/node-health-engine-controller-manager -c manager --tail=100 -f
```

| Source | Reason | Meaning |
|----------|--------|-------|
| `CheckRun` | `=<status.reason>` | Warning on every unsuccessful final phase |
| `NodeTest` | `NodeCheckFailed` | Warning: the node started failing the test |
| `NodeTest` | `NodeRecovered` | Normal: the node passes the test again |
| `NodeTest` | `Triggered` | Normal: the `nodehealth.io/trigger` annotation fired |
| `NodeHealth` | `NodeUnhealthy` / `NodeDegraded` / `NodeHealthy` / `NodeUnknown` | Warning on degradation, Normal on recovery |
| `Plugin` | `PluginUpdated` | Normal: the plugin image changed |

---

## 2. Reason codes (status.reason) and what to do

### 2.1 CheckRun reasons

Phase: `Failed` = the check genuinely did not pass; `Error` = the check could not be
run/evaluated; `TimedOut` = it did not meet the deadline.

| Reason | Phase | What happened | Diagnosis | Fix |
|--------|-------|---------------|-------------|-------------|
| `CheckFailed` | Failed | The plugin itself returned `status: Fail` | `kubectl get nhrun <r> -n <ns> -o jsonpath='{.status.result}'` - `summary` and `details` tell what the plugin found | Fix the real state of the node going by the plugin details |
| `ExpectationViolated` | Failed | The plugin returned Pass, but `spec.expect` did not hold (msg: `expected <metric> <op> <value>, got <actual>`) | `kubectl get nhrun <r> -n <ns> -o jsonpath='{.status.expectations}'` | A real problem of the node (if the threshold is right), or relax `expect`/fix `params` in the NodeTest |
| `MetricMissing` | Error | `expect` names a metric that the plugin did not report | Compare `.status.result.metrics` with `spec.expect`; check against the plugin's `spec.outputs` (metric names are case-sensitive) | Update the plugin that reports the metric, or remove/fix `expect` |
| `PluginExited` | Error | The container exited with `exitCode != 0` | `.status.exitCode` + `.status.log` (or the Pod log, §1.4) | Plugin logs; usually a bug in the script/image. Check `spec.pod.command/args` |
| `InvalidOutput` | Error | There is no valid JSON line on stdout with `status: Pass/Fail` | `.status.log` - what the plugin really printed | Plugin contract: the result is the last stdout line, JSON `{"status":..., "summary":..., "metrics":...}`; print logs to **stderr** |
| `LogsUnavailable` | Error | The Pod's output could not be read | Pod and node events: `kubectl describe pod` | Often the Pod disappeared/the logs are lost; check the RBAC for `pods/log`, pressure on the node |
| `OOMKilled` | Error | The container was killed for exceeding the memory limit (the plugin's limit defaults to 256Mi) | Confirmation in `.status.log`/events | Raise the limit: `spec.pod.resources.limits.memory` of the Plugin |
| `DeadlineExceeded` | TimedOut | The plugin did not finish within the `spec.timeoutSeconds` of the NodeTest (default 60s) | Plugin log - at which step it hangs | Increase `timeoutSeconds` (up to 3600) or make the plugin faster |
| `PodStuck` | Error | The container did not start within `--pod-start-timeout` (default 30s) | `kubectl describe pod` - image pull, scheduling, node resources | Check the image/registry, pressure on the node; if the pull takes long - increase the flag |
| `PodLost` | Error | The plugin Pod disappeared during execution, the recreate limit is exhausted (at most 3 Pods per run) | Who deleted it: node/pod events, eviction, GC | Do not delete the pods labeled `nodehealth.io/managed: true`; check eviction on the node |
| `PodFailed` | Error | The Pod failed before the container started (`.status.message` = `<PodReason>: <PodMessage>`) | PodReason is usually `Evicted`, `OutOfpods`, a quota/SA error | Depends on the PodReason: space on the node, taints, quota/ServiceAccount |
| `ImagePullBackOff` | Error | The image does not download (also recorded as the reason: `InvalidImageName`, `ErrImageNeverPull`, `CreateContainerConfigError`, `CreateContainerError`) | `kubectl describe pod` | `spec.pod.imagePullSecrets`, the right tag, registry availability **from all** target nodes |
| `TestNotFound` | Error | The NodeTest from `spec.test` does not exist/was deleted (relevant for manual CheckRuns) | `kubectl get nhtest <test> -n <ns>` | Create the NodeTest or delete the CheckRun that is no longer needed |
| `PluginNotFound` | Error | The Plugin referenced by the NodeTest is missing | `kubectl get nhplug -n <ns>`; the test will be `Ready=False` | Restore the Plugin (or fix `spec.plugin` in the NodeTest) |
| `InvalidParams` | Error | `spec.params` did not pass the build/validation of the plugin input | `.status.message` - the error text | Compare the NodeTest `params` with the plugin contract |

The reasons `TestNotFound` / `PluginNotFound` / `InvalidParams` are set right at
dispatch - no Pod is created at all in this case.

### 2.2 NodeHealth reasons

| Reason | Health | What it means | Diagnosis and action |
|--------|--------|--------------|------------------------|
| `NodeNotReady` | Unhealthy | The kubelet reported `Ready=False` | `kubectl describe node <n>` (conditions), `kubectl get events --field-selector involvedObject.name=<n>`; fix kubelet/CNI/pressure |
| `FailingTests` | Unhealthy (no Pass at all) or Degraded (there is a Pass) | At least 1 test is failing (its `failureThreshold`) is reached) | List of the culprits: `kubectl get nhnode <n> -o jsonpath='{range .status.checks[?(@.failing)]}{.namespace}/{.name}{"\n"}{end}'` -> the last `nhrun` of this test on the node -> the table in §2.1 |
| `TestErrors` | Unknown (errors without a single Pass) or Degraded (there is a Pass) | The latest test runs ended `Error/TimedOut` - about the checks, not about the node | Unsuccessful `nhrun` by the table §1.3/§2.1. Health `Unknown` because the errors say nothing about the state of the node |
| `NotEvaluated` | Unknown | Tests target the node, but none has finished yet | Check `status.nextScheduleTime` of the tests, the queue depth (§3.1), `deferFirstRun` |
| `NoTests` | Unknown | There is no NodeTest targeting the node | Check `spec.nodeSelector` of the tests (whether the label matches), `spec.excludeNodes`, `includeControlPlane: false` for CP nodes |
| `AllTestsPassing` | Healthy | All evaluated tests pass | No action required |

Aggregation logic: `Unhealthy` - the kubelet is not Ready, or there is a failing test and no Pass;
`Degraded` - there is a Pass and there is a failing/error test; `Unknown` - nothing is evaluated, or
only errors; `Healthy` - everything that is evaluated passes.

---

## 3. Queue operations

The dispatcher limits concurrent runs with two flags (the values are in the
Deployment): `--max-concurrent-runs` (globally, default 20, `0` = no
limit) and `--max-concurrent-per-node` (per node, default 2, `0` = no
limit). Pending runs wait for a free slot - **the queue is exactly these Pending runs**.
The effective limits are visible in the `node_health_engine_dispatch_capacity` metric (§4).

### 3.1 Inspect Pending and Running runs

```sh
# The oldest active runs
kubectl get nhrun -A --sort-by=.metadata.creationTimestamp \
  -o custom-columns='NAME:.metadata.name,NS:.metadata.namespace,NODE:.spec.node,PHASE:.status.phase,PRIO:.status.priority,CREATED:.metadata.creationTimestamp' \
  | grep -E 'Pending|Running' | head

# Queue and schedule per test
kubectl get nhtest -A -o custom-columns='NS:.metadata.namespace,TEST:.metadata.name,ACTIVE:.status.active,LAST:.status.lastScheduleTime,NEXT:.status.nextScheduleTime,SUSP:.spec.suspend'
```

If the Pending runs do not drain: a test with a larger `spec.priority` (range -100..100,
higher = sooner) crowds out the others; check also `concurrencyPolicy: Forbid`
and `maxConcurrentRuns` of the NodeTest itself - they cut the runs regardless of
the global limits.

### 3.2 Change the queue limits

```sh
# Current manager arguments
kubectl -n node-health-engine-system get deployment node-health-engine-controller-manager \
  -o jsonpath='{.spec.template.spec.containers[0].args}'; echo

# Edit the args (--max-concurrent-runs, --max-concurrent-per-node);
# editing the pod template itself triggers a rolling update, no separate restart is needed
kubectl -n node-health-engine-system edit deployment node-health-engine-controller-manager
```

The manager also accepts: `--pod-start-timeout` (default 30s - the
threshold for `PodStuck`), `--keep-failed-pods` (keep the Pods of unsuccessful runs
for debugging, §1.4), `--pprof-bind-address` (profiling), the worker pool
`--nodetest-concurrency` / `--checkrun-concurrency` / `--nodehealth-concurrency`.

Check after the change:

```sh
kubectl -n node-health-engine-system rollout status deployment/node-health-engine-controller-manager
kubectl -n node-health-engine-system logs deploy/node-health-engine-controller-manager -c manager | grep 'Starting manager'
```

### 3.3 Suspend a NodeTest

`spec.suspend: true` stops the **scheduling of new runs**; the active
(Pending/Running) ones are not touched. The cron slots missed during the pause do
not accumulate: after the suspend is lifted, the most recently missed slot is run once
(with `startingDeadlineSeconds: 0`, the default value).

```sh
# Pause
kubectl patch nhtest <name> -n <ns> --type=merge -p '{"spec":{"suspend":true}}'

# Unpause
kubectl patch nhtest <name> -n <ns> --type=merge -p '{"spec":{"suspend":false}}'

# Check: NEXT must appear (empty - suspended or a broken cron)
kubectl get nhtest <name> -n <ns> -o custom-columns='SUSP:.spec.suspend,LAST:.status.lastScheduleTime,NEXT:.status.nextScheduleTime'
```

A one-off unscheduled run on all nodes of a test - the trigger annotation (the value
must differ from `status.lastTrigger`, it is used as a nonce):

```sh
kubectl annotate nhtest <name> -n <ns> "nodehealth.io/trigger=manual-$(date +%s)"
```

A one-off manual run on a specific node - its own CheckRun:

```sh
kubectl apply -f config/samples/checkrun-manual.yaml   # spec.test + spec.node
```

### 3.4 Restart the controller safely

What happens on a restart: Pending runs are preserved (they are CRs, not process
memory); for Running runs whose Pod did not survive, the Pod is recreated -
`.status.attempts` grows; the most recently missed cron slot is run once;
the `NodeTest.status.nodes` state is restored from the CheckRun history;
the actions (taint/label) are recomputed.

```sh
# Restart (rolling update)
kubectl -n node-health-engine-system rollout restart deployment/node-health-engine-controller-manager
kubectl -n node-health-engine-system rollout status deployment/node-health-engine-controller-manager

# Readiness and liveness
kubectl -n node-health-engine-system get pods -l app.kubernetes.io/name=node-health-engine
kubectl -n node-health-engine-system logs deploy/node-health-engine-controller-manager -c manager --tail=20

# Full stop of the engine (the queue freezes; the taint/label on the nodes REMAIN - see §5)
kubectl -n node-health-engine-system scale deployment/node-health-engine-controller-manager --replicas=0
```

---

## 4. Useful PromQL queries

All metrics are exported on the HTTPS endpoint `:8443/metrics` of the manager
(Service `node-health-engine-controller-manager-metrics-service`, protected by
authn/authz). A quick check by hand:

```sh
# once: the manager's ServiceAccount must be bound to the permission for /metrics (ClusterRole from config/rbac)
kubectl create clusterrolebinding nhe-metrics-reader --clusterrole=node-health-engine-metrics-reader --serviceaccount=node-health-engine-system:node-health-engine-controller-manager
kubectl -n node-health-engine-system port-forward svc/node-health-engine-controller-manager-metrics-service 8443
TOKEN=$(kubectl -n node-health-engine-system create token node-health-engine-controller-manager)
curl -sk -H "Authorization: Bearer $TOKEN" https://localhost:8443/metrics | grep node_health_engine
```

### 4.1 Восемь метрик `node_health_engine_*`

| Метрика | Тип | Labels | Смысл |
|---------|-----|--------|-------|
| `node_health_engine_check_runs_total` | Counter | `namespace, test, node, trigger, phase` | Запуски, достигшие финальной фазы (`Succeeded/Failed/Error/TimedOut`) |
| `node_health_engine_check_run_duration_seconds` | Histogram | `namespace, test, node` | От диспетчеризации до финальной фазы |
| `node_health_engine_check_run_queue_seconds` | Histogram | `namespace, test` | Ожидание в очереди до диспетчеризации |
| `node_health_engine_check_runs_active` | Gauge | `phase` | Сколько запусков сейчас `Pending`/`Running` |
| `node_health_engine_node_verdict` | Gauge (=1) | `namespace, test, node, verdict, failing` | По ряду на каждую пару (тест, нода); `verdict` = `Pass/Fail/Error/None` |
| `node_health_engine_plugin_metric` | Gauge | `namespace, test, node, plugin, metric` | Значения метрик плагинов (устаревшие ряды чистятся при удалении NodeTest) |
| `node_health_engine_node_health` | Gauge (=1) | `node, health` | По ряду на ноду с её `Healthy/Degraded/Unhealthy/Unknown` |
| `node_health_engine_dispatch_capacity` | Gauge | `limit=global\|per_node` | Действующие лимиты очереди; `0` = без лимита |

### 4.2 Готовые запросы для дашборда Grafana

**Ноды и taints**

```promql
# Ноды по состояниям здоровья
count by (health) (node_health_engine_node_health)

# Больные ноды прямо сейчас (список)
group by (node, health) (node_health_engine_node_health{health=~"Unhealthy|Degraded"})

# Failing-ноды по тесту (достигнут failureThreshold)
count by (namespace, test) (node_health_engine_node_verdict{failing="true"})

# Число taints на ноде, как его отчитал плагин taints
node_health_engine_plugin_metric{plugin="taints", metric="taints"}

# Разброс вердиктов одного теста по всем его нодам
count by (verdict) (node_health_engine_node_verdict{test="taints"})
```

**Очередь**

```promql
# Глубина очереди и число запущенных
node_health_engine_check_runs_active{phase="Pending"}
node_health_engine_check_runs_active{phase="Running"}

# p95 ожидания в очереди по тесту за 5 минут
histogram_quantile(0.95, sum by (le, test) (rate(node_health_engine_check_run_queue_seconds_bucket[5m])))

# p95 ожидания по всему кластеру
histogram_quantile(0.95, sum by (le) (rate(node_health_engine_check_run_queue_seconds_bucket[5m])))

# Действующие лимиты диспетчера (сверить с Deployment args)
node_health_engine_dispatch_capacity
```

**Длительность и ошибки**

```promql
# p95 длительности запуска по тесту за 5 минут
histogram_quantile(0.95, sum by (le, test) (rate(node_health_engine_check_run_duration_seconds_bucket[5m])))

# Частота ошибок (Error+TimedOut) по тесту
sum by (test) (rate(node_health_engine_check_runs_total{phase=~"Error|TimedOut"}[5m]))

# Доля неуспешных запусков по тесту
sum by (test) (rate(node_health_engine_check_runs_total{phase!="Succeeded"}[5m]))
  / sum by (test) (rate(node_health_engine_check_runs_total[5m]))

# Частота честных Fail (CheckFailed/ExpectationViolated) — состояние нод, не движка
sum by (test) (rate(node_health_engine_check_runs_total{phase="Failed"}[5m]))
```

**Готовые алерты**

Правила лежат в `config/prometheus/alerts.yaml` (`PrometheusRule`): `NodeHealthUnhealthy`,
`NodeHealthDegraded`, `NodeCheckRunHighErrorRate`, `NodeCheckQueueBacklog`,
`NodeCheckRunSlow` (два правила: длительность запуска и ожидание в очереди) и
`NodeHealthEngineMetricsAbsent`. Как поставить:

- **Kustomize:** файл входит в компонент `config/prometheus` — раскомментируйте блоки
  `PROMETHEUS` в `config/default/kustomization.yaml` (туда же попадает ServiceMonitor)
  и соберите как обычно. Метку для `ruleSelector` вашего Prometheus добавьте
  kustomize-патчем к `PrometheusRule`. Вручную: `kubectl apply -f config/prometheus/alerts.yaml`.
- **Helm:** `--set metrics.prometheusRule.enabled=true`; метки правил —
  `metrics.prometheusRule.labels`.

Prometheus подхватывает только те `PrometheusRule`, у которых namespace и labels проходят
его `ruleNamespaceSelector` и `ruleSelector` (для kube-prometheus-stack это обычно
`release: kube-prometheus-stack`):

```sh
helm upgrade --install node-health-engine ./charts/node-health-engine \
  --namespace node-health-engine-system --create-namespace \
  --set metrics.serviceMonitor.enabled=true \
  --set metrics.prometheusRule.enabled=true \
  --set-json 'metrics.serviceMonitor.labels={"release":"kube-prometheus-stack"}' \
  --set-json 'metrics.prometheusRule.labels={"release":"kube-prometheus-stack"}'
```

Проверка: `kubectl get prometheusrule -n node-health-engine-system` и в интерфейсе
Prometheus — Status → Rules, группы `node-health-engine.*`.

---

## 5. Аварийное снятие taint/label действий движка

### 5.1 Как движок управляет префиксом `nodehealth.io/`

Когда нода начинает failing по тесту, чей `spec.actions` объявляет taint/label,
движок ставит их на ноду; при восстановлении (`successThreshold`) — снимает.
Правила:

- Движок владеет **только ключами с префиксом `nodehealth.io/`** (ключи taint и
  label обязаны матчить `^nodehealth\.io/...`). Чужие taints/labels (например
  `node.kubernetes.io/unreachable` или ваши собственные) он никогда не трогает.
- При каждом пересчёте NodeHealth движок формирует план: все `nodehealth.io/*`
  taints/labels на ноде **полностью заменяются** планом текущих failing-тестов,
  всё остальное сохраняется как есть. Поэтому разовое ручное
  `kubectl taint node ...-` не помогает: ключ будет восстановлен на ближайшем
  reconcile, пока тест failing и объявляет taint.
- Taint: `value` по умолчанию `<namespace>.<NodeTest>` (укорачивается до 63
  символов), `effect` по умолчанию `NoSchedule`. Label: `value` по умолчанию
  `failing`. Одинаковые taints разных тестов схлопываются в один.
- Планирование запусков и действия — независимые вещи: suspend останавливает
  только расписание, **taint от уже failing-теста остаётся на ноде**.

### 5.2 Посмотреть, что движок поставил

```sh
# Все движковые taints/labels на нодах (jq)
kubectl get nodes -o json | jq -r '.items[] | .metadata.name as $n |
  (.spec.taints[]? | select(.key|startswith("nodehealth.io/")) | "\($n) TAINT \(.key)=\(.value):\(.effect)"),
  (.metadata.labels | to_entries[] | select(.key|startswith("nodehealth.io/")) | "\($n) LABEL \(.key)=\(.value)")'

# Кто просит: failing-тесты конкретной ноды
kubectl get nhnode <node> -o jsonpath='{range .status.checks[?(@.failing)]}{.namespace}/{.name}{"\n"}{end}'
```

### 5.3 Аварийное отключение действий

**Снять taint/label, продолжив проверки** — удалите действия из `spec.actions`:
движок сам уберёт всё `nodehealth.io/*` с нод на ближайшем reconcile
(рекомендуемый способ):

```sh
kubectl patch nhtest <name> -n <ns> --type=merge -p '{"spec":{"actions":null}}'
```

Если failing у нескольких тестов — повторить для каждого виновника из §5.2.
Reconcile срабатывает на изменение NodeTest сразу; убедиться, что нода чиста:

```sh
kubectl get node <node> -o jsonpath='{.spec.taints}' | jq
kubectl get node <node> --show-labels | tr ',' '\n' | grep nodehealth.io || echo "чисто"
```

**Остановить планирование, действия не трогать** — suspend (§3.3): новые запуски
прекращаются, но taint/label от текущего failing-состояния остаются, пока тест
suspend (или пока нода не восстановится после снятия паузы).

**Полный стоп с очисткой** — остановить движок и снять taints руками:

```sh
kubectl -n node-health-engine-system scale deployment/node-health-engine-controller-manager --replicas=0
# теперь движок ничего не перезапишет; снять только движковые taints:
kubectl get nodes -o json | jq -r '.items[] | .metadata.name as $n |
  .spec.taints[]? | select(.key|startswith("nodehealth.io/")) |
  "kubectl taint node \($n) \(.key)=\(.value):\(.effect)-"' | bash
# и labels при необходимости:
kubectl get nodes -o json | jq -r '.items[] | .metadata.name as $n |
  (.metadata.labels | keys[] | select(startswith("nodehealth.io/")) | "kubectl label node \($n) \(.)-")' | bash
```

После масштабирования обратно (`--replicas=1`) пересчитать план: если
failing-тесты со `actions` остались, движок вернёт taints. Правильная
последовательность при инциденте: снять `spec.actions` (§5.3) → дождаться
reconcile → убедиться, что ноды чисты → разбираться с причиной failing.

**Восстановление после инцидента** — вернуть действия с мягким порогом, чтобы
flaky-запуск не тэйнтил ноду:

```yaml
spec:
  actions:
    label:
      key: nodehealth.io/unhealthy
    taint:
      key: nodehealth.io/unhealthy
      effect: NoSchedule
  failureThreshold: 3   # 3 падения подряд, прежде чем подействует taint
  successThreshold: 2
```
