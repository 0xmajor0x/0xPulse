# node-health-engine

**node-health-engine** is a Kubernetes Operator built with Kubebuilder for checking the health of nodes. Checks here are plugins: ordinary OCI images that the engine runs as short-lived Pods right on the nodes under test. A plugin is described by the YAML resource `Plugin` and is plugged in at runtime - without rebuilding or restarting the controller. If a check can be expressed as "a container that prints one JSON line and exits", the engine takes care of everything else:

- **scheduling** - cron (`robfig/cron/v3`), catch-up after downtime, `suspend`, manual runs;
- **queue** - a priority queue `Pending → Running` with limits per cluster, per node and per test;
- **evaluation** - expectations on metrics (`expect`), hysteresis (`failureThreshold` / `successThreshold`), history GC (`historyLimit`);
- **actions** - labels and taints on the node strictly under the `nodehealth.io/` prefix, rolled back on recovery, plus Kubernetes events;
- **aggregation** - a cluster-scoped `NodeHealth` for every node: `Healthy` / `Degraded` / `Unhealthy` / `Unknown` plus what kubelet reports about itself.

| Resource | shortName | Scope | Role |
|---|---|---|---|
| `Plugin` | `nhplug` | Namespaced | *How* to run the check: the image and settings of the Pod |
| `NodeTest` | `nhtest` | Namespaced | *What, where and when* to check: plugin, nodes, cron, thresholds, actions |
| `CheckRun` | `nhrun` | Namespaced | One run of a plugin on one node; the unit of the queue |
| `NodeHealth` | `nhnode` | Cluster | Node health summary; created by the engine, one per node |

All four belong to the `nodehealth` category; in commands the short names are more convenient: `kubectl get nhplug`, `kubectl get nhtest`, `kubectl get nhrun`, `kubectl get nhnode`.

Documentation: [Architecture](docs/architecture.md) | [Plugin contract](docs/plugin-contract.md) | [SRE runbook](docs/runbook.md) | [Helm chart](charts/node-health-engine/README.md) | [Taints plugin](plugins/taints/README.md).

- [What it is](#what-it-is)
- [How it works](#how-it-works)
- [Key features](#key-features)
- [Quick start](#quick-start)
- [CRD reference](#crd-reference)
- [Scheduler](#scheduler)
- [Queue and concurrency](#queue-and-concurrency)
- [Thresholds and node actions](#thresholds-and-node-actions)
- [Built-in taints plugin](#built-in-taints-plugin)
- [Observability and Prometheus metrics](#observability-and-prometheus-metrics)
- [Writing your own plugin](#writing-your-own-plugin)
- [Development and testing](#development-and-testing)

## What it is

`node-health-engine` answers the question "are my nodes okay?" not with a static set of checks but with a **pipeline** to which you plug in the checks yourself:

1. **`Plugin`** says *how* the check looks: an OCI image, a command, resources, volumes, a ServiceAccount. A plugin can be anything - a Go binary on `pkg/sdk`, a shell script in `busybox`, Python, a `kubectl` wrapper.
2. **`NodeTest`** binds the plugin to nodes (`nodeSelector`, `excludeNodes`, `includeControlPlane`) and sets the schedule, the `params` parameters, the expectations on metrics `expect`, thresholds and actions.
3. In every cron slot the engine creates one **`CheckRun`** per target node. The `CheckRun` joins the queue and waits for a free slot, and the plugin Pod appears on the node.
4. The plugin receives its input through the environment variable `NHE_INPUT`, prints a JSON result to stdout and exits. The engine evaluates the run (`Succeeded` / `Failed` / `Error` / `TimedOut`) and records the verdict in the node's history.
5. By the streak of consecutive failures and successes the node becomes `failing` or recovers; the engine adds or removes the label/taint you defined and aggregates everything into **`NodeHealth`**.

The state of a node is not process memory but a function of the retained history of `CheckRun`s, so it survives an engine restart. Details are in [docs/architecture.md](docs/architecture.md).

## Как это работает

```text
+----------------------------+   +-----------------------------+
| Plugin  (nhplug)           |   | NodeTest  (nhtest)          |
|                            |   |                             |
| как запускать:             |   | что, где и когда:           |
| образ, ресурсы,            |   | плагин + ноды + cron        |
| команда, RBAC Pod'a        |   | + expect + пороги + actions |
+----------------------------+   +-----------------------------+
               |                                |
               +--------------------------------+
                                |
                                v
+--------------------------------------------------------------+
| NodeTestReconciler                   controller "nodetest"   |
|                                                              |
| - целевые ноды: nodeSelector, excludeNodes,                  |
|   includeControlPlane                                        |
| - cron: слот, catch-up после простоя, suspend,               |
|   concurrencyPolicy                                          |
| - аннотация nodehealth.io/trigger -> запуск                  |
|   на всех целевых нодах                                      |
| - статус нод из истории CheckRun + GC (historyLimit)         |
+--------------------------------------------------------------+
                                |
                                | 1 CheckRun на ноду за слот
                                v
+--------------------------------------------------------------+
| CheckRun  (nhrun)                     phase = Pending        |
+--------------------------------------------------------------+
                                |
                                v
+--------------------------------------------------------------+
| CheckRunReconciler                   controller "checkrun"   |
|                                                              |
| Очередь + диспетчер:                                         |
| - порядок: priority (выше = раньше), затем FIFO              |
| - лимиты: --max-concurrent-runs,                             |
|   --max-concurrent-per-node, maxConcurrentRuns               |
| - Pending -> Running; далее исполнитель следит за Pod'ом     |
+--------------------------------------------------------------+
                                |
                                | создаёт Pod nhe-<uid> на целевой ноде
                                v
+--------------------------------------------------------------+
| Целевая нода: Pod плагина, контейнер "plugin"                |
|                                                              |
| NHE_INPUT={"apiVersion":..., "node":..., "run":..., ...}     |
|   -> stdout: одна JSON-строка {"status":"Pass|Fail", ...}    |
|   -> exit code 0                                             |
+--------------------------------------------------------------+
                                |
                                | логи Pod'а -> Judge(): exit code, Result, expect
                                v
+--------------------------------------------------------------+
| CheckRun.status:  Succeeded | Failed | Error | TimedOut      |
|                                                              |
| reason, message, result, expectations, exitCode, log         |
+--------------------------------------------------------------+
                                |
                                | повтор завершённых запусков ноды (старые -> новые)
                                v
+--------------------------------------------------------------+
| NodeTest.status.nodes[]    verdict, failing, серии, summary  |
| NodeTest.status.summary    total / pass / fail / error       |
|                            / unknown / failing               |
+--------------------------------------------------------------+
                                |
                                v
+--------------------------------------------------------------+
| NodeHealthReconciler                 controller "nodehealth" |
|                                                              |
| все NodeTest, нацеленные на ноду, + kubelet ->               |
| Healthy | Degraded | Unhealthy | Unknown                     |
+--------------------------------------------------------------+
               |                                |
               +--------------------------------+
               v                                v
| NodeHealth  (nhnode)       |   | Node: labels / taints       |
| cluster, по одной          |   | только под префиксом        |
| на ноду, имя = имя ноды    |   | nodehealth.io/              |
+----------------------------+   +-----------------------------+
```

## Ключевые возможности

- **Четыре CRD** — `Plugin` / `nhplug`, `NodeTest` / `nhtest`, `CheckRun` / `nhrun`, `NodeHealth` / `nhnode`: shortNames, категория `nodehealth`, `additionalPrinterColumns`, OpenAPI-валидация (enum, диапазоны, паттерны) и CEL-правила (`CheckRun.spec` неизменяем; элементы `excludeNodes` не пустые).
- **Динамическая регистрация и горячее обновление плагинов.** `Plugin` — обычный CR: создать, поменять образ или команду — и уже следующий диспетчеризованный `CheckRun` пойдёт по-новому, без рестарта контроллера. Смена образа сопровождается Event'ом `PluginUpdated`.
- **Полиглотный контракт.** Плагину нужен только контейнер: вход — `NHE_INPUT`, выход — одна JSON-строка в stdout, `exit 0`. Go SDK в `pkg/sdk` снимает бойлерплейт; shell-пример на `busybox` — в `config/samples/plugin-uptime.yaml`.
- **Приоритетная очередь.** `Pending → Running` под тремя лимитами: глобальный `--max-concurrent-runs` (по умолчанию 20), per-node `--max-concurrent-per-node` (по умолчанию 2), per-test `maxConcurrentRuns` (по умолчанию без лимита). `priority` (-100..100): выше — раньше; при равных — FIFO по времени создания.
- **Cron-планировщик** на `robfig/cron/v3`: 5 полей, дескрипторы (`@hourly`, `@every 1m`), префикс `CRON_TZ=...`. Бисекционный catch-up: после простоя выполняется один запуск на самый свежий пропущенный слот. `startingDeadlineSeconds`, `concurrencyPolicy` (`Forbid` / `Replace` / `Allow`), `suspend`, ручной запуск через `CheckRun` и аннотацию `nodehealth.io/trigger`.
- **Ожидания и гистерезис.** `expect` сравнивает метрики результата с порогами (`Eq` / `Ne` / `Gt` / `Ge` / `Lt` / `Le`); `failureThreshold` / `successThreshold` задают, сколько сбоев или успехов подряд нужно, чтобы нода считалась `failing` или восстановилась; `historyLimit` ограничивает хранимую историю.
- **Автоматические действия.** `actions.taint` и `actions.label` (ключи строго под `nodehealth.io/`) ставятся, когда нода стала `failing`, и снимаются при восстановлении; переходы сопровождаются Events.
- **Агрегация `NodeHealth`.** По одному кластерному объекту на ноду: `Healthy` / `Degraded` / `Unhealthy` / `Unknown`, причина, счётчики по тестам, состояние kubelet (`ready`, `unschedulable`, число taint'ов, нестандартные conditions).
- **Наблюдаемость.** 8 метрик `node_health_engine_*`, ServiceMonitor, pprof, структурированные логи.

## Быстрый старт

### Требования

- Docker, [kind](https://kind.sigs.k8s.io/), `kubectl`.
- Go 1.26+ (версия языка в `go.mod` — `1.26.0`).
- Kubernetes 1.25+: CRD используют CEL-валидацию (`x-kubernetes-validations`).
- Helm 3 — только для варианта C (chart имеет `apiVersion: v2`).

Дальше предполагается kind-кластер `nhe` (1 control-plane и 2 worker'а из `hack/kind/cluster.yaml`; ноды `nhe-control-plane`, `nhe-worker`, `nhe-worker2`). Варианты B и C с небольшими правками подходят и для любого другого кластера — см. [Другой кластер](#другой-кластер-не-kind).

### Вариант A — всё одним `make e2e`

```sh
make e2e
```

Это `kind-up` → `kind-load` → `test-integration`:

1. `kind-up` создаёт kind-кластер `nhe`, если его ещё нет.
2. `kind-load` собирает `bin/manager` и `bin/plugin-taints`, образы `nodehealth-engine/manager:dev` и `nodehealth-engine/plugin-taints:dev` и загружает их в ноды kind (`hack/kind-load.sh`).
3. `hack/e2e.sh` пересобирает образы, добавляет `busybox:1.36`, выполняет `make install` и `make deploy`, перезапускает Deployment (чтобы mutable-тег `:dev` подтянул свежий образ), ждёт rollout в `node-health-engine-system` и запускает интеграционные тесты: `go test -tags=integration -v -count=1 -timeout=10m ./test/integration/...` в namespace `nhe-it`.

Имена образов и кластера переопределяются переменными `IMG`, `PLUGIN_TAINTS_IMG`, `BUSYBOX_IMG`, `KIND_CLUSTER`; `SKIP_BUILD=true` отключает сборку и деплой в `hack/e2e.sh` (только тесты против уже развёрнутого движка). При падении тестов `hack/e2e.sh` печатает диагностику: логи менеджера, Pod'ы, `NodeTest`'ы, `CheckRun`'ы, `NodeHealth` и Events.

После `make e2e` движок развёрнут, а сэмплы — нет (тесты создают и удаляют свои объекты в `nhe-it`). Подключите сэмплы и смотрите результат:

```sh
kubectl apply -k config/samples
kubectl get nhtest -n node-health
kubectl get nhnode
```

### Вариант B — Kustomize

```sh
make kind-up kind-load deploy
kubectl -n node-health-engine-system rollout status deploy/node-health-engine-controller-manager
kubectl apply -k config/samples
```

`make deploy` применяет `config/default`: CRD, RBAC, ServiceAccount, Deployment `node-health-engine-controller-manager` в namespace `node-health-engine-system`, Service для метрик. Образ по умолчанию — `nodehealth-engine/manager:dev` (`IMG` в `Makefile`), очередь — `--max-concurrent-runs=20 --max-concurrent-per-node=2`, leader election включена (`--leader-elect`).

`config/samples` создаёт в namespace `node-health` два `Plugin` (`taints` на Go и `uptime` на `busybox:1.36`), RBAC для `taints` и по `NodeTest` на каждый.

### Вариант C — Helm

```sh
make kind-up kind-load                     # chart не собирает образы: загрузите их в kind заранее
kubectl create namespace node-health       # namespace сэмплов (Plugin и NodeTest)
helm install node-health-engine ./charts/node-health-engine \
  --namespace node-health-engine-system --create-namespace
kubectl -n node-health-engine-system rollout status deploy/node-health-engine
kubectl apply -k config/samples
```

Chart ставит CRD из `charts/node-health-engine/crds/`, RBAC, Deployment и Service для метрик; опционально — `ServiceMonitor`, `PrometheusRule` с алертами (`metrics.prometheusRule.enabled`) и RBAC для плагина `taints`. Имя релиза `node-health-engine` совпадает с именем chart'а, поэтому ресурсы называются `node-health-engine`, `node-health-engine-metrics-service`, `node-health-engine-metrics-reader` и т.д. При другом имени релиза к нему добавляется `-node-health-engine` (пример: `nhe` → `nhe-node-health-engine`).

Полезные значения (`helm install ... --set key=value`):

| Ключ | По умолчанию | Что задаёт |
|---|---|---|
| `image.repository`, `image.tag` | `nodehealth-engine/manager`, `dev` | Образ менеджера |
| `replicaCount` | `1` | Реплики; больше одной имеет смысл только с `leaderElection.enabled` (он включён по умолчанию) |
| `queue.maxConcurrentRuns` | `20` | `--max-concurrent-runs` |
| `queue.maxConcurrentPerNode` | `2` | `--max-concurrent-per-node` |
| `queue.podStartTimeout` | `30s` | `--pod-start-timeout` (Go duration: `30s`, `2m`) |
| `queue.keepFailedPods` | `false` | `--keep-failed-pods` |
| `concurrency.nodetest`, `concurrency.checkrun`, `concurrency.nodehealth` | `4`, `8`, `4` | `--nodetest-concurrency`, `--checkrun-concurrency`, `--nodehealth-concurrency` |
| `metrics.enabled`, `metrics.secure`, `metrics.port` | `true`, `true`, `8443` | Эндпоинт метрик: HTTPS с authn/authz или открытый HTTP |
| `metrics.serviceMonitor.enabled` | `false` | `ServiceMonitor` для Prometheus Operator (нужен CRD `monitoring.coreos.com`) |
| `metrics.serviceMonitor.labels` | `{}` | Метки, по которым Prometheus выбирает `ServiceMonitor` |
| `pprof.enabled`, `pprof.port` | `false`, `6060` | pprof на каждой реплике |
| `taintsPlugin.enabled` | `false` | ServiceAccount `plugin-taints`, ClusterRole с `get` на `nodes` и binding (namespace из `taintsPlugin.namespace`, по умолчанию `node-health`) |
| `extraArgs` | `[]` | Дополнительные флаги менеджера; флаг, заданный дважды, берётся из последнего вхождения |

Полный список — в `charts/node-health-engine/values.yaml`.

### Смотрим результат

```sh
kubectl get nhplug -n node-health                              # Display, Image, Tests, Ready
kubectl get nhtest -n node-health                              # Schedule, Plugin, Nodes, Pass, Fail, Error, Active, Ready
kubectl get nhrun -n node-health --sort-by=.metadata.creationTimestamp
kubectl get nhrun -n node-health <имя> -o yaml                 # result, expectations, reason, log
kubectl get nhnode                                             # Health, Ready, Pass, Fail, Error, Tests
kubectl get nhnode -o wide                                     # + Taints, Reason
```

Чего ждать от сэмплов:

- `taints` (`*/5 * * * *`) — на worker'ах kind нет taint'ов, taint control-plane исключён через `params.ignoreKeys`, так что `taints = 0` и запуск `Succeeded`.
- `uptime` (`@every 1m`) ждёт `uptime_seconds > 3600`: в только что созданном кластере запуск будет `Failed` с причиной `ExpectationViolated`, пока нода не проработает час.

### Мини-сценарий — сбой, label, восстановление

Сэмпл `taints` имеет `failureThreshold: 2` и ставит label `nodehealth.io/unhealthy=taints`. Ручные `CheckRun` попадают в историю ноды наравне с плановыми, поэтому сценарий не нужно подгонять под расписание:

```sh
# 1. «Чужой» taint на worker'е
kubectl taint node nhe-worker example.com/demo=yes:NoSchedule

# 2. Два ручных запуска теста taints на этой ноде: два Failed подряд — нода становится failing
kubectl apply -n node-health -f - <<'EOF'
apiVersion: nodehealth.io/v1alpha1
kind: CheckRun
metadata:
  name: demo-fail-1
spec:
  test: taints
  node: nhe-worker
---
apiVersion: nodehealth.io/v1alpha1
kind: CheckRun
metadata:
  name: demo-fail-2
spec:
  test: taints
  node: nhe-worker
EOF
kubectl wait --for=jsonpath='{.status.phase}'=Failed nhrun/demo-fail-1 nhrun/demo-fail-2 -n node-health --timeout=3m

kubectl get node nhe-worker --show-labels | tr ',' '\n' | grep nodehealth.io
#   nodehealth.io/unhealthy=taints
kubectl get nhnode nhe-worker

# 3. Убираем taint и запускаем ещё раз: один Succeeded снимает label (successThreshold: 1)
kubectl taint node nhe-worker example.com/demo:NoSchedule-
kubectl apply -n node-health -f - <<'EOF'
apiVersion: nodehealth.io/v1alpha1
kind: CheckRun
metadata:
  name: demo-ok-1
spec:
  test: taints
  node: nhe-worker
EOF
kubectl wait --for=jsonpath='{.status.phase}'=Succeeded nhrun/demo-ok-1 -n node-health --timeout=3m
kubectl get nhnode nhe-worker
```

Имена ручных запусков уникальны, а `spec` неизменяем: чтобы повторить, создайте новый `CheckRun` с другим именем.

### Готовые примеры

В `examples/` лежат самодостаточные манифесты (каждый сам создаёт namespace `node-health`): `kubectl apply -f examples/<файл>.yaml`.

| Файл | Что показывает |
|---|---|
| `examples/manual-probe.yaml` | Ручной `CheckRun` на одну ноду и аннотация-триггер на все целевые ноды |
| `examples/taint-recovery-actions.yaml` | Пороги 3/2, `actions.taint` + `actions.label` с откатом при восстановлении; собственный taint исключён через `ignoreKeys` |
| `examples/priority-queue.yaml` | `priority`, `maxConcurrentRuns`, `concurrencyPolicy: Forbid` и `Replace` |
| `examples/shell-custom-plugin.yaml` | Плагин на shell в `busybox` со своим `securityContext` и ресурсами; один плагин — две политики проверки |
| `examples/multi-schedule-timezones.yaml` | `CRON_TZ=`, `@every`, `@hourly`, `startingDeadlineSeconds`, `historyLimit`, выбор нод |

Примеры частично пересекаются именами с `config/samples` (например, `Plugin`/`NodeTest` `taints` и `Plugin` `uptime` в том же namespace): применяйте либо сэмплы, либо примеры, либо переименуйте объекты.

### Другой кластер (не kind)

```sh
make docker-build docker-push IMG=<registry>/node-health-engine:<tag>
make docker-build-plugins && docker push nodehealth-engine/plugin-taints:dev
make deploy IMG=<registry>/node-health-engine:<tag>
```

В `config/samples/plugin-taints.yaml` укажите свой образ плагина (или `PLUGIN_TAINTS_IMG` при сборке), затем `kubectl apply -k config/samples`. Для установки одним файлом: `make build-installer IMG=...` складывает CRD и Deployment в `dist/install.yaml`.

### Удаление

```sh
kubectl delete -k config/samples
# Helm:
helm uninstall node-health-engine --namespace node-health-engine-system
# Kustomize:
make undeploy && make uninstall
make kind-down        # удалить kind-кластер целиком
```

Helm не удаляет CRD — при необходимости: `kubectl delete crd plugins.nodehealth.io nodetests.nodehealth.io checkruns.nodehealth.io nodehealths.nodehealth.io`.

**Важно:** пока движок запущен, он сам снимает свои `nodehealth.io/*` label'ы и taint'ы, как только нода перестаёт быть `failing` или удаляется `NodeTest`, объявивший действие. Без движка они останутся на нодах. Поэтому перед удалением оператора удалите `NodeTest`'ы с `spec.actions` (или очистите `spec.actions`) и убедитесь, что на нодах не осталось `nodehealth.io/*`.

## Справочник CRD

Группа `nodehealth.io`, версия `v1alpha1`. У всех четырёх есть subresource `status`; поле `spec` у `CheckRun` неизменяемо (CEL).

### Plugin

Namespaced, shortName `nhplug`. Колонки: `Display`, `Image`, `Tests`, `Ready`, `Age`.

| Поле | Тип / лимиты | По умолчанию | Описание |
|---|---|---|---|
| `spec.displayName` | string, ≤128 | — | Короткое имя. |
| `spec.description` | string, ≤4096 | — | Что проверяет плагин. |
| `spec.pod.image` | string, 1–512, **обязательное** | — | OCI-образ плагина. |
| `spec.pod.command` | []string, ≤32 | entrypoint образа | Переопределяет entrypoint. |
| `spec.pod.args` | []string, ≤64 | args образа | Переопределяет аргументы. |
| `spec.pod.env` | []EnvVar, ≤64 | — | Дополнительные переменные окружения. Переменные `NHE_*` движок добавляет после них, так что переопределить их отсюда нельзя. |
| `spec.pod.resources` | ResourceRequirements | requests `10m`/`16Mi`, limits `1`/`256Mi` | Дефолты подставляются, только если `requests` или `limits` не заданы. |
| `spec.pod.securityContext` | SecurityContext | `allowPrivilegeEscalation: false`, `capabilities.drop: [ALL]`, `seccompProfile: RuntimeDefault` | Применяется целиком, только если поле пустое. |
| `spec.pod.serviceAccountName` | string, 1–253 | default ServiceAccount namespace | ServiceAccount, от имени которого работает Pod. |
| `spec.pod.automountServiceAccountToken` | *bool | `true`, если задан `serviceAccountName`, иначе `false` | Монтировать ли токен в Pod. |
| `spec.pod.tolerations` | []Toleration, ≤32 | `operator: Exists` (все taint'ы) | Если пусто, движок добавляет толерацию на всё — проверки добираются и до tainted-нод. |
| `spec.pod.hostNetwork` | bool | `false` | Сеть узла. |
| `spec.pod.priorityClassName` | string, 1–253 | — | PriorityClass Pod'а. |
| `spec.pod.volumes`, `spec.pod.volumeMounts` | ≤32 каждый | — | Например hostPath для `/proc`. |
| `spec.pod.imagePullSecrets` | ≤16 | — | Секреты для pull образа. |
| `spec.outputs[]` | ≤128 | — | Декларация результатов: `name` (1–128, обязательное), `kind` (`metric` \| `detail`, по умолчанию `metric`), `unit` (≤32), `description` (≤1024). |

`status`: `observedGeneration`, `image` (образ, который контроллер видел последним), `tests` (сколько `NodeTest` в том же namespace используют плагин), `conditions` (`Ready`, reason `Accepted`).

```yaml
apiVersion: nodehealth.io/v1alpha1
kind: Plugin
metadata:
  name: taints
  namespace: node-health
spec:
  displayName: Taints
  description: Counts the taints of a node and reports them as metrics.
  pod:
    image: nodehealth-engine/plugin-taints:dev
    # Плагин читает Node через API: нужен ServiceAccount с RBAC
    # (config/samples/rbac-plugin-taints.yaml) и токен для него.
    serviceAccountName: plugin-taints
    automountServiceAccountToken: true
  outputs:
    - name: taints
      description: Number of taints after applying the ignore filters.
    - name: taints_total
      description: Number of taints on the node before filtering.
    - name: taints_no_schedule
      description: Counted taints with effect NoSchedule.
    - name: taints_no_execute
      description: Counted taints with effect NoExecute.
    - name: taints_prefer_no_schedule
      description: Counted taints with effect PreferNoSchedule.
```

### NodeTest

Namespaced, shortName `nhtest`. Колонки: `Schedule`, `Plugin`, `Nodes`, `Pass`, `Fail`, `Error`, `Active`, `Ready`, `Age`.

| Поле | Тип / лимиты | По умолчанию | Описание |
|---|---|---|---|
| `spec.plugin` | string, 1–253, **обязательное** | — | Имя `Plugin` в том же namespace. |
| `spec.params` | object (произвольные ключи) | — | Параметры плагина, передаются как есть (`params` в `NHE_INPUT`). |
| `spec.nodeSelector` | map, ≤32 ключей | — | Выбор нод по label'ам. Пусто — все ноды. |
| `spec.excludeNodes` | []string, ≤128, 1–253 | — | Имена нод, которые тест игнорирует даже при совпадении селектора. |
| `spec.includeControlPlane` | *bool | `true` | Запускать ли тест на control-plane нодах. |
| `spec.schedule` | string, 1–256, **обязательное** | — | Cron: 5 полей, дескриптор или `@every`. |
| `spec.deferFirstRun` | bool | `false` | Не запускать сразу после создания, ждать первый cron-слот. |
| `spec.suspend` | bool | `false` | Не планировать новые запуски; активные не трогает. |
| `spec.startingDeadlineSeconds` | *int64, 0–86400 | `0` | Сколько секунд после слота пропущенный запуск ещё может стартовать. `0` — без ограничения. |
| `spec.concurrencyPolicy` | `Allow` \| `Forbid` \| `Replace` | `Forbid` | Что делать, если на ноде уже есть активный запуск этого теста. |
| `spec.maxConcurrentRuns` | *int32, 0–10000 | `0` (без лимита) | Сколько запусков теста могут быть `Running` одновременно. |
| `spec.priority` | *int32, −100..100 | `0` | Приоритет в очереди: выше — раньше. |
| `spec.timeoutSeconds` | *int32, 1–3600 | `60` | Лимит одного запуска: Pod плагина убивается через `timeoutSeconds` после старта, а запуск, не завершившийся за `timeoutSeconds` + 15 с после диспетчеризации, получает `TimedOut`. |
| `spec.expect[]` | ≤32 | — | `metric` (1–128, паттерн `^[a-zA-Z_][a-zA-Z0-9_.-]*$`), `op` (`Eq` \| `Ne` \| `Gt` \| `Ge` \| `Lt` \| `Le`), `value` (число). Все обязательные. |
| `spec.failureThreshold` | *int32, 1–100 | `1` | Сколько Failed подряд нужно, чтобы нода стала `failing`. |
| `spec.successThreshold` | *int32, 1–100 | `1` | Сколько Succeeded подряд нужно, чтобы `failing`-нода восстановилась. |
| `spec.actions.taint` | `key` (1–63, паттерн `^nodehealth\.io/…`), `value` (1–63), `effect` (`NoSchedule` \| `NoExecute` \| `PreferNoSchedule`) | value `<namespace>.<имя NodeTest>`, effect `NoSchedule` | Taint, который ставится на `failing`-ноду. |
| `spec.actions.label` | `key` (1–63, тот же паттерн), `value` (1–63) | value `failing` | Label, который ставится на `failing`-ноду. |
| `spec.actions.disableEvents` | bool | `false` | Не выпускать Events `NodeCheckFailed`, `NodeRecovered`, `Triggered` этого теста. |
| `spec.historyLimit` | *int32, 1–1000 | `10` | Сколько завершённых `CheckRun`'ов хранить на ноду; фактически удерживается `max(historyLimit, failureThreshold + successThreshold − 1)` — см. «Гистерезис». |

Значение `value` у taint'а и label'а должно подходить под паттерн корректного значения label'а (`^(([A-Za-z0-9][-A-Za-z0-9_.]*)?[A-Za-z0-9])?$`): иначе API server отклонит объект, а если он всё же попал в кластер — движок пропустит действие, чтобы не «заморозить» обновления `NodeHealth` этой ноды.

`status`: `observedGeneration`, `active` (число `Pending` и `Running` запусков), `lastScheduleTime`, `nextScheduleTime` (пусто, пока тест приостановлен или расписание неверно), `lastTrigger`, `summary` (`total`, `pass`, `fail`, `error`, `unknown`, `failing`), `nodes[]` и `conditions`.

Каждый элемент `status.nodes[]`: `name`, `verdict` (`Pass` / `Fail` / `Error`, пусто — запусков ещё не было), `failing`, `consecutiveFailures`, `consecutiveSuccesses`, `since` (когда началась текущая серия вердикта), `lastRunTime`, `lastRun`, `reason`, `summary`, `metrics` (значения последнего запуска).

```yaml
apiVersion: nodehealth.io/v1alpha1
kind: NodeTest
metadata:
  name: taints
  namespace: node-health
spec:
  plugin: taints
  schedule: "*/5 * * * *"
  params:
    # taint control-plane ожидаем, не считаем
    ignoreKeys:
      - node-role.kubernetes.io/control-plane
  expect:
    - metric: taints
      op: Le
      value: 0
  failureThreshold: 2
  successThreshold: 1
  actions:
    label:
      key: nodehealth.io/unhealthy
      value: taints
```

Пример `status` после двух сбоев подряд (`failureThreshold: 2`), значения условные:

```yaml
status:
  observedGeneration: 1
  lastScheduleTime: "2026-12-19T18:00:00Z"
  nextScheduleTime: "2026-12-19T18:05:00Z"
  summary:
    total: 3
    pass: 2
    fail: 1
    failing: 1
  nodes:
    - name: nhe-worker
      verdict: Fail
      failing: true
      consecutiveFailures: 2
      since: "2026-12-19T17:55:04Z"
      lastRunTime: "2026-12-19T18:00:05Z"
      lastRun: taints.nhe-worker.1797703200
      reason: ExpectationViolated
      summary: node nhe-worker has 1 taint(s)
      metrics:
        taints: 1
        taints_total: 1
        taints_no_schedule: 1
        taints_no_execute: 0
        taints_prefer_no_schedule: 0
  conditions:
    - type: Ready
      status: "True"
      observedGeneration: 1
      lastTransitionTime: "2026-12-19T17:40:00Z"
      reason: Ready
      message: runs are scheduled
    - type: Expectations
      status: "True"
      observedGeneration: 1
      lastTransitionTime: "2026-12-19T17:40:00Z"
      reason: MetricsDeclared
      message: every expectation uses a declared metric
```

### CheckRun

Namespaced, shortName `nhrun`. Колонки: `Test`, `Node`, `Phase`, `Summary`, `Age`; в `-o wide` добавляются `Priority`, `Reason`, `Wait`, `Duration`.

| Поле | Тип | По умолчанию | Описание |
|---|---|---|---|
| `spec.test` | string, 1–253, **обязательное** | — | Имя `NodeTest` в том же namespace. |
| `spec.node` | string, 1–253, **обязательное** | — | Имя ноды. Не обязана быть целью `NodeTest`: ручной `CheckRun` — способ проверить любую ноду по запросу. |
| `spec.trigger` | `Schedule` \| `Trigger` \| `Manual` | `Manual` | Как появился запуск. |
| `spec.scheduledTime` | time | — | Cron-слот, к которому относится запуск; заполняется только у запусков по расписанию (`trigger: Schedule`). |

`spec` неизменяем (CEL-правило `self == oldSelf`).

`status`: `phase`, `plugin`, `image`, `priority`, `startedTime`, `finishedTime`, `queueDuration`, `duration`, `attempts` (сколько Pod'ов создано; растёт после рестартов), `exitCode`, `reason`, `message`, `result` (`status`, `summary`, `metrics` — не больше 128 ключей, `details[]`), `expectations[]` (`metric`, `op`, `value`, `actual`, `satisfied`), `log` (хвост вывода, только у неуспешных).

```yaml
apiVersion: nodehealth.io/v1alpha1
kind: CheckRun
metadata:
  name: taints-once
spec:
  test: taints
  node: nhe-worker
```

Пример `status` запуска, который завершился `Failed` (плагин отчитался `Pass`, но `expect` не сошёлся):

```yaml
status:
  phase: Failed
  plugin: taints
  image: nodehealth-engine/plugin-taints:dev
  priority: 0
  startedTime: "2026-12-19T18:00:01Z"
  finishedTime: "2026-12-19T18:00:05Z"
  queueDuration: 1s
  duration: 4s
  attempts: 1
  exitCode: 0
  reason: ExpectationViolated
  message: 'expected taints Le 0, got 1'
  result:
    status: Pass
    summary: node nhe-worker has 1 taint(s)
    metrics:
      taints: 1
      taints_total: 1
      taints_no_schedule: 1
      taints_no_execute: 0
      taints_prefer_no_schedule: 0
    details:
      - name: example.com/demo
        value: NoSchedule
        severity: warning
        message: "yes"
  expectations:
    - metric: taints
      op: Le
      value: 0
      actual: 1
      satisfied: false
  log: '{"status":"Pass","summary":"node nhe-worker has 1 taint(s)","metrics":{...}}'
```

### NodeHealth

Cluster-scoped, shortName `nhnode`. Колонки: `Health`, `Ready`, `Pass`, `Fail`, `Error`, `Tests`, `Age`; в `-o wide` добавляются `Taints`, `Reason`.

`spec` пуст (зарезервировано), объект целиком пишет движок: по одному на ноду, с именем ноды, с owner reference на `Node` (уходит вместе с нодой). `NodeHealth` появляется у каждой ноды кластера, даже если ни один тест на неё не нацелен (`Unknown` / `NoTests`).

`status`:

| Поле | Описание |
|---|---|
| `health` | `Healthy` \| `Degraded` \| `Unhealthy` \| `Unknown` |
| `reason`, `message` | Причина и пояснение, например `FailingTests`, `NodeNotReady`. |
| `kubelet` | `ready`, `unschedulable`, `taints` (число taint'ов на ноде), `conditions[]` (`Name=Status` всех conditions, которые не в норме). |
| `tests` | Число `NodeTest`, нацеленных на ноду. |
| `passing` | Из них тесты, у которых последний вердикт `Pass` и нода не `failing`. |
| `errored` | Из них тесты, у которых последний вердикт `Error` и нода не `failing`. |
| `failing` | Из них тесты, по которым нода `failing` (достигнут `failureThreshold`). Пока идёт восстановление (`failing: true`, последний запуск `Pass`), тест считается здесь, а не в `passing`. |
| `checks[]` | По элементу на каждый нацеленный тест, по `namespace` и `name`: `namespace`, `name`, `verdict`, `failing`, `since`, `lastRunTime`, `summary`, `metrics`. |
| `lastEvaluatedTime` | Время последнего завершённого запуска среди тестов ноды. |
| `conditions` | Зарезервировано; движок не заполняет. |

Пример (значения условные):

```yaml
apiVersion: nodehealth.io/v1alpha1
kind: NodeHealth
metadata:
  name: nhe-worker
  labels:
    nodehealth.io/managed: "true"
    nodehealth.io/node: nhe-worker
  ownerReferences:
    - apiVersion: v1
      kind: Node
      name: nhe-worker
      uid: 6d0f4c1a-0000-4000-8000-000000000000
spec: {}
status:
  health: Degraded
  reason: FailingTests
  message: 1 passing, 1 failing, 0 erroring of 2 tests
  kubelet:
    ready: true
    taints: 1
  tests: 2
  passing: 1
  failing: 1
  lastEvaluatedTime: "2026-12-19T18:00:05Z"
  checks:
    - namespace: node-health
      name: taints
      verdict: Fail
      failing: true
      since: "2026-12-19T17:55:04Z"
      lastRunTime: "2026-12-19T18:00:05Z"
      summary: node nhe-worker has 1 taint(s)
      metrics:
        taints: 1
        taints_total: 1
        taints_no_schedule: 1
        taints_no_execute: 0
        taints_prefer_no_schedule: 0
    - namespace: node-health
      name: uptime
      verdict: Pass
      since: "2026-12-19T17:40:03Z"
      lastRunTime: "2026-12-19T18:00:03Z"
      summary: node is up for 9876.52 s
      metrics:
        uptime_seconds: 9876.52
```

Поля с нулевыми значениями (`unschedulable: false`, `errored: 0`, `failing: false`, пустые `conditions`) в объект не попадают — у них `omitempty`.

### Метки и аннотации

| Ключ | Где | Значение |
|---|---|---|
| `nodehealth.io/managed` | `CheckRun` (созданные планировщиком), Pod плагина, `NodeHealth` | `true` |
| `nodehealth.io/test` | `CheckRun`, Pod плагина | Имя `NodeTest` |
| `nodehealth.io/node` | `CheckRun`, Pod плагина, `NodeHealth` | Имя ноды |
| `nodehealth.io/plugin` | Pod плагина | Имя `Plugin` |
| `nodehealth.io/check-run` | Pod плагина | Имя `CheckRun` |
| `nodehealth.io/trigger` (label) | Pod плагина | `Schedule` / `Trigger` / `Manual` |
| `app.kubernetes.io/managed-by` | Pod плагина | `node-health-engine` |
| `nodehealth.io/trigger` (annotation) | `NodeTest` | Nonce для внеочередного запуска; новое значение ≠ `status.lastTrigger` запускает тест |

Значение метки проверяется как значение label'а (≤63 символа, допустимые символы). У Pod плагина метка с некорректным значением не ставится вовсе, а у `CheckRun` и `NodeHealth` такая метка остаётся с пустым значением.

### Conditions

| Объект | Condition | `True` когда | `False`, reason |
|---|---|---|---|
| `NodeTest` | `Ready` | runs are scheduled | `InvalidSchedule` (не разобралось расписание), `PluginNotFound`, `NoTargetNodes` |
| `NodeTest` | `Expectations` | every expectation uses a declared metric | `UndeclaredMetric` (в `expect` есть метрика, которой нет в `spec.outputs` плагина; проверяется, только если плагин декларирует `outputs`) |
| `Plugin` | `Ready` | reason `Accepted` — the plugin can be used by NodeTests | никогда не ставится в `False` |
| `NodeHealth` | — | поле `conditions` зарезервировано, движок его не заполняет | — |

`Ready=False` у `NodeTest` — диагностический сигнал, а не блокировка: при `PluginNotFound` запуски всё равно создаются и падают при диспетчеризации с `PluginNotFound` (`Error`), при `NoTargetNodes` создавать нечего, при `InvalidSchedule` расписание не работает.

### Events

| Объект | Reason | Тип | Когда |
|---|---|---|---|
| `CheckRun` | = `status.reason` | Warning | Любая неуспешная финальная фаза (`Failed`, `Error`, `TimedOut`); message = `status.message`. |
| `NodeTest` | `NodeCheckFailed` | Warning | Нода стала `failing`. |
| `NodeTest` | `NodeRecovered` | Normal | `failing`-нода перестала быть `failing`. |
| `NodeTest` | `Triggered` | Normal | Сработала аннотация `nodehealth.io/trigger`. |
| `NodeHealth` | `NodeHealthy` | Normal | `status.health` стал `Healthy`. |
| `NodeHealth` | `NodeDegraded`, `NodeUnhealthy`, `NodeUnknown` | Warning | `status.health` стал соответствующим. Event выпускается только на *изменение* здоровья, не на первую оценку. |
| `NodeHealth` | `InvalidAction` | Warning | Действие теста пропущено из-за недопустимого значения label'а/taint'а; Event повторяется на каждом reconcile, пока причина не устранена. |
| `Plugin` | `PluginUpdated` | Normal | Сменился `spec.pod.image`; следующий `CheckRun` пойдёт с новым образом. |

`spec.actions.disableEvents: true` у `NodeTest` подавляет `NodeCheckFailed`, `NodeRecovered` и `Triggered` этого теста. Warning на неуспешный `CheckRun` он не отключает.

### Reasons

`status.reason` завершённого `CheckRun`:

| Reason | Phase | Что произошло |
|---|---|---|
| `CheckFailed` | `Failed` | Плагин сам вернул `status: Fail`. |
| `ExpectationViolated` | `Failed` | Плагин вернул `Pass`, но не сошлось `expect`. |
| `MetricMissing` | `Error` | В `expect` указана метрика, которой нет в результате плагина. |
| `PluginExited` | `Error` | Контейнер завершился с ненулевым кодом (см. `status.exitCode`). |
| `InvalidOutput` | `Error` | В выводе нет JSON-строки со `status: Pass` или `Fail`. |
| `LogsUnavailable` | `Error` | Вывод Pod'а не удалось прочитать. |
| `OOMKilled` | `Error` | Контейнер убит за превышение лимита памяти. |
| `DeadlineExceeded` | `TimedOut` | Плагин не уложился в `timeoutSeconds`. |
| `PodStuck` | `Error` | Контейнер не стартовал за `--pod-start-timeout`. |
| `PodLost` | `Error` | Pod плагина исчез, лимит пересозданий (3 Pod'а на запуск) исчерпан. |
| `PodFailed` | `Error` | Pod завершился неудачно, так и не запустив контейнер (например, eviction). |
| `PodRejected` | `Error` | API server отклонил создание Pod'а (`Invalid`, `Forbidden`, `BadRequest`): Pod Security Admission, quota, неверный spec. |
| `TestNotFound` | `Error` | `NodeTest` из `spec.test` удалён. |
| `PluginNotFound` | `Error` | `Plugin`, на который ссылается тест, не существует. |
| `InvalidParams` | `Error` | `spec.params` не удалось разобрать как объект. |
| `ImagePullBackOff`, `InvalidImageName`, `ErrImageNeverPull`, `CreateContainerConfigError`, `CreateContainerError` | `Error` | Контейнер в одном из этих waiting-состояний: они сами не разрешаются, поэтому запуск падает сразу, не дожидаясь таймаута. |

`TestNotFound`, `PluginNotFound` и `InvalidParams` выявляются при диспетчеризации — Pod в этих случаях вообще не создаётся. `InvalidOutput` возникает и тогда, когда плагин отдал больше 128 метрик или имя метрики длиннее 128 символов. Расшифровка причин и действия — в [docs/runbook.md](docs/runbook.md).

## Планировщик

### Расписание

`spec.schedule` разбирается функцией `ParseStandard` из `robfig/cron/v3`:

- 5 полей — `минута час день_месяца месяц день_недели`, например `*/5 * * * *` (поля секунд нет);
- дескрипторы: `@yearly` (он же `@annually`), `@monthly`, `@weekly`, `@daily` (он же `@midnight`), `@hourly`;
- `@every <duration>` — например `@every 1m`, `@every 1h30m`: интервал после предыдущего слота, не привязан к стенным часам; после простоя catch-up выполняется сразу и сетка отсчитывается заново;
- префикс зоны: `CRON_TZ=Europe/Moscow */5 * * * *` (парсер принимает и `TZ=`). Без префикса используется локальная зона процесса менеджера, поэтому зону лучше задавать явно.

Неразборчивое расписание не ломает тест молча: `Ready=False` с reason `InvalidSchedule`, `status.nextScheduleTime` пуст, запуски по расписанию не создаются (аннотация-триггер при этом работает).

### Первый запуск

- Новый тест запускается сразу при первом reconcile, если `spec.deferFirstRun: false` (по умолчанию). Если с момента создания уже прошёл слот расписания — первым запуском становится этот слот, чтобы не сбить фазу.
- `spec.deferFirstRun: true` — ждать первый cron-слот после создания.

### Catch-up после простоя

Пропущенный слот обнаруживается по `status.lastScheduleTime`, а не по таймеру в памяти, поэтому простой движка (рестарт, `suspend`, отсутствие leader'а) не теряет расписание. Функция `MissedSlot` ищет **самый поздний** слот в интервале `(lastScheduleTime, now]` бисекцией по целым секундам — порядка `log2(длительности простоя)` вызовов `Next`, а не по одному на каждый пропущенный слот. Итог: после часа простоя при `* * * * *` создаётся **один** запуск — на самый свежий слот.

`spec.startingDeadlineSeconds` ограничивает, как старым может быть пропущенный слот: окно сужается до `(max(lastScheduleTime, now − startingDeadlineSeconds), now]`, и если в нём слота нет — запуск пропускается до следующего. Пример: `*/5 * * * *`, `startingDeadlineSeconds: 120`, движок стоял с 12:00 до 12:43 — при старте слот 12:40 уже старше 120 секунд и будет пропущен, следующий запуск в 12:45. Для `@every` deadline должен быть не меньше интервала: интервал для `@every` отсчитывается от границы окна, и при меньшем deadline слотов не наступит никогда. `status.nextScheduleTime` всегда указывает на будущий слот.

### concurrencyPolicy

Применяется, когда на ноде уже есть активный (`Pending` или `Running`) запуск *этого* теста — включая созданный вручную:

| Значение | Поведение |
|---|---|
| `Forbid` (по умолчанию) | Новый запуск для этой ноды пропускается. |
| `Replace` | Активный запуск удаляется, создаётся новый. |
| `Allow` | Создаётся ещё один запуск. |

### suspend

`spec.suspend: true` останавливает планирование: новые запуски по cron не создаются, `status.nextScheduleTime` пуст. Активные запуски продолжаются, статус нод и действия не меняются, а аннотация-триггер по-прежнему работает. После снятия выполняется один catch-up на самый свежий пропущенный слот (в пределах `startingDeadlineSeconds`).

### Ручные запуски

**`CheckRun`** — точечный запуск плагина на любой ноде:

```sh
kubectl apply -n node-health -f config/samples/checkrun-manual.yaml
```

В файле нет namespace — укажите тот, где живёт `NodeTest` из `spec.test`, иначе запуск завершится с `Error`/`TestNotFound`. Имя задаёте вы, `spec.trigger` по умолчанию `Manual`, `spec` неизменяем.

**Аннотация `nodehealth.io/trigger`** — внеочередной запуск теста сразу на всех целевых нодах:

```sh
kubectl annotate nhtest <имя> -n <namespace> nodehealth.io/trigger=<nonce> --overwrite
```

Значение — nonce: каждое новое (≠ `status.lastTrigger`) значение создаёт по одному `CheckRun` на ноду с детерминированным именем `<тест>.<нода>.trg-<hash nonce>`, поэтому повторная обработка того же значения ничего не добавляет. Нюанс с `concurrencyPolicy: Forbid` (по умолчанию): на ноде, где предыдущий запуск теста ещё активен, триггер пропускается, хотя значение nonce уже считается обработанным — дожидайтесь завершения предыдущего запуска или используйте ручной `CheckRun` на конкретную ноду.

Имена запусков всегда детерминированы: плановый запуск слота называется `<тест>.<нода>.<unix-время слота>` (например `taints.nhe-worker.1797703200`), поэтому повторный reconcile того же слота упирается в `AlreadyExists` и ничего не дублирует. Части имени приводятся к DNS-меткам (нижний регистр, буквы, цифры, дефисы), а если при этом что-то потерялось — к имени добавляется хеш-суффикс, так что `Node_1` и `Node-1` не склеиваются.

Что важно знать о ручных `CheckRun`:

- при создании у него нет owner reference; при диспетчеризации движок делает `NodeTest` его владельцем (best effort), и дальше запуск удаляется вместе с тестом. Без владельца остаётся запуск, чей тест удалён до диспетчеризации (он завершается с `Error`/`TestNotFound`), либо тот, которому присвоить владельца не удалось, — такие удаляйте сами;
- результат участвует в истории ноды наравне с запланированными запусками — влияет на `verdict`, серии и `failing`, если нода — цель теста;
- он считается в `status.active` и при `concurrencyPolicy: Forbid` блокирует плановые запуски этого теста на той же ноде (а при `Replace` будет заменён);
- пока тест существует, завершённые ручные запуски удаляются GC наравне с остальными.

## Очередь и конкурентность

### Фазы CheckRun

`Pending → Running → Succeeded | Failed | Error | TimedOut`

| Phase | Активная | Финальная | Verdict ноды | Как получается |
|---|---|---|---|---|
| `Pending` (пустой `status.phase` считается `Pending`) | да | нет | — | Создан, ждёт свободного слота в бюджете. |
| `Running` | да | нет | — | Диспетчеризован: записаны `startedTime`, `queueDuration`, `priority`, `plugin`, `image`; Pod плагина создаётся или уже работает. |
| `Succeeded` | нет | да | `Pass` | Плагин вернул `Pass`, и все `expect` сошлись. |
| `Failed` | нет | да | `Fail` | `CheckFailed` или `ExpectationViolated`. |
| `Error` | нет | да | `Error` | Запуск не удалось выполнить или оценить. |
| `TimedOut` | нет | да | `Error` | `DeadlineExceeded`. |

Финальные фазы не меняются. Активные запуски (без `deletionTimestamp`) занимают бюджет и попадают в `status.active` теста. После диспетчеризации запуск проходит путь: создание Pod'а `nhe-<uid>` на ноде → чтение лога контейнера `plugin` (до 1 МиБ) → оценка (`Judge`) → запись статуса → удаление Pod'а. Для неуспешных запусков хвост вывода (4096 байт) сохраняется в `status.log`.

### Порядок и лимиты

Диспетчер — часть `CheckRunReconciler`. Он отрабатывает при каждом reconcile ожидающего (`Pending`) запуска — каждые 2 с, пока тот ждёт в очереди, — и сразу после завершения очередного запуска:

1. Считает уже `Running` запуски и заполняет ими бюджет.
2. Собирает `Pending` запуски; у кого удалён `NodeTest` — сразу `Error`/`TestNotFound`. Сортирует кандидатов: `priority` по убыванию → `metadata.creationTimestamp` по возрастанию (FIFO) → namespace → имя.
3. Идёт по списку и запускает тех, для кого выполняются все три условия:

```text
global == 0         || running_total   < global        (--max-concurrent-runs)
perNode == 0        || running_on_node < perNode       (--max-concurrent-per-node)
maxConcurrent == 0  || running_of_test < maxConcurrent (spec.maxConcurrentRuns NodeTest)
```

Запуск, не поместившийся в бюджет, просто пропускается в этом проходе; следующие за ним кандидаты (в том числе с меньшим приоритетом) запускаются, если для них место есть. Проходы диспетчера сериализованы (мьютекс), а запуски, диспетчеризованные этим процессом, учитываются в бюджете, даже если кэш контроллера ещё не успел увидеть их `Running`, — поэтому параллельные reconcile лимиты не превышают. У `Pending` запусков с отсутствующим `Plugin` или неразбираемыми `params` финальная фаза `Error` ставится там же, до создания Pod'а.

Очередь — это и есть множество `Pending`-запусков: `kubectl get nhrun -A` или метрика `node_health_engine_check_runs_active{phase="Pending"}`.

### Флаги менеджера

| Флаг | По умолчанию | Что задаёт |
|---|---|---|
| `--max-concurrent-runs` | `20` | Глобальный лимит `Running`-запусков. `0` — без лимита. |
| `--max-concurrent-per-node` | `2` | Лимит `Running`-запусков на одну ноду. `0` — без лимита. |
| `--pod-start-timeout` | `30s` | Сколько Pod плагина может заводиться; дольше — `Error`/`PodStuck`. |
| `--keep-failed-pods` | `false` | Не удалять Pod'ы неуспешных запусков (для отладки); они удаляются вместе с `CheckRun`. |
| `--nodetest-concurrency` | `4` | Сколько `NodeTest` обрабатываются параллельно. |
| `--checkrun-concurrency` | `8` | Сколько `CheckRun` обрабатываются параллельно. |
| `--nodehealth-concurrency` | `4` | Сколько `NodeHealth` обрабатываются параллельно. |
| `--metrics-bind-address` | `0` | Адрес метрик: `:8443` (HTTPS), `:8080` (HTTP) или `0` — выключить. |
| `--metrics-secure` | `true` | Отдавать метрики по HTTPS с authn/authz (TokenReview + SubjectAccessReview). |
| `--metrics-cert-path`, `--metrics-cert-name`, `--metrics-cert-key` | `""`, `tls.crt`, `tls.key` | Каталог и имена файлов сертификата метрик. |
| `--health-probe-bind-address` | `:8081` | Адрес `/healthz` и `/readyz`. |
| `--pprof-bind-address` | `""` | Адрес pprof; пусто — выключен. |
| `--leader-elect` | `false` | Leader election (ID `b0f3540e.nodehealth.io`). |
| `--enable-http2` | `false` | HTTP/2 на сервере метрик. |
| `--zap-devel`, `--zap-encoder`, `--zap-log-level`, `--zap-stacktrace-level`, `--zap-time-encoding` | — | Логирование (zap): режим development, `json` \| `console`, уровень, stacktrace, формат времени. |

## Пороги и действия на нодах

### Гистерезис

Состояние ноды по тесту (`status.nodes[]`) пересчитывается replay'ем сохранённой истории завершённых запусков, от старых к новым:

| Последний запуск | `verdict` | `consecutiveFailures` | `consecutiveSuccesses` | `failing` |
|---|---|---|---|---|
| `Succeeded` | `Pass` | сбрасывается в 0 | +1 | сбрасывается, когда набран `successThreshold` |
| `Failed` | `Fail` | +1 | сбрасывается в 0 | устанавливается, когда набран `failureThreshold` |
| `Error`, `TimedOut` | `Error` | без изменений | без изменений | без изменений |

Ошибка ничего не говорит о ноде: она меняет `verdict`, но не серии и не флаг `failing`. Чтобы обрезка истории не могла «вылечить» ещё `failing`-ноду, на ноду удерживается `max(historyLimit, failureThreshold + successThreshold − 1)` завершённых запусков. В `status.summary` `fail` — число нод с последним вердиктом `Fail`, а `failing` — число нод, достигших порога.

### Действия

```yaml
spec:
  failureThreshold: 3
  successThreshold: 2
  actions:
    taint:
      key: nodehealth.io/unhealthy
      effect: NoSchedule      # NoSchedule (по умолчанию) | NoExecute | PreferNoSchedule
    label:
      key: nodehealth.io/unhealthy
```

Правила:

- Ключ label'а и taint'а обязан начинаться с `nodehealth.io/` (паттерн в CRD); объект с другим префиксом API server отклонит.
- Значение taint'а по умолчанию — `<namespace>.<NodeTest>` (длиннее 63 символов — укорачивается с хеш-суффиксом), label'а — `failing`.
- Действия применяются, пока нода `failing` хотя бы по одному тесту, который их объявил. Как только `failing` спадает или тест (или его `spec.actions`) удалён — движок снимает своё на следующем reconcile.
- Движок владеет **всем префиксом** `nodehealth.io/` на нодах: taint'ы и label'ы с другими префиксами не трогает, но и любой `nodehealth.io/*`, не входящий в план failing-тестов, удаляет. Вручную добавленный `nodehealth.io/*` не переживёт reconcile, а вручную снятый taint вернётся, пока тест `failing`.
- Тесты, объявившие taint с одинаковыми `key` и `effect`, схлопываются в один taint.
- `suspend` не снимает действия: он останавливает только новые запуски, статус `failing` держится до ближайшего успешного запуска.

**Ловушка: плагин `taints` вместе с `actions.taint`.** Плагин считает все taint'ы ноды, включая поставленные движком. Если тест с `actions.taint` использует этот плагин, то, как только нода станет `failing`, движок поставит taint — следующий запуск его посчитает, тест снова провалится, и нода уже не сможет восстановиться. Добавьте ключ действия в `params.ignoreKeys`:

```yaml
spec:
  plugin: taints
  schedule: "*/5 * * * *"
  params:
    ignoreKeys:
      - node-role.kubernetes.io/control-plane
      - nodehealth.io/unhealthy       # ключ из actions.taint: не считаем собственный taint
  expect:
    - metric: taints
      op: Le
      value: 0
  failureThreshold: 2
  actions:
    taint:
      key: nodehealth.io/unhealthy
      effect: NoSchedule
```

`ignoreWellKnown` здесь не поможет: он исключает только префикс `node.kubernetes.io/`.

## Встроенный плагин taints

[`plugins/taints`](plugins/taints/README.md) — Go-плагин на `pkg/sdk`, который считает taint'ы ноды, на которой запущен (читает объект `Node` через API). Плагин только сообщает; допустимо ли такое число taint'ов, решает `NodeTest` — параметром `maxTaints` или ожиданием на метрике `taints`.

**Параметры (`spec.params`):**

| Параметр | Тип | По умолчанию | Описание |
|---|---|---|---|
| `ignoreKeys` | `[]string` | `[]` | Ключи taint'ов, которые не считаются. |
| `ignoreWellKnown` | `bool` | `false` | Пропускать taint'ы самого Kubernetes (префикс ключа `node.kubernetes.io/`). |
| `countEffects` | `[]string` | `[]` | Считать только эти эффекты: `NoSchedule`, `NoExecute`, `PreferNoSchedule`. Пусто — все. |
| `maxTaints` | `int` | не задан | `Fail`, если посчитанных taint'ов больше этого числа. Не задан — только отчёт (`Pass`). |

Неизвестный ключ параметра, отрицательный `maxTaints` или неизвестный эффект в `countEffects` — ошибка, запуск завершается `Error`: опечатка не проходит незамеченной.

**Метрики результата:**

| Метрика | Смысл |
|---|---|
| `taints` | Taint'ы после всех фильтров. |
| `taints_total` | Все taint'ы ноды до фильтров. |
| `taints_no_schedule` | Посчитанные taint'ы с эффектом `NoSchedule`. |
| `taints_no_execute` | Посчитанные taint'ы с эффектом `NoExecute`. |
| `taints_prefer_no_schedule` | Посчитанные taint'ы с эффектом `PreferNoSchedule`. |

Каждый посчитанный taint попадает в `details[]`: `name` — ключ, `value` — эффект, `message` — значение taint'а, `severity` — `error` для `NoExecute`, `warning` для `NoSchedule`, `info` для `PreferNoSchedule`.

**RBAC.** Плагину нужен `get` на `nodes`: в `Plugin` задаются `spec.pod.serviceAccountName` и `automountServiceAccountToken: true`, а ServiceAccount связывается с ClusterRole. Готовые манифесты — `config/samples/rbac-plugin-taints.yaml` (или `--set taintsPlugin.enabled=true` в Helm).

**Локальный запуск** (вне кластера — через `--kubeconfig`):

```sh
go run ./plugins/taints --node <имя-ноды> --kubeconfig ~/.kube/config --params '{"maxTaints":1}'
make build-plugins                                   # bin/plugin-taints
make docker-build-plugins                            # nodehealth-engine/plugin-taints:dev
```

## Наблюдаемость и метрики Prometheus

### Метрики

Все собственные метрики имеют префикс `node_health_engine_` и регистрируются в реестре controller-runtime, рядом со стандартными `controller_runtime_*`, `go_*` и `process_*`.

| Метрика | Тип | Лейблы | Смысл |
|---|---|---|---|
| `node_health_engine_check_runs_total` | Counter | `namespace`, `test`, `node`, `trigger`, `phase` | Запуски, достигшие финальной фазы. `trigger`: `Schedule` / `Trigger` / `Manual`; `phase`: `Succeeded` / `Failed` / `Error` / `TimedOut`. |
| `node_health_engine_check_run_duration_seconds` | Histogram | `namespace`, `test`, `node` | Время от диспетчеризации до финальной фазы. |
| `node_health_engine_check_run_queue_seconds` | Histogram | `namespace`, `test` | Время в очереди до диспетчеризации. |
| `node_health_engine_check_runs_active` | Gauge | `phase` | Сколько запусков `Pending` и `Running` видел диспетчер в последнем проходе (снимок на начало прохода). |
| `node_health_engine_node_verdict` | Gauge | `namespace`, `test`, `node`, `verdict`, `failing` | `1` для каждой пары (тест, нода). `verdict`: `Pass` / `Fail` / `Error` / `None` (нет завершённого запуска); `failing`: `true` / `false`. |
| `node_health_engine_plugin_metric` | Gauge | `namespace`, `test`, `node`, `plugin`, `metric` | Метрики из результата последнего запуска (`metric` — ключ из `result.metrics`). Устаревшие ряды удаляются при удалении `NodeTest`. |
| `node_health_engine_node_health` | Gauge | `node`, `health` | `1` для каждой ноды; `health`: `Healthy` / `Degraded` / `Unhealthy` / `Unknown`. Ряды удалённых нод снимаются. |
| `node_health_engine_dispatch_capacity` | Gauge | `limit` | Действующие лимиты диспетчера: `limit="global"`, `limit="per_node"`; `0` — без лимита. |

Гистограммы: `_bucket`, `_sum`, `_count`. Бакеты `check_run_duration_seconds`: `0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300`; `check_run_queue_seconds`: `0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300`.

### PromQL

```promql
# Ноды по состоянию здоровья
count by (health) (node_health_engine_node_health)

# Ноды, которые не Healthy и не Unknown
node_health_engine_node_health{health=~"Unhealthy|Degraded"}

# Ноды в состоянии failing по каждому тесту (достигнут failureThreshold)
count by (namespace, test) (node_health_engine_node_verdict{failing="true"})

# Очередь: снимок на начало последнего прохода диспетчера.
# Реальный затор — когда есть и ждущие, и уже идущие запуски:
node_health_engine_check_runs_active{phase="Pending"} > 0
  and on (job, instance) node_health_engine_check_runs_active{phase="Running"} > 0
node_health_engine_check_runs_active{phase="Running"}

# p95 ожидания в очереди по тесту
histogram_quantile(0.95, sum by (le, namespace, test) (rate(node_health_engine_check_run_queue_seconds_bucket[5m])))

# p95 длительности запуска по тесту
histogram_quantile(0.95, sum by (le, namespace, test) (rate(node_health_engine_check_run_duration_seconds_bucket[5m])))

# Доля неуспешных запусков по тесту
sum by (namespace, test) (rate(node_health_engine_check_runs_total{phase!="Succeeded"}[15m]))
  / sum by (namespace, test) (rate(node_health_engine_check_runs_total[15m]))

# Что сообщает плагин: число taint'ов на каждой ноде
node_health_engine_plugin_metric{plugin="taints", metric="taints"}

# Действующие лимиты диспетчера
node_health_engine_dispatch_capacity
```

Примеры алертов:

```promql
# Нода нездорова
node_health_engine_node_health{health="Unhealthy"} == 1

# Очередь не разгребается
node_health_engine_check_runs_active{phase="Pending"} > 0
  and on (job, instance) node_health_engine_check_runs_active{phase="Running"} > 0

# Движок или сбор метрик молчит
absent(node_health_engine_dispatch_capacity)
```

Готовые правила — `config/prometheus/alerts.yaml` (`PrometheusRule` с алертами `NodeHealthUnhealthy`, `NodeHealthDegraded`, `NodeCheckRunHighErrorRate`, `NodeCheckQueueBacklog`, `NodeCheckRunSlow`, `NodeHealthEngineMetricsAbsent`): `kubectl apply -f config/prometheus/alerts.yaml`; Prometheus должен выбирать rule по namespace и меткам.

### Доступ к метрикам

В Kustomize-деплое и в Helm chart по умолчанию метрики отдаются по HTTPS на `:8443` с authn/authz (у самого бинарника `--metrics-bind-address` по умолчанию `0`, то есть выключен): запрашивающий должен быть связан с ClusterRole `…-metrics-reader` (`GET` на nonResourceURL `/metrics`). Для ручной проверки (Kustomize-деплой):

```sh
# Связать ServiceAccount менеджера с правом на /metrics (один раз)
kubectl create clusterrolebinding nhe-metrics-reader \
  --clusterrole=node-health-engine-metrics-reader \
  --serviceaccount=node-health-engine-system:node-health-engine-controller-manager

kubectl -n node-health-engine-system port-forward svc/node-health-engine-controller-manager-metrics-service 8443:8443 &
TOKEN=$(kubectl -n node-health-engine-system create token node-health-engine-controller-manager)
curl -sk -H "Authorization: Bearer $TOKEN" https://localhost:8443/metrics | grep node_health_engine_
```

Если ответ 403 — повторите через несколько секунд: RBAC-связка применяется не мгновенно. В Helm ClusterRole называется `<fullname>-metrics-reader`; для разработки метрики можно открыть без защиты: `--set metrics.secure=false` (тогда `curl -s http://localhost:8443/metrics`).

### ServiceMonitor

- **Helm:** `--set metrics.serviceMonitor.enabled=true` и метки, по которым ваш Prometheus выбирает ServiceMonitor'ы, например `--set metrics.serviceMonitor.labels.release=kube-prometheus-stack`. Интервал — `metrics.serviceMonitor.interval` (`30s`). Нужен CRD `monitoring.coreos.com`. При `metrics.secure: true` Prometheus отправляет токен своего ServiceAccount — свяжите его с `<fullname>-metrics-reader`.
- **Kustomize:** раскомментируйте `- ../prometheus` в `config/default/kustomization.yaml` — добавится ServiceMonitor `node-health-engine-controller-manager-metrics-monitor` (`config/prometheus/monitor.yaml`) и `PrometheusRule` `node-health-engine-alerts` с теми же алертами (`config/prometheus/alerts.yaml`).

### pprof и логи

```sh
# pprof: включается флагом --pprof-bind-address=:6060 (Helm: --set pprof.enabled=true)
kubectl -n node-health-engine-system port-forward deploy/node-health-engine-controller-manager 6060:6060
go tool pprof http://localhost:6060/debug/pprof/profile

# Логи менеджера (контейнер manager)
kubectl -n node-health-engine-system logs deploy/node-health-engine-controller-manager -c manager -f

# Хвост вывода плагина у неуспешного запуска
kubectl get nhrun <имя> -n <namespace> -o jsonpath='{.status.log}'
```

pprof (`/debug/pprof/`) работает на каждой реплике, а не только на leader'е, и не имеет аутентификации — включайте только для отладки. Чтобы посмотреть полный лог плагина, запустите менеджер с `--keep-failed-pods`: Pod'ы неуспешных запусков останутся на месте, `kubectl logs -n <namespace> <pod> -c plugin`.

## Написание своего плагина

Полное описание контракта — [docs/plugin-contract.md](docs/plugin-contract.md). Коротко: движок запускает Pod с образом плагина на ноде, передаёт вход через переменную окружения `NHE_INPUT` (плюс `NHE_NODE`, `NHE_RUN`, `NHE_TEST`, `NHE_PLUGIN`, `NHE_TRIGGER`), читает вывод контейнера и берёт **последнюю** строку stdout, которая является JSON-объектом со `status: Pass` или `Fail`. Код выхода `0` — результат принят (даже если `Fail`); любой другой — `Error`. Всё, что не результат, пишите в stderr.

### На Go с pkg/sdk

```go
package main

import (
	"context"
	"os"
	"strconv"
	"strings"

	"github.com/nodehealth-io/node-health-engine/pkg/sdk"
)

func main() {
	sdk.Main(check) // читает NHE_INPUT, печатает Result в stdout, выходит с кодом 0
}

func check(ctx context.Context, in *sdk.Input) (*sdk.Result, error) {
	p := struct {
		MinUptimeSeconds float64 `json:"minUptimeSeconds"`
	}{MinUptimeSeconds: 3600} // значения по умолчанию
	if err := in.DecodeParams(&p); err != nil {
		return nil, err // неизвестный ключ в params -> ошибка -> Error
	}
	raw, err := os.ReadFile("/host/proc/uptime")
	if err != nil {
		return nil, err // любая ошибка -> Error
	}
	uptime, err := strconv.ParseFloat(strings.Fields(string(raw))[0], 64)
	if err != nil {
		return nil, err
	}
	metrics := map[string]float64{"uptime_seconds": uptime}
	if uptime < p.MinUptimeSeconds {
		return sdk.Failf("node %s is up for only %.0f s", in.Node, uptime).WithMetrics(metrics), nil
	}
	return sdk.Passf("node %s is up for %.0f s", in.Node, uptime).WithMetrics(metrics), nil
}
```

Сборка — как у `plugins/taints`: статический бинарник на хосте, distroless-образ без toolchain'а.

```sh
CGO_ENABLED=0 go build -trimpath -o uptime .
docker build -t example.com/nhe-plugin-uptime:v1 .
```

```dockerfile
FROM gcr.io/distroless/static-debian12:nonroot
COPY --chmod=0555 uptime /uptime
USER 65532:65532
ENTRYPOINT ["/uptime"]
```

### На чём угодно: shell в busybox

Плагин не обязан быть на Go. `config/samples/plugin-uptime.yaml` — shell-сниппет, который читает uptime ноды через hostPath:

```yaml
apiVersion: nodehealth.io/v1alpha1
kind: Plugin
metadata:
  name: uptime
spec:
  displayName: Uptime
  description: Reports how long the node has been up, read from the node's /proc.
  pod:
    image: busybox:1.36
    command: ["sh", "-c"]
    args:
      - |
        set -eu
        UPTIME=$(cut -d' ' -f1 /host/proc/uptime)
        echo "{\"status\":\"Pass\",\"summary\":\"node is up for ${UPTIME} s\",\"metrics\":{\"uptime_seconds\":${UPTIME}}}"
    volumes:
      - name: proc
        hostPath:
          path: /proc
    volumeMounts:
      - name: proc
        mountPath: /host/proc
        readOnly: true
  outputs:
    - name: uptime_seconds
      description: Seconds since the node booted.
```

### NodeTest для плагина

```yaml
apiVersion: nodehealth.io/v1alpha1
kind: NodeTest
metadata:
  name: uptime
spec:
  plugin: uptime
  schedule: "@every 1m"
  params:
    minUptimeSeconds: 3600
  expect:
    - metric: uptime_seconds
      op: Gt
      value: 3600
  historyLimit: 5
```

Pod плагина получает дефолты движка: `restartPolicy: Never`, `activeDeadlineSeconds` = `timeoutSeconds` теста, запросы `10m`/`16Mi` и лимиты `1`/`256Mi`, security context `allowPrivilegeEscalation: false` + drop `ALL` + seccomp `RuntimeDefault`, толерация на все taint'ы. Токен ServiceAccount монтируется только если плагину нужен API.

Локальный запуск Go-плагина — флагами SDK (`--node`, `--params` или `--params-file`, `--kubeconfig`); результат печатается в stdout одной JSON-строкой, код выхода `0`, а любая ошибка проверки даёт код `2`:

```sh
go run ./plugins/taints --node <имя-ноды> --kubeconfig ~/.kube/config --params '{"maxTaints":1}'
```

Пример выше читает `/host/proc/uptime` — этот путь существует только внутри Pod'а (hostPath-том), поэтому локально он честно завершится с кодом `2`; для локальной отладки таких плагинов сделайте путь настраиваемым или читайте ноду через API, как `plugins/taints`.

## Разработка и тестирование

### Окружение

- Go 1.26+ (`go.mod`: `go 1.26.0`); CI ставит Go по `go.mod`.
- **golangci-lint v2.16.0** — версия под toolchain Go 1.27. Она закреплена в `Makefile` (`GOLANGCI_LINT_VERSION ?= v2.16.0`) и в `.custom-gcl.yml`; `make lint` при первом запуске скачивает её в `bin/` и пересобирает как custom-сборку с плагином `logcheck` (`sigs.k8s.io/logtools/logcheck/gclplugin`), который проверяет лог-вызовы по Kubernetes logging conventions. Набор линтеров — `.golangci.yml`.
- Docker, kind, kubectl — для e2e.

### Команды

| Команда | Что делает |
|---|---|
| `make build` | `manifests generate fmt vet`, затем `bin/manager` (`CGO_ENABLED=0`). |
| `make build-plugins` | `bin/plugin-taints`. |
| `make test` | `manifests generate fmt vet`, затем `go test ./... -coverprofile cover.out` — unit-тесты. |
| `make lint`, `make lint-fix`, `make lint-config` | golangci-lint: проверить, исправить, проверить конфигурацию. |
| `make e2e` | `kind-up kind-load test-integration`: кластер, образы, деплой, интеграционные тесты. |
| `make test-integration` | Только `hack/e2e.sh` против готового kind-кластера. |
| `make kind-up`, `make kind-down`, `make kind-load` | Создать / удалить kind-кластер `nhe`, собрать образы и загрузить в него. |
| `make docker-build`, `make docker-push`, `make docker-build-plugins` | Образы менеджера и плагина. |
| `make deploy`, `make undeploy`, `make install`, `make uninstall` | Kustomize-деплой и удаление; только CRD. |
| `make build-installer` | Один `dist/install.yaml` с CRD и Deployment. |
| `make run` | Запуск менеджера с хоста по текущему kubeconfig. |
| `make manifests`, `make generate` | CRD и RBAC из маркеров; DeepCopy. |
| `make help` | Список всех target'ов. |

### Тесты

- **Unit** — `make test`; кластер не нужен. Логика ядра покрыта в `internal/engine/*_test.go`, контроллеры тестируются через fake client controller-runtime (`internal/controller/reconciler_test.go`, `reconciler_extra_test.go`).
- **Интеграционные** — `test/integration/`, за build tag'ом `integration`; нужен кластер с развёрнутым движком и загруженными образами `nodehealth-engine/plugin-taints:dev` и `busybox:1.36`.

```sh
make e2e                                    # всё сразу
make kind-load deploy                       # или подготовить кластер отдельно, затем
go test -tags=integration -v -count=1 -timeout=10m ./test/integration/...
```

Переменные интеграционных тестов: `INTEGRATION_NAMESPACE` (`nhe-it`), `TAINTS_PLUGIN_IMAGE` (`nodehealth-engine/plugin-taints:dev`), `BUSYBOX_IMAGE` (`busybox:1.36`), `SYSTEM_NAMESPACE` (`node-health-engine-system`), `KUBECONFIG`. Сценарии: `TestDynamicTaintsPluginLifecycle`, `TestExpectationsThresholdsActionsAndRecovery`, `TestQueuePriorityAndConcurrencyLimits`, `TestFailureModesTimeoutBadImageExitCodeAndInvalidOutput`, `TestManualRunTriggerIdempotencyHistoryGCAndPluginHotSwap`, `TestCRDValidationAndImmutability`, `TestControllerRestartPreservesState`.

CI (`.github/workflows/`): `test.yml` — `go test -race -count=1 ./...`; `lint.yml` — сборка golangci-lint, `make lint-config`, `make lint` и `helm lint charts/node-health-engine`; `test-e2e.yml` — `make e2e` на kind.

### Генерация

После правки `api/v1alpha1/*_types.go` или RBAC-маркеров в контроллерах — `make manifests generate`. Сгенерированное не правится руками: `config/crd/bases/`, `config/rbac/role.yaml`, `zz_generated.deepcopy.go`, `PROJECT`. Копии CRD в `charts/node-health-engine/crds/` и правила менеджера в `charts/node-health-engine/templates/clusterrole.yaml` синхронизируются с `config/` вручную.

## Структура репозитория

```text
api/v1alpha1/                 типы CRD с kubebuilder-маркерами (+ zz_generated.deepcopy.go)
cmd/main.go                   менеджер: флаги, полевые индексы, регистрация контроллеров, pprof
docs/                         архитектура, контракт плагина, runbook для SRE
internal/engine/              ядро без обращений к API: имена, cron, бюджет очереди, разбор результата, Pod
internal/controller/          четыре контроллера и полевые индексы
pkg/sdk/                      Go SDK плагинов
plugins/taints/               встроенный плагин taints и его манифесты
examples/                     готовые примеры: ручные запуски, приоритеты, расписания, действия, shell-плагин
config/                       Kustomize: crd/, rbac/, manager/, default/, prometheus/, network-policy/, samples/
charts/node-health-engine/    Helm chart: crds/, templates/, files/, values.yaml
test/integration/             интеграционные тесты (build tag `integration`)
hack/                         e2e.sh, kind-load.sh, kind/cluster.yaml
```

Подробнее о том, как устроены контроллеры, очередь и планировщик, — в [docs/architecture.md](docs/architecture.md).

## Лицензия

Apache License 2.0 (см. заголовки исходных файлов).
