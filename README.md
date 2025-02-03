# sec-operator

Kubernetes operator for real-time event correlation.

## Background

This project is heavily inspired by [SEC (Simple Event Correlator)](https://simple-evcorr.github.io/), a tool written in Perl by Risto Vaarandi. SEC has been around since 2001 and is still actively maintained. It reads event streams from files, pipes, or stdin, matches them against a set of rules, and triggers actions when patterns are detected. It's been used for years in log monitoring, network management, fraud detection — basically anything where you need to spot patterns in a stream of events.

SEC defines a handful of rule types that cover most practical correlation needs: Single, SingleWithSuppress, SingleWithThreshold, PairWithWindow, and others. The model is simple and proven.

sec-operator takes those same ideas and brings them into Kubernetes. Instead of reading log files, it watches K8s Events and Prometheus alerts. Instead of config files, the rules are CRDs that you manage with kubectl. Instead of running Perl scripts as actions, it fires webhooks and creates K8s Events. The correlation logic is a pretty direct adaptation of SEC's rule types.

## The problem

Thousands of things happen every minute in a Kubernetes cluster: pods restarting, deploys failing, Prometheus alerts firing. Each event on its own doesn't tell you much. The value is in correlating them and react when certain patterns show up.

Tools like Prometheus and Alertmanager do a great job at monitoring, but they work with metrics. When you need to correlate **events** — "a pod has been in CrashLoopBackOff for 10 minutes and nobody did anything" or "this deploy has been failing for 5 minutes with no recovery" — you need something that operates at a different level.

That's what sec-operator does: you define correlation rules as Kubernetes resources (CRDs), the operator loads them and start watching. When a pattern matches, it runs the configured actions.

## How it works

The architecture is basically: sources → engine → actions.

Sources collect events from the cluster and external systems, convert them to a common `engine.Event` format (flat key-value fields), and push them into a channel. The engine picks them up, runs them through all the registered rules, and fires the matching actions.

Rule types:

- **Single** — matches when an event satisfies all required fields. For reacting to specific events.
- **SingleWithSuppress** — same as Single, but after first match it silences duplicates for a configurable period. So you don't get 200 notifications for the same crashing pod.
- **Threshold** — counts events in a sliding time window, fires when the count exceeds a threshold. For "5 restarts in 15 minutes" kind of rules.
- **PairWithWindow** — correlates event pairs (open/close). Starts a timer on the open event, cancels it if the close arrives in time. If not, timeout actions fire. Think "deploy failed, no recovery within 5 minutes".

When a rule matches it can fire a **webhook** (HTTP POST with Go template body, retries once) or create a **k8s-event** (visible with `kubectl get events`).

The operator listens on port 8080 for Prometheus webhooks and 8081 for health probes (`/healthz`, `/readyz`).

## Event fields

To write rules you need to know what fields are available. Each source converts events differently.

For **kubernetes-events** I extract: `reason` (e.g. `BackOff`, `FailedCreate`, `Started`), `message`, `type` (`Normal`/`Warning`), `namespace`, `involvedObject.kind`, `involvedObject.name`, `involvedObject.namespace`, `source.component`. Pretty much what you see in `kubectl describe event`.

For **prometheus-webhook**: `status` (`firing`/`resolved`), `alertname`, `severity`, `namespace` — these three are promoted to top level because you use them constantly. Any other label becomes `label.<key>`, annotations become `annotation.<key>`.

Same field names everywhere — `matchFields`, `openMatch`, `closeMatch`, `correlateBy`, and in Go templates with `{{ index .Fields "reason" }}`.

## Writing a rule

Pick the type, set `matchFields` (or `openMatch`/`closeMatch` for pairs), add `correlateBy` if you need grouping, add at least one action. The easiest way is to grab one of the examples from `config/samples/` and adapt it. I usually start from there rather than writing from scratch.

## Rules are CRDs

Correlation rules are defined as standard Kubernetes resources:

```yaml
apiVersion: sec.io/v1alpha1
kind: CorrelationRule
metadata:
  name: crashloop-alert
spec:
  type: SingleWithSuppress
  sourceFilter: kubernetes-events
  matchFields:
    reason: "BackOff"
    type: "Warning"
  correlateBy:
    - involvedObject.name
    - namespace
  suppressFor: "10m"
  actions:
    - type: webhook
      url: "https://hooks.slack.com/services/XXX/YYY/ZZZ"
      template: |
        Pod {{ index .Fields "involvedObject.name" }} in namespace
        {{ index .Fields "namespace" }} is in CrashLoopBackOff.
```

You create, update, and delete them with kubectl. The operator reconciles in real time: apply the YAML, the rule is immediately active. Delete it, the rule gets removed from the engine.

The CR status shows whether the rule is active and how many times it matched:

```
$ kubectl get correlationrules
NAMESPACE    NAME                     TYPE                 READY   MATCHES
default      crashloop-alert          SingleWithSuppress   true    3
production   deploy-without-rollback  PairWithWindow       true    1
```

## What actions produce

A webhook action just POSTs the rendered template to the URL. With the crashloop example above, Slack gets:

```
Pod my-app-7b4d5c8f9-x2k1p in namespace production is in CrashLoopBackOff.
```

A `k8s-event` action creates a Warning event you can see with kubectl:

```
$ kubectl get events -n production --field-selector reason=CorrelationMatched
LAST SEEN   TYPE      REASON               OBJECT                                    MESSAGE
2m          Warning   CorrelationMatched   correlationrule/deploy-without-rollback   Deploy failed without recovery for 5 minutes
```

The event references the CorrelationRule that fired it, so it's easy to trace back.

## Project structure

```
cmd/operator/           main — wiring of all components
internal/engine/        core engine, types, rule processors
internal/source/        event sources (K8s Events, Prometheus webhook)
internal/action/        action executors (HTTP webhook, K8s Event)
internal/controller/    Kubernetes controller for CorrelationRule CRDs
api/v1alpha1/           CRD types and deepcopy
config/crd/             CRD manifest for kubectl apply
config/deploy/          deployment manifests (ServiceAccount, RBAC, Deployment)
config/samples/         ready-to-use CorrelationRule examples
```

## Use cases

### CrashLoopBackOff pod — notification with dedup

A pod keeps crashing. You don't want a notification every 30 seconds, but you want to know it's happening. Use `SingleWithSuppress` with `suppressFor: 10m` — sends a notification on the first occurrence, then stays quiet for 10 minutes even if the pod keeps crashing.

### Stuck deploy with no recovery

A deploy fails (`FailedCreate`) but nobody fixes it. `PairWithWindow` with open=`FailedCreate`, close=`ScalingReplicaSet`, window 5 minutes. If the close doesn't arrive, the alarm fires.

### Too many restarts in a short time

5 restarts in 15 minutes. `Threshold` with `threshold: 5`, `window: 15m` — it'll count `Started` events and fire when it hits 5.

### Unresolved Prometheus alert

Same idea as the stuck deploy but for Prometheus: `PairWithWindow` with source `prometheus-webhook`, open is `status: firing` + `severity: critical`, close is `status: resolved`. 15 minute window, notify PagerDuty if nobody resolves it.

For this to work you need to point Alertmanager at the operator. Add a webhook receiver in your Alertmanager config:

```yaml
receivers:
  - name: 'sec-operator'
    webhook_configs:
      - url: 'http://sec-operator.sec-operator-system.svc:8080/webhook'
        send_resolved: true
```

`send_resolved: true` is important — without it you won't get the close event and PairWithWindow rules will always time out.

All four use cases have ready-to-apply YAMLs in `config/samples/`.

## Quick start

### Prerequisites

- Go 1.23+
- A Kubernetes cluster (or kind for local development)
- Docker (for image build)
- kubectl configured

### Build and test

```bash
# Run tests
make test

# Build the binary
make build

# Build the Docker image
make docker-build
```

### Deploy to a cluster

```bash
# Install the CRD
make install

# Deploy the operator
make deploy

# Apply samples
make samples

# Check
kubectl get correlationrules -A
```

### Deploy on kind (local development)

```bash
# Create the cluster
kind create cluster --name sec-operator-test

# Build and load the image
make docker-build
kind load docker-image sec-operator:latest --name sec-operator-test

# Deploy
make deploy
make samples

# Check that the rules are active
kubectl get correlationrules -A
```

## Tests

```bash
$ make test
ok   github.com/secoperator/sec-operator/internal/engine       1.2s
ok   github.com/secoperator/sec-operator/internal/source       0.5s
ok   github.com/secoperator/sec-operator/internal/action       0.3s
ok   github.com/secoperator/sec-operator/internal/controller   1.4s
```

All tests run with `-race`. The engine tests use a `FakeClock` to control time deterministically instead of sleeping.

I've also tested this on a kind cluster (K8s 1.32) with the operator deployed as a container. All four rule types work correctly against real cluster events. Webhook actions deliver the payload to a receiver pod. CRUD lifecycle works: creating a CR registers the rule, updating it recreates the processor, deleting it removes the rule from the engine. Invalid CRs get status Ready=false with an error message. Health probes respond correctly, graceful shutdown works.

## Known limitations

This is an MVP, there's a few things I haven't done yet:

- All rule state lives in memory — if the pod restarts you lose active windows and counters. Would need some persistent store (Redis, PVC) for production.
- Only two sources (K8s Events, Prometheus webhook) and two action types. Adding more is straightforward, just didn't need them yet.
- The operator watches all namespaces. No multi-tenancy support.
- Probably other things I haven't hit yet in production.

## License

Apache License 2.0 — see [LICENSE](LICENSE) for details.
