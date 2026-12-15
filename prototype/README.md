# Local Kubernetes and observability setup

This is a disposable, single-node kind cluster for the prototype. It includes Prometheus, Jaeger, a sample HTTP application, and a local chaos pipeline with a planning and an analysis agent (rule-based, local Ollama, or OpenRouter).

## Prerequisites

- kind **v0.33.0**, `kubectl` (within one minor version of Kubernetes 1.35), Python 3, and Docker or Podman.
- Network access to the kind node image, Prometheus, and Jaeger registries.
- Enough available resources for Kubernetes and the monitoring components. Rootless Podman requires the [kind rootless prerequisites](https://kind.sigs.k8s.io/docs/user/rootless/).

The node image is pinned to Kubernetes 1.35.8, Prometheus to 3.5.0, and Jaeger to 2.23.0.

## Create the cluster

Run these commands from the **repository folder containing this README**, i.e. `prototype/`. They use a separate kubeconfig so they do not change the default Kubernetes context.

```bash
export KUBECONFIG="$PWD/.kubeconfig"
kind get clusters
```

Confirm that the list does **not** contain `chaos-prototype`. If it does, stop: do not reuse or delete an unknown cluster. Also stop if `.kubeconfig` already exists and you cannot identify its origin. Then create the dedicated cluster:

```bash
kind create cluster --name chaos-prototype \
  --image 'kindest/node:v1.35.8@sha256:07b2536e30b803ed61d1677a79df6115f798ce64c80f9e22f6ed45afd09323c0' \
  --kubeconfig "$KUBECONFIG" --wait 120s
chmod 600 "$KUBECONFIG"
kubectl --context kind-chaos-prototype get nodes
```

For Podman, if provider detection selects the wrong runtime, set `KIND_EXPERIMENTAL_PROVIDER=podman` before **both** `kind get clusters` and `kind create cluster`. Never use these instructions with a production cluster.

If rootless kind reports that systemd delegation is required, consult the linked rootless prerequisites. One documented alternative is to prefix the create command with `systemd-run --user --scope -p Delegate=yes`. On the initial development host, both normal and delegated-scope creation failed, and the user service exposed only the `pids` cgroup controller. The host's delegation must be fixed by its administrator, or a suitably configured container runtime/host must be used; this setup does not change host-wide settings.

## Install components

Keep `KUBECONFIG` set as above for all subsequent commands and run from `prototype/`.

```bash
kubectl --context kind-chaos-prototype apply -f monitoring/namespaces.yaml
kubectl --context kind-chaos-prototype apply -f monitoring/prometheus.yaml
kubectl --context kind-chaos-prototype apply -f monitoring/grafana.yaml
kubectl --context kind-chaos-prototype apply -f monitoring/jaeger.yaml
kubectl --context kind-chaos-prototype -n monitoring rollout status deployment/prometheus --timeout=180s
kubectl --context kind-chaos-prototype -n monitoring rollout status deployment/grafana --timeout=180s
kubectl --context kind-chaos-prototype -n monitoring rollout status deployment/jaeger --timeout=180s
```

## Sample application

The sample has three Deployments, each with one pod and a Service:

```text
order-api -> inventory-service
          -> pricing-service
```

They run separate processes from the same image, with `SERVICE_NAME` selecting the role. The API validates an order against an in-memory catalogue and returns a price; it does not reserve stock or process payments. `widget` has stock 10 and a unit price of 1250 cents. Invalid input returns HTTP 400, an unknown item returns 404, and a dependency failure or timeout returns 503. Dependency calls have a one-second timeout and no retries. The `/healthz` endpoint checks the local process only, not its dependencies.

From `prototype/`, after creating the cluster and monitoring stack:

```bash
export KUBECONFIG="$PWD/.kubeconfig"
# With Docker, replace podman with docker and use the docker kind provider.
export KIND_EXPERIMENTAL_PROVIDER=podman
podman build -t localhost/chaos-sample:v1 sample/
kind load docker-image localhost/chaos-sample:v1 --name chaos-prototype
kubectl --context kind-chaos-prototype apply -f sample/kubernetes.yaml
kubectl --context kind-chaos-prototype -n prototype-app rollout status deployment/order-api
kubectl --context kind-chaos-prototype -n prototype-app rollout status deployment/inventory-service
kubectl --context kind-chaos-prototype -n prototype-app rollout status deployment/pricing-service
```

After changing the code, rebuild and reload the image, then restart all three Deployments with `kubectl --context kind-chaos-prototype -n prototype-app rollout restart deployment/order-api deployment/inventory-service deployment/pricing-service`. For repeatable experiments, use a unique image tag for each candidate and record the actual image digest; `v1` is only a local development tag. The image is loaded into kind, not pushed to a registry.

To try a request, keep this port-forward running in a separate terminal:

```bash
kubectl --context kind-chaos-prototype -n prototype-app port-forward svc/order-api 8080:8080
```

Then run:

```bash
curl -sS -H 'Content-Type: application/json' \
  -d '{"item":"widget","quantity":2}' http://localhost:8080/orders/validate
```

The response contains `"available": true` and `"total_price_cents": 2500`. In Podman Desktop's Kubernetes view, select `kind-chaos-prototype` and the `prototype-app` namespace to inspect the three pods and their logs. The pipeline provides a workload generator during its test windows.

The services expose `/metrics` on port 8080. After sending requests, inspect `sample_http_requests_total` and `sample_http_request_duration_seconds` in Prometheus; the histogram measures each service's server-side duration, not load-generator latency. In Jaeger, search for `order-api` traces to see the calls to the other services. Trace context is propagated across HTTP requests.

Run the focused tests using the built image:

```bash
podman run --rm -i --entrypoint python localhost/chaos-sample:v1 - < sample/test_server.py
```

## Change-aware pipeline

The pipeline in [pipeline/](./pipeline/README.md) deploys two isolated candidate copies (control and treatment) of the three services with a proposed change applied, asks a planning agent (rule-based, local Ollama, or OpenRouter) for one pod-failure target based on a selectable amount of system state, simulates a single-pod failure in treatment via `kubectl scale` while running matched concurrent workloads on both twins, and lets an analysis agent return a verdict whose citations are checked against the measurements. Everything about running it, the system-state levels, the evidence record and the safety rules is in the [pipeline guide](./pipeline/README.md).

From `prototype/`, after the cluster, monitoring and sample application are running:

```bash
python3 pipeline/pipeline.py --change pipeline/example-change.json
python3 -m unittest discover -s pipeline
```

For an application change, build the changed sample image under a unique local tag and load it into the dedicated cluster (see [Sample application](#sample-application)), then reference it in the change file. The pipeline never builds or pulls images. Jaeger remains deployed for manual trace inspection but the pipeline no longer depends on it; Prometheus supplies the telemetry.

## Access and verify

Run each port-forward in its own terminal, with `KUBECONFIG` set to the absolute path of `prototype/.kubeconfig`. They bind to localhost by default.

```bash
kubectl --context kind-chaos-prototype -n monitoring port-forward svc/prometheus 9090:9090
kubectl --context kind-chaos-prototype -n monitoring port-forward svc/grafana 3000:3000
kubectl --context kind-chaos-prototype -n monitoring port-forward svc/jaeger 16686:16686
```

- Prometheus: <http://localhost:9090/targets>. Its own target and all three sample service targets should be UP after deployment.
- Grafana: <http://localhost:3000/d/chaos-twins>. Pre-provisioned **Control vs Treatment Twins** dashboard showing request rates, 5xx error rates, and p95 latency across runs.
- Jaeger: <http://localhost:16686/>. Send a sample request before searching for its traces.

Prometheus discovers ready endpoints of Services in `prototype-app` that have annotation `prometheus.io/scrape: "true"` and a Service port **named `metrics`**. It scrapes that port's `/metrics` path every 5 seconds. Discovery is limited by a namespace-scoped role; it does not collect node or Kubernetes infrastructure metrics.

After changing the Prometheus ConfigMap, reapply the manifest and restart the deployment with `kubectl --context kind-chaos-prototype -n monitoring rollout restart deployment/prometheus` so the new configuration is loaded. This also discards its temporary metrics data.

For traces, instrument services with OpenTelemetry and export OTLP directly to `jaeger.monitoring.svc.cluster.local:4317` (gRPC) or `http://jaeger.monitoring.svc.cluster.local:4318` (HTTP; SDKs append the trace path). No separate OpenTelemetry Collector is deployed.

Prometheus uses `emptyDir` storage with a seven-day retention limit; data is lost when its pod is replaced. Jaeger uses in-memory storage and loses traces on restart. Export run evidence elsewhere before relying on it for evaluation. This stack is for local testing, not production; its in-cluster telemetry endpoints are unauthenticated.

## Stop and cleanup

Stop port-forwards with Ctrl-C. To remove **only this cluster**, first verify its name with `kind get clusters`, then run:

```bash
kind delete cluster --name chaos-prototype
```

This destroys all cluster data. Remove `prototype/.kubeconfig` manually after confirming that it is the dedicated file. If cluster creation or installation fails, inspect the error and the named cluster before retrying; do not delete any other cluster.
