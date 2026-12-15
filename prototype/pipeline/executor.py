"""Deterministic executor: deploys the candidate, injects the validated fault, measures.

Only this module talks to Kubernetes and Prometheus. It never executes agent output;
it receives a validated plan and builds/runs every Kubernetes operation itself.
"""

import concurrent.futures
import contextlib
import json
import re
import socket
import subprocess
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request

from common import (COMPONENTS, CONTEXT, IMAGE_PATTERN, KUBECONFIG, NAMESPACE, PipelineError,
                    now, summarize)

SETTLE_SECONDS = 6  # one Prometheus scrape interval plus margin
RUN_ID_PATTERN = re.compile(r"run-[a-f0-9]{12}(?:-(?:ctrl|trt))?\Z")


def kubectl(*args, data=None, timeout=30):
    command = ["kubectl", "--kubeconfig", str(KUBECONFIG), "--context", CONTEXT, *args]
    try:
        result = subprocess.run(command, input=json.dumps(data) if data is not None else None,
                                text=True, capture_output=True, timeout=timeout, check=True)
    except (OSError, subprocess.SubprocessError) as error:
        detail = getattr(error, "stderr", None) or str(error)
        raise PipelineError(f"kubectl {' '.join(args)} failed: {detail.strip()}") from error
    return result.stdout


def get_json(*args):
    try:
        return json.loads(kubectl(*args, "-o", "json"))
    except json.JSONDecodeError as error:
        raise PipelineError(f"Invalid Kubernetes API response: {error}") from error


def request_json(url):
    try:
        with urllib.request.urlopen(url, timeout=5) as response:
            return json.load(response)
    except urllib.error.HTTPError as error:
        detail = error.read(2048).decode("utf-8", errors="replace")
        raise PipelineError(f"Prometheus returned HTTP {error.code}: {detail}") from error
    except (OSError, ValueError) as error:
        raise PipelineError(f"Prometheus request failed: {error}") from error


# --- Workload -------------------------------------------------------------------------------

def send_order(url):
    sample = {"started_at": now()}
    before = time.monotonic()
    request = urllib.request.Request(
        url + "/orders/validate", data=b'{"item":"widget","quantity":2}',
        headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(request, timeout=1.5) as response:
            body = json.load(response)
            sample["status"] = response.status
            if response.status == 200 and (
                not isinstance(body, dict) or body.get("item") != "widget"
                or body.get("quantity") != 2 or not isinstance(body.get("available"), bool)
                or type(body.get("total_price_cents")) is not int
            ):
                sample["status"] = "invalid-response"
    except urllib.error.HTTPError as error:
        sample["status"] = error.code
    except (urllib.error.URLError, TimeoutError, ConnectionError, OSError, json.JSONDecodeError) as error:
        sample["status"] = "error"
        sample["error"] = str(error)
    sample["duration_seconds"] = round(time.monotonic() - before, 6)
    return sample


def workload(url, seconds):
    start = time.monotonic()
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as executor:
        futures = []
        for index in range(seconds * 2):
            deadline = start + index / 2
            time.sleep(max(0, deadline - time.monotonic()))
            if time.monotonic() - deadline > 0.25:
                raise PipelineError("Load generator fell behind the requested 2 requests/second")
            futures.append(executor.submit(send_order, url))
        return [future.result() for future in futures]


def warmup(url):
    samples = []
    consecutive = 0
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        sample = send_order(url)
        samples.append(sample)
        consecutive = consecutive + 1 if sample["status"] == 200 else 0
        if consecutive == 3:
            return samples
        time.sleep(0.5)
    raise PipelineError("Application failed to reach three consecutive successful warm-up requests")


@contextlib.contextmanager
def forward(namespace, service, remote_port):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        local_port = sock.getsockname()[1]
    with tempfile.TemporaryFile(mode="w+") as output:
        process = subprocess.Popen(
            ["kubectl", "--kubeconfig", str(KUBECONFIG), "--context", CONTEXT,
             "-n", namespace, "port-forward", f"service/{service}", f"{local_port}:{remote_port}"],
            stdout=output, stderr=output)
        try:
            deadline = time.monotonic() + 30
            while time.monotonic() < deadline:
                if process.poll() is not None:
                    output.seek(0)
                    raise PipelineError(f"Port-forward failed: {output.read().strip()}")
                try:
                    with socket.create_connection(("127.0.0.1", local_port), timeout=0.25):
                        break
                except OSError:
                    time.sleep(0.2)
            else:
                raise PipelineError(f"Port-forward to {service} did not become ready")
            yield f"http://127.0.0.1:{local_port}"
        finally:
            process.terminate()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()


# --- Resources ------------------------------------------------------------------------------

def read_reference():
    """Read the configuration of the existing sample Deployments (the unchanged system)."""
    reference = {}
    for component in COMPONENTS:
        obj = get_json("-n", NAMESPACE, "get", "deployment", component)
        containers = obj["spec"]["template"]["spec"]["containers"]
        if len(containers) != 1 or not IMAGE_PATTERN.fullmatch(containers[0]["image"]):
            raise PipelineError(f"Unexpected image or container configuration in {component}")
        container = containers[0]
        env = {item["name"]: item.get("value") for item in container.get("env", [])}
        config = {"image": container["image"], "replicas": obj["spec"]["replicas"],
                  "resources": {
                      "cpu_request": container["resources"]["requests"]["cpu"],
                      "memory_request": container["resources"]["requests"]["memory"],
                      "memory_limit": container["resources"]["limits"]["memory"]}}
        if component == "order-api":
            config["dependency_timeout_seconds"] = float(env.get("DEPENDENCY_TIMEOUT_SECONDS", "1"))
        reference[component] = config
    return reference


def deployment(component, name, run_id, config, names):
    labels = {"app": name, "pipeline-run": run_id, "pipeline-component": component}
    env = [
        {"name": "SERVICE_NAME", "value": component},
        {"name": "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
         "value": "http://jaeger.monitoring.svc.cluster.local:4318/v1/traces"},
    ]
    if component == "order-api":
        env.extend([
            {"name": "INVENTORY_URL", "value": f"http://{names['inventory-service']}:8080"},
            {"name": "PRICING_URL", "value": f"http://{names['pricing-service']}:8080"},
            {"name": "DEPENDENCY_TIMEOUT_SECONDS", "value": str(config["dependency_timeout_seconds"])},
        ])
    resources = config["resources"]
    return {
        "apiVersion": "apps/v1", "kind": "Deployment",
        "metadata": {"name": name, "namespace": NAMESPACE, "labels": labels},
        "spec": {
            "replicas": config["replicas"], "selector": {"matchLabels": {"app": name}},
            "template": {"metadata": {"labels": labels}, "spec": {"containers": [{
                "name": "service", "image": config["image"], "imagePullPolicy": "Never", "env": env,
                "ports": [{"name": "http", "containerPort": 8080}],
                "readinessProbe": {"httpGet": {"path": "/healthz", "port": "http"}},
                "livenessProbe": {"httpGet": {"path": "/healthz", "port": "http"}},
                "resources": {"requests": {"cpu": resources["cpu_request"],
                                           "memory": resources["memory_request"]},
                              "limits": {"memory": resources["memory_limit"]}},
            }]}},
        },
    }


def service(name, run_id):
    return {
        "apiVersion": "v1", "kind": "Service",
        "metadata": {"name": name, "namespace": NAMESPACE, "labels": {"pipeline-run": run_id},
                     "annotations": {"prometheus.io/scrape": "true"}},
        "spec": {"selector": {"app": name}, "ports": [{"name": "metrics", "port": 8080, "targetPort": "http"}]},
    }


class Resources:
    def __init__(self):
        self.created = []

    def create(self, obj):
        created = json.loads(kubectl("create", "-f", "-", "-o", "json", data=obj))
        self.created.append((obj["kind"], obj["metadata"]["name"], created["metadata"]["uid"]))

    def delete(self, kind, name):
        for item in reversed(self.created):
            if item[:2] == (kind, name):
                current = get_json("-n", NAMESPACE, "get", kind, name)
                if current["metadata"]["uid"] != item[2]:
                    raise PipelineError(f"Refusing to delete replaced resource {kind}/{name}")
                kubectl("-n", NAMESPACE, "delete", kind, name, "--wait=true", "--timeout=90s", timeout=100)
                self.created.remove(item)
                return

    def cleanup(self):
        errors = []
        for kind, name, _ in list(reversed(self.created)):
            try:
                self.delete(kind, name)
            except PipelineError as error:
                errors.append(str(error))
        if errors:
            raise PipelineError("Cleanup incomplete; stop further runs: " + "; ".join(errors))


# --- Telemetry ------------------------------------------------------------------------------

def server_metrics(prometheus, names, lookback_seconds):
    """Approximate per-service request and 5xx counts over the last `lookback_seconds`."""
    selector = "|".join(names.values())
    query = (f'sum by (service, status) (increase(sample_http_requests_total'
             f'{{service=~"{selector}"}}[{max(int(lookback_seconds), 15)}s]))')
    data = request_json(prometheus + "/api/v1/query?" + urllib.parse.urlencode({"query": query}))
    if data.get("status") != "success":
        raise PipelineError("Prometheus query failed")
    by_name = {name: component for component, name in names.items()}
    result = {component: {"requests": 0.0, "errors": 0.0} for component in names}
    for row in data["data"]["result"]:
        component = by_name.get(row["metric"].get("service"))
        if component is None:
            continue
        value = float(row["value"][1])
        result[component]["requests"] += value
        if row["metric"].get("status", "").startswith("5"):
            result[component]["errors"] += value
    return {component: {key: round(value, 1) for key, value in row.items()}
            for component, row in result.items()}


# --- One candidate deployment and its measurements -------------------------------------------

class Candidate:
    """The changed system in an isolated, run-owned copy of the three services."""

    def __init__(self, run_id, config, seconds, prometheus):
        self.run_id, self.config, self.seconds, self.prometheus = run_id, config, seconds, prometheus
        self.names = {component: f"{run_id}-{component}" for component in COMPONENTS}
        self.resources = Resources()
        self.api = None
        self.record = {"names": self.names, "config": config, "samples": {}, "telemetry": {}}

    def deploy(self):
        for component in COMPONENTS:
            self.resources.create(deployment(component, self.names[component], self.run_id,
                                             self.config[component], self.names))
            self.resources.create(service(self.names[component], self.run_id))
        self.wait_ready()
        pods = get_json("-n", NAMESPACE, "get", "pods", "-l", f"pipeline-run={self.run_id}")
        self.pods = pods["items"]
        self.record["deployed_pods"] = [
            {"name": pod["metadata"]["name"], "uid": pod["metadata"]["uid"],
             "image_id": pod["status"]["containerStatuses"][0]["imageID"]} for pod in self.pods]

    def wait_ready(self):
        for name in self.names.values():
            kubectl("-n", NAMESPACE, "rollout", "status", f"deployment/{name}", "--timeout=90s", timeout=100)

    def measure_workload(self, phase):
        self.record["samples"][phase] = workload(self.api, self.seconds)

    def collect_telemetry(self, phase, lookback_seconds):
        self.record["telemetry"][phase] = server_metrics(
            self.prometheus, self.names, lookback_seconds)

    def measure(self, phase):
        start = time.monotonic()
        self.measure_workload(phase)
        time.sleep(SETTLE_SECONDS)
        self.collect_telemetry(phase, time.monotonic() - start + 1)

    def observe_baseline(self):
        """Warm up and measure the candidate without faults; its telemetry informs the planner."""
        self.record["warmup"] = warmup(self.api)
        self.measure("before")
        summary = summarize(self.record["samples"]["before"])
        if not summary["objective_met"]:
            raise PipelineError("No-fault control failed the initial objective")
        return {"window_seconds": self.seconds, "client": {
                    "success_ratio": summary["success_ratio"],
                    "p95_seconds": round(summary["p95_seconds"], 3)},
                "services": self.record["telemetry"]["before"]}

    def inject_fault(self, target):
        if target not in COMPONENTS or not RUN_ID_PATTERN.fullmatch(self.run_id):
            raise PipelineError("Invalid experiment target")
        target_pods = [pod for pod in self.pods
                       if pod["metadata"]["labels"]["pipeline-component"] == target]
        if not target_pods or any(not pod["status"].get("containerStatuses", [{}])[0].get("ready")
                                  for pod in target_pods):
            raise PipelineError("Experiment target pods are not ready")
        target_name = self.names[target]
        original_replicas = self.config[target]["replicas"]
        fault_replicas = max(0, original_replicas - 1)
        fault = {
            "kind": "kubectl-scale",
            "target": target,
            "deployment": target_name,
            "original_replicas": original_replicas,
            "fault_replicas": fault_replicas,
        }
        self.record.update(experiment=fault, fault_created_at=now())
        kubectl("-n", NAMESPACE, "scale", f"deployment/{target_name}", f"--replicas={fault_replicas}")
        kubectl("-n", NAMESPACE, "rollout", "status", f"deployment/{target_name}", "--timeout=90s", timeout=100)
        self.record["fault_injected_at"] = now()

    def restore_fault(self, target):
        target_name = self.names[target]
        original_replicas = self.config[target]["replicas"]
        kubectl("-n", NAMESPACE, "scale", f"deployment/{target_name}", f"--replicas={original_replicas}")
        self.record["fault_removed_at"] = now()
        self.wait_ready()

    def inject_and_measure(self, target):
        self.inject_fault(target)
        self.measure("fault")
        self.restore_fault(target)
        self.measure("recovery")

    def close(self):
        try:
            self.resources.cleanup()
        finally:
            kubectl("-n", NAMESPACE, "wait", "--for=delete", "pod", "-l", f"pipeline-run={self.run_id}",
                    "--timeout=90s", timeout=100)


def measure_pair(control, treatment, phase, settle=None):
    """Run matched workloads concurrently on control and treatment twins, then collect telemetry."""
    if settle is None:
        settle = SETTLE_SECONDS
    start = time.monotonic()
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        f_ctrl = pool.submit(control.measure_workload, phase)
        f_trt = pool.submit(treatment.measure_workload, phase)
        f_ctrl.result()
        f_trt.result()
    if settle > 0:
        time.sleep(settle)
    lookback = time.monotonic() - start + 1
    control.collect_telemetry(phase, lookback)
    treatment.collect_telemetry(phase, lookback)


def observe_paired_baseline(control, treatment, settle=None):
    """Warm up both twins and measure the no-fault baseline concurrently."""
    control.record["warmup"] = warmup(control.api)
    treatment.record["warmup"] = warmup(treatment.api)
    measure_pair(control, treatment, "before", settle=settle)
    ctrl_summary = summarize(control.record["samples"]["before"])
    trt_summary = summarize(treatment.record["samples"]["before"])
    if not ctrl_summary["objective_met"] or not trt_summary["objective_met"]:
        raise PipelineError("No-fault baseline failed the initial objective")
    return {"window_seconds": treatment.seconds, "client": {
                "success_ratio": trt_summary["success_ratio"],
                "p95_seconds": round(trt_summary["p95_seconds"], 3)},
            "services": treatment.record["telemetry"]["before"]}


def run_paired_experiment(control, treatment, target, settle=None):
    """Inject the bounded fault into treatment only while measuring both twins concurrently."""
    treatment.inject_fault(target)
    measure_pair(control, treatment, "fault", settle=settle)
    treatment.restore_fault(target)
    measure_pair(control, treatment, "recovery", settle=settle)


def preflight():
    if not KUBECONFIG.is_file():
        raise PipelineError(f"Missing dedicated kubeconfig: {KUBECONFIG}")
    config = json.loads(kubectl("config", "view", "--minify", "-o", "json"))
    server = config["clusters"][0]["cluster"]["server"]
    if urllib.parse.urlparse(server).hostname not in ("127.0.0.1", "localhost", "::1"):
        raise PipelineError("Refusing non-local Kubernetes API endpoint")
    nodes = get_json("get", "nodes")["items"]
    if len(nodes) != 1 or nodes[0]["metadata"]["name"] != "chaos-prototype-control-plane":
        raise PipelineError("Refusing a cluster other than the dedicated single-node kind cluster")
    kubectl("-n", "monitoring", "rollout", "status", "deployment/prometheus", "--timeout=15s", timeout=20)
    if get_json("-n", NAMESPACE, "get", "deployments,services", "-l", "pipeline-run")["items"]:
        raise PipelineError("Existing pipeline resources found; inspect and clean them before running")
    return read_reference()
