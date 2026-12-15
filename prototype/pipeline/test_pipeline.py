import contextlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import tempfile
import threading
import unittest
from unittest.mock import patch

import agents
import common
import executor
import pipeline

IMAGE = "localhost/chaos-sample:v1"
RESOURCES = {"cpu_request": "50m", "memory_request": "128Mi", "memory_limit": "256Mi"}
REFERENCE = {
    "order-api": {"image": IMAGE, "replicas": 1, "resources": RESOURCES, "dependency_timeout_seconds": 1.0},
    "inventory-service": {"image": IMAGE, "replicas": 2, "resources": RESOURCES},
    "pricing-service": {"image": IMAGE, "replicas": 1, "resources": RESOURCES},
}
TELEMETRY = {"window_seconds": 10, "client": {"success_ratio": 1.0, "p95_seconds": 0.03},
             "services": {c: {"requests": 20, "errors": 0} for c in common.COMPONENTS}}
CHANGE = {"type": "application", "component": "order-api", "description": "Change order logic.",
          "image": "localhost/chaos-sample:order-v2"}


def windows(fault_success):
    ok = {"count": 10, "success_ratio": 1.0, "p95_seconds": 0.03, "objective_met": True}
    fault = {"count": 10, "success_ratio": fault_success, "p95_seconds": 0.03,
             "objective_met": fault_success >= 0.95}
    return {"before": ok, "fault": fault, "recovery": ok}


def server(errors=0):
    row = {"order-api": {"requests": 20, "errors": errors},
           "inventory-service": {"requests": 20, "errors": 0},
           "pricing-service": {"requests": 0, "errors": 0}}
    return {phase: row for phase in common.PHASES}


class StateTests(unittest.TestCase):
    def test_context_levels_are_cumulative(self):
        keys = [set(agents.planner_state(CHANGE, REFERENCE, TELEMETRY, [], level))
                for level in sorted(agents.CONTEXT_LEVELS)]
        self.assertNotIn("topology", keys[0])
        self.assertEqual(keys[1] - keys[0], {"topology"})
        self.assertEqual(keys[2] - keys[1], {"configuration"})
        self.assertEqual(keys[3] - keys[2], {"telemetry"})
        self.assertEqual(keys[4] - keys[3], {"history"})
        with self.assertRaises(common.PipelineError):
            agents.planner_state(CHANGE, REFERENCE, TELEMETRY, [], 9)

    def test_candidate_config_applies_change_without_mutating_reference(self):
        config = agents.candidate_config(REFERENCE, CHANGE)
        self.assertEqual(config["order-api"]["image"], CHANGE["image"])
        self.assertEqual(REFERENCE["order-api"]["image"], IMAGE)
        scaled = agents.candidate_config(REFERENCE, {"type": "infrastructure", "component": "pricing-service",
                                                     "description": "x", "replicas": 2})
        self.assertEqual(scaled["pricing-service"]["replicas"], 2)

    def test_change_validation_rejects_unscoped_or_invalid_changes(self):
        for change in (
            {"type": "application", "component": "order-api", "description": "x", "image": "evil/image:latest"},
            {"type": "infrastructure", "component": "inventory-service", "description": "x", "replicas": True},
            {"type": "infrastructure", "component": "other", "description": "x", "replicas": 1},
        ):
            with self.subTest(change=change), self.assertRaises(common.PipelineError):
                common.validate_change(change)


class PlannerTests(unittest.TestCase):
    def test_rules_planner_uses_the_state_it_is_given(self):
        low = agents.planner_state(CHANGE, REFERENCE, TELEMETRY, [], 0)
        self.assertEqual(agents.rules_plan(low)["target"], "inventory-service")
        with_config = agents.planner_state(CHANGE, REFERENCE, TELEMETRY, [], 2)
        self.assertEqual(agents.rules_plan(with_config)["target"], "pricing-service")
        leaf = {"change": {"component": "inventory-service"}}
        self.assertEqual(agents.rules_plan(leaf)["target"], "inventory-service")

    def test_plan_validation_rejects_unsafe_proposals(self):
        good = {"target": "inventory-service", "rationale": "r", "hypothesis": "h"}
        self.assertEqual(agents.validate_plan(good)["action"], "pod-failure")
        for bad in (
            {**good, "target": "order-api"},
            {**good, "rationale": ""},
            {**good, "command": "kubectl delete"},
            {"target": "inventory-service"},
        ):
            with self.subTest(bad=bad), self.assertRaises(common.PipelineError):
                agents.validate_plan(bad)

    def test_hosted_models_need_explicit_opt_in(self):
        for provider, model in (("ollama", "qwen3:cloud"), ("ollama", "gpt-oss-cloud:latest"),
                                ("openrouter", "anthropic/claude-sonnet-4.5")):
            with self.subTest(model=model), self.assertRaisesRegex(common.PipelineError, "--allow-cloud"):
                agents.make_backend(provider, model)
            self.assertEqual(agents.make_backend(provider, model, True).model, model)
        self.assertEqual(agents.make_backend("ollama", "qwen3:4b").provider, "ollama")
        for provider, model in (("ollama", "http://example.com"), ("openrouter", "no-vendor"),
                                ("other", "x")):
            with self.subTest(model=model), self.assertRaises(common.PipelineError):
                agents.make_backend(provider, model, True)

    def test_relax_schema_removes_only_size_keywords(self):
        relaxed = agents.relax_schema(agents.verdict_schema({"a.b": 1.0}))
        text = json.dumps(relaxed)
        for keyword in ("minLength", "maxLength", "minItems", "maxItems"):
            self.assertNotIn(keyword, text)
        self.assertIn("additionalProperties", text)
        self.assertEqual(relaxed["properties"]["evidence"]["items"]["properties"]["ref"]["enum"], ["a.b"])


class AnalysisTests(unittest.TestCase):
    PLAN = {"target": "pricing-service", "action": "pod-failure", "rationale": "r", "hypothesis": "h"}

    def test_summary_counts_failures_and_includes_their_latency(self):
        samples = [{"status": 200, "duration_seconds": 0.1} for _ in range(19)]
        samples.append({"status": "error", "duration_seconds": 2.0})
        result = common.summarize(samples)
        self.assertEqual(result["success_ratio"], 0.95)
        self.assertEqual(result["p95_seconds"], 0.1)

    def test_reference_verdict_follows_the_objective(self):
        for fault_success, expected in ((1.0, "supports_acceptance"), (0.0, "does_not_support_acceptance")):
            index = agents.evidence_index(windows(fault_success), server())
            result = agents.rules_analysis(windows(fault_success), index, self.PLAN)
            self.assertEqual(result["verdict"], expected)
        failing = windows(1.0)
        failing["before"] = {**failing["before"], "objective_met": False, "success_ratio": 0.5}
        index = agents.evidence_index(failing, server())
        self.assertEqual(agents.rules_analysis(failing, index, self.PLAN)["verdict"], "inconclusive")

    def test_paired_control_evidence_and_inconclusive_control(self):
        trt = windows(0.0)
        ctrl = windows(1.0)
        index = agents.evidence_index(trt, server(), control_windows=ctrl, control_server=server())
        self.assertEqual(index["control.fault.success_ratio"], 1.0)
        self.assertEqual(index["diff.fault.success_ratio"], -1.0)
        verdict = agents.rules_analysis(trt, index, self.PLAN, control_windows=ctrl)
        self.assertEqual(verdict["verdict"], "does_not_support_acceptance")

        unhealthy_ctrl = windows(0.5)
        idx_bad = agents.evidence_index(trt, server(), control_windows=unhealthy_ctrl, control_server=server())
        bad_verdict = agents.rules_analysis(trt, idx_bad, self.PLAN, control_windows=unhealthy_ctrl)
        self.assertEqual(bad_verdict["verdict"], "inconclusive")

        # Treatment still meets absolute objective (<1.0s p95), but regresses >0.5s vs control
        slow_trt = windows(1.0)
        slow_trt["fault"] = {"count": 10, "success_ratio": 1.0, "p95_seconds": 0.85, "objective_met": True}
        idx_slow = agents.evidence_index(slow_trt, server(), control_windows=ctrl, control_server=server())
        slow_verdict = agents.rules_analysis(slow_trt, idx_slow, self.PLAN, control_windows=ctrl)
        self.assertEqual(slow_verdict["verdict"], "does_not_support_acceptance")
        self.assertEqual(idx_slow["diff.fault.p95_seconds"], 0.82)

    def test_verdict_citations_must_match_measurements(self):
        index = agents.evidence_index(windows(0.0), server())
        verdict = {"verdict": "does_not_support_acceptance", "rationale": "r", "uncertainty": "u",
                   "follow_up": "f", "evidence": [{"ref": "fault.success_ratio", "value": 0.0}]}
        self.assertEqual(agents.validate_verdict(verdict, index), verdict)
        for evidence in ([{"ref": "fault.success_ratio", "value": 1.0}],
                         [{"ref": "invented.metric", "value": 0}],
                         [], [{"ref": "fault.success_ratio", "value": True}]):
            with self.subTest(evidence=evidence), self.assertRaises(common.PipelineError):
                agents.validate_verdict({**verdict, "evidence": evidence}, index)

    def test_verdict_schema_restricts_citations_to_known_refs(self):
        index = agents.evidence_index(windows(1.0), server())
        schema = agents.verdict_schema(index)
        refs = schema["properties"]["evidence"]["items"]["properties"]["ref"]["enum"]
        self.assertEqual(set(refs), set(index))


class ExecutorTests(unittest.TestCase):
    def test_inject_and_measure_scales_only_run_target_and_restores(self):
        candidate = executor.Candidate("run-0123456789ab", REFERENCE, 10, "http://prom")
        candidate.pods = [{
            "metadata": {"name": "pod-1", "labels": {"pipeline-component": "inventory-service"}},
            "status": {"containerStatuses": [{"ready": True}]},
        }]
        with patch("executor.kubectl") as kctl, patch.object(candidate, "measure") as measure, \
             patch.object(candidate, "wait_ready"):
            candidate.inject_and_measure("inventory-service")
        self.assertEqual(candidate.record["experiment"]["kind"], "kubectl-scale")
        self.assertEqual(candidate.record["experiment"]["original_replicas"], 2)
        self.assertEqual(candidate.record["experiment"]["fault_replicas"], 1)
        self.assertEqual([c.args[:4] for c in kctl.call_args_list], [
            ("-n", "prototype-app", "scale", "deployment/run-0123456789ab-inventory-service"),
            ("-n", "prototype-app", "rollout", "status"),
            ("-n", "prototype-app", "scale", "deployment/run-0123456789ab-inventory-service"),
        ])
        self.assertEqual([c.args[0] for c in measure.call_args_list], ["fault", "recovery"])
        with self.assertRaises(common.PipelineError):
            candidate.inject_and_measure("unknown-service")

    def test_candidate_deployment_uses_configuration(self):
        names = {c: f"run-0123456789ab-{c}" for c in common.COMPONENTS}
        config = {**REFERENCE["order-api"], "dependency_timeout_seconds": 0.3}
        obj = executor.deployment("order-api", names["order-api"], "run-0123456789ab", config, names)
        env = {item["name"]: item["value"] for item in obj["spec"]["template"]["spec"]["containers"][0]["env"]}
        self.assertEqual(env["DEPENDENCY_TIMEOUT_SECONDS"], "0.3")
        self.assertEqual(env["INVENTORY_URL"], f"http://{names['inventory-service']}:8080")

    def test_cleanup_refuses_replaced_object(self):
        resources = executor.Resources()
        resources.created.append(("Service", "owned", "original-uid"))
        with patch("executor.get_json", return_value={"metadata": {"uid": "another-uid"}}), \
             patch("executor.kubectl") as delete:
            with self.assertRaises(common.PipelineError):
                resources.cleanup()
            delete.assert_not_called()

    def test_server_metrics_maps_services_and_counts_5xx(self):
        names = {c: f"run-0123456789ab-{c}" for c in common.COMPONENTS}
        rows = [{"metric": {"service": names["order-api"], "status": "200"}, "value": [1, "8"]},
                {"metric": {"service": names["order-api"], "status": "503"}, "value": [1, "2"]},
                {"metric": {"service": "someone-else", "status": "200"}, "value": [1, "99"]}]
        with patch("executor.request_json", return_value={"status": "success", "data": {"result": rows}}) as call:
            result = executor.server_metrics("http://prom", names, 20)
        self.assertEqual(result["order-api"], {"requests": 10.0, "errors": 2.0})
        self.assertEqual(result["pricing-service"], {"requests": 0.0, "errors": 0.0})
        self.assertNotIn("\\-", call.call_args.args[0])


class WorkflowTests(unittest.TestCase):
    def serve(self, responses, style="ollama"):
        requests = []
        headers = []

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                requests.append(json.loads(self.rfile.read(int(self.headers["Content-Length"]))))
                headers.append(dict(self.headers))
                content = responses[min(len(requests), len(responses)) - 1]
                if callable(content):
                    content = content(requests[-1])
                if style == "openrouter":
                    message = {"choices": [{"message": {"content": json.dumps(content)}}]}
                else:
                    message = {"done": True, "message": {"content": json.dumps(content)}}
                body = json.dumps(message).encode()
                self.send_response(200)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, format, *args):
                pass

        httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        thread = threading.Thread(target=httpd.serve_forever)
        thread.start()
        self.addCleanup(thread.join)
        self.addCleanup(httpd.server_close)
        self.addCleanup(httpd.shutdown)
        httpd.seen_headers = headers
        return httpd, requests

    class FakeCandidate:
        def __init__(self, run_id, config, seconds, prometheus):
            self.run_id, self.seconds = run_id, seconds
            self.names = {c: f"{run_id}-{c}" for c in common.COMPONENTS}
            self.record = {"samples": {}, "telemetry": {}}
            self.config, self.closed, self.faulted = config, False, False
            self.api = f"http://{run_id}"

        def deploy(self):
            pass

        def measure_workload(self, phase):
            status = 503 if (phase == "fault" and self.faulted) else 200
            self.record["samples"][phase] = [{"status": status, "duration_seconds": 0.05}] * 10

        def collect_telemetry(self, phase, lookback_seconds):
            self.record["telemetry"][phase] = server()[phase]

        def inject_fault(self, target):
            self.faulted = True

        def restore_fault(self, target):
            self.faulted = False

        def close(self):
            self.closed = True

    def run_pipeline(self, root, extra, http_port=None, url_name="OLLAMA_URL", path="/api/chat"):
        change_path = root / "change.json"
        change_path.write_text(json.dumps(CHANGE))
        argv = ["--change", str(change_path), "--window-seconds", "5", *extra]
        patches = [patch("common.ROOT", root), patch("executor.preflight", return_value=REFERENCE),
                   patch("executor.forward", side_effect=lambda *a: contextlib.nullcontext("http://local")),
                   patch("executor.warmup", return_value=[]),
                   patch("executor.SETTLE_SECONDS", 0),
                   patch("executor.Candidate", self.FakeCandidate)]
        if http_port:
            patches.append(patch(f"agents.{url_name}", f"http://127.0.0.1:{http_port}{path}"))
        with contextlib.ExitStack() as stack:
            for item in patches:
                stack.enter_context(item)
            return pipeline.main(argv)

    def records(self, root):
        return sorted((json.loads(path.read_text()) for path in (root / "runs").glob("run-*.json")),
                      key=lambda record: record["started_at"])

    def test_rule_based_run_records_evidence(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.assertEqual(self.run_pipeline(root, []), 0)
            record = self.records(root)[-1]
        self.assertEqual(record["state"], "complete")
        self.assertEqual(record["plan"]["target"], "pricing-service")
        self.assertNotIn("approval", record)
        self.assertEqual(record["analysis"]["reference"]["verdict"], "does_not_support_acceptance")
        self.assertNotIn("agent", record["analysis"])
        self.assertIn("planner_input", record)

    def test_ollama_agents_plan_and_cite_evidence(self):
        def verdict(request):
            return {"verdict": "does_not_support_acceptance", "rationale": "Requests failed.",
                    "uncertainty": "Short window.", "follow_up": "Repeat.",
                    "evidence": [{"ref": "fault.success_ratio", "value": 0.0}]}

        plan = {"target": "pricing-service", "rationale": "Single replica.", "hypothesis": "Stays up."}
        httpd, requests = self.serve([plan, verdict])
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.assertEqual(self.run_pipeline(root, ["--agents", "ollama"], httpd.server_port), 0)
            record = self.records(root)[0]
        self.assertEqual(len(requests), 2)
        self.assertEqual(requests[0]["format"], agents.PLAN_SCHEMA)
        self.assertIn("configuration", json.loads(requests[0]["messages"][1]["content"])["input"])
        self.assertTrue(record["analysis"]["agent"]["valid"])
        self.assertTrue(record["analysis"]["agent"]["agrees_with_reference"])

    def test_invalid_agent_verdict_is_recorded_not_trusted(self):
        plan = {"target": "pricing-service", "rationale": "Single replica.", "hypothesis": "Stays up."}
        invented = {"verdict": "supports_acceptance", "rationale": "Fine.", "uncertainty": "u",
                    "follow_up": "f", "evidence": [{"ref": "fault.success_ratio", "value": 1.0}]}
        httpd, _ = self.serve([plan, invented])
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.assertEqual(self.run_pipeline(root, ["--agents", "ollama"], httpd.server_port), 0)
            record = self.records(root)[0]
        self.assertEqual(record["state"], "complete")
        self.assertFalse(record["analysis"]["agent"]["valid"])
        self.assertIn("does not match", record["analysis"]["agent"]["error"])
        self.assertEqual(record["analysis"]["reference"]["verdict"], "does_not_support_acceptance")

    def test_openrouter_agents_send_key_and_schema_and_record_hosted(self):
        plan = {"target": "pricing-service", "rationale": "Single replica.", "hypothesis": "Stays up."}
        verdict = {"verdict": "does_not_support_acceptance", "rationale": "Requests failed.",
                   "uncertainty": "Short window.", "follow_up": "Repeat.",
                   "evidence": [{"ref": "fault.success_ratio", "value": 0.0}]}
        httpd, requests = self.serve([plan, verdict], style="openrouter")
        extra = ["--agents", "openrouter", "--model", "anthropic/claude-sonnet-4.5"]
        with tempfile.TemporaryDirectory() as directory, \
             patch.dict("os.environ", {"OPENROUTER_API_KEY": "test-key"}):
            root = Path(directory)
            self.assertEqual(self.run_pipeline(root, extra, httpd.server_port, "OPENROUTER_URL", "/v1/chat"), 1)
            self.assertEqual(self.run_pipeline(root, extra + ["--allow-cloud"], httpd.server_port,
                                               "OPENROUTER_URL", "/v1/chat"), 0)
            record = self.records(root)[-1]
        self.assertEqual(len(requests), 2)
        self.assertEqual(httpd.seen_headers[0]["Authorization"], "Bearer test-key")
        self.assertEqual(requests[0]["model"], "anthropic/claude-sonnet-4.5")
        self.assertEqual(requests[0]["provider"], {"require_parameters": True, "data_collection": "deny"})
        schema = requests[1]["response_format"]["json_schema"]
        self.assertTrue(schema["strict"])
        self.assertNotIn("maxLength", json.dumps(schema))
        self.assertTrue(record["agents"]["hosted"])
        self.assertNotIn("test-key", json.dumps(record))
        self.assertTrue(record["analysis"]["agent"]["valid"])

    def test_openrouter_requires_key_in_environment(self):
        backend = agents.make_backend("openrouter", "openai/gpt-5.5", True)
        with patch.dict("os.environ", {}, clear=True), self.assertRaisesRegex(common.PipelineError, "OPENROUTER_API_KEY"):
            agents.llm_plan(agents.planner_state(CHANGE, REFERENCE, TELEMETRY, [], 0), backend)

    def test_ollama_connection_failure_is_explicit(self):
        with patch("agents.OLLAMA_URL", "http://127.0.0.1:1/api/chat"):
            with self.assertRaisesRegex(common.PipelineError, "Ollama request or response failed"):
                agents.llm_plan(agents.planner_state(CHANGE, REFERENCE, TELEMETRY, [], 0),
                                agents.make_backend("ollama", "qwen3:4b"))


if __name__ == "__main__":
    unittest.main()
