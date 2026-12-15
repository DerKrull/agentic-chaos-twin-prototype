#!/usr/bin/env python3
"""Change-aware chaos testing with a planning agent and an analysis agent."""

import argparse
import contextlib
import fcntl
import json
from pathlib import Path
import sys
import uuid

import agents
import common
import executor
from common import PHASES, PipelineError, now, summarize, validate_change

HISTORY_LIMIT = 5


def load_history(runs):
    """Summaries of earlier completed runs, newest last."""
    entries = []
    for path in sorted(runs.glob("run-*.json"), key=lambda p: p.stat().st_mtime):
        try:
            record = json.loads(path.read_text(encoding="utf-8"))
            if record.get("state") == "complete" and "plan" in record:
                entries.append({"change_component": record["change"]["component"],
                                "target": record["plan"]["target"],
                                "verdict": record["analysis"]["reference"]["verdict"]})
        except (OSError, ValueError, KeyError, TypeError):
            continue
    return entries[-HISTORY_LIMIT:]


def write_record(path, record):
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(record, indent=2) + "\n", encoding="utf-8")
    tmp.replace(path)


def analyse(backend, change, plan, windows, index, control_windows=None):
    """Rule-based reference verdict plus, optionally, the analysis agent's verdict."""
    analysis = {"windows": windows, "evidence_index": index,
                "reference": agents.rules_analysis(windows, index, plan, control_windows=control_windows)}
    if control_windows is not None:
        analysis["control_windows"] = control_windows
    if backend is None:
        return analysis
    try:
        document = agents.llm_analysis(backend, change, plan, index)
    except PipelineError as error:
        analysis["agent"] = {"valid": False, "error": str(error)}
        return analysis
    try:
        agents.validate_verdict(document, index)
        analysis["agent"] = {"valid": True, "verdict": document,
                             "agrees_with_reference": document["verdict"] == analysis["reference"]["verdict"]}
    except PipelineError as error:
        analysis["agent"] = {"valid": False, "error": str(error), "output": document}
    return analysis


def run(args, change):
    runs = common.ROOT / "runs"
    runs.mkdir(exist_ok=True, mode=0o700)
    with (runs / ".lock").open("w") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise PipelineError("Another local pipeline run is active") from error
        run_id = "run-" + uuid.uuid4().hex[:12]
        path = runs / f"{run_id}.json"
        backend = agents.backend_from_args(args)
        record = {"run_id": run_id, "started_at": now(), "state": "running", "change": change,
                  "agents": {"mode": args.agents, "model": backend.model if backend else None,
                             "hosted": bool(backend and (backend.provider == "openrouter"
                                                         or agents.is_ollama_cloud(backend.model))),
                             "context_level": args.context_level},
                  "protocol": {"window_seconds": args.window_seconds, "requests_per_second": 2,
                               "objective": common.OBJECTIVE_TEXT}}
        write_record(path, record)
        control = None
        treatment = None
        try:
            reference = executor.preflight()
            history = load_history(runs)
            config = agents.candidate_config(reference, change)
            with contextlib.ExitStack() as stack:
                prometheus = stack.enter_context(executor.forward("monitoring", "prometheus", 9090))
                control = executor.Candidate(f"{run_id}-ctrl", config, args.window_seconds, prometheus)
                treatment = executor.Candidate(f"{run_id}-trt", config, args.window_seconds, prometheus)
                record["control"] = control.record
                record["treatment"] = treatment.record
                print("Deploying control and treatment twins and observing the no-fault baseline...", flush=True)
                control.deploy()
                treatment.deploy()
                control.api = stack.enter_context(
                    executor.forward(common.NAMESPACE, control.names["order-api"], 8080))
                treatment.api = stack.enter_context(
                    executor.forward(common.NAMESPACE, treatment.names["order-api"], 8080))
                telemetry = executor.observe_paired_baseline(control, treatment)
                write_record(path, record)

                state = agents.planner_state(change, reference, telemetry, history, args.context_level)
                record["planner_input"] = state
                print(f"Planning ({args.agents})...", flush=True)
                plan = agents.llm_plan(state, backend) if backend else agents.rules_plan(state)
                record["plan"] = plan
                print(json.dumps({"proposed_experiment": plan}, indent=2), flush=True)
                write_record(path, record)

                print("Injecting fault into treatment twin (control stays unfaulted)...", flush=True)
                executor.run_paired_experiment(control, treatment, plan["target"])
                write_record(path, record)

            windows = {phase: summarize(treatment.record["samples"][phase]) for phase in PHASES}
            control_windows = {phase: summarize(control.record["samples"][phase]) for phase in PHASES}
            index = agents.evidence_index(
                windows, treatment.record["telemetry"],
                control_windows=control_windows, control_server=control.record["telemetry"],
            )
            print("Analysing...", flush=True)
            record["analysis"] = analyse(backend, change, plan, windows, index, control_windows=control_windows)
            record["state"] = "complete"
        except (PipelineError, OSError, ValueError, KeyError, KeyboardInterrupt) as error:
            record["state"] = "inconclusive"
            record["error"] = str(error) or "Interrupted"
            raise
        finally:
            cleanup_errors = []
            for twin in (treatment, control):
                if twin is not None:
                    try:
                        twin.close()
                    except Exception as error:
                        cleanup_errors.append(str(error))
            record["finished_at"] = now()
            write_record(path, record)
            print(f"Evidence: {path}", flush=True)
            if cleanup_errors:
                raise PipelineError("; ".join(cleanup_errors))
    return record


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--change", type=Path, required=True, help="Change description JSON")
    agents.add_agent_arguments(parser)
    parser.add_argument("--context-level", type=int, choices=sorted(agents.CONTEXT_LEVELS), default=4,
                        help="System state given to the planner: " + ", ".join(
                            f"{k}={v}" for k, v in agents.CONTEXT_LEVELS.items()) + " (cumulative; default 4)")
    parser.add_argument("--window-seconds", type=int, default=10, help="Each window: 5-30 seconds (default: 10)")
    args = parser.parse_args(argv)
    if not 5 <= args.window_seconds <= 30:
        parser.error("--window-seconds must be between 5 and 30")
    try:
        change = validate_change(json.loads(args.change.read_text(encoding="utf-8")))
        record = run(args, change)
        analysis = record.get("analysis", {})
        print(json.dumps({"state": record["state"], "plan": record.get("plan"),
                          "reference_verdict": analysis.get("reference"),
                          "agent_verdict": analysis.get("agent")}, indent=2))
        return 0
    except (PipelineError, OSError, ValueError, KeyError, KeyboardInterrupt) as error:
        print(f"Pipeline failed: {error or 'interrupted'}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
