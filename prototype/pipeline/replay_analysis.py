#!/usr/bin/env python3
"""Replay the analysis agent on controlled evidence and compare it with the deterministic reference.

Starts from a saved healthy paired run and degrades only the treatment fault-window success ratio
(synthetic evidence, no cluster). Records, per variant, whether the agent output is valid and whether
its verdict agrees with the reference."""

import argparse
import collections
import copy
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import agents
import pipeline
from common import PipelineError, now

SUCCESS_RATIOS = (1.0, 0.95, 0.9, 0.85, 0.75, 0.5, 0.0)


def variant(record, success):
    windows = copy.deepcopy(record["analysis"]["windows"])
    fault = windows["fault"]
    fault["success_ratio"] = success
    fault["objective_met"] = success >= 0.95 and fault["p95_seconds"] < 1
    server = copy.deepcopy(record["treatment"]["telemetry"])
    row = server["fault"]["order-api"]
    row["errors"] = round((1 - success) * row["requests"], 1)
    control_windows = record["analysis"]["control_windows"]
    control_server = record["control"]["telemetry"]
    index = agents.evidence_index(windows, server, control_windows=control_windows, control_server=control_server)
    return windows, control_windows, index


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--record", required=True, help="Saved healthy paired run record (JSON)")
    parser.add_argument("--repeats", type=int, default=2)
    agents.add_agent_arguments(parser)
    args = parser.parse_args(argv)
    backend = agents.backend_from_args(args)
    if backend is None:
        raise PipelineError("Choose --agents ollama or openrouter")
    record = json.loads(Path(args.record).read_text())
    results = []
    for success in SUCCESS_RATIOS:
        windows, control_windows, index = variant(record, success)
        for repeat in range(args.repeats):
            analysis = pipeline.analyse(backend, record["change"], record["plan"], windows, index, control_windows)
            agent = analysis["agent"]
            row = {"fault_success_ratio": success, "repeat": repeat,
                   "reference": analysis["reference"]["verdict"], "valid": agent["valid"],
                   "agent": agent["verdict"]["verdict"] if agent["valid"] else None,
                   "agrees_with_reference": agent.get("agrees_with_reference"), "error": agent.get("error"),
                   "rationale": agent["verdict"]["rationale"] if agent["valid"] else None}
            results.append(row)
            print(json.dumps({k: row[k] for k in row if k != "rationale"}), flush=True)
    summary = collections.Counter((r["valid"], r["agrees_with_reference"]) for r in results)
    print("valid/agrees counts:", dict(summary))
    out = Path(__file__).resolve().parents[1] / "runs" / f"replay-analysis-{now()[:19].replace(':', '').replace('-', '')}.json"
    out.write_text(json.dumps({"agents": args.agents, "model": args.model, "source_record": args.record,
                               "synthetic": "treatment fault-window success ratio varied", "results": results}, indent=2))
    print("wrote", out)


if __name__ == "__main__":
    main()
