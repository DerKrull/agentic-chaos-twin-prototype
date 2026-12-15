#!/usr/bin/env python3
"""Compare planner behaviour across system-state levels (RQ1) without touching Kubernetes.

Each scenario in scenarios/ is a fixture of the system state with the expected target(s).
For every scenario and context level the planner is run and its target is compared with the
expectation. Results are written to runs/context-comparison-<time>.json.
"""

import argparse
import datetime as dt
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import agents
import common
from common import PipelineError, validate_change

SCENARIOS = Path(__file__).resolve().parent / "scenarios"


def plan_for(backend, state):
    return agents.llm_plan(state, backend) if backend else agents.rules_plan(state)


def compare(args, backend):
    scenarios = [json.loads(path.read_text(encoding="utf-8")) for path in sorted(SCENARIOS.glob("*.json"))]
    levels = args.levels or sorted(agents.CONTEXT_LEVELS)
    results = []
    for scenario in scenarios:
        change = validate_change(scenario["change"])
        for level in levels:
            state = agents.planner_state(change, scenario["reference_config"], scenario["telemetry"],
                                         scenario["history"], level)
            for repeat in range(args.repeats):
                entry = {"scenario": scenario["name"], "level": level, "repeat": repeat,
                         "expected": scenario["expected_targets"]}
                try:
                    plan = plan_for(backend, state)
                    entry.update(plan=plan, target=plan["target"],
                                 relevant=plan["target"] in scenario["expected_targets"])
                except PipelineError as error:
                    entry.update(error=str(error), relevant=False)
                results.append(entry)
                mark = "ok " if entry["relevant"] else "no "
                print(f"{mark} {scenario['name']:32} L{level}  {entry.get('target', entry.get('error'))}",
                      flush=True)
    return results


def summary_table(results):
    levels = sorted({entry["level"] for entry in results})
    lines = ["scenario".ljust(34) + "".join(f"L{level}".ljust(8) for level in levels)]
    for name in dict.fromkeys(entry["scenario"] for entry in results):
        cells = []
        for level in levels:
            rows = [e for e in results if e["scenario"] == name and e["level"] == level]
            cells.append(f"{sum(e['relevant'] for e in rows)}/{len(rows)}".ljust(8))
        lines.append(name.ljust(34) + "".join(cells))
    totals = []
    for level in levels:
        rows = [e for e in results if e["level"] == level]
        totals.append(f"{sum(e['relevant'] for e in rows)}/{len(rows)}".ljust(8))
    lines.append("total".ljust(34) + "".join(totals))
    return "\n".join(lines)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    agents.add_agent_arguments(parser)
    parser.add_argument("--levels", type=int, nargs="+", choices=sorted(agents.CONTEXT_LEVELS))
    parser.add_argument("--repeats", type=int, default=1)
    args = parser.parse_args(argv)
    try:
        backend = agents.backend_from_args(args)
        results = compare(args, backend)
    except (PipelineError, OSError, ValueError, KeyError) as error:
        print(f"Comparison failed: {error}", file=sys.stderr)
        return 1
    runs = common.ROOT / "runs"
    runs.mkdir(exist_ok=True, mode=0o700)
    path = runs / f"context-comparison-{dt.datetime.now().strftime('%Y%m%d-%H%M%S')}.json"
    path.write_text(json.dumps({"agents": args.agents, "model": backend.model if backend else None,
                                "results": results}, indent=2) + "\n", encoding="utf-8")
    print("\nRelevant selections per scenario and context level:\n" + summary_table(results))
    print(f"Evidence: {path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
