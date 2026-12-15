# Change-aware chaos pipeline and context testbed

This directory contains **two distinct parts** of the proof of concept:

1. **RQ1 — Offline Context-Planning Testbed (cluster-free):** [compare_context.py](./context_testbed/compare_context.py) and [scenarios/](./context_testbed/scenarios) evaluate how cumulative system-state levels affect planner target selection using synthetic fixtures, with no Kubernetes cluster required.
2. **RQ2 — Bounded Execution Pipeline (Kubernetes):** [pipeline.py](./pipeline.py), [executor.py](./executor.py), and [agents.py](./agents.py) demonstrate the end-to-end safety-bounded loop on an isolated candidate deployment using direct `kubectl` fault simulation and Prometheus. For cluster installation, sample-service builds and monitoring, see the [prototype setup guide](../README.md).

## Idea and PoC Setup

Two isolated copies of the candidate system (with the proposed change applied) are deployed side by side in the `prototype-app` namespace, while the original reference Deployments remain untouched:

- **Control twin (`run-<id>-ctrl`):** receives the matched synthetic workload with **no fault**.
- **Treatment twin (`run-<id>-trt`):** receives the same workload schedule while the deterministic executor simulates a single-pod failure via `kubectl scale`.

Two agents close the loop around the **deterministic, validated executor**:

1. The **planning agent** receives the change and a configurable amount of *system state* (including observed no-fault baseline telemetry) and proposes one pod-failure target, a rationale, and a testable hypothesis.
2. The proposal is validated against policy.
3. The executor scales the target Deployment in the **treatment twin only** down by one replica (`kubectl scale`), runs matched concurrent workloads on both twins, scales treatment back up, and measures recovery.
4. The **analysis agent** evaluates paired measurements (`control.*`, treatment, and `diff.fault.*`) and returns a structured verdict whose citations are checked against the deterministic measurements.

Agents propose and interpret; they never produce commands, manifests, selectors or durations.

### PoC Setup and Execution Flow

```mermaid
flowchart TB
    subgraph Host["Host Pipeline (Python)"]
        C["Proposed Change JSON"] --> CFG["Build Candidate Config"]
        CFG --> P["Planning Agent\n(rules / Ollama / OpenRouter)"]
        P --> V["Policy Validator"]
        V --> X["Deterministic Executor\n(kubectl scale on treatment only)"]
        W["Matched Concurrent Workload\n(2 req/s per twin)"]
        E["Paired Evidence & Reference Verdict\n(E_C, E_T, d_m = E_T - E_C)"] --> N["Analysis Agent\n+ Citation Check"]
    end

    subgraph Kind["Local kind Cluster (prototype-app & monitoring)"]
        REF["Original Reference Deployments\n(read-only, untouched)"] -.->|read_reference| CFG

        subgraph CTRL["Control Twin (run-id-ctrl, changed, NO fault)"]
            CO["order-api"] --> CI["inventory-service"]
            CO --> CP["pricing-service"]
        end

        subgraph TRT["Treatment Twin (run-id-trt, changed, FAULTED)"]
            TO["order-api"] --> TI["inventory-service"]
            TO --> TP["pricing-service"]
        end

        PROM["Prometheus\n(per-twin server metrics)"]
    end

    W -->|port-forward| CO
    W -->|port-forward| TO
    X -->|scale down/up 1 pod| TRT
    CTRL --> PROM
    TRT --> PROM
    W --> E
    PROM --> E
```

## Files

| File | Part | Role |
| --- | --- | --- |
| [compare_context.py](./context_testbed/compare_context.py) | **RQ1 Testbed** | Compares planner choices across system-state levels on fixed scenarios, without a cluster. |
| [scenarios/](./context_testbed/scenarios) | **RQ1 Testbed** | Synthetic fixtures: change, configuration, telemetry, history and expected targets. |
| [pipeline.py](./pipeline.py) | **RQ2 Pipeline** | CLI and run orchestration; writes the evidence record to `runs/run-*.json`. |
| [executor.py](./executor.py) | **RQ2 Pipeline** | The only module that touches Kubernetes and Prometheus. |
| [agents.py](./agents.py) | **Shared (RQ1 & RQ2)** | System-state levels, rule-based and LLM (Ollama, OpenRouter) planner and analyst, plan and verdict validation. No Kubernetes access. |
| [common.py](./common.py) | **Shared** | Constants, change validation, measurement summary. |
| [replay_analysis.py](./replay_analysis.py) | **RQ2 Pipeline** | Replays the analysis agent on a saved paired run with a degraded treatment fault-window success ratio (synthetic) and compares each verdict with the reference; needs no cluster. |
| [test_pipeline.py](./test_pipeline.py) | **Tests** | Unit and workflow tests (Kubernetes and Ollama mocked). |

## System state (RQ1)

The planner input is cumulative; `--context-level` selects how much it receives.

| Level | Added state | Source |
| --- | --- | --- |
| 0 | Change (including a diff against the current configuration), allowed targets, fault type, objective | Change file and existing Deployments |
| 1 | Dependency topology | Static map |
| 2 | Candidate configuration: image, replicas, resources, dependency timeout per service | Existing Deployments with the change applied |
| 3 | Telemetry: client success and p95, per-service requests and 5xx errors during the no-fault window | Client workload and Prometheus, observed on the candidate |
| 4 | History: target and verdict of up to five earlier completed runs | `runs/` |

The exact input is stored in the run record as `planner_input`.

## Running

Complete the [cluster setup](../README.md) first, then run from `prototype/`.

```bash
# Rule-based agents
python3 pipeline/pipeline.py --change pipeline/example-change.json

# Local LLM agents (Ollama server on 127.0.0.1:11434, see "LLM backends"), full system state
python3 pipeline/pipeline.py --change pipeline/example-change.json --agents ollama

# Fewer system-state inputs for the planner
python3 pipeline/pipeline.py --change pipeline/example-change.json --agents ollama --context-level 1
```

`--window-seconds` accepts 5-30 (default 10).

A change is a JSON file. Only these two kinds exist; the pipeline never inspects a Git diff, builds images or verifies that the description is accurate:

```json
{"type": "infrastructure", "component": "inventory-service", "description": "Scale inventory to two replicas.", "replicas": 2}
{"type": "application", "component": "pricing-service", "description": "Change the pricing calculation.", "image": "localhost/chaos-sample:pricing-v2"}
```

Application images must already be loaded into the kind node under `localhost/chaos-sample:<tag>`; the pipeline never pulls images.

### Workflow of one run

1. Preflight: dedicated local kind cluster and Prometheus ready, no leftover pipeline resources, a local lock against concurrent runs.
2. Read the configuration of the existing sample Deployments (the unchanged system) and create two run-owned copies of the three services (`run-<id>-ctrl` and `run-<id>-trt`) with the change applied. The existing Deployments are never modified.
3. Warm-up both twins (three consecutive successes each) and run a concurrent no-fault `before` window. If either twin fails the objective, the run is inconclusive.
4. Build the system state, ask the planner, validate the plan.
5. Simulate a single-pod failure in the **treatment twin only** by scaling its target Deployment down by one replica (`kubectl scale`), wait for rollout, and run matched concurrent workloads on both control and treatment twins (`fault` window).
6. Scale the treatment Deployment back to its original replica count, wait for readiness, and run the `recovery` window.
7. Analyse paired metrics (`control.*`, treatment, `diff.fault.*`), record both twins in `runs/run-*.json`, and always clean up both twins.

The workload sends 2 requests/second. The objective is a client success ratio of at least 95% and a client p95 latency below one second; failed requests count with their duration. The windows and thresholds are illustrative and short, not a statistically sufficient evaluation.

## Analysis agent and verdict (RQ2)

The analysis agent receives the change, the plan and a flat table of measurements (`evidence_index`), for example `fault.success_ratio` or `fault.server.order-api.errors`. It returns:

| Field | Content |
| --- | --- |
| `verdict` | `supports_acceptance`, `does_not_support_acceptance` or `inconclusive` |
| `rationale` | Explanation |
| `evidence` | 1-8 items `{ref, value}` citing the measurement table |
| `uncertainty` | Caveats |
| `follow_up` | A suggested next experiment, as text only |

The output is constrained by a JSON schema (so `ref` can only be a known measurement) and then **validated**: every cited value must match the measured value. An agent verdict that fails validation is recorded as `agent.valid = false` with the error and is not trusted. Every run also records a deterministic `reference` verdict computed from the objective (`supports_acceptance` if the objective held during the fault and after recovery, otherwise `does_not_support_acceptance`; `inconclusive` if the no-fault window failed), and whether the agent `agrees_with_reference`.

The server-side counts come from Prometheus `increase()` queries over each phase and are approximate; the client-side windows are exact. A follow-up recommendation is never executed.

## Comparing system-state levels

`compare_context.py` runs the planner on each fixture in `scenarios/` at each level and counts how often the chosen target is in the scenario's expected set. It needs no cluster:

```bash
python3 pipeline/context_testbed/compare_context.py --agents rules
python3 pipeline/context_testbed/compare_context.py --agents ollama --repeats 3
python3 pipeline/context_testbed/compare_context.py --agents ollama --levels 0 2 4
```

Results are written to `runs/context-comparison-*.json`. The expected targets are defined by the scenario author, and with two possible targets chance level is 50%. The rule-based planner is a heuristic reference (fewest replicas, then highest error ratio, then least tested), not ground truth.

## LLM backends

`--agents` selects the planner and analyst: `rules`, `ollama` or `openrouter`. One model serves both roles. Use synthetic data only: changes, telemetry and history are sent to the model and stored in run records. Model tags and hosted model versions change; record them with the results.

**Local Ollama** (default model `qwen3:4b`, `--model` selects another). The pipeline talks to `127.0.0.1:11434` only. Start the server local-only, for example `OLLAMA_NO_CLOUD=1 ollama serve`; a loopback endpoint alone does not prove the server cannot forward requests. On a host without a supported GPU, force CPU inference if the runner crashes, for example `HIP_VISIBLE_DEVICES=-1 ROCR_VISIBLE_DEVICES=-1 OLLAMA_LLM_LIBRARY=cpu ollama serve`.

**Hosted models** are opt-in: they send prompts off this machine, so the pipeline refuses them unless `--allow-cloud` is given, and the run record marks them with `hosted: true`.

- *OpenRouter:* `--agents openrouter --model <vendor>/<model> --allow-cloud`, with the key in the environment (`export OPENROUTER_API_KEY=...`). The key is read only from that variable and is never written to run records or logs; do not put it in a file in this repository. Requests use strict JSON-schema output, `require_parameters` (only providers that honour the schema) and `data_collection: deny` (no providers that retain prompts), which can make some models unavailable. Pick a model that supports structured outputs; see <https://openrouter.ai/models?supported_parameters=structured_outputs>. Cost for this pipeline is small: a run makes two calls of roughly 2k tokens, a full context comparison about 25 planner calls per repeat.
- *Ollama cloud models* (names ending in `:cloud` or `-cloud`): `--agents ollama --model <name> --allow-cloud`. They need `ollama signin` and a server started without `OLLAMA_NO_CLOUD=1`.

```bash
export OPENROUTER_API_KEY=...   # in your own shell only
python3 pipeline/context_testbed/compare_context.py --agents openrouter --model anthropic/claude-sonnet-4.5 --allow-cloud
python3 pipeline/pipeline.py --change pipeline/example-change.json --agents openrouter \
  --model anthropic/claude-sonnet-4.5 --allow-cloud
```

## Evidence record

`runs/run-*.json` (ignored by Git) contains the change, agent settings, the exact `planner_input`, the plan, per-request samples, Kubernetes image IDs, the fault experiment and injection status, Prometheus server-side counts per phase, window summaries, the `evidence_index`, and the reference and agent analyses. States: `complete` and `inconclusive` (setup, injection, telemetry, planner or cleanup failure; the process exits nonzero). A violated objective is an experimental outcome, not an error.

## Safety

- Execution is limited to the dedicated local kind context and `prototype-app`, using run-owned, labelled copies and a single bounded fault.
- The executor builds every Kubernetes object itself. Plans are validated against an allowlist (two targets, one action); model output is never executed. `order-api` is not a fault target because the workload reaches it through a port-forward.
- Cleanup deletes only resources the run created and refuses to delete an object whose UID changed. If the process is killed, inspect `kubectl --context kind-chaos-prototype -n prototype-app get podchaos,deployments,services -l pipeline-run`, remove the run's fault first and verify recovery before deleting anything else.
- The node-name and endpoint checks are guardrails, not a cluster identity or security boundary.

## Limitations

One fault type and two possible targets; static topology; manually declared changes; one run per scenario; short windows; no CI integration, automatic diff analysis, follow-up execution or ground-truth scoring; LLM verdicts are validated for citation accuracy, not for the soundness of their reasoning. Equivalence and timing checks between the paired twins are not implemented, and twin synchronization is out of scope.

## Tests

```bash
python3 -m unittest discover -s pipeline
```

The LLM workflow tests (Ollama and OpenRouter) use a mock local HTTP server and mock the executor; they do not show that a particular model or live cluster works.
