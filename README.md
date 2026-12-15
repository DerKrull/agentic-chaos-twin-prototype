# agentic-chaos-twin-prototype

Research prototype for agent-driven, change-aware chaos experiments on paired twins. It accompanies a workshop short paper that is currently under review; a link to the paper will be added after notification.

An LLM (or a rule-based baseline) **plans** a fault experiment for a declared change. A **deterministic policy guard and executor** inject the fault into the *treatment* twin only, while an unfaulted *control* twin runs the same workload. An **analysis agent** interprets the paired measurements; its verdict is checked against the retained evidence (citation validation) and compared with a deterministic reference verdict. Agents never produce commands or manifests.

## Scope and limitations

This is a proof of concept, not a production tool.

- One fixed fault: the target Deployment is scaled down by one replica for the fault window. The planner chooses only the target (two allowed targets), a hypothesis and a rationale.
- A static three-service sample application (`order-api`, `inventory-service`, `pricing-service`) on a dedicated local kind cluster.
- Changes are declared in a JSON file. There is no CI trigger and the loop is not automated: a follow-up is recorded as advisory text only.
- The "twins" are configuration-derived copies in one cluster, not synchronized or hardware-isolated digital twins. Equivalence and timing checks between them are not implemented.
- Short windows (10 s at 2 requests/s, 20 requests per window), so p95 values are coarse.
- All results are exploratory single runs or small fixture comparisons with author-defined expected targets; they are not a statistical evaluation.

## Repository layout

| Path | Content |
| --- | --- |
| [prototype/pipeline/](./prototype/pipeline/) | Planner, analysis agent, deterministic executor and the pipeline CLI ([guide](./prototype/pipeline/README.md)); unit tests |
| [prototype/pipeline/context_testbed/](./prototype/pipeline/context_testbed/) | Cluster-free planning testbed with five fixtures |
| [prototype/pipeline/replay_analysis.py](./prototype/pipeline/replay_analysis.py) | Replays the analysis agent on a saved run with a degraded treatment success ratio (synthetic) |
| [prototype/sample/](./prototype/sample/) | The sample application |
| [prototype/monitoring/](./prototype/monitoring/), [prototype/rbac.yaml](./prototype/rbac.yaml) | Prometheus, Jaeger and Grafana manifests, and cluster permissions |
| [prototype/saved_runs/](./prototype/saved_runs/) | Saved evidence records; see [its README](./prototype/saved_runs/README.md) |

## Quick start

Python 3 and the standard library are enough for the first three steps; no cluster is needed.

```bash
cd prototype

# 1. Unit tests (Kubernetes and LLM servers are mocked)
python3 -m unittest discover -s pipeline

# 2. Cluster-free planning comparison with the rule-based baseline (writes runs/context-comparison-*.json)
python3 pipeline/context_testbed/compare_context.py --agents rules

# 3. Replay the analysis agent on a saved healthy run (needs a local Ollama server with the model pulled)
python3 pipeline/replay_analysis.py --record saved_runs/run-dfe27091e510.json --agents ollama --model qwen3:4b

# 4. Live paired-twin run: set up the kind cluster first (see prototype/README.md), then
python3 pipeline/pipeline.py --change pipeline/example-change.json --agents rules
```

## Safety notes

- The pipeline is meant for a **dedicated, disposable local cluster** and refuses to run otherwise (preflight check).
- Hosted models (OpenRouter, Ollama cloud models) are refused unless `--allow-cloud` is passed, because prompts leave the machine. The API key is read only from the `OPENROUTER_API_KEY` environment variable and is never written to a run record. All data in this repository is synthetic.
- Never commit `prototype/.kubeconfig`; it holds the credentials of your local cluster (it is gitignored).

## License

[MIT](./LICENSE)
