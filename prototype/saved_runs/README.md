# Saved evidence records

These are the run records behind the numbers reported in the paper. They were produced on 2026-12-13 and 2026-12-14 on a dedicated local kind cluster, with the pipeline in this repository at an earlier stage. All input data is synthetic. The record format is described in the [pipeline guide](../pipeline/README.md#evidence-record).

Provenance note: the records of the live runs contain an `approval` field (`"by": "--yes"`). The pipeline had an interactive approval step at the time; it was removed later as legacy and does not affect any measurement or verdict.

## RQ1: planner comparison across system-state levels (cluster-free)

Five fixtures, context levels 0-4 (0 = change only, then + topology, + configuration, + telemetry, + history), two repeats each, temperature 0. A planner answer counts as relevant if its target is in the author-defined expected set.

| File | Planner | Relevant targets per level (of 5 fixtures) |
| --- | --- | --- |
| `context-comparison-20261214-002414.json` | `qwen3:4b` (local, Ollama) | 2, 2, 2, 2, 2 |
| `context-comparison-20261214-010109.json` | Claude Sonnet 4.5 (OpenRouter) | 2, 2, 2, 3, 4 |
| `context-comparison-20261214-013637.json` | rule-based heuristic reference | 2, 2, 3, 4, 5 |

## RQ2: live paired-twin runs

All runs use the declared change "scale `inventory-service` from one to two replicas", 10 s windows at 2 requests/s per twin, and the objective success >= 95% and p95 < 1 s with side-by-side bounds of at most a 5 percentage-point success drop and +0.5 s p95 relative to control.

| File | Backend | Planner target | Outcome |
| --- | --- | --- | --- |
| `run-dfe27091e510.json` | rule-based | `inventory-service` | reference verdict `supports_acceptance` (success 1.000 vs 1.000, p95 0.032 s vs 0.031 s); also the healthy source record of both replays |
| `run-4be5ea6b7177.json` | `gemma2:latest` | `inventory-service` | the analysis agent cited `control.fault.success_ratio = 0.8` (measured 1.0); citation validation rejected it (`valid: false`) |
| `run-0e608901e816.json` | Claude Sonnet 4.5 | `pricing-service` | treatment 0.000 success and 1.027 s p95 vs control 1.000 and 0.033 s; verdict `does_not_support_acceptance`, 8 valid citations, agrees with the reference; history: two earlier inventory tests |
| `run-162680bbefb2.json`, `run-6c06ef4cc129.json`, `run-0adde6d6fe6b.json`, `run-69889837254b.json` | `qwen3:4b` | `inventory-service` | follow-up runs; verdicts valid and agreeing with the reference |
| `run-90651d051a53.json`, `run-2c7aea764275.json`, `run-953432d154c1.json` | Claude Sonnet 4.5 | `inventory-service` | follow-up runs; verdicts valid and agreeing with the reference |

The Sonnet run that targeted `pricing-service` was not repeated in the three later Sonnet runs, so the choice of target is not deterministic at this level of testing.

## RQ2: replay of the analysis agent (synthetic evidence)

`replay_analysis.py` takes the healthy record `run-dfe27091e510.json` and degrades only the treatment fault-window success ratio in seven steps (1.00, 0.95, 0.90, 0.85, 0.75, 0.50, 0.00), two repeats per step, temperature 0.

| File | Model | Outputs | Valid (structure and citations) | Contradicting the reference | False acceptances of a failing case |
| --- | --- | --- | --- | --- | --- |
| `replay-analysis-20261214T042006.json` | `qwen3:4b` | 14 | 14 | 6 | 0 |
| `replay-analysis-20261214T042215.json` | `gemma2:latest` | 14 | 14 | 8 | 0 |

Of the 14 contradictions, 12 are `inconclusive` where the reference was decisive and 2 (`gemma2:latest` at the 0.95 boundary) reject a case the reference accepts.
