"""Shared constants, change validation and measurement summaries."""

import datetime as dt
import math
from pathlib import Path
import re

ROOT = Path(__file__).resolve().parents[1]
KUBECONFIG = ROOT / ".kubeconfig"
NAMESPACE = "prototype-app"
CONTEXT = "kind-chaos-prototype"
COMPONENTS = ("order-api", "inventory-service", "pricing-service")
FAULT_TARGETS = ("inventory-service", "pricing-service")
DEPENDENCIES = {"order-api": ["inventory-service", "pricing-service"],
                "inventory-service": [], "pricing-service": []}
PHASES = ("before", "fault", "recovery")
OBJECTIVE_TEXT = "client success ratio >= 95% and client p95 latency < 1 s"
IMAGE_PATTERN = re.compile(r"localhost/chaos-sample:[a-zA-Z0-9_][a-zA-Z0-9_.-]{0,80}\Z")


class PipelineError(Exception):
    pass


def now():
    return dt.datetime.now(dt.timezone.utc).isoformat()


def validate_change(change):
    if not isinstance(change, dict):
        raise PipelineError("Change must be a JSON object")
    allowed = {"type", "component", "description", "image", "replicas"}
    if set(change) - allowed:
        raise PipelineError(f"Unknown change fields: {sorted(set(change) - allowed)}")
    kind, component, description = change.get("type"), change.get("component"), change.get("description")
    if kind not in ("application", "infrastructure") or component not in COMPONENTS:
        raise PipelineError("Choose a supported change type and component")
    if not isinstance(description, str) or not description.strip() or len(description) > 500:
        raise PipelineError("Description must contain 1-500 characters")
    if kind == "application":
        if not isinstance(change.get("image"), str) or not IMAGE_PATTERN.fullmatch(change["image"]):
            raise PipelineError("Application changes require a local localhost/chaos-sample:<tag> image")
        if "replicas" in change:
            raise PipelineError("Application changes cannot set replicas")
    else:
        if type(change.get("replicas")) is not int or change["replicas"] not in (1, 2):
            raise PipelineError("Infrastructure changes require replicas of 1 or 2")
        if "image" in change:
            raise PipelineError("Infrastructure changes cannot set an image")
    return change


def summarize(samples):
    if not samples:
        raise PipelineError("No workload samples")
    durations = sorted(sample["duration_seconds"] for sample in samples)
    success = sum(sample["status"] == 200 for sample in samples) / len(samples)
    p95 = durations[math.ceil(0.95 * len(durations)) - 1]
    return {"count": len(samples), "success_ratio": success, "p95_seconds": p95,
            "objective_met": success >= 0.95 and p95 < 1.0}
