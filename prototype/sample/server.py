import logging
import os
import re
import time

import requests
from flask import Flask, Response, g, jsonify, request
from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.instrumentation.flask import FlaskInstrumentor
from opentelemetry.instrumentation.requests import RequestsInstrumentor
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from prometheus_client import CONTENT_TYPE_LATEST, CollectorRegistry, Counter, Histogram, generate_latest


CATALOGUE = {"widget": {"stock": 10, "price_cents": 1250}}
ROLES = {"order-api", "inventory-service", "pricing-service"}


def create_app(role):
    if role not in ROLES:
        raise ValueError(f"Unknown service role: {role}")

    app = Flask(role)
    registry = CollectorRegistry()
    requests_total = Counter(
        "sample_http_requests_total", "HTTP requests handled",
        ["service", "method", "route", "status"], registry=registry,
    )
    request_duration = Histogram(
        "sample_http_request_duration_seconds", "HTTP request duration",
        ["service", "method", "route"], registry=registry,
    )

    @app.before_request
    def start_timer():
        g.start_time = time.monotonic()

    @app.after_request
    def record_request(response):
        if request.path not in ("/healthz", "/metrics"):
            route = request.url_rule.rule if request.url_rule else "unmatched"
            requests_total.labels(role, request.method, route, str(response.status_code)).inc()
            request_duration.labels(role, request.method, route).observe(time.monotonic() - g.start_time)
        return response

    @app.get("/healthz")
    def health():
        return jsonify(status="ok", service=role)

    @app.get("/metrics")
    def metrics():
        return Response(generate_latest(registry), content_type=CONTENT_TYPE_LATEST)

    if role == "inventory-service":
        @app.get("/inventory/<item>")
        def inventory(item):
            if item not in CATALOGUE:
                return jsonify(error="unknown item"), 404
            return jsonify(item=item, available=CATALOGUE[item]["stock"])

    if role == "pricing-service":
        @app.get("/prices/<item>")
        def pricing(item):
            if item not in CATALOGUE:
                return jsonify(error="unknown item"), 404
            return jsonify(item=item, price_cents=CATALOGUE[item]["price_cents"])

    if role == "order-api":
        inventory_url = os.environ.get("INVENTORY_URL", "http://inventory-service:8080").rstrip("/")
        pricing_url = os.environ.get("PRICING_URL", "http://pricing-service:8080").rstrip("/")
        timeout = float(os.environ.get("DEPENDENCY_TIMEOUT_SECONDS", "1"))
        if timeout <= 0:
            raise ValueError("DEPENDENCY_TIMEOUT_SECONDS must be positive")

        @app.post("/orders/validate")
        def validate_order():
            payload = request.get_json(silent=True)
            if not isinstance(payload, dict):
                return jsonify(error="expected a JSON object"), 400
            item = payload.get("item")
            quantity = payload.get("quantity")
            if not isinstance(item, str) or not re.fullmatch(r"[a-z0-9-]{1,32}", item):
                return jsonify(error="invalid item"), 400
            if type(quantity) is not int or not 1 <= quantity <= 100:
                return jsonify(error="quantity must be an integer from 1 to 100"), 400

            try:
                inventory_response = requests.get(f"{inventory_url}/inventory/{item}", timeout=timeout)
                inventory_response.raise_for_status()
                price_response = requests.get(f"{pricing_url}/prices/{item}", timeout=timeout)
                price_response.raise_for_status()
                stock = inventory_response.json()["available"]
                price = price_response.json()["price_cents"]
                if type(stock) is not int or stock < 0 or type(price) is not int or price < 0:
                    raise ValueError("invalid dependency response")
            except requests.HTTPError as error:
                if error.response is not None and error.response.status_code == 404:
                    return jsonify(error="unknown item"), 404
                app.logger.warning("Dependency returned an error: %s", error)
                return jsonify(error="dependency unavailable"), 503
            except (requests.RequestException, ValueError, KeyError, TypeError) as error:
                app.logger.warning("Dependency call failed: %s", error)
                return jsonify(error="dependency unavailable"), 503

            return jsonify(
                item=item, quantity=quantity, available=stock >= quantity,
                unit_price_cents=price, total_price_cents=price * quantity,
            )

    return app


def configure_tracing(app, role):
    provider = TracerProvider(resource=Resource.create({"service.name": role}))
    provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter()))
    trace.set_tracer_provider(provider)
    FlaskInstrumentor().instrument_app(app, excluded_urls="healthz,metrics")
    RequestsInstrumentor().instrument()


logging.basicConfig(level=logging.INFO)
service_role = os.environ.get("SERVICE_NAME", "")
app = create_app(service_role)
configure_tracing(app, service_role)
