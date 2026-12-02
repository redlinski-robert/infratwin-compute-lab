"""Verify installed package versions, licenses, and required broker APIs."""
from __future__ import annotations

import importlib
import importlib.metadata as md
import inspect
import json
import sys
from pathlib import Path

PACKAGES = [
    "dramatiq",
    "rq",
    "taskiq",
    "taskiq-redis",
    "taskiq-nats",
    "taskiq-fastapi",
    "procrastinate",
    "redis",
    "pika",
    "nats-py",
    "psycopg",
    "psycopg-pool",
    "fastapi",
    "uvicorn",
    "httpx",
    "pydantic",
    "jsonschema",
    "numpy",
    "neo4j",
    "psutil",
    "matplotlib",
    "pytest",
]


def inspect_packages() -> dict:
    info = {"python": sys.version, "packages": {}, "api_checks": {}}
    for pkg in PACKAGES:
        meta = md.metadata(pkg)
        classifiers = [c for c in meta.get_all("Classifier", []) if "License" in c]
        lic = meta.get("License-Expression") or meta.get("License") or ""
        if len(lic) > 120:
            lic = lic[:120].splitlines()[0] + "..."
        info["packages"][pkg] = {
            "version": md.version(pkg),
            "license": lic,
            "license_classifiers": classifiers,
            "requires_python": meta.get("Requires-Python", ""),
        }

    # Check exact broker classes & constructor signatures
    checks = [
        ("dramatiq.brokers.redis", "RedisBroker"),
        ("dramatiq.brokers.rabbitmq", "RabbitmqBroker"),
        ("rq", "Queue"),
        ("rq.serializers", "JSONSerializer"),
        ("rq.worker", "Worker"),
        ("rq.worker", "SimpleWorker"),
        ("taskiq_redis", "RedisStreamBroker"),
        ("taskiq_redis", "ListQueueBroker"),
        ("taskiq_nats", "PullBasedJetStreamBroker"),
        ("taskiq_nats", "PushBasedJetStreamBroker"),
        ("taskiq_fastapi", "init"),
        ("procrastinate", "App"),
        ("procrastinate", "PsycopgConnector"),
    ]
    for mod_name, attr in checks:
        try:
            mod = importlib.import_module(mod_name)
            obj = getattr(mod, attr)
            sig = str(inspect.signature(obj))
            info["api_checks"][f"{mod_name}.{attr}"] = {"available": True, "signature": sig}
        except Exception as exc:
            info["api_checks"][f"{mod_name}.{attr}"] = {"available": False, "error": str(exc)}

    return info


if __name__ == "__main__":
    result = inspect_packages()
    out = Path(sys.argv[1]) if len(sys.argv) > 1 else None
    text = json.dumps(result, indent=2)
    if out:
        out.write_text(text, encoding="utf-8")
    print(text)
