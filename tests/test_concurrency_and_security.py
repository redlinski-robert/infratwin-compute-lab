"""Concurrency, isolation, cancellation & Python-C# security boundary tests (Sections 28-29 / INFRA-380)."""
from __future__ import annotations

import os
import threading
import time
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor

import pytest

from poc import engine_variant_b, generators
from poc.adapter import (
    AdapterExecutionError,
    AdapterLimits,
    AdapterSecurityError,
    DotNetExecutionAdapter,
    PersistentDotNetWorker,
    build_scrubbed_env,
    resolve_safe_path,
)


def _worker_proc_fn(seed: int) -> tuple[int, str]:
    payload = generators.generate_graph_workload(300, seed=seed, operation="failure_propagation")
    res = engine_variant_b.execute(payload)
    return seed, res["state_digest"]


def test_multithread_isolation_across_variant_b_and_dotnet_adapters() -> None:
    """Parallel threads executing distinct workloads must never leak state or deadlock."""
    payloads = [
        generators.generate_graph_workload(200, seed=10 + i, operation="failure_propagation")
        for i in range(6)
    ]
    expected_digests = [engine_variant_b.execute(p)["state_digest"] for p in payloads]

    adapter = DotNetExecutionAdapter()
    with ThreadPoolExecutor(max_workers=4) as pool:
        futs_b = [pool.submit(engine_variant_b.execute, p) for p in payloads]
        futs_c = [pool.submit(adapter.execute_stdin, p) for p in payloads]
        res_b = [f.result()["state_digest"] for f in futs_b]
        res_c = [f.result()[0]["state_digest"] for f in futs_c]

    assert res_b == expected_digests
    assert res_c == expected_digests

    # Shared persistent worker under concurrent lock contention
    with PersistentDotNetWorker() as worker:
        with ThreadPoolExecutor(max_workers=4) as pool:
            futs_w = [pool.submit(worker.execute, p) for p in payloads]
            res_w = [f.result()[0]["state_digest"] for f in futs_w]
    assert res_w == expected_digests


def test_multiprocess_isolation_determinism() -> None:
    seeds = [1, 2, 3, 4, 5, 6, 1, 2]
    with ProcessPoolExecutor(max_workers=4) as pool:
        results = list(pool.map(_worker_proc_fn, seeds))
    by_seed = {}
    for s, dig in results:
        if s in by_seed:
            assert by_seed[s] == dig
        else:
            by_seed[s] = dig


def test_cancellation_and_timeout_terminate_process_tree_cleanly() -> None:
    """Cancelling a heavy .NET job must kill process tree quickly and clean up temp dir."""
    heavy = generators.generate_des_workload(500_000, n_nodes=500)
    adapter = DotNetExecutionAdapter(limits=AdapterLimits(timeout_sec=30.0))
    cancel_ev = threading.Event()

    def _trigger_cancel() -> None:
        time.sleep(0.08)
        cancel_ev.set()

    t = threading.Thread(target=_trigger_cancel, daemon=True)
    t.start()
    t0 = time.perf_counter()
    with pytest.raises(AdapterExecutionError, match="cancelled"):
        adapter.execute_stdin(heavy, cancel_event=cancel_ev, skip_full_schema=True)
    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    t.join(timeout=2)
    assert elapsed_ms < 5_000.0, f"Cancellation took too long: {elapsed_ms:.1f} ms"

    # Also test cooperative cancellation inside Variant B
    cancel_b = threading.Event()
    cancel_b.set()
    res_b = engine_variant_b.execute(heavy, cancel_check=cancel_b.is_set)
    assert res_b["completeness_status"] == "incomplete"
    assert res_b["summary"]["termination_status"] == "CANCELLED"


@pytest.mark.parametrize(
    "bad_task_id",
    [
        "job; rm -rf /",
        "$(whoami)",
        "../../etc/passwd",
        "task|cat /etc/shadow",
        "task\nnewline",
        "",
    ],
)
def test_security_rejects_injection_and_traversal_task_ids(bad_task_id: str) -> None:
    payload = generators.generate_graph_workload(20, operation="graph_build_and_traverse")
    payload["task_id"] = bad_task_id
    adapter = DotNetExecutionAdapter()
    with pytest.raises(AdapterSecurityError):
        adapter.execute_stdin(payload)


def test_security_path_traversal_guard(tmp_path) -> None:
    with pytest.raises(AdapterSecurityError):
        resolve_safe_path(tmp_path, "../escape.json")
    with pytest.raises(AdapterSecurityError):
        resolve_safe_path(tmp_path, "sub/file.json")
    with pytest.raises(AdapterSecurityError):
        resolve_safe_path(tmp_path, "..\\escape.json")
    ok = resolve_safe_path(tmp_path, "safe_input.json")
    assert ok.parent == tmp_path.resolve()


def test_security_rejects_ast_depth_bomb_and_forbidden_ops() -> None:
    # Build AST of depth 15 (> limit 12)
    expr: dict = {"op": "const", "value": True}
    for _ in range(15):
        expr = {"op": "not", "left": expr}
    payload = generators.generate_rule_ast_workload(5, n_rules=1)
    payload["rules"][0]["condition"] = expr

    adapter = DotNetExecutionAdapter()
    with pytest.raises(AdapterSecurityError, match="AST depth"):
        adapter.execute_stdin(payload)

    # Forbidden arbitrary code execution operator
    payload2 = generators.generate_rule_ast_workload(5, n_rules=1)
    payload2["rules"][0]["condition"] = {"op": "eval", "value": "__import__('os').system('id')"}
    with pytest.raises(AdapterSecurityError, match="Forbidden"):
        adapter.execute_stdin(payload2)


def test_security_rejects_input_and_output_size_overflow() -> None:
    payload = generators.generate_graph_workload(100, operation="graph_build_and_traverse")
    tiny_in = DotNetExecutionAdapter(limits=AdapterLimits(max_input_bytes=128))
    with pytest.raises(AdapterSecurityError, match="Input payload size"):
        tiny_in.execute_stdin(payload, skip_full_schema=True)

    tiny_out = DotNetExecutionAdapter(limits=AdapterLimits(max_output_bytes=32))
    with pytest.raises(AdapterSecurityError, match="max_output_bytes|Output"):
        tiny_out.execute_stdin(payload, skip_full_schema=True)


def test_security_scrubbed_env_leaks_zero_host_secrets(tmp_path, monkeypatch) -> None:
    secrets = {
        "INFRATWIN_SECRETS_KEY": "test-dummy-fernet-placeholder",
        "DATABASE_URL": "postgresql://testuser:testpass@localhost/infratwin_test",
        "NEO4J_PASSWORD": "test-dummy-neo4j-placeholder",
        "AWS_SECRET_ACCESS_KEY": "TEST_DUMMY_AWS_KEY_PLACEHOLDER",
        "GITHUB_TOKEN": "TEST_DUMMY_GH_TOKEN_PLACEHOLDER",
    }
    for k, v in secrets.items():
        monkeypatch.setenv(k, v)

    env = build_scrubbed_env(tmp_path, gc_heap_hard_limit_mb=512)
    for k, v in secrets.items():
        assert k not in env, f"Secret env var leaked to .NET child: {k}"
        assert all(v not in str(ev) for ev in env.values())
    assert env["DOTNET_gcServer"] == "0"
    assert env["DOTNET_GCHeapHardLimit"] == hex(512 * 1024 * 1024)
