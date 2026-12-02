"""Secure Python-C# Execution Adapter (Sections 16, 17, 26, 29 / INFRA-379, INFRA-380).

Enforces strict security and isolation boundaries across the Python <-> .NET process boundary:
- Draft 2020-12 JSON Schema validation on BOTH input and output envelopes.
- Hard caps on JSON byte size, nesting depth, AST expression depth (<=12), and stdout size.
- Safe task_id allowlist blocking path traversal and shell metacharacters.
- `subprocess` with `shell=False` ALWAYS and explicit absolute binary/DLL paths.
- Scrubbed minimal environment variables (zero host secrets, tokens, or DB URLs leaked).
- Isolated per-job temp directory with verified containment and guaranteed `finally` cleanup.
- Cooperative cancellation + hard timeout + full process-tree kill (os.killpg / taskkill /T /F).
- Supports all 3 IPC modes for comparative E2E benchmarking:
  1. `file`   : on-demand process via `--file <in> --out <out>`
  2. `stdin`  : on-demand process via `--stdin` pipes
  3. `worker` : persistent warm `.NET` worker (`--worker` NDJSON line protocol)
"""
from __future__ import annotations

import json
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import jsonschema

ROOT = Path(__file__).resolve().parents[2]
SCHEMA_PATH = ROOT / "contracts" / "schemas" / "compute_envelope.schema.json"
DEFAULT_RUNNER_DLL = (
    ROOT / "dotnet" / "InfraTwin.Poc.Runner" / "bin" / "Release" / "net10.0" / "InfraTwin.Poc.Runner.dll"
)

_SAFE_TASK_ID_RE = re.compile(r"^[A-Za-z0-9_.:-]{1,128}$")
_ALLOWED_AST_OPS = frozenset(
    {"const", "eq", "neq", "gt", "gte", "lt", "lte", "and", "or", "not", "in", "has_control", "add", "sub", "mul", "div"}
)


class AdapterSecurityError(ValueError):
    """Raised when input/output violates security, schema, size, depth, or path invariants."""


class AdapterExecutionError(RuntimeError):
    """Raised when the runner fails, times out, overflows output, or is cancelled."""


@dataclass(slots=True)
class AdapterLimits:
    max_input_bytes: int = 180 * 1024 * 1024
    max_output_bytes: int = 64 * 1024 * 1024
    max_json_depth: int = 24
    max_ast_depth: int = 12
    timeout_sec: float = 120.0
    gc_heap_hard_limit_mb: int | None = None


@dataclass(slots=True)
class ExecutionMetrics:
    ipc_mode: str
    validate_in_ms: float = 0.0
    serialize_ms: float = 0.0
    ipc_and_compute_ms: float = 0.0
    deserialize_ms: float = 0.0
    validate_out_ms: float = 0.0
    cleanup_ms: float = 0.0
    total_e2e_ms: float = 0.0
    input_bytes: int = 0
    output_bytes: int = 0
    runner_metrics: dict[str, Any] = field(default_factory=dict)


def _load_validators() -> tuple[jsonschema.Draft202012Validator, jsonschema.Draft202012Validator]:
    schema = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
    in_val = jsonschema.Draft202012Validator(schema)
    out_schema = {
        "$schema": schema["$schema"],
        "$defs": schema["$defs"],
        "$ref": "#/$defs/ComputeResult",
    }
    out_val = jsonschema.Draft202012Validator(out_schema)
    return in_val, out_val


_INPUT_VALIDATOR, _OUTPUT_VALIDATOR = _load_validators()


def _check_json_depth(obj: Any, max_depth: int, cur: int = 0) -> None:
    if cur > max_depth:
        raise AdapterSecurityError(f"JSON nesting depth exceeded hard limit ({max_depth}).")
    if isinstance(obj, dict):
        for v in obj.values():
            if isinstance(v, (dict, list)):
                _check_json_depth(v, max_depth, cur + 1)
    elif isinstance(obj, list):
        for item in obj:
            if isinstance(item, (dict, list)):
                _check_json_depth(item, max_depth, cur + 1)


def _check_ast_expr(expr: Any, max_depth: int, cur: int = 1) -> None:
    if cur > max_depth:
        raise AdapterSecurityError(f"Condition AST depth exceeded hard limit ({max_depth}).")
    if not isinstance(expr, dict):
        raise AdapterSecurityError("AST node must be an object.")
    op = expr.get("op")
    if op not in _ALLOWED_AST_OPS:
        raise AdapterSecurityError(f"Forbidden or unknown AST operator: {op!r}")
    if "left" in expr and isinstance(expr["left"], dict):
        _check_ast_expr(expr["left"], max_depth, cur + 1)
    if "right" in expr and isinstance(expr["right"], dict):
        _check_ast_expr(expr["right"], max_depth, cur + 1)
    for child in expr.get("args", ()) or ():
        _check_ast_expr(child, max_depth, cur + 1)


def validate_input_envelope(payload: dict[str, Any], limits: AdapterLimits, *, skip_full_schema: bool = False) -> None:
    """Validate security invariants, path safety, AST bounds, and JSON Schema."""
    if not isinstance(payload, dict):
        raise AdapterSecurityError("Envelope must be a JSON object.")

    task_id = payload.get("task_id", "")
    if not isinstance(task_id, str) or not _SAFE_TASK_ID_RE.match(task_id) or ".." in task_id:
        raise AdapterSecurityError(f"Invalid or unsafe task_id: {task_id!r}")

    _check_json_depth(payload, limits.max_json_depth)

    for rule in payload.get("rules", ()) or ():
        if isinstance(rule, dict) and "condition" in rule:
            _check_ast_expr(rule["condition"], limits.max_ast_depth)
    for c in payload.get("constraints", ()) or ():
        if isinstance(c, dict) and "condition" in c:
            _check_ast_expr(c["condition"], limits.max_ast_depth)

    if not skip_full_schema:
        err = next(_INPUT_VALIDATOR.iter_errors(payload), None)
        if err is not None:
            path = ".".join(str(p) for p in err.absolute_path)
            raise AdapterSecurityError(f"Input contract schema violation at '{path}': {err.message}")


def validate_output_result(result: dict[str, Any], limits: AdapterLimits) -> None:
    if not isinstance(result, dict):
        raise AdapterSecurityError("ComputeResult must be a JSON object.")
    _check_json_depth(result, limits.max_json_depth)
    err = next(_OUTPUT_VALIDATOR.iter_errors(result), None)
    if err is not None:
        path = ".".join(str(p) for p in err.absolute_path)
        raise AdapterSecurityError(f"Output contract schema violation at '{path}': {err.message}")


def build_scrubbed_env(temp_dir: Path, *, gc_heap_hard_limit_mb: int | None = None) -> dict[str, str]:
    """Construct a minimal, secret-free environment for the isolated .NET runner subprocess."""
    env: dict[str, str] = {
        "DOTNET_CLI_TELEMETRY_OPTOUT": "1",
        "DOTNET_NOLOGO": "1",
        "DOTNET_SKIP_FIRST_TIME_EXPERIENCE": "1",
        "DOTNET_gcServer": "0",
        "TMPDIR": str(temp_dir),
        "TEMP": str(temp_dir),
        "TMP": str(temp_dir),
        "HOME": str(temp_dir),
    }
    if gc_heap_hard_limit_mb is not None:
        env["DOTNET_GCHeapHardLimit"] = hex(gc_heap_hard_limit_mb * 1024 * 1024)
    if os.name == "nt":
        for key in ("SystemRoot", "WINDIR", "PATH", "COMSPEC"):
            if key in os.environ:
                env[key] = os.environ[key]
        env["USERPROFILE"] = str(temp_dir)
    else:
        env["PATH"] = os.environ.get("PATH", "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin")
        env["LC_ALL"] = "C.UTF-8"
        env["LANG"] = "C.UTF-8"
    return env


def resolve_safe_path(base_dir: Path, filename: str) -> Path:
    """Resolve a filename strictly inside base_dir, rejecting any traversal."""
    if not filename or "/" in filename or "\\" in filename or ".." in filename:
        raise AdapterSecurityError(f"Path traversal attempt rejected: {filename!r}")
    base_resolved = base_dir.resolve()
    candidate = (base_resolved / filename).resolve()
    if not candidate.is_relative_to(base_resolved):
        raise AdapterSecurityError(f"Resolved path escapes sandbox directory: {candidate}")
    return candidate


def kill_process_tree(proc: subprocess.Popen[bytes]) -> None:
    """Terminate a subprocess and its entire process tree safely without shell interpolation."""
    if proc.poll() is not None:
        return
    try:
        if os.name == "nt":
            subprocess.run(
                ["taskkill", "/T", "/F", "/PID", str(proc.pid)],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=5,
                check=False,
            )
        else:
            try:
                os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
            except ProcessLookupError:
                pass
    finally:
        try:
            proc.kill()
        except Exception:
            pass
        try:
            proc.wait(timeout=5)
        except Exception:
            pass


def _runner_cmd_prefix(runner_dll: Path) -> list[str]:
    dll_resolved = runner_dll.resolve()
    if not dll_resolved.is_file():
        raise AdapterExecutionError(f".NET runner DLL not found: {dll_resolved}")
    dotnet_bin = shutil.which("dotnet")
    if not dotnet_bin:
        raise AdapterExecutionError("`dotnet` runtime executable not found on PATH.")
    return [dotnet_bin, str(dll_resolved)]


class DotNetExecutionAdapter:
    """Secure, audited execution adapter for InfraTwin.Poc.Runner (.NET 10)."""

    def __init__(
        self,
        runner_dll: Path | None = None,
        limits: AdapterLimits | None = None,
    ) -> None:
        self.runner_dll = (runner_dll or DEFAULT_RUNNER_DLL).resolve()
        self.limits = limits or AdapterLimits()
        self._cmd_prefix = _runner_cmd_prefix(self.runner_dll)

    def _spawn(self, args: list[str], temp_dir: Path) -> subprocess.Popen[bytes]:
        env = build_scrubbed_env(temp_dir, gc_heap_hard_limit_mb=self.limits.gc_heap_hard_limit_mb)
        kwargs: dict[str, Any] = {
            "stdin": subprocess.PIPE,
            "stdout": subprocess.PIPE,
            "stderr": subprocess.PIPE,
            "cwd": str(temp_dir),
            "env": env,
            "shell": False,
        }
        if os.name != "nt":
            kwargs["start_new_session"] = True
        return subprocess.Popen(self._cmd_prefix + args, **kwargs)

    def execute_file(
        self,
        payload: dict[str, Any],
        *,
        cancel_event: threading.Event | None = None,
        skip_full_schema: bool = False,
        validate_output: bool = True,
    ) -> tuple[dict[str, Any], ExecutionMetrics]:
        t0 = time.perf_counter()
        metrics = ExecutionMetrics(ipc_mode="file")

        tv0 = time.perf_counter()
        validate_input_envelope(payload, self.limits, skip_full_schema=skip_full_schema)
        metrics.validate_in_ms = (time.perf_counter() - tv0) * 1000.0

        ts0 = time.perf_counter()
        raw_in = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        metrics.input_bytes = len(raw_in)
        if metrics.input_bytes > self.limits.max_input_bytes:
            raise AdapterSecurityError(
                f"Input payload size {metrics.input_bytes} exceeds limit {self.limits.max_input_bytes}."
            )
        metrics.serialize_ms = (time.perf_counter() - ts0) * 1000.0

        temp_dir = Path(tempfile.mkdtemp(prefix="infratwin_job_"))
        try:
            in_path = resolve_safe_path(temp_dir, "input.json")
            out_path = resolve_safe_path(temp_dir, "output.json")
            in_path.write_bytes(raw_in)

            ti0 = time.perf_counter()
            proc = self._spawn(["--file", str(in_path), "--out", str(out_path)], temp_dir)
            stdout_b, stderr_b = self._wait_with_cancel(proc, None, cancel_event)
            metrics.ipc_and_compute_ms = (time.perf_counter() - ti0) * 1000.0

            if proc.returncode != 0:
                raise AdapterExecutionError(
                    f".NET runner exited with code {proc.returncode}: {stderr_b.decode('utf-8', 'replace')[:512]}"
                )
            if not out_path.is_file():
                raise AdapterExecutionError(".NET runner did not produce output file.")
            out_size = out_path.stat().st_size
            metrics.output_bytes = out_size
            if out_size > self.limits.max_output_bytes:
                raise AdapterSecurityError(
                    f"Output size {out_size} exceeds limit {self.limits.max_output_bytes}."
                )

            td0 = time.perf_counter()
            result = json.loads(out_path.read_bytes().decode("utf-8"))
            metrics.deserialize_ms = (time.perf_counter() - td0) * 1000.0

            if stdout_b.strip():
                try:
                    metrics.runner_metrics = json.loads(stdout_b.decode("utf-8"))
                except Exception:
                    pass

            if validate_output:
                tvo0 = time.perf_counter()
                validate_output_result(result, self.limits)
                metrics.validate_out_ms = (time.perf_counter() - tvo0) * 1000.0
            return result, metrics
        finally:
            tc0 = time.perf_counter()
            shutil.rmtree(temp_dir, ignore_errors=True)
            metrics.cleanup_ms = (time.perf_counter() - tc0) * 1000.0
            metrics.total_e2e_ms = (time.perf_counter() - t0) * 1000.0

    def execute_stdin(
        self,
        payload: dict[str, Any],
        *,
        cancel_event: threading.Event | None = None,
        skip_full_schema: bool = False,
        validate_output: bool = True,
    ) -> tuple[dict[str, Any], ExecutionMetrics]:
        t0 = time.perf_counter()
        metrics = ExecutionMetrics(ipc_mode="stdin")

        tv0 = time.perf_counter()
        validate_input_envelope(payload, self.limits, skip_full_schema=skip_full_schema)
        metrics.validate_in_ms = (time.perf_counter() - tv0) * 1000.0

        ts0 = time.perf_counter()
        raw_in = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        metrics.input_bytes = len(raw_in)
        if metrics.input_bytes > self.limits.max_input_bytes:
            raise AdapterSecurityError(
                f"Input payload size {metrics.input_bytes} exceeds limit {self.limits.max_input_bytes}."
            )
        metrics.serialize_ms = (time.perf_counter() - ts0) * 1000.0

        temp_dir = Path(tempfile.mkdtemp(prefix="infratwin_stdin_"))
        try:
            ti0 = time.perf_counter()
            proc = self._spawn(["--stdin"], temp_dir)
            stdout_b, stderr_b = self._wait_with_cancel(proc, raw_in, cancel_event)
            metrics.ipc_and_compute_ms = (time.perf_counter() - ti0) * 1000.0

            if proc.returncode != 0:
                raise AdapterExecutionError(
                    f".NET runner exited with code {proc.returncode}: {stderr_b.decode('utf-8', 'replace')[:512]}"
                )
            metrics.output_bytes = len(stdout_b)
            if metrics.output_bytes > self.limits.max_output_bytes:
                raise AdapterSecurityError(
                    f"Output stdout size {metrics.output_bytes} exceeds limit {self.limits.max_output_bytes}."
                )

            td0 = time.perf_counter()
            result = json.loads(stdout_b.decode("utf-8"))
            metrics.deserialize_ms = (time.perf_counter() - td0) * 1000.0

            if validate_output:
                tvo0 = time.perf_counter()
                validate_output_result(result, self.limits)
                metrics.validate_out_ms = (time.perf_counter() - tvo0) * 1000.0
            return result, metrics
        finally:
            tc0 = time.perf_counter()
            shutil.rmtree(temp_dir, ignore_errors=True)
            metrics.cleanup_ms = (time.perf_counter() - tc0) * 1000.0
            metrics.total_e2e_ms = (time.perf_counter() - t0) * 1000.0

    def run_native_bench(
        self,
        payload: dict[str, Any],
        *,
        warmup: int = 2,
        iters: int = 5,
    ) -> dict[str, Any]:
        """Execute inside-process .NET benchmark mode (--bench) for clean warm JIT compute metrics."""
        temp_dir = Path(tempfile.mkdtemp(prefix="infratwin_bench_"))
        try:
            in_path = resolve_safe_path(temp_dir, "bench_input.json")
            in_path.write_bytes(json.dumps(payload, separators=(",", ":")).encode("utf-8"))
            proc = self._spawn(
                ["--bench", str(in_path), "--warmup", str(warmup), "--iters", str(iters)],
                temp_dir,
            )
            stdout_b, stderr_b = self._wait_with_cancel(proc, None, None)
            if proc.returncode != 0:
                raise AdapterExecutionError(
                    f".NET bench exited with code {proc.returncode}: {stderr_b.decode('utf-8', 'replace')[:512]}"
                )
            return json.loads(stdout_b.decode("utf-8"))
        finally:
            shutil.rmtree(temp_dir, ignore_errors=True)

    def _wait_with_cancel(
        self,
        proc: subprocess.Popen[bytes],
        stdin_bytes: bytes | None,
        cancel_event: threading.Event | None,
    ) -> tuple[bytes, bytes]:
        out_chunks: list[bytes] = []
        err_chunks: list[bytes] = []
        overflow = [False]

        def _write_stdin() -> None:
            assert proc.stdin is not None
            try:
                if stdin_bytes is not None:
                    proc.stdin.write(stdin_bytes)
                proc.stdin.close()
            except BrokenPipeError:
                pass

        def _read_stream(stream: Any, target: list[bytes], cap: int) -> None:
            total = 0
            while True:
                chunk = stream.read(65536)
                if not chunk:
                    break
                total += len(chunk)
                if total > cap:
                    overflow[0] = True
                    kill_process_tree(proc)
                    break
                target.append(chunk)

        tw = threading.Thread(target=_write_stdin, daemon=True)
        to = threading.Thread(target=_read_stream, args=(proc.stdout, out_chunks, self.limits.max_output_bytes), daemon=True)
        te = threading.Thread(target=_read_stream, args=(proc.stderr, err_chunks, 2 * 1024 * 1024), daemon=True)
        tw.start()
        to.start()
        te.start()

        deadline = time.perf_counter() + self.limits.timeout_sec
        while proc.poll() is None:
            if cancel_event is not None and cancel_event.is_set():
                kill_process_tree(proc)
                tw.join(timeout=1)
                to.join(timeout=1)
                te.join(timeout=1)
                raise AdapterExecutionError("Execution cancelled by caller; process tree terminated.")
            if time.perf_counter() > deadline:
                kill_process_tree(proc)
                tw.join(timeout=1)
                to.join(timeout=1)
                te.join(timeout=1)
                raise AdapterExecutionError(f"Execution timed out after {self.limits.timeout_sec}s; process tree terminated.")
            time.sleep(0.005)

        tw.join(timeout=2)
        to.join(timeout=2)
        te.join(timeout=2)
        if overflow[0]:
            raise AdapterSecurityError(f"Subprocess stdout exceeded max_output_bytes ({self.limits.max_output_bytes}).")
        return b"".join(out_chunks), b"".join(err_chunks)


class PersistentDotNetWorker:
    """Warm persistent .NET worker process (--worker NDJSON protocol) for IPC Mode 3 benchmarking."""

    def __init__(
        self,
        runner_dll: Path | None = None,
        limits: AdapterLimits | None = None,
    ) -> None:
        self.runner_dll = (runner_dll or DEFAULT_RUNNER_DLL).resolve()
        self.limits = limits or AdapterLimits()
        self._cmd_prefix = _runner_cmd_prefix(self.runner_dll)
        self._temp_dir = Path(tempfile.mkdtemp(prefix="infratwin_worker_"))
        self._lock = threading.Lock()
        self._proc: subprocess.Popen[bytes] | None = None
        self.start()

    @property
    def pid(self) -> int | None:
        return self._proc.pid if self._proc is not None else None

    def start(self) -> None:
        env = build_scrubbed_env(self._temp_dir, gc_heap_hard_limit_mb=self.limits.gc_heap_hard_limit_mb)
        kwargs: dict[str, Any] = {
            "stdin": subprocess.PIPE,
            "stdout": subprocess.PIPE,
            "stderr": subprocess.PIPE,
            "cwd": str(self._temp_dir),
            "env": env,
            "shell": False,
        }
        if os.name != "nt":
            kwargs["start_new_session"] = True
        self._proc = subprocess.Popen(self._cmd_prefix + ["--worker"], **kwargs)

    def execute(
        self,
        payload: dict[str, Any],
        *,
        skip_full_schema: bool = False,
        validate_output: bool = True,
    ) -> tuple[dict[str, Any], ExecutionMetrics]:
        t0 = time.perf_counter()
        metrics = ExecutionMetrics(ipc_mode="worker")

        tv0 = time.perf_counter()
        validate_input_envelope(payload, self.limits, skip_full_schema=skip_full_schema)
        metrics.validate_in_ms = (time.perf_counter() - tv0) * 1000.0

        ts0 = time.perf_counter()
        line = json.dumps(payload, separators=(",", ":")).encode("utf-8") + b"\n"
        metrics.input_bytes = len(line)
        if metrics.input_bytes > self.limits.max_input_bytes:
            raise AdapterSecurityError(
                f"Input payload size {metrics.input_bytes} exceeds limit {self.limits.max_input_bytes}."
            )
        metrics.serialize_ms = (time.perf_counter() - ts0) * 1000.0

        with self._lock:
            if self._proc is None or self._proc.poll() is not None:
                self.start()
            assert self._proc is not None and self._proc.stdin is not None and self._proc.stdout is not None

            ti0 = time.perf_counter()
            self._proc.stdin.write(line)
            self._proc.stdin.flush()
            resp_line = self._proc.stdout.readline(self.limits.max_output_bytes + 1)
            metrics.ipc_and_compute_ms = (time.perf_counter() - ti0) * 1000.0

            if not resp_line:
                raise AdapterExecutionError("Persistent .NET worker closed stdout unexpectedly.")
            if len(resp_line) > self.limits.max_output_bytes:
                kill_process_tree(self._proc)
                raise AdapterSecurityError(
                    f"Persistent worker output exceeded max_output_bytes ({self.limits.max_output_bytes})."
                )
            metrics.output_bytes = len(resp_line)

        td0 = time.perf_counter()
        result = json.loads(resp_line.decode("utf-8"))
        metrics.deserialize_ms = (time.perf_counter() - td0) * 1000.0

        if validate_output:
            tvo0 = time.perf_counter()
            validate_output_result(result, self.limits)
            metrics.validate_out_ms = (time.perf_counter() - tvo0) * 1000.0

        metrics.total_e2e_ms = (time.perf_counter() - t0) * 1000.0
        return result, metrics

    def close(self) -> None:
        if self._proc is not None:
            try:
                if self._proc.stdin and not self._proc.stdin.closed:
                    self._proc.stdin.write(b"__QUIT__\n")
                    self._proc.stdin.flush()
                    self._proc.stdin.close()
                self._proc.wait(timeout=3)
            except Exception:
                kill_process_tree(self._proc)
            self._proc = None
        shutil.rmtree(self._temp_dir, ignore_errors=True)

    def __enter__(self) -> "PersistentDotNetWorker":
        return self

    def __exit__(self, *_: Any) -> None:
        self.close()
