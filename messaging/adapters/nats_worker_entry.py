"""Supervisor entrypoint running both default and interactive Taskiq NATS workers inside one container."""
from __future__ import annotations

import os
import signal
import subprocess
import sys


def main() -> int:
    offload = os.environ.get("MSGBENCH_TASKIQ_OFFLOAD_CPU", "0")
    env = dict(os.environ)
    env["MSGBENCH_TASKIQ_OFFLOAD_CPU"] = offload

    p_default = subprocess.Popen(
        [
            "taskiq",
            "worker",
            "messaging.adapters.variant_e_taskiq_nats:broker",
            "--workers",
            "1",
            "--max-async-tasks",
            "16",
            "--max-prefetch",
            "4",
            "--ack-type",
            "when_executed",
            "--log-level",
            "WARNING",
        ],
        env=env,
    )
    p_interactive = subprocess.Popen(
        [
            "taskiq",
            "worker",
            "messaging.adapters.variant_e_taskiq_nats:interactive_broker",
            "--workers",
            "1",
            "--max-async-tasks",
            "8",
            "--max-prefetch",
            "2",
            "--ack-type",
            "when_executed",
            "--log-level",
            "WARNING",
        ],
        env=env,
    )
    procs = [p_default, p_interactive]

    def _shutdown(signum, frame):
        for p in procs:
            if p.poll() is None:
                p.terminate()

    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)

    rc = 0
    for p in procs:
        code = p.wait()
        if code != 0 and rc == 0:
            rc = code
    return rc


if __name__ == "__main__":
    sys.exit(main())
