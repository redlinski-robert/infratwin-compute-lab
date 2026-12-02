"""Level 1 - Raw Broker Benchmark (Sections 10, 11, 15).

Compares core publish / consume / acknowledge primitives directly on:
- Redis Lists (Dramatiq / RQ protocol) - durable AOF vs non-durable vs fsync=always
- Redis Streams (Taskiq protocol: XADD/XREADGROUP/XACK) - durable AOF vs non-durable vs fsync=always
- RabbitMQ (AMQP 0-9-1 classic queue) - durable + publisher confirms vs non-durable
- NATS JetStream (File + Explicit ACK vs Memory vs Core NATS non-durable reference)
- PostgreSQL 17 (queue table INSERT / FOR UPDATE SKIP LOCKED / DELETE: sync commit on vs off)

Explicitly labels durability guarantees and semantic differences (PostgreSQL vs brokers).
"""
from __future__ import annotations

import asyncio
import json
import os
import statistics
import sys
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import nats
import pika
import psycopg
import redis
from nats.js.api import AckPolicy, ConsumerConfig, RetentionPolicy, StorageType, StreamConfig

REDIS_URL = os.environ.get("MSGBENCH_REDIS_URL", "redis://:benchredis@redis:6379/0")
RABBITMQ_URL = os.environ.get("MSGBENCH_RABBITMQ_URL", "amqp://bench:benchamqp@rabbitmq:5672/%2F")
NATS_URL = os.environ.get("MSGBENCH_NATS_URL", "nats://nats:4222")
PG_DSN = os.environ.get("MSGBENCH_PG_DSN", "postgresql://bench:benchpass@postgres:5432/msgbench")


def _percentiles(samples_ms: list[float]) -> dict[str, Any]:
    if not samples_ms:
        return {"n": 0, "p50_ms": None, "p95_ms": None, "p99_ms": None, "iqr_ms": None}
    s = sorted(samples_ms)
    n = len(s)

    def _pct(p: float) -> float:
        idx = min(n - 1, max(0, int(round((p / 100.0) * (n - 1)))))
        return round(s[idx], 3)

    q25 = _pct(25)
    q75 = _pct(75)
    return {
        "n": n,
        "p50_ms": _pct(50),
        "p95_ms": _pct(95),
        "p99_ms": _pct(99),
        "mean_ms": round(statistics.mean(s), 3),
        "iqr_ms": round(q75 - q25, 3),
    }


def _make_payload(size_bytes: int, seq: int) -> bytes:
    header = f"{seq:08d}:".encode("ascii")
    if size_bytes <= len(header):
        return header[:size_bytes]
    return header + (b"x" * (size_bytes - len(header)))


def bench_redis_lists(*, n_msgs: int, size_bytes: int, durability: str, producers: int = 1) -> dict[str, Any]:
    r = redis.Redis.from_url(REDIS_URL)
    if durability == "non_durable":
        r.config_set("appendonly", "no")
    elif durability == "strict_fsync":
        r.config_set("appendonly", "yes")
        r.config_set("appendfsync", "always")
    else:
        r.config_set("appendonly", "yes")
        r.config_set("appendfsync", "everysec")

    qkey = f"l1:list:{uuid.uuid4().hex[:8]}"
    payloads = [_make_payload(size_bytes, i) for i in range(n_msgs)]

    # Publish benchmark (optionally multi-producer)
    t0 = time.perf_counter()
    if producers == 1:
        for p in payloads:
            r.rpush(qkey, p)
    else:
        chunk = max(1, n_msgs // producers)

        def _pub_slice(items: list[bytes]) -> None:
            rc = redis.Redis.from_url(REDIS_URL)
            try:
                for it in items:
                    rc.rpush(qkey, it)
            finally:
                rc.close()

        slices = [payloads[i : i + chunk] for i in range(0, n_msgs, chunk)]
        with ThreadPoolExecutor(max_workers=producers) as ex:
            list(ex.map(_pub_slice, slices))
    pub_s = time.perf_counter() - t0

    # Consume benchmark
    t1 = time.perf_counter()
    consumed = 0
    while consumed < n_msgs:
        item = r.lpop(qkey)
        if item is None:
            break
        consumed += 1
    cons_s = time.perf_counter() - t1

    # Round-trip latency sample (publish + pop per message, 200 samples)
    rtt_samples: list[float] = []
    rtt_n = min(200, n_msgs)
    for i in range(rtt_n):
        ts = time.perf_counter()
        r.rpush(qkey, payloads[i])
        _ = r.lpop(qkey)
        rtt_samples.append((time.perf_counter() - ts) * 1000.0)

    r.delete(qkey)
    # Restore local-first durable default
    r.config_set("appendonly", "yes")
    r.config_set("appendfsync", "everysec")
    r.close()
    return {
        "broker": "redis_lists",
        "durability": durability,
        "n_msgs": n_msgs,
        "size_bytes": size_bytes,
        "producers": producers,
        "consumed": consumed,
        "publish_s": round(pub_s, 4),
        "publish_msg_per_s": round(n_msgs / max(pub_s, 1e-6), 1),
        "consume_s": round(cons_s, 4),
        "consume_msg_per_s": round(consumed / max(cons_s, 1e-6), 1),
        "rtt_latency": _percentiles(rtt_samples),
    }


def bench_redis_streams(*, n_msgs: int, size_bytes: int, durability: str, producers: int = 1) -> dict[str, Any]:
    r = redis.Redis.from_url(REDIS_URL)
    if durability == "non_durable":
        r.config_set("appendonly", "no")
    elif durability == "strict_fsync":
        r.config_set("appendonly", "yes")
        r.config_set("appendfsync", "always")
    else:
        r.config_set("appendonly", "yes")
        r.config_set("appendfsync", "everysec")

    stream = f"l1:stream:{uuid.uuid4().hex[:8]}"
    group = "l1_cg"
    r.xgroup_create(stream, group, id="0", mkstream=True)
    payloads = [_make_payload(size_bytes, i) for i in range(n_msgs)]

    t0 = time.perf_counter()
    if producers == 1:
        for p in payloads:
            r.xadd(stream, {"d": p})
    else:
        chunk = max(1, n_msgs // producers)

        def _pub_slice(items: list[bytes]) -> None:
            rc = redis.Redis.from_url(REDIS_URL)
            try:
                for it in items:
                    rc.xadd(stream, {"d": it})
            finally:
                rc.close()

        slices = [payloads[i : i + chunk] for i in range(0, n_msgs, chunk)]
        with ThreadPoolExecutor(max_workers=producers) as ex:
            list(ex.map(_pub_slice, slices))
    pub_s = time.perf_counter() - t0

    t1 = time.perf_counter()
    consumed = 0
    while consumed < n_msgs:
        entries = r.xreadgroup(group, "c1", {stream: ">"}, count=64, block=200)
        if not entries:
            break
        ids = [mid for _, msgs in entries for mid, _ in msgs]
        if ids:
            r.xack(stream, group, *ids)
            consumed += len(ids)
    cons_s = time.perf_counter() - t1

    rtt_samples: list[float] = []
    rtt_n = min(200, n_msgs)
    for i in range(rtt_n):
        ts = time.perf_counter()
        r.xadd(stream, {"d": payloads[i]})
        entries = r.xreadgroup(group, "c1", {stream: ">"}, count=1, block=500)
        if entries:
            mid = entries[0][1][0][0]
            r.xack(stream, group, mid)
        rtt_samples.append((time.perf_counter() - ts) * 1000.0)

    r.delete(stream)
    r.config_set("appendonly", "yes")
    r.config_set("appendfsync", "everysec")
    r.close()
    return {
        "broker": "redis_streams",
        "durability": durability,
        "n_msgs": n_msgs,
        "size_bytes": size_bytes,
        "producers": producers,
        "consumed": consumed,
        "publish_s": round(pub_s, 4),
        "publish_msg_per_s": round(n_msgs / max(pub_s, 1e-6), 1),
        "consume_s": round(cons_s, 4),
        "consume_msg_per_s": round(consumed / max(cons_s, 1e-6), 1),
        "rtt_latency": _percentiles(rtt_samples),
    }


def bench_rabbitmq(*, n_msgs: int, size_bytes: int, durability: str, producers: int = 1) -> dict[str, Any]:
    durable = durability != "non_durable"
    params = pika.URLParameters(RABBITMQ_URL)
    conn = pika.BlockingConnection(params)
    ch = conn.channel()
    qname = f"l1_rmq_{uuid.uuid4().hex[:8]}"
    ch.queue_declare(queue=qname, durable=durable, auto_delete=True)
    if durable:
        ch.confirm_delivery()
    props = pika.BasicProperties(delivery_mode=2 if durable else 1)
    payloads = [_make_payload(size_bytes, i) for i in range(n_msgs)]

    t0 = time.perf_counter()
    if producers == 1:
        for p in payloads:
            ch.basic_publish(exchange="", routing_key=qname, body=p, properties=props, mandatory=durable)
    else:
        chunk = max(1, n_msgs // producers)

        def _pub_slice(items: list[bytes]) -> None:
            c = pika.BlockingConnection(params)
            cch = c.channel()
            if durable:
                cch.confirm_delivery()
            for it in items:
                cch.basic_publish(exchange="", routing_key=qname, body=it, properties=props, mandatory=durable)
            c.close()

        slices = [payloads[i : i + chunk] for i in range(0, n_msgs, chunk)]
        with ThreadPoolExecutor(max_workers=producers) as ex:
            list(ex.map(_pub_slice, slices))
    pub_s = time.perf_counter() - t0

    t1 = time.perf_counter()
    consumed = 0
    while consumed < n_msgs:
        method, _, _ = ch.basic_get(queue=qname, auto_ack=False)
        if method is None:
            break
        ch.basic_ack(method.delivery_tag)
        consumed += 1
    cons_s = time.perf_counter() - t1

    rtt_samples: list[float] = []
    rtt_n = min(150, n_msgs)
    for i in range(rtt_n):
        ts = time.perf_counter()
        ch.basic_publish(exchange="", routing_key=qname, body=payloads[i], properties=props, mandatory=durable)
        method, _, _ = ch.basic_get(queue=qname, auto_ack=False)
        if method is not None:
            ch.basic_ack(method.delivery_tag)
        rtt_samples.append((time.perf_counter() - ts) * 1000.0)

    ch.queue_delete(queue=qname)
    conn.close()
    return {
        "broker": "rabbitmq_classic",
        "durability": durability,
        "n_msgs": n_msgs,
        "size_bytes": size_bytes,
        "producers": producers,
        "consumed": consumed,
        "publish_s": round(pub_s, 4),
        "publish_msg_per_s": round(n_msgs / max(pub_s, 1e-6), 1),
        "consume_s": round(cons_s, 4),
        "consume_msg_per_s": round(consumed / max(cons_s, 1e-6), 1),
        "rtt_latency": _percentiles(rtt_samples),
    }


async def _bench_nats_async(*, n_msgs: int, size_bytes: int, durability: str, producers: int = 1) -> dict[str, Any]:
    nc = await nats.connect(NATS_URL)
    js = nc.jetstream()
    tag = uuid.uuid4().hex[:8]
    stream = f"L1_JS_{tag}"
    subj = f"l1.{tag}.msg"
    payloads = [_make_payload(size_bytes, i) for i in range(n_msgs)]

    if durability == "core_non_durable":
        # Non-durable Core NATS reference only (clearly marked non-durable)
        received = 0
        done = asyncio.Event()

        async def _cb(msg):
            nonlocal received
            received += 1
            if received >= n_msgs:
                done.set()

        sub = await nc.subscribe(subj, cb=_cb)
        await nc.flush()
        t0 = time.perf_counter()
        for p in payloads:
            await nc.publish(subj, p)
        await nc.flush()
        pub_s = time.perf_counter() - t0
        try:
            await asyncio.wait_for(done.wait(), timeout=15.0)
        except asyncio.TimeoutError:
            pass
        cons_s = time.perf_counter() - t0
        await sub.unsubscribe()
        await nc.close()
        return {
            "broker": "nats_core_reference",
            "durability": "non_durable_core_reference_only",
            "n_msgs": n_msgs,
            "size_bytes": size_bytes,
            "producers": 1,
            "consumed": received,
            "publish_s": round(pub_s, 4),
            "publish_msg_per_s": round(n_msgs / max(pub_s, 1e-6), 1),
            "consume_s": round(cons_s, 4),
            "consume_msg_per_s": round(received / max(cons_s, 1e-6), 1),
            "rtt_latency": {"n": 0, "p50_ms": None, "p95_ms": None, "p99_ms": None, "iqr_ms": None},
        }

    storage = StorageType.MEMORY if durability == "non_durable" else StorageType.FILE
    await js.add_stream(
        StreamConfig(
            name=stream,
            subjects=[subj],
            storage=storage,
            retention=RetentionPolicy.WORK_QUEUE,
        )
    )
    psub = await js.pull_subscribe(
        subj,
        durable=f"c_{tag}",
        config=ConsumerConfig(ack_policy=AckPolicy.EXPLICIT, ack_wait=10.0),
    )

    t0 = time.perf_counter()
    if producers == 1:
        for p in payloads:
            await js.publish(subj, p)
    else:
        chunk = max(1, n_msgs // producers)

        async def _pub_slice(items: list[bytes]) -> None:
            for it in items:
                await js.publish(subj, it)

        slices = [payloads[i : i + chunk] for i in range(0, n_msgs, chunk)]
        await asyncio.gather(*[_pub_slice(sl) for sl in slices])
    pub_s = time.perf_counter() - t0

    t1 = time.perf_counter()
    consumed = 0
    while consumed < n_msgs:
        batch = min(64, n_msgs - consumed)
        msgs = await psub.fetch(batch=batch, timeout=2.0)
        for m in msgs:
            await m.ack()
        consumed += len(msgs)
        if not msgs:
            break
    cons_s = time.perf_counter() - t1

    rtt_samples: list[float] = []
    rtt_n = min(150, n_msgs)
    for i in range(rtt_n):
        ts = time.perf_counter()
        await js.publish(subj, payloads[i])
        msgs = await psub.fetch(batch=1, timeout=2.0)
        if msgs:
            await msgs[0].ack()
        rtt_samples.append((time.perf_counter() - ts) * 1000.0)

    await js.delete_stream(stream)
    await nc.close()
    return {
        "broker": "nats_jetstream",
        "durability": durability,
        "n_msgs": n_msgs,
        "size_bytes": size_bytes,
        "producers": producers,
        "consumed": consumed,
        "publish_s": round(pub_s, 4),
        "publish_msg_per_s": round(n_msgs / max(pub_s, 1e-6), 1),
        "consume_s": round(cons_s, 4),
        "consume_msg_per_s": round(consumed / max(cons_s, 1e-6), 1),
        "rtt_latency": _percentiles(rtt_samples),
    }


def bench_nats(*, n_msgs: int, size_bytes: int, durability: str, producers: int = 1) -> dict[str, Any]:
    return asyncio.run(_bench_nats_async(n_msgs=n_msgs, size_bytes=size_bytes, durability=durability, producers=producers))


def bench_postgres_queue(*, n_msgs: int, size_bytes: int, durability: str, producers: int = 1) -> dict[str, Any]:
    """PostgreSQL queue-table benchmark (explicitly tagged as relational ACID queue, not standalone broker)."""
    sync_commit = "off" if durability == "non_durable" else "on"
    payloads = [_make_payload(size_bytes, i).decode("ascii") for i in range(n_msgs)]

    with psycopg.connect(PG_DSN, autocommit=True) as conn:
        conn.execute("DROP TABLE IF EXISTS l1_pg_queue")
        conn.execute(
            """
            CREATE TABLE l1_pg_queue (
                id BIGSERIAL PRIMARY KEY,
                status TEXT NOT NULL DEFAULT 'todo',
                payload TEXT NOT NULL,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX idx_l1_pg_queue_todo ON l1_pg_queue (id) WHERE status = 'todo';
            """
        )
        wal_before = int(conn.execute("SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), '0/0')").fetchone()[0])

        t0 = time.perf_counter()
        if producers == 1:
            conn.execute(f"SET synchronous_commit = {sync_commit}")
            for p in payloads:
                conn.execute("INSERT INTO l1_pg_queue (payload) VALUES (%s)", (p,))
        else:
            chunk = max(1, n_msgs // producers)

            def _pub_slice(items: list[str]) -> None:
                with psycopg.connect(PG_DSN, autocommit=True) as c:
                    c.execute(f"SET synchronous_commit = {sync_commit}")
                    for it in items:
                        c.execute("INSERT INTO l1_pg_queue (payload) VALUES (%s)", (it,))

            slices = [payloads[i : i + chunk] for i in range(0, n_msgs, chunk)]
            with ThreadPoolExecutor(max_workers=producers) as ex:
                list(ex.map(_pub_slice, slices))
        pub_s = time.perf_counter() - t0

        conn.execute(f"SET synchronous_commit = {sync_commit}")
        t1 = time.perf_counter()
        consumed = 0
        while consumed < n_msgs:
            with conn.transaction():
                rows = conn.execute(
                    """
                    WITH picked AS (
                        SELECT id FROM l1_pg_queue
                        WHERE status = 'todo'
                        ORDER BY id
                        FOR UPDATE SKIP LOCKED
                        LIMIT 32
                    )
                    UPDATE l1_pg_queue q
                    SET status = 'done'
                    FROM picked
                    WHERE q.id = picked.id
                    RETURNING q.id
                    """
                ).fetchall()
                if not rows:
                    break
                consumed += len(rows)
        cons_s = time.perf_counter() - t1

        rtt_samples: list[float] = []
        rtt_n = min(150, n_msgs)
        for i in range(rtt_n):
            ts = time.perf_counter()
            conn.execute("INSERT INTO l1_pg_queue (payload) VALUES (%s)", (payloads[i],))
            with conn.transaction():
                conn.execute(
                    """
                    WITH picked AS (
                        SELECT id FROM l1_pg_queue WHERE status = 'todo' ORDER BY id FOR UPDATE SKIP LOCKED LIMIT 1
                    )
                    UPDATE l1_pg_queue q SET status = 'done' FROM picked WHERE q.id = picked.id
                    """
                )
            rtt_samples.append((time.perf_counter() - ts) * 1000.0)

        wal_after = int(conn.execute("SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), '0/0')").fetchone()[0])
        tbl_bytes = int(conn.execute("SELECT pg_total_relation_size('l1_pg_queue')").fetchone()[0])
        conn.execute("DROP TABLE IF EXISTS l1_pg_queue")

    return {
        "broker": "postgres_skip_locked_queue",
        "semantic_note": "Relational ACID table with FOR UPDATE SKIP LOCKED + WAL (not a dedicated standalone broker)",
        "durability": f"synchronous_commit={sync_commit}",
        "n_msgs": n_msgs,
        "size_bytes": size_bytes,
        "producers": producers,
        "consumed": consumed,
        "publish_s": round(pub_s, 4),
        "publish_msg_per_s": round(n_msgs / max(pub_s, 1e-6), 1),
        "consume_s": round(cons_s, 4),
        "consume_msg_per_s": round(consumed / max(cons_s, 1e-6), 1),
        "rtt_latency": _percentiles(rtt_samples),
        "wal_delta_bytes": wal_after - wal_before,
        "table_bytes_peak": tbl_bytes,
    }


def run_for_broker(broker_name: str, out_path: Path) -> dict[str, Any]:
    results: list[dict[str, Any]] = []
    if broker_name == "redis":
        # Durability comparison (1,000 x 1 KB)
        for dur in ("non_durable", "durable_aof_everysec", "strict_fsync"):
            n = 200 if dur == "strict_fsync" else 1000
            results.append(bench_redis_lists(n_msgs=n, size_bytes=1024, durability=dur))
            results.append(bench_redis_streams(n_msgs=n, size_bytes=1024, durability=dur))
        # Message size matrix (256B, 1KB, 10KB, 100KB) in durable mode
        for sz in (256, 1024, 10_240, 102_400):
            n = 500 if sz >= 102_400 else 1000
            results.append(bench_redis_lists(n_msgs=n, size_bytes=sz, durability="durable_aof_everysec"))
            results.append(bench_redis_streams(n_msgs=n, size_bytes=sz, durability="durable_aof_everysec"))
        # Scale & multi-producer matrix (100, 1000, 10000; 1/2/4 producers)
        for n in (100, 10_000):
            results.append(bench_redis_lists(n_msgs=n, size_bytes=1024, durability="durable_aof_everysec"))
            results.append(bench_redis_streams(n_msgs=n, size_bytes=1024, durability="durable_aof_everysec"))
        for prod in (2, 4):
            results.append(bench_redis_lists(n_msgs=2000, size_bytes=1024, durability="durable_aof_everysec", producers=prod))
            results.append(bench_redis_streams(n_msgs=2000, size_bytes=1024, durability="durable_aof_everysec", producers=prod))
        # 100k pipelined-free ceiling check (time-capped)
        results.append(bench_redis_lists(n_msgs=25_000, size_bytes=256, durability="durable_aof_everysec"))

    elif broker_name == "rabbitmq":
        for dur in ("non_durable", "durable_confirms"):
            results.append(bench_rabbitmq(n_msgs=1000, size_bytes=1024, durability=dur))
        for sz in (256, 1024, 10_240, 102_400):
            n = 300 if sz >= 102_400 else 1000
            results.append(bench_rabbitmq(n_msgs=n, size_bytes=sz, durability="durable_confirms"))
        for n in (100, 5_000):
            results.append(bench_rabbitmq(n_msgs=n, size_bytes=1024, durability="durable_confirms"))
        for prod in (2, 4):
            results.append(bench_rabbitmq(n_msgs=1000, size_bytes=1024, durability="durable_confirms", producers=prod))

    elif broker_name == "nats":
        for dur in ("core_non_durable", "non_durable", "durable_file_explicit_ack"):
            results.append(bench_nats(n_msgs=1000, size_bytes=1024, durability=dur))
        for sz in (256, 1024, 10_240, 102_400):
            n = 500 if sz >= 102_400 else 1000
            results.append(bench_nats(n_msgs=n, size_bytes=sz, durability="durable_file_explicit_ack"))
        for n in (100, 10_000):
            results.append(bench_nats(n_msgs=n, size_bytes=1024, durability="durable_file_explicit_ack"))
        for prod in (2, 4):
            results.append(bench_nats(n_msgs=2000, size_bytes=1024, durability="durable_file_explicit_ack", producers=prod))

    elif broker_name == "postgres":
        for dur in ("non_durable", "durable_sync_commit"):
            results.append(bench_postgres_queue(n_msgs=1000, size_bytes=1024, durability=dur))
        for sz in (256, 1024, 10_240, 102_400):
            n = 300 if sz >= 102_400 else 1000
            results.append(bench_postgres_queue(n_msgs=n, size_bytes=sz, durability="durable_sync_commit"))
        for n in (100, 5_000):
            results.append(bench_postgres_queue(n_msgs=n, size_bytes=1024, durability="durable_sync_commit"))
        for prod in (2, 4):
            results.append(bench_postgres_queue(n_msgs=1000, size_bytes=1024, durability="durable_sync_commit", producers=prod))
    else:
        raise ValueError(f"Unknown Level 1 broker: {broker_name}")

    payload = {"broker": broker_name, "cases": results}
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    print(f"[Level 1] {broker_name}: completed {len(results)} cases -> {out_path}")
    return payload


if __name__ == "__main__":
    brk = sys.argv[1]
    out = Path(sys.argv[2])
    run_for_broker(brk, out)
