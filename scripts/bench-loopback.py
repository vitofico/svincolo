#!/usr/bin/env python3
"""Measure a release gateway and an in-process mock on plain HTTP loopback.

Run cargo build --release --offline --locked then python3 scripts/bench-loopback.py.
Each row reports one run. Cold opens one TCP connection per request. Reused
connections are warmed before timing. Times include client IO and scheduling,
from request start until the first response byte and the complete response.
"""
import argparse
import asyncio
from collections import Counter
from contextlib import asynccontextmanager
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import shutil
import subprocess
import sys
import tempfile
from time import perf_counter_ns, time

HOST = "127.0.0.1"
PATHS = {
    "chat": "chat/completions", "managed": "chat/completions", "responses": "responses",
    "messages": "messages", "images": "images/generations", "embeddings": "embeddings",
    "transcriptions": "audio/transcriptions",
}
ANSWER = (b'{"id":"local","created":1,"model":"chat","choices":[{"message":{"role":"assistant",'
          b'"content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":5,"completion_tokens":2}}')
HEAD = b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: "
REPLY = HEAD + str(len(ANSWER)).encode() + b"\r\n\r\n" + ANSWER


def config(port, queue):
    policy = "max_concurrent=4\nqueue_limit=64" if queue else ""
    contents = f"""version=1
[server]
listen="127.0.0.1:0"
drain_delay_s=0
grace_s=1
[[caller]]
name="probe"
key_file="caller"
routes=["*"]
[[upstream]]
name="mock"
kind="openai"
base_url="http://{HOST}:{port}/v1"
key_file="provider"
{policy}
[[upstream]]
name="other"
kind="anthropic"
base_url="http://{HOST}:{port}/v1"
key_file="provider"
"""
    for surface in PATHS:
        upstream = "other" if surface == "messages" else "mock"
        field = 'chat = "managed"' if surface == "managed" else f'{surface} = "raw"'
        contents += f"""
[[route]]
name="{surface}"
locality="local"
upstream="{upstream}"
surfaces={{ {field} }}
"""
    return contents


def replace(root, name, data):
    new = root / "next.json"
    new.write_text(json.dumps(data))
    new.replace(root / name)


def ledger(root, limit, age=0, large=False):
    now = int(time())
    period = dict(start=now-3600, end=now+3600, app={"probe": 1}, provider={})
    ids = [f"00000000-0000-0000-0000-{i:012}" for i in range(2048)] if large else []
    replace(root, "usage.json", dict(recorded_at=now-age, periods={"day": period}, priced_request_ids=ids))
    app = {"probe": dict(period="day", hard=limit)} if limit else {}
    replace(root, "limits.json", dict(app=app, provider={}))


@asynccontextmanager
async def gateway(binary, root, port, mode):
    (root / "caller").write_text("local-only")
    (root / "provider").write_text("fixture")
    settings = root / "config.toml"
    settings.write_text(config(port, mode == "queue"))
    env = {}
    if mode in ("limits", "hard", "hard_large"):
        env["SVINCOLO_SPEND_DIR"] = str(root)
        ledger(root, 100 if mode.startswith("hard") else None, large=mode == "hard_large")
    with (root / "stderr.log").open("wb") as errors:
        proc = await asyncio.create_subprocess_exec(
            str(binary), "serve", "--config", str(settings), env=env,
            stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
        )
        assert proc.stderr is not None
        try:
            async with asyncio.timeout(10):
                while line := await proc.stderr.readline():
                    errors.write(line)
                    if b"listening on 127.0.0.1:" in line:
                        port = int(line.rsplit(b":", 1)[1])
                        break
                else:
                    errors.flush()
                    raise RuntimeError((root / "stderr.log").read_text())
            yield port
        finally:
            if proc.returncode is None:
                proc.terminate()
            await asyncio.wait_for(proc.communicate(), 10)


def payload(surface, port):
    content_type = "application/json"
    body = json.dumps(dict(model=surface, messages=[dict(role="user", content="ok")])).encode()
    if surface == "transcriptions":
        content_type = "multipart/form-data; boundary=clip"
        body = (b'--clip\r\nContent-Disposition: form-data; name="model"\r\n\r\ntranscriptions\r\n'
                b'--clip\r\nContent-Disposition: form-data; name="file"; filename="clip"\r\n\r\naudio\r\n--clip--\r\n')
    return (f"POST /v1/{PATHS[surface]} HTTP/1.1\r\nHost: {HOST}:{port}\r\n"
            f"Authorization: Bearer local-only\r\nContent-Type: {content_type}\r\n"
            f"Content-Length: {len(body)}\r\n\r\n").encode() + body


async def consume(reader):
    fields = {}
    while (line := await reader.readuntil(b"\r\n")) != b"\r\n":
        key, value = line.split(b":", 1)
        fields[key.lower()] = value.strip()
    if fields.get(b"transfer-encoding") == b"chunked":
        while size := int(await reader.readuntil(b"\r\n"), 16):
            await reader.readexactly(size + 2)
        await reader.readexactly(2)
    else:
        await reader.readexactly(int(fields[b"content-length"]))


class Mock:
    queued = False
    calls = 0

    async def serve(self, reader, writer):
        try:
            while await reader.readline():
                await consume(reader)
                self.calls += 1
                if self.queued:
                    await asyncio.sleep(.001)
                writer.write(REPLY)
                await writer.drain()
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            writer.close()


async def exchange(reader, writer, message):
    writer.write(message)
    await writer.drain()
    await reader.readexactly(1)
    first = perf_counter_ns()
    status = int((await reader.readline()).split()[1])
    await consume(reader)
    return status, first


async def verify_cap(root, port, mock):
    reader, writer = await asyncio.open_connection(HOST, port)
    calls = mock.calls
    try:
        for i, (limit, age, expect) in enumerate([(100, 0, 200), (1, 0, 402), (100, 121, 503), (100, 0, 200)]):
            ledger(root, limit, age)
            status, _ = await exchange(reader, writer, payload("chat", port))
            if status != expect or mock.calls != calls + (2 if i == 3 else 1):
                raise RuntimeError(f"cap replacement expected {expect}, received {status} with {mock.calls-calls} dispatches")
    finally:
        writer.close()
        await writer.wait_closed()


def percentiles(values):
    samples = sorted(values)
    return {f"p{p}": round(samples[math.ceil(p * len(samples) / 100)-1] / 1e6, 5)
            for p in (50, 95, 99)} if samples else {}


async def measure(port, surface, clients, cold, count):
    first, complete = [], []
    codes = Counter()
    message = payload(surface, port)
    ready = asyncio.Barrier(clients + 1)
    go = asyncio.Event()

    async def worker(index):
        pipe = None
        try:
            if not cold:
                pipe = await asyncio.open_connection(HOST, port)
                status, _ = await exchange(*pipe, message)
                if status != 200:
                    raise RuntimeError(f"warmup returned {status} for {surface}")
            await ready.wait()
            await go.wait()
            for _ in range(index, count, clients):
                start = perf_counter_ns()
                try:
                    if pipe is None:
                        pipe = await asyncio.open_connection(HOST, port)
                    status, received = await exchange(*pipe, message)
                    end = perf_counter_ns()
                    codes[str(status)] += 1
                    if status == 200:
                        first.append(received - start)
                        complete.append(end - start)
                except (OSError, asyncio.IncompleteReadError) as error:
                    codes[type(error).__name__] += 1
                    if pipe:
                        pipe[1].close()
                        pipe = None
                if cold and pipe:
                    pipe[1].close()
                    await pipe[1].wait_closed()
                    pipe = None
        finally:
            if pipe:
                pipe[1].close()

    async with asyncio.TaskGroup() as group:
        for n in range(clients):
            group.create_task(worker(n))
        await ready.wait()
        started = perf_counter_ns()
        go.set()
    wall = (perf_counter_ns() - started) / 1e9
    return dict(clients=clients, connection="cold" if cold else "reused", surface=surface,
                ttfb_ms=percentiles(first), complete_ms=percentiles(complete), samples=count,
                errors=count - len(first), status=codes, ok_per_second=round(len(first) / wall, 2))


async def benchmark(args, root):
    rows = []
    mock = Mock()
    async with await asyncio.start_server(mock.serve, HOST, 0) as server:
        direct = server.sockets[0].getsockname()[1]
        for mode in ("disabled", "limits", "hard", "hard_large", "queue"):
            mock.queued = mode == "queue"
            async with gateway(args.binary.resolve(), root, direct, mode) as port:
                workloads = []
                if mode == "disabled":
                    for target in (direct, port):
                        workloads.extend((target, f, 1, False) for f in PATHS)
                        workloads.append((target, "chat", 1, True))
                elif mode != "queue":
                    workloads.append((port, "chat", 1, False))
                workloads.append((port, "chat", 32, False))
                if mode == "hard":
                    await asyncio.wait_for(verify_cap(root, port, mock), 10)
                for target, surface, clients, cold in workloads:
                    for run in range(1, args.runs + 1):
                        if mode.startswith("hard"):
                            ledger(root, 100, large=mode == "hard_large")
                        row = await asyncio.wait_for(measure(target, surface, clients, cold, args.samples), 60)
                        row.update(mode="direct" if target == direct else mode, run=run)
                        rows.append(row)
                        print(row["mode"], surface, clients, row["connection"], run, row["errors"], file=sys.stderr)
    return rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=Path("target/release/svincolo"))
    parser.add_argument("--samples", type=int, default=1000)
    parser.add_argument("--runs", type=int, default=5)
    args = parser.parse_args()
    if args.samples < 32 or args.runs < 1:
        parser.error("use at least 32 samples and one run")
    cpu = platform.processor()
    if sys.platform == "darwin":
        cpu = subprocess.check_output(["sysctl", "-n", "machdep.cpu.brand_string"], text=True).strip()
    meta = dict(cpu=cpu, logical_cpus=os.cpu_count(), os=platform.platform(), python=platform.python_version(),
                sha256=hashlib.sha256(args.binary.read_bytes()).hexdigest(),
                rustc=subprocess.check_output(["rustc", "-V"], text=True).strip() if shutil.which("rustc") else None,
                default_build="cargo build --release --offline --locked, LTO, codegen-units=1, strip=true",
                mock="Same small JSON for every surface. Queue only adds 1ms with four upstream slots.",
                transport="HTTP/1.1 loopback, one warmup per reused client, client and mock share an asyncio loop",
                ledger="hard_large includes 2048 priced request IDs, hard has none. One app, one period.",
                cap_checks="200 then atomic hard replacement 402 then stale 503 and restored 200, two dispatches")
    with tempfile.TemporaryDirectory() as tmp:
        rows = asyncio.run(benchmark(args, Path(tmp)))
    print(json.dumps(dict(metadata=meta, runs=rows), indent=2))
    if any(row["errors"] for row in rows):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
