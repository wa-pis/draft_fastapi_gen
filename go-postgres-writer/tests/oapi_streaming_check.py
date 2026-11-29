"""Validate streaming ingestion on the dedicated disposable oapi-codegen PG17 stack.

Set POSTGRES_PASSWORD, BENCHMARK_WRITER_PASSWORD and WRITER_API_TOKEN to URL-safe
credentials, build ovation-oapi-stream:go, then run setup/run/verify/down.
The default run sends four exactly 5 GiB bodies without writing fixture files.
Run self-test without Docker first. Assertions must remain enabled (no python -O).
"""

import argparse
import asyncio
import hashlib
import importlib
import itertools
import json
import os
import platform
import resource
import sys
from contextlib import suppress
from datetime import UTC, datetime
from pathlib import Path
from time import monotonic, time
from urllib.parse import urlsplit
from uuid import UUID, uuid4

import asyncpg
import httpx
from contract_check import ContractCheck, ResponseSchemas, expect

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
REPO = ROOT.parent
SHARED = REPO / "async-postgres-writer" / "benchmarks" / "http_ndjson_size"
sys.path.insert(0, str(SHARED))
stack = importlib.import_module("stack")
stack.PROJECT = "ovation-oapi-stream"
stack.VOLUME = "ovation-oapi-stream_pgdata"
stack.MARKER = {"org.ovation.benchmark.disposable": "oapi-stream"}
stack.COMPOSE = (
    "compose",
    "--project-name",
    stack.PROJECT,
    "--env-file",
    os.devnull,
    "-f",
    str(HERE / "oapi-compose.yaml"),
)
load = importlib.import_module("http_load")
MixedFixture = importlib.import_module("mixed_fixture").MixedFixture
MIB = 1024**2
GIB = 1024**3
BAD_TAIL = b'{"malformed":\n'
MEMORY_LIMIT = 256 * MIB
MEMORY_GROWTH_LIMIT = 128 * MIB
PROGRESS = """
SELECT json_build_object(
    'copy_backends', count(*),
    'tuples_processed', coalesce(sum(p.tuples_processed), 0),
    'bytes_processed', coalesce(sum(p.bytes_processed), 0))
FROM pg_stat_progress_copy p JOIN pg_stat_activity a USING (pid)
WHERE a.usename='benchmark_writer' AND a.application_name='oapi_stream_validation'
"""


async def sql(query):
    return await asyncio.to_thread(stack.psql, query)


async def settings(trigger):
    value = json.loads(await sql(load.POSTGRES))
    assert value["version"].startswith("17."), value
    assert value["wal_buffers_bytes"] == 64 * MIB and value["max_wal_size"] == "4GB", value
    assert value["role_connection_limit"] == 4 and value["role_superuser"] is False, value
    assert value["logged_tables"] and value["trigger_state"] == ("A" if trigger == "on" else "D")
    assert all(value[key] == "on" for key in ("fsync", "full_page_writes", "synchronous_commit"))
    return value


async def reset(trigger):
    # TRUNCATE is restricted to the marked, isolated stack, never an arbitrary DSN.
    await asyncio.to_thread(stack.inspect_project, "postgres", "writer")
    mode = "ENABLE ALWAYS" if trigger == "on" else "DISABLE"
    await sql(
        "TRUNCATE stream_writer.rows, stream_writer.uploads;\n"
        f"ALTER TABLE stream_writer.rows {mode} TRIGGER rows_set_ndjson_bytes;\nCHECKPOINT;"
    )
    return await settings(trigger)


async def absent(upload_id):
    value = await sql(
        "SELECT concat((SELECT count(*) FROM stream_writer.uploads "
        f"WHERE upload_id='{upload_id}'), '/', (SELECT count(*) FROM stream_writer.rows "
        f"WHERE upload_id='{upload_id}'));"
    )
    assert value == "0/0", ("Uncommitted or rolled-back rows became visible", value)


async def read_body(reader, head):
    lines = head.decode("iso-8859-1").split("\r\n")
    status = int(lines[0].split()[1])
    headers = {
        key.lower(): value.strip()
        for key, value in (line.split(":", 1) for line in lines[1:] if ":" in line)
    }
    if "content-length" in headers:
        size = int(headers["content-length"])
        assert 0 <= size <= MIB, "Unexpectedly large JSON receipt"
        body = await reader.readexactly(size)
    else:
        assert headers.get("transfer-encoding", "").lower() == "chunked", headers
        body = bytearray()
        while True:
            size = int((await reader.readuntil(b"\r\n")).split(b";", 1)[0].strip(), 16)
            if not size:
                while await reader.readuntil(b"\r\n") != b"\r\n":
                    pass
                break
            assert 0 < size <= MIB and len(body) + size <= MIB
            body.extend(await reader.readexactly(size))
            assert await reader.readexactly(2) == b"\r\n"
        body = bytes(body)
    return status, headers, body


async def snapshot(samples, sent, phase):
    value = await load.snapshot()
    value.update(sent_bytes=sent, phase=phase, at_monotonic=monotonic())
    assert value["api"]["rss_bytes"] < MEMORY_LIMIT, ("API RSS exceeds 256 MiB", value["api"])
    assert value["postgres"]["app_connections"] <= 4, value["postgres"]
    assert min(value["host_free_bytes"], value["postgres"]["free_bytes"]) >= 10 * GIB
    samples.append(value)
    return value


async def monitor(stop, samples, sent):
    while not stop.is_set():
        await snapshot(samples, sent[0], "sampled")
        with suppress(TimeoutError):
            await asyncio.wait_for(stop.wait(), 0.2)


async def held_copy(client, upload_id, response_task, sent, samples, phase):
    deadline = monotonic() + 10
    while True:
        assert not response_task.done(), "Server responded before request EOF"
        progress = json.loads(await sql(PROGRESS))
        if progress["copy_backends"] == 1 and progress["tuples_processed"] > 0:
            break
        assert monotonic() < deadline, ("COPY did not process rows before request EOF", progress)
        await asyncio.sleep(0.05)
    await absent(upload_id)
    target = f"/v1/uploads/{upload_id}"
    expect(await client.get(target), 404, "held upload is not committed")
    conflict = expect(
        await client.put(target, content=b"{}\n"), 409, "same UUID is locked during COPY"
    )
    assert conflict.json()["error"] == "upload_in_progress"
    sample = await snapshot(samples, sent[0], phase)
    await asyncio.sleep(0.1)
    assert not response_task.done(), "Success or error headers arrived before request EOF"
    return {
        "sent_bytes_before_eof": sent[0],
        "copy_progress": progress,
        "visible_receipts_and_rows": "0/0",
        "receipt_status": 404,
        "same_uuid_status": 409,
        "response_headers_received": False,
        "api_rss_bytes": sample["api"]["rss_bytes"],
    }


async def raw_upload(client, schemas, upload_id, fixture, invalid, total_bytes, samples, sent):
    parsed = urlsplit(str(client.base_url))
    assert parsed.scheme == "http" and parsed.hostname == "127.0.0.1"
    target = f"/v1/uploads/{upload_id}"
    reader, writer = await asyncio.open_connection(parsed.hostname, parsed.port)
    response_task = None
    digest = hashlib.sha256()
    gates = {}
    try:
        writer.write(
            (
                f"PUT {target} HTTP/1.1\r\nHost: {parsed.netloc}\r\n"
                f"Authorization: Bearer {os.environ['WRITER_API_TOKEN']}\r\n"
                "Content-Type: application/x-ndjson\r\nTransfer-Encoding: chunked\r\n"
                "Connection: close\r\n\r\n"
            ).encode("ascii")
        )
        await writer.drain()
        response_task = asyncio.create_task(reader.readuntil(b"\r\n\r\n"))
        chunks = itertools.chain(fixture.chunks(), (BAD_TAIL,) if invalid else ())
        for chunk in chunks:
            writer.write(f"{len(chunk):x}\r\n".encode("ascii"))
            writer.write(chunk)
            writer.write(b"\r\n")
            async with asyncio.timeout(30):
                await writer.drain()
            digest.update(chunk)
            sent[0] += len(chunk)
            if not (invalid and sent[0] == total_bytes):
                assert not response_task.done(), "Server responded before request EOF"
            for phase, threshold in (
                ("early_held", min(16 * MIB, total_bytes // 8)),
                ("late_held", total_bytes * 9 // 10),
            ):
                if phase not in gates and sent[0] >= threshold:
                    gates[phase] = await held_copy(
                        client, upload_id, response_task, sent, samples, phase
                    )
        assert sent[0] == total_bytes
        eof_sent = False
        if not (invalid and response_task.done()):
            try:
                writer.write(b"0\r\n\r\n")
                await writer.drain()
                eof_sent = True
            except (BrokenPipeError, ConnectionResetError):
                if not invalid:
                    raise
        async with asyncio.timeout(60):
            head = await response_task
            status, headers, body = await read_body(reader, head)
        response = httpx.Response(
            status,
            headers=headers,
            content=body,
            request=httpx.Request("PUT", str(client.base_url).rstrip("/") + target),
        )
        await schemas(response)
        expect(response, 400 if invalid else 201, "large streamed body")
        if invalid:
            assert response.json()["error"] == "invalid_stream", response.text
        else:
            expected = fixture.expected()
            receipt = response.json()
            assert receipt["row_count"] == expected["rows"]
            assert receipt["sha256"] == expected["sha256"] == digest.hexdigest()
            assert receipt["byte_count"] == total_bytes and receipt["reused"] is False
        return response.json(), gates, digest.hexdigest(), eof_sent
    finally:
        writer.close()
        with suppress(BrokenPipeError, ConnectionResetError):
            await writer.wait_closed()
        if response_task is not None:
            if not response_task.done():
                response_task.cancel()
            await asyncio.gather(response_task, return_exceptions=True)


async def verify_data(upload_id, receipt, expected, trigger):
    query = "SET enable_presorted_aggregate = off;\n" + load.VERIFY.format(upload_id=upload_id)
    row = json.loads((await sql(query)).splitlines()[-1])
    assert row["receipt"] == {
        key: value for key, value in receipt.items() if key not in ("committed_at", "reused")
    }
    assert row["min_row"] == 1 and row["max_row"] == row["rows"] == expected["rows"]
    assert row["payload_signature"] == expected["payload_signature"]
    assert row["invalid_sizes"] == 0
    assert row["present_sizes"] == (expected["rows"] if trigger == "on" else 0)
    assert row["total_sizes"] == (expected["export_bytes"] if trigger == "on" else None)
    return row


async def restart_postgres():
    await asyncio.to_thread(stack.inspect_project, "postgres", "writer")
    since = datetime.now(UTC).isoformat()
    await asyncio.to_thread(stack.compose, "kill", "--signal", "SIGKILL", "postgres")
    await asyncio.to_thread(
        stack.compose,
        "up",
        "-d",
        "--wait",
        "--no-deps",
        "postgres",
        timeout=120,
    )
    await asyncio.to_thread(stack.wait_ready)
    logs = await asyncio.to_thread(
        stack.compose, "logs", "--no-color", "--since", since, "postgres"
    )
    interrupted = (
        "database system was interrupted" in logs
        or "database system was not properly shut down" in logs
    )
    redo = "redo starts at" in logs
    assert interrupted and redo, "PostgreSQL logs did not confirm crash recovery"
    return {
        "type": "SIGKILL of the dedicated PostgreSQL container after HTTP 201",
        "interrupted_database_log_seen": interrupted,
        "wal_redo_log_seen": redo,
        "api_readiness_recovered": True,
    }


async def small_contract(client, schemas):
    validated_before = schemas.checked_json_responses
    address = await asyncio.to_thread(stack.compose, "port", "postgres", "5432")
    host, port = address.rsplit(":", 1)
    assert host == "127.0.0.1" and port.isdigit()
    database = await asyncpg.connect(
        host=host,
        port=int(port),
        user="writer",
        password=os.environ["POSTGRES_PASSWORD"],
        database="stream_writer",
        command_timeout=30,
    )
    check = ContractCheck(
        client, str(client.base_url).rstrip("/"), os.environ["WRITER_API_TOKEN"], schemas, database
    )
    try:
        for test in (
            check.health_and_openapi,
            check.uuid_representations,
            check.headers,
            check.readback_and_replay,
            check.large_page_and_wire_stream,
            check.invalid_streams_and_retry,
            check.in_progress,
            check.disconnect,
        ):
            await test()
        return {
            "cases": check.cases,
            "case_groups": len(check.cases),
            "json_schema_validated_responses": schemas.checked_json_responses - validated_before,
            "observations": check.observations,
        }
    finally:
        await check.cleanup()
        await database.close()


async def large_case(client, schemas, size, trigger, invalid):
    current_settings = await reset(trigger)
    fixture = MixedFixture(size - (len(BAD_TAIL) if invalid else 0))
    expected = fixture.expected() | {
        "payload_signature": fixture.expected_payload_signature(),
        "export_bytes": fixture.expected_export_bytes(),
    }
    upload_id = uuid4()
    samples, sent = [], [0]
    before = await snapshot(samples, 0, "before")
    assert min(before["host_free_bytes"], before["postgres"]["free_bytes"]) >= size + 12 * GIB
    counters_before = json.loads(await sql(load.COUNTERS))
    cpu_before = os.times()
    wall_start, started = time(), monotonic()
    stop = asyncio.Event()
    async with asyncio.TaskGroup() as group:
        group.create_task(monitor(stop, samples, sent))
        try:
            receipt, gates, digest, eof_sent = await raw_upload(
                client, schemas, upload_id, fixture, invalid, size, samples, sent
            )
        finally:
            stop.set()
    elapsed, wall_seconds = monotonic() - started, time() - wall_start
    cpu_after = os.times()
    after = await snapshot(samples, sent[0], "after")
    assert abs(wall_seconds - elapsed) < 1, "Clock drift or host suspension during upload"
    assert gates.keys() == {"early_held", "late_held"}
    growth = gates["late_held"]["api_rss_bytes"] - gates["early_held"]["api_rss_bytes"]
    assert growth <= MEMORY_GROWTH_LIMIT, ("RSS grew by more than 128 MiB", growth)
    counters_after = json.loads(await sql(load.COUNTERS))
    result = {
        "kind": "near_limit_invalid_tail" if invalid else "valid",
        "trigger": trigger,
        "upload_id": str(upload_id),
        "settings": current_settings,
        "input_bytes": sent[0],
        "input_sha256": digest,
        "request_eof_sent": eof_sent,
        "valid_prefix": expected,
        "response_status": 400 if invalid else 201,
        "response": receipt,
        "held_before_eof": gates,
        "seconds_including_held_validation": elapsed,
        "validation_mib_per_second": size / MIB / elapsed,
        "measurement_clock_check": {"wall_seconds": wall_seconds, "monotonic_seconds": elapsed},
        "cpu_seconds": {
            service: (after[service]["cpu_usec"] - before[service]["cpu_usec"]) / 1_000_000
            for service in ("api", "postgres")
        }
        | {"client": cpu_after.user + cpu_after.system - cpu_before.user - cpu_before.system},
        "memory": {
            "api_peak_sampled_rss_bytes": max(s["api"]["rss_bytes"] for s in samples),
            "api_late_minus_early_rss_bytes": growth,
            "rss_limit_bytes": MEMORY_LIMIT,
            "growth_limit_bytes": MEMORY_GROWTH_LIMIT,
            "client_peak_rss_bytes": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
            * (1024 if platform.system() == "Linux" else 1),
        },
        "max_app_connections": max(s["postgres"]["app_connections"] for s in samples),
        "resource_samples": samples,
        "wal_checkpoints": {
            key: counters_after[key] - counters_before[key] for key in counters_before
        },
    }
    target = f"/v1/uploads/{upload_id}"
    if invalid:
        await absent(upload_id)
        expect(await client.get(target), 404, "large malformed tail rolled back receipt")
        retry = expect(
            await client.put(target, content=b'{"retry":true}\n'), 201, "same UUID retry"
        )
        assert retry.json()["reused"] is False and retry.json()["row_count"] == 1
        replay = expect(
            await client.put(target, content=b'{"retry":true}\n'), 200, "same UUID replay"
        )
        assert replay.json() == retry.json() | {"reused": True}
        conflict = expect(
            await client.put(target, content=b'{"different":true}\n'), 409, "changed replay"
        )
        assert conflict.json()["error"] == "upload_conflict"
        result["rollback_and_retry"] = {
            "committed_rows_after_failure": 0,
            "receipt_after_failure": 404,
            "retry": 201,
            "replay": 200,
            "conflict": 409,
        }
    else:
        result["verification_before_restart"] = await verify_data(
            upload_id, receipt, expected, trigger
        )
        assert expect(await client.get(target), 200, "committed receipt").json() == receipt
        result["postgres_crash_recovery"] = await restart_postgres()
        assert await settings(trigger) == current_settings
        result["verification_after_postgres_restart"] = await verify_data(
            upload_id, receipt, expected, trigger
        )
        assert expect(await client.get(target), 200, "receipt survived restart").json() == receipt
        result["data_retained_for_verify"] = True
    return result


def sources():
    files = list(ROOT.rglob("*.go")) + list(ROOT.glob("*.yaml"))
    files += [
        ROOT / name for name in ("go.mod", "go.sum", "Dockerfile", "schema.sql", "openapi.json")
    ]
    files += [
        HERE / name
        for name in (
            "oapi_streaming_check.py",
            "oapi-compose.yaml",
            "contract_check.py",
            "requirements.txt",
        )
    ]
    files += [SHARED / name for name in ("http_load.py", "mixed_fixture.py", "stack.py")]
    return {
        str(p.relative_to(REPO)): hashlib.sha256(p.read_bytes()).hexdigest()
        for p in files
        if p.is_file()
    }


async def run(args):
    assert not args.output.exists(), "Use a new output path to preserve validation evidence"
    await asyncio.to_thread(stack.inspect_project, "postgres", "writer")
    image_ids = await asyncio.to_thread(stack.compose, "ps", "-q", "postgres", "writer")
    containers = json.loads(
        await asyncio.to_thread(stack.docker, "container", "inspect", *image_ids.split())
    )
    images = {
        c["Config"]["Labels"]["com.docker.compose.service"]: {
            "image_id": c["Image"],
            "image": c["Config"]["Image"],
        }
        for c in containers
    }
    assert images["writer"]["image"] == "ovation-oapi-stream:go", images
    initial_sources = sources()
    url = await asyncio.to_thread(stack.api_url)
    schemas = ResponseSchemas(json.loads((ROOT / "openapi.json").read_text()), url)
    headers = {
        "Authorization": f"Bearer {os.environ['WRITER_API_TOKEN']}",
        "Content-Type": "application/x-ndjson",
    }
    results = []
    started = monotonic()
    async with httpx.AsyncClient(
        base_url=url,
        timeout=60,
        trust_env=False,
        event_hooks={"response": [schemas]},
    ) as client:
        assert expect(await client.get("/openapi.json"), 200, "OpenAPI").json() == schemas.document
        contract = await small_contract(client, schemas)
        client.headers.update(headers)
        for trigger in ("off", "on"):
            for invalid in (True, False):
                for old in results:
                    old["data_retained_for_verify"] = False
                print(
                    f"Validating trigger={trigger} invalid_tail={invalid} bytes={args.size_bytes}",
                    flush=True,
                )
                result = await large_case(client, schemas, args.size_bytes, trigger, invalid)
                results.append(result)
                print(
                    f"PASS {result['kind']} trigger={trigger}: {result['seconds_including_held_validation']:.2f}s",
                    flush=True,
                )
    assert sources() == initial_sources, "Source files changed during validation"
    assert len(results) == 4 and sum(r["input_bytes"] for r in results) == 4 * args.size_bytes
    runtime = {
        "client_python": platform.python_version(),
        "client_platform": platform.platform(),
        "docker": json.loads(
            await asyncio.to_thread(stack.docker, "info", "--format", "{{json .}}")
        ),
    }
    # Docker info has no credentials, but keep only the VM/resource fields used here.
    runtime["docker"] = {
        key: runtime["docker"].get(key)
        for key in (
            "Architecture",
            "NCPU",
            "MemTotal",
            "OperatingSystem",
            "KernelVersion",
            "Driver",
            "CgroupVersion",
        )
    }
    report = {
        "passed": True,
        "validation_date_utc": datetime.now(UTC).isoformat(),
        "input_bytes_per_case": args.size_bytes,
        "exact_5gib_per_case": args.size_bytes == 5 * GIB,
        "total_large_input_bytes": 4 * args.size_bytes,
        "large_cases": results,
        "contract": contract,
        "json_schema_validated_responses": schemas.checked_json_responses,
        "images": images,
        "source_sha256": initial_sources,
        "runtime": runtime,
        "total_seconds": monotonic() - started,
        "limitations": [
            "Validation timings include deliberate held-body checks and are not a throughput benchmark.",
            "RSS is sampled; short peaks between samples can be missed. COPY-before-EOF and no-early-response checks are deterministic.",
            "RSS growth threshold is a pragmatic bounded-memory regression check, not a proof of a universal memory bound.",
            "SIGKILL exercises PostgreSQL crash recovery after commit; host power loss and disk/controller failure are outside this check.",
            "Only the last successful upload is retained for the verify command; the dedicated tables are truncated between cases.",
        ],
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2) + "\n")
    print(f"PASS all four large cases; report={args.output}", flush=True)


async def verify(path):
    report = json.loads(path.read_text())
    assert report["passed"] and report["source_sha256"] == sources()
    await asyncio.to_thread(stack.inspect_project, "postgres", "writer")
    retained = [r for r in report["large_cases"] if r.get("data_retained_for_verify")]
    assert len(retained) == 1
    for result in retained:
        assert await settings(result["trigger"]) == result["settings"]
        await verify_data(
            UUID(result["upload_id"]), result["response"], result["valid_prefix"], result["trigger"]
        )
    print("PASS retained upload matches report", flush=True)


async def self_test():
    for size in (32 * MIB, 32 * MIB - len(BAD_TAIL)):
        fixture = MixedFixture(size)
        digest, count = hashlib.sha256(), 0
        for chunk in fixture.chunks():
            assert len(chunk) <= MIB
            digest.update(chunk)
            count += len(chunk)
        assert count == size and digest.hexdigest() == fixture.expected()["sha256"]
    for wire in (
        b"HTTP/1.1 201 Created\r\nContent-Length: 2\r\n\r\n{}",
        b"HTTP/1.1 201 Created\r\nTransfer-Encoding: chunked\r\n\r\n1\r\n{\r\n1\r\n}\r\n0\r\n\r\n",
    ):
        reader = asyncio.StreamReader()
        reader.feed_data(wire)
        reader.feed_eof()
        head = await reader.readuntil(b"\r\n\r\n")
        status, _, body = await read_body(reader, head)
        assert status == 201 and body == b"{}"
    print("PASS streaming fixture exact sizes/digests and HTTP response framing", flush=True)


def main():
    if not __debug__:
        raise SystemExit("Run without -O: validation assertions must be enabled")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("setup", "run", "verify", "down", "self-test"))
    parser.add_argument("--size-bytes", type=int, default=5 * GIB)
    parser.add_argument(
        "--output", type=Path, default=HERE / "results/2026-11-29-oapi-pg17-streaming.json"
    )
    args = parser.parse_args()
    if not 32 * MIB <= args.size_bytes <= 5 * GIB:
        parser.error("--size-bytes must be between 32 MiB and 5 GiB")
    if args.command == "setup":
        stack.setup()
    elif args.command == "down":
        stack.inspect_project()
        stack.compose("down", "--volumes")
    elif args.command == "run":
        asyncio.run(run(args))
    elif args.command == "verify":
        asyncio.run(verify(args.output))
    else:
        asyncio.run(self_test())


if __name__ == "__main__":
    main()
