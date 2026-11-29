"""Run both servers through the same existing HTTP benchmark and integrity checks."""

import argparse
import asyncio
import hashlib
import importlib
import json
import os
import sys
from pathlib import Path
from time import monotonic, time

DIR = Path(__file__).resolve().parent
SHARED = DIR.parents[1] / "async-postgres-writer" / "benchmarks" / "http_ndjson_size"
sys.path.insert(0, str(SHARED))
stack = importlib.import_module("stack")
stack.PROJECT = "ovation-go-python-http"
stack.VOLUME = f"{stack.PROJECT}_pgdata"
stack.MARKER = {"org.ovation.benchmark.disposable": "go-python-http"}
stack.COMPOSE = (
    "compose",
    "--project-name",
    stack.PROJECT,
    "--env-file",
    os.devnull,
    "-f",
    str(DIR / "compose.yaml"),
)


def source_hashes():
    root = DIR.parent
    files = list(root.glob("*.go")) + [
        root / "go.mod",
        root / "go.sum",
        root / "Dockerfile",
        DIR / "compose.yaml",
        DIR / "compare.py",
        root / "schema.sql",
        root / "openapi.json",
    ]
    files.extend((DIR.parents[1] / "async-postgres-writer" / "src").rglob("*.py"))
    files.extend(SHARED / name for name in ("http_load.py", "mixed_fixture.py", "stack.py"))
    return {
        str(f.relative_to(DIR.parents[1])): hashlib.sha256(f.read_bytes()).hexdigest()
        for f in files
        if f.exists()
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("setup", "run", "rollback", "down", "url"))
    parser.add_argument("--server", choices=("python", "go"), default="python")
    parser.add_argument("--streams", type=int, choices=(2, 4), default=2)
    parser.add_argument("--trigger", choices=("on", "off"), default="on")
    parser.add_argument("--size-bytes", type=int, default=5 * 1024**3)
    parser.add_argument("--require-overlap", action="store_true")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    os.environ["BENCH_SERVER"] = args.server
    if args.command == "setup":
        stack.setup()
        return
    if args.command == "down":
        stack.inspect_project()
        stack.compose("down", "--volumes")
        return
    stack.inspect_project("postgres", "writer")
    if args.command == "url":
        print(stack.api_url())
        return
    if args.output is None:
        parser.error("--output is required for run/rollback")
    if args.output.exists():
        parser.error("--output already exists; use a fresh path to keep measured evidence")
    stack.compose("stop", "writer")
    stack.compose("up", "-d", "--no-deps", "--force-recreate", "writer")
    stack.inspect_project("postgres", "writer")
    stack.wait_ready()
    settings = json.loads(stack.psql(importlib.import_module("http_load").POSTGRES))
    if settings["max_wal_size"] != "4GB":
        raise RuntimeError("Comparison requires the same max_wal_size=4GB as Python baseline")
    sources = source_hashes()
    server_ids = stack.compose("ps", "-q", "postgres", "writer").split()
    images = json.loads(stack.docker("container", "inspect", *server_ids))
    runtime = {
        c["Config"]["Labels"]["com.docker.compose.service"]: {
            "image_id": c["Image"],
            "image": c["Config"]["Image"],
        }
        for c in images
    }
    expected_image = f"ovation-go-python-http:{args.server}"
    if runtime["writer"]["image"] != expected_image:
        raise RuntimeError("Active writer image does not match requested implementation")
    if args.command == "rollback":
        rollback = importlib.import_module("check_rollback")
        asyncio.run(rollback.check(args.output))
        return
    runner = importlib.import_module("http_load")
    sys.argv = [
        "http_load.py",
        "--streams",
        str(args.streams),
        "--trigger",
        args.trigger,
        "--size-bytes",
        str(args.size_bytes),
        "--output",
        str(args.output),
        *(["--require-overlap"] if args.require_overlap else []),
    ]
    started = time()
    original_measure = runner.measure
    clocks = {}

    async def measured(*positional, **keywords):
        wall_start, mono_start = time(), monotonic()
        result = await original_measure(*positional, **keywords)
        clocks.update(wall_seconds=time() - wall_start, monotonic_seconds=monotonic() - mono_start)
        return result

    runner.measure = measured
    runner.main()
    result = json.loads(args.output.read_text())
    clocks["wall_minus_monotonic_seconds"] = clocks["wall_seconds"] - clocks["monotonic_seconds"]
    if abs(clocks["wall_minus_monotonic_seconds"]) > 1:
        raise RuntimeError("Clock drift/suspension detected; do not use this measured group")
    result.update(
        measurement_clock_check=clocks,
        server=args.server,
        implementation_images=runtime,
        source_sha256=sources,
        total_group_wall_seconds_including_verification=time() - started,
    )
    args.output.write_text(json.dumps(result, indent=2) + "\n")


if __name__ == "__main__":
    main()
