"""Validate all completed runs and compare Go/Python medians without discarding raw evidence."""

import argparse
import json
from datetime import datetime
from itertools import pairwise
from math import isclose, isfinite
from pathlib import Path
from statistics import median
from zoneinfo import ZoneInfo

GIB = 1024**3
# Keep this explicit sequence in sync with run_matrix.sh. Receipt timestamps below
# verify the executed order instead of inferring it from filenames or directory order.
MATRIX_ORDER = (
    "r1-2-off-python",
    "r1-2-off-go",
    "r1-2-on-go",
    "r1-2-on-python",
    "r1-4-off-go",
    "r1-4-off-python",
    "r1-4-on-python",
    "r1-4-on-go",
    "r2-4-on-go",
    "r2-4-on-python",
    "r2-4-off-python",
    "r2-4-off-go",
    "r2-2-on-python",
    "r2-2-on-go",
    "r2-2-off-go",
    "r2-2-off-python",
)
FIELDS = {
    "seconds": ("seconds",),
    "mib_per_second": ("aggregate_mib_per_second",),
    "api_cpu_seconds": ("cpu_seconds", "api"),
    "postgres_cpu_seconds": ("cpu_seconds", "postgres"),
    "server_cpu_seconds": None,
    "client_cpu_seconds": ("cpu_seconds", "http_client"),
    "api_rss_sampled_peak_bytes": ("peaks", "api", "rss_bytes"),
    "postgres_anon_sampled_peak_bytes": ("peaks", "postgres", "anon_bytes"),
    "postgres_cgroup_sampled_peak_bytes": ("peaks", "postgres", "memory_bytes"),
    "client_rss_peak_bytes": ("client_peak_rss_bytes",),
    "wal_bytes": ("wal_checkpoints", "wal_lsn"),
    "requested_checkpoints": ("wal_checkpoints", "requested_checkpoints"),
}


def metric(run, path):
    if path is None:
        # Sum API and PG within each run before computing ranges, medians or paired ratios.
        return run["cpu_seconds"]["api"] + run["cpu_seconds"]["postgres"]
    for key in path:
        run = run[key]
    return run


def check(run, streams, trigger, server):
    assert run["server"] == server and run["streams"] == streams and run["trigger"] == trigger
    assert run["fixture"]["bytes"] == 5 * GIB
    assert run["peaks"]["postgres"]["copy_backends"] == streams
    assert run["peaks"]["postgres"]["app_connections"] <= 4
    settings = run["settings"]
    assert settings["version"].startswith("17.")
    assert settings["wal_buffers_bytes"] == 64 * 1024**2 and settings["max_wal_size"] == "4GB"
    assert settings["role_connection_limit"] == 4 and settings["role_superuser"] is False
    assert settings["trigger_state"] == ("A" if trigger == "on" else "D")
    assert settings["logged_tables"]
    assert all(settings[k] == "on" for k in ("fsync", "full_page_writes", "synchronous_commit"))
    assert run["seconds"] > 0
    clocks = run["measurement_clock_check"]
    wall, monotonic = clocks["wall_seconds"], clocks["monotonic_seconds"]
    drift = clocks["wall_minus_monotonic_seconds"]
    assert all(isfinite(v) for v in (wall, monotonic, drift))
    assert wall > 0 and monotonic > 0
    assert abs(drift) <= 1 and isclose(wall - monotonic, drift, abs_tol=1e-6)
    assert len(run["uploads"]) == len(run["verification_after_postgres_restart"]) == streams
    expected = run["fixture"]
    for upload, verified in zip(
        run["uploads"], run["verification_after_postgres_restart"], strict=True
    ):
        receipt = upload["receipt"]
        assert receipt["byte_count"] == expected["bytes"]
        assert receipt["row_count"] == expected["rows"] and receipt["sha256"] == expected["sha256"]
        assert receipt["reused"] is False
        assert verified["receipt"] == {
            k: v for k, v in receipt.items() if k not in ("reused", "committed_at")
        }
        assert (
            verified["rows"] == verified["max_row"] == expected["rows"] and verified["min_row"] == 1
        )
        assert verified["payload_signature"] == expected["payload_signature"]
        assert verified["invalid_sizes"] == 0
        assert verified["present_sizes"] == (expected["rows"] if trigger == "on" else 0)
        assert verified["total_sizes"] == (expected["export_bytes"] if trigger == "on" else None)
    return {k: v for k, v in settings.items() if k != "trigger_state"}


def execution_order(runs):
    ordered = []
    for key, run in runs.items():
        commits = [
            datetime.fromisoformat(upload["receipt"]["committed_at"].replace("Z", "+00:00"))
            for upload in run["uploads"]
        ]
        assert all(committed.utcoffset() is not None for committed in commits)
        ordered.append((min(commits), max(commits), key))
    ordered.sort()
    assert [key for _, _, key in ordered] == [key for key in MATRIX_ORDER if key in runs]
    assert all(previous[1] < following[0] for previous, following in pairwise(ordered))
    return [
        {
            "run_key": key,
            "first_upload_committed_at": first.isoformat(),
            "last_upload_committed_at": last.isoformat(),
            "upload_ids": [upload["receipt"]["upload_id"] for upload in runs[key]["uploads"]],
        }
        for first, last, key in ordered
    ]


def paired_percent(runs, streams, trigger):
    paired = {}
    for trial in (1, 2):
        python_key = f"r{trial}-{streams}-{trigger}-python"
        go_key = f"r{trial}-{streams}-{trigger}-go"
        if python_key in runs and go_key in runs:
            paired[str(trial)] = {
                name: (metric(runs[go_key], path) / denominator - 1) * 100
                for name, path in FIELDS.items()
                if (denominator := metric(runs[python_key], path)) != 0
            }
    return paired


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("runs", type=Path)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    runs = {}
    settings = fixture = None
    images = {}
    sources = {}
    for n in (2, 4):
        for trigger in ("off", "on"):
            for server in ("python", "go"):
                for trial in (1, 2):
                    key = f"r{trial}-{n}-{trigger}-{server}"
                    file = args.runs / f"{key}.json"
                    if not file.exists():
                        continue
                    r = json.loads(file.read_text())
                    s = check(r, n, trigger, server)
                    assert settings is None or settings == s
                    assert fixture is None or fixture == r["fixture"]
                    settings, fixture = s, r["fixture"]
                    for service, image in r["implementation_images"].items():
                        label = service if service == "postgres" else server
                        assert label not in images or images[label] == image
                        images[label] = image
                    # Same committed sources and harness must be used throughout measured groups.
                    assert not sources or sources == r["source_sha256"]
                    sources = r["source_sha256"]
                    runs[key] = r
    actual_order = execution_order(runs)
    print(f"{len(runs)}/16 verified groups, {sum(r['streams'] for r in runs.values())}/48 uploads")
    summary = {}
    for n in (2, 4):
        summary[str(n)] = {}
        for trigger in ("off", "on"):
            cells = {}
            for server in ("python", "go"):
                selected = [
                    runs[key]
                    for trial in (1, 2)
                    if (key := f"r{trial}-{n}-{trigger}-{server}") in runs
                ]
                if selected:
                    cells[server] = {"repeats": len(selected)} | {
                        name: {"min": min(v), "median": median(v), "max": max(v)}
                        for name, path in FIELDS.items()
                        if (v := [metric(r, path) for r in selected])
                    }
                    speed = cells[server]["mib_per_second"]
                    print(
                        f"{n}x5GiB trigger={trigger} {server}: {speed['median']:.2f} MiB/s "
                        f"[{speed['min']:.2f}, {speed['max']:.2f}], "
                        f"API CPU={cells[server]['api_cpu_seconds']['median']:.2f}s "
                        f"PG CPU={cells[server]['postgres_cpu_seconds']['median']:.2f}s "
                        f"server CPU={cells[server]['server_cpu_seconds']['median']:.2f}s"
                    )
            if len(cells) == 2:
                cells["go_vs_python_percent"] = {
                    name: (cells["go"][name]["median"] / cells["python"][name]["median"] - 1) * 100
                    for name in FIELDS
                    if cells["python"][name]["median"] != 0
                }
                paired = paired_percent(runs, n, trigger)
                cells["go_vs_python_by_trial_percent"] = paired
                cells["go_vs_python_median_paired_percent"] = {
                    name: median(values)
                    for name in FIELDS
                    if (values := [trial[name] for trial in paired.values() if name in trial])
                }
            summary[str(n)][trigger] = cells
    if args.output:
        if len(runs) != 16:
            raise RuntimeError("A partial matrix cannot be published as the complete result")
        assert sum(r["streams"] for r in runs.values()) == 48
        assert sum(r["streams"] * r["fixture"]["bytes"] for r in runs.values()) == 240 * GIB
        report = {
            "benchmark_date_local": datetime.now(ZoneInfo("Europe/Samara")).date().isoformat(),
            "python_source_commit": "37fd9a2d07bd50f04f1a9d1c8b030575a606c513",
            "fixture": fixture,
            "postgres_settings": settings,
            "images": images,
            "source_sha256": sources,
            "planned_execution_order": list(MATRIX_ORDER),
            "execution_order": actual_order,
            "method": {
                "timing": "Same httpx client and existing http_ndjson_size/http_load.py, from concurrent "
                "HTTP PUTs through the final201 receipt after COMMIT. Reset, generation of fixture, "
                "CHECKPOINT, post-run clean PG restart and verification are outside the timer.",
                "matrix": "Two repeats of Python/Go x trigger off/on x 2/4 parallel 5GiB PUTs. "
                "Reverse factor order in repeat2. A fresh application container for every group. "
                "Executed group order is checked using the first and last receipt committed_at "
                "timestamps. Every positive monotonic interval is checked against wall time "
                "with at most 1s drift.",
                "comparison": "Go/Python percent = (Go/Python - 1) * 100; positive speed is faster, "
                "positive CPU/time/RSS is more resource use. Reported cell medians retain both "
                "raw repeats; paired percentages compare matching trial numbers separately. "
                "Zero Python denominators are omitted.",
                "payload": "Repeated high-entropy32-row cycle, alternating ~1KiB with256/768KiB; "
                "same raw SHA256 and exact5GiB for each PUT; no whole-body buffering.",
                "cpu": "Cgroup CPU deltas for API/PG include the low-frequency sampler. "
                "Server CPU is API+PG summed within each run before summarizing. "
                "HTTP client process CPU is recorded separately and excluded from server CPU.",
                "memory": "Sampled peaks roughly every second; short spikes may be missed. "
                "PG memory.current includes page cache; anon is reported separately. "
                "Client RSS is process lifetime high-water mark.",
                "durability": "Logged rows+TOAST, fsync/full_page_writes/synchronous_commit on. "
                "All rows/receipts/order/payload signatures and stored sizes verified after "
                "a clean PG restart. No power-loss/failover simulation.",
                "scope": "Single local Docker VM. Default Go scheduler versus one Uvicorn worker; "
                "four total application DB connections in each. "
                "No claim about language performance on all hardware or production workloads.",
            },
            "measured_groups": len(runs),
            "measured_uploads": 48,
            "measured_bytes": 240 * GIB,
            "summary": summary,
            "runs": runs,
        }
        args.output.write_text(json.dumps(report, indent=2, allow_nan=False) + "\n")


if __name__ == "__main__":
    main()
