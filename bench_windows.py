"""Run a localhost experiment with separate server and client resource samples."""

from __future__ import annotations

import argparse
import csv
import ctypes
import json
import math
import os
import shutil
import socket
import sqlite3
import subprocess
import sys
import time
import urllib.error
import urllib.request
from collections import Counter
from contextlib import ExitStack, closing
from ctypes import wintypes
from datetime import datetime, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent
BASELINE = HERE / "基准与界面"
BITMAP = HERE / "位图扩容"
ORIGINAL = HERE / "原始实现" / "server.py"


class MemoryStatus(ctypes.Structure):
    _fields_ = [("length", wintypes.DWORD), ("load", wintypes.DWORD)] + [
        (field, ctypes.c_uint64)
        for field in ("total_phys", "avail_phys", "total_page", "avail_page",
                      "total_virtual", "avail_virtual", "extended")
    ]


class ProcessMemory(ctypes.Structure):
    _fields_ = [("length", wintypes.DWORD), ("faults", wintypes.DWORD)] + [
        (field, ctypes.c_size_t)
        for field in ("peak_working_set", "working_set", "peak_paged", "paged",
                      "peak_nonpaged", "nonpaged", "pagefile", "peak_pagefile", "private")
    ]


def filetime(value):
    return (value.dwHighDateTime << 32) | value.dwLowDateTime


class Sampler:
    def __init__(self, server, clients):
        self.kernel = ctypes.WinDLL("kernel32", use_last_error=True)
        self.psapi = ctypes.WinDLL("psapi", use_last_error=True)
        self.server = server
        self.clients = clients
        self.previous = None
        self.started = time.monotonic()

    def process_snapshot(self, proc):
        handle = wintypes.HANDLE(proc._handle)
        created, exited, kernel, user = (wintypes.FILETIME() for _ in range(4))
        if not self.kernel.GetProcessTimes(handle, *(ctypes.byref(v) for v in (
                created, exited, kernel, user))):
            raise ctypes.WinError(ctypes.get_last_error())
        memory = ProcessMemory()
        memory.length = ctypes.sizeof(memory)
        if not self.psapi.GetProcessMemoryInfo(handle, ctypes.byref(memory), memory.length):
            if proc.poll() is None:
                raise ctypes.WinError(ctypes.get_last_error())
            return filetime(kernel) + filetime(user), None
        return filetime(kernel) + filetime(user), round(memory.private / 2**20, 1)

    def sample(self):
        idle, kernel, user = (wintypes.FILETIME() for _ in range(3))
        if not self.kernel.GetSystemTimes(*(ctypes.byref(v) for v in (idle, kernel, user))):
            raise ctypes.WinError(ctypes.get_last_error())
        memory = MemoryStatus()
        memory.length = ctypes.sizeof(memory)
        if not self.kernel.GlobalMemoryStatusEx(ctypes.byref(memory)):
            raise ctypes.WinError(ctypes.get_last_error())
        now = time.monotonic()
        total = filetime(kernel) + filetime(user)
        idle = filetime(idle)
        server_ticks, server_mem = self.process_snapshot(self.server)
        client_samples = [self.process_snapshot(proc) for proc in self.clients]
        client_ticks = sum(ticks for ticks, _ in client_samples)
        client_mem = round(sum(memory for _, memory in client_samples if memory is not None), 1)
        row = {"utc": datetime.now(timezone.utc).isoformat(), "elapsed_s": round(now - self.started, 3),
               "available_mib": round(memory.avail_phys / 2**20, 1),
               "server_private_mib": server_mem, "client_private_mib": client_mem,
               "system_cpu_pct": None, "server_cpu_one_core_pct": None, "client_cpu_one_core_pct": None}
        if self.previous:
            prev_time, prev_total, prev_idle, prev_server, prev_client = self.previous
            delta = total - prev_total
            if delta:
                row["system_cpu_pct"] = round(100 * (1 - (idle - prev_idle) / delta), 2)
            ticks_in_interval = (now - prev_time) * 10_000_000
            row["server_cpu_one_core_pct"] = round(100 * (server_ticks - prev_server) / ticks_in_interval, 2)
            row["client_cpu_one_core_pct"] = round(100 * (client_ticks - prev_client) / ticks_in_interval, 2)
        self.previous = now, total, idle, server_ticks, client_ticks
        return row


def ready(opener, url, server):
    for _ in range(240):
        if server.poll() is not None:
            raise RuntimeError(f"Server exited with {server.returncode}; see server-console.log")
        try:
            with opener.open(url + "/api/v1/dbstats", timeout=0.4) as response:
                if response.status == 200:
                    return
        except OSError:
            time.sleep(0.2)
    raise TimeoutError("Server readiness failed")


def audit(run, metrics):
    seats = {}
    ledger = []
    for path in sorted(run.glob("seat*.db")):
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
            for number, status, owner in db.execute("SELECT number, status, owner FROM seat"):
                assert number not in seats, f"Seat exists in more than one shard: {number}"
                seats[number] = status, owner
            ledger.extend((number, json.loads(detail)) for number, detail in
                          db.execute("SELECT number, detail FROM audit WHERE action='lock'"))
    acknowledged = {(receipt["seat"], receipt["user"]) for receipt in metrics["receipts"]}
    valid_receipts = {(seat, user) for seat, user in acknowledged if seats.get(seat) == (0, user)}
    ledger_pairs = {(seat, detail["user"]) for seat, detail in ledger}
    user_seat_counts = Counter(owner for status, owner in seats.values() if status < 1 and owner is not None)
    return {
        "total_seats": len(seats), "occupied": sum(status < 1 for status, _ in seats.values()),
        "negative": [number for number, (status, _) in seats.items() if status < 0],
        "ledger_commits": len(ledger), "ledger_distinct_seats": len({number for number, _ in ledger}),
        "ack_without_final_owner": sorted(acknowledged - valid_receipts),
        "ack_without_ledger": sorted(acknowledged - ledger_pairs),
        "ledger_without_ack": sorted(ledger_pairs - acknowledged),
        "users_with_multiple_seats": {user: count for user, count in user_seat_counts.items() if count > 1},
    }


def combine_metrics(parts):
    if len(parts) == 1:
        return parts[0]
    merged = {}
    for key in ("counts", "window_outcomes", "window_attempts", "errors", "response_bytes_in_window"):
        totals = Counter()
        for part in parts:
            totals.update(part[key])
        merged[key] = dict(totals)
    for key in ("receipts", "unresolved"):
        merged[key] = [item for part in parts for item in part[key]]
    merged["active_elapsed_s"] = max(part["active_elapsed_s"] for part in parts)
    merged["admitted_users"] = sum(part["admitted_users"] for part in parts)
    merged["ack_users"] = sum(part["ack_users"] for part in parts)
    merged["finished_users"] = sum(part["finished_users"] for part in parts)
    merged["scheduled_tasks"] = sum(part["scheduled_tasks"] for part in parts)
    merged["admission_elapsed_ms"] = [part["admission_elapsed_ms"] for part in parts]
    merged["list_decode_in_window"] = {
        key: sum(part["list_decode_in_window"][key] for part in parts)
        for key in ("calls", "elapsed_ms")
    }
    merged["request_latency_ms"] = {}
    for route in ("status", "list", "lock"):
        samples = sorted(value for part in parts for value in part["latency_samples_ms"][route])
        merged["request_latency_ms"][route] = {
            f"p{p}": round(samples[math.ceil(len(samples) * p / 100) - 1], 3)
            for p in (50, 95, 99)
        } if samples else {}
    return merged


def summarize(run, args, resources, exit_code, metrics, start_unix):
    arrivals = {}
    for receipt in metrics["receipts"]:
        if receipt["elapsed_s"] <= args.duration:
            elapsed = receipt["elapsed_s"]
            arrivals[receipt["seat"]] = min(arrivals.get(receipt["seat"], elapsed), elapsed)
    times = sorted(arrivals.values())
    resources = [row for row in resources
                 if start_unix <= datetime.fromisoformat(row["utc"]).timestamp() <= start_unix + args.duration]
    outcomes = {"recorded_samples": len(resources)}
    for field in ("system_cpu_pct", "server_cpu_one_core_pct", "client_cpu_one_core_pct",
                  "server_private_mib", "client_private_mib", "available_mib"):
        present = [row[field] for row in resources if row[field] is not None]
        if present:
            outcomes[field] = {"peak": max(present), "mean": round(sum(present) / len(present), 2),
                               "min": min(present)}
    return {
        "configuration": vars(args) | {"output": str(args.output), "logical_cpus": os.cpu_count()},
        "client_exit": exit_code,
        "elapsed_s": round(metrics["active_elapsed_s"], 3),
        "distinct_acks_in_window": len(times),
        "late_acks": sum(receipt["elapsed_s"] > args.duration for receipt in metrics["receipts"]),
        "admitted_users": metrics["admitted_users"],
        "scheduled_tasks": metrics["scheduled_tasks"],
        "last_distinct_ack_s": round(times[-1], 3) if times else None,
        "t50_seats_s": round(times[(args.seats + 1) // 2 - 1], 3) if len(times) >= (args.seats + 1) // 2 else None,
        "t90_seats_s": round(times[(9 * args.seats + 9) // 10 - 1], 3) if len(times) >= (9 * args.seats + 9) // 10 else None,
        "http": metrics["window_outcomes"], "window_attempts": metrics.get("window_attempts"),
        "request_latency_ms": metrics["request_latency_ms"],
        "dbstats": metrics["dbstats"],
        "errors": metrics["errors"], "response_bytes_in_window": metrics["response_bytes_in_window"],
        "list_decode_in_window": metrics["list_decode_in_window"],
        "admission_elapsed_ms": metrics["admission_elapsed_ms"], "resource": outcomes,
        "database": audit(run, metrics),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--variant", choices=("original", "direct", "snapshot", "compact", "reuse"), required=True)
    parser.add_argument("--implementation", choices=("baseline", "bitmap"), default="baseline")
    parser.add_argument("--shards", type=int, choices=(1, 2), default=1)
    parser.add_argument("--seat-lookup", choices=("bitmap", "candidate"), default="bitmap")
    parser.add_argument("--users", type=int, default=300)
    parser.add_argument("--seats", type=int, default=320)
    parser.add_argument("--concurrency", type=int, default=300)
    parser.add_argument("--client-processes", type=int, default=1)
    parser.add_argument("--eager-users", action="store_true")
    parser.add_argument("--conditional-list", action="store_true",
                        help="在 reuse 方案上同时启用服务端和客户端的 ETag 校验")
    parser.add_argument("--write-batch-size", type=int, choices=range(1, 33), default=1, metavar="1..32")
    parser.add_argument("--project-seat-numbers", action="store_true",
                        help="让紧凑空座接口直接从 SQLite 读取座位编号")
    parser.add_argument("--gzip-seat-lists", action="store_true",
                        help="预压缩紧凑空座清单并按传输字节统计")
    parser.add_argument("--sql-json-seat-lists", action="store_true",
                        help="在 SQLite 内生成紧凑空座 JSON")
    parser.add_argument("--duration", type=float, default=90)
    parser.add_argument("--min-memory-mib", type=int, default=0,
                        help="连续三次低于该可用内存时停止本架次")
    parser.add_argument("--port", type=int, default=19120)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    bitmap = args.implementation == "bitmap"
    if bitmap:
        if args.variant != "reuse" or args.write_batch_size < 2:
            parser.error("--implementation bitmap requires --variant reuse and a batch size >= 2")
        args.conditional_list = True
        args.project_seat_numbers = True
        args.gzip_seat_lists = True
        args.sql_json_seat_lists = True
    if not 1 <= args.client_processes <= min(args.concurrency, args.users):
        parser.error("--client-processes must be between 1 and both --users and --concurrency")
    if args.conditional_list and args.variant != "reuse":
        parser.error("--conditional-list requires --variant reuse")
    if args.write_batch_size > 1 and args.variant != "reuse":
        parser.error("--write-batch-size > 1 requires --variant reuse")
    if args.project_seat_numbers and args.variant not in ("compact", "reuse"):
        parser.error("--project-seat-numbers requires --variant compact or reuse")
    if args.gzip_seat_lists and args.variant not in ("compact", "reuse"):
        parser.error("--gzip-seat-lists requires --variant compact or reuse")
    if args.sql_json_seat_lists and args.variant not in ("compact", "reuse"):
        parser.error("--sql-json-seat-lists requires --variant compact or reuse")

    with socket.socket() as probe:
        if probe.connect_ex(("127.0.0.1", args.port)) == 0:
            parser.error(f"127.0.0.1:{args.port} is already in use")
    run = args.output.resolve()
    run.mkdir(parents=True, exist_ok=False)
    server_source = run / "server.py"
    implementation = BITMAP if bitmap else BASELINE
    source = ORIGINAL if args.variant == "original" else implementation / "server.py"
    shutil.copy2(source, server_source)
    shutil.copy2(implementation / "client.py", run / "client.py")
    if bitmap:
        shutil.copy2(implementation / "bitmap_seats.py", run / "bitmap_seats.py")
    # Windows' venv python.exe redirects to another process. Launch CPython itself
    # so the handles sampled below refer to the server and client doing the work.
    python = str(Path(sys._base_executable).resolve())
    site_packages = Path(sys.prefix) / "Lib" / "site-packages"
    env = {**os.environ, "PYTHONUTF8": "1", "NO_PROXY": "localhost,127.0.0.1",
           "PYTHONPATH": str(site_packages)}
    if bitmap:
        env.update({
            "SEAT_STUDY_BACKGROUND": "0",
            "SEAT_STUDY_GROUP_COUNTS": "1",
            "SEAT_STUDY_GROUP_AUDIT": "1",
            "SEAT_STUDY_BITMAP_READ": "1",
            "SEAT_STUDY_WRITER_TUNING": "checkpoint",
        })
    if (args.shards > 1 or args.seat_lookup == "candidate") and not bitmap:
        parser.error("two shards and candidate lookup require --implementation bitmap")
    url = f"http://127.0.0.1:{args.port}"
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    resource_samples = []
    server_args = [
        python, "-X", "utf8", str(server_source),
        "--host", "127.0.0.1", "--port", str(args.port), "--seats", str(args.seats),
    ]
    if bitmap:
        server_args += ["--shards", str(args.shards)]
    if args.variant in ("snapshot", "compact", "reuse"):
        server_args += ["--list-cache-ms", "100"]
    if args.variant == "reuse":
        server_args.append("--reuse-writer")
    if args.conditional_list:
        server_args.append("--conditional-list")
    if args.write_batch_size > 1:
        server_args += ["--write-batch-size", str(args.write_batch_size)]
    if args.project_seat_numbers:
        server_args.append("--project-seat-numbers")
    if args.gzip_seat_lists:
        server_args.append("--gzip-seat-lists")
    if args.sql_json_seat_lists:
        server_args.append("--sql-json-seat-lists")
    print(f"Run: {run}", flush=True)
    clients = []
    metric_paths = []
    with (run / "server-console.log").open("wb") as slog, ExitStack() as logs:
        server = subprocess.Popen(server_args, cwd=run, env=env, stdout=slog, stderr=subprocess.STDOUT)
        try:
            ready(opener, url, server)
            if bitmap:
                warm = urllib.request.Request(url + '/api/v1/list?free=1&format=numbers',
                                              headers={'Accept-Encoding': 'gzip'})
                with opener.open(warm, timeout=5) as response:
                    assert response.headers.get('Content-Encoding') == 'gzip'
                    response.read()
            start_unix = time.time() + 3
            user_start = 1
            users_per_proc, extra_users = divmod(args.users, args.client_processes)
            concurrency_per_proc, extra_concurrency = divmod(args.concurrency, args.client_processes)
            for index in range(args.client_processes):
                users = users_per_proc + (index < extra_users)
                concurrency = concurrency_per_proc + (index < extra_concurrency)
                suffix = f"-{index + 1}" if args.client_processes > 1 else ""
                path = run / f"client-metrics{suffix}.json"
                metric_paths.append(path)
                clog = logs.enter_context((run / f"client{suffix}.log").open("wb"))
                client_args = [
                    python, "-X", "utf8", str(run / "client.py"), "--base-url", url,
                    "--users", str(users), "--user-start", str(user_start), "--concurrency", str(concurrency),
                    "--delay-ms", "100", "--duration-sec", str(args.duration), "--metrics", str(path),
                    "--start-unix", str(start_unix), "--raw-latency",
                ]
                if args.variant in ("compact", "reuse"):
                    client_args.append("--compact")
                if bitmap:
                    client_args += ["--seat-lookup", args.seat_lookup]
                if args.conditional_list:
                    client_args.append("--conditional-list")
                if args.gzip_seat_lists:
                    client_args.append("--gzip-seat-lists")
                if args.eager_users:
                    client_args.append("--eager-users")
                clients.append(subprocess.Popen(client_args, cwd=run, env=env, stdout=clog,
                                                stderr=subprocess.STDOUT))
                user_start += users
            sampler = Sampler(server, clients)
            with (run / "resources.csv").open("w", newline="", encoding="utf-8") as resource_file:
                row = sampler.sample()
                writer = csv.DictWriter(resource_file, fieldnames=list(row))
                writer.writeheader()
                low_memory_samples = 0
                while True:
                    resource_samples.append(row)
                    writer.writerow(row)
                    resource_file.flush()
                    if args.min_memory_mib and row["available_mib"] < args.min_memory_mib:
                        low_memory_samples += 1
                        if low_memory_samples == 3:
                            raise RuntimeError(f"Low available memory: {row['available_mib']} MiB")
                    else:
                        low_memory_samples = 0
                    codes = [proc.poll() for proc in clients]
                    if all(code is not None for code in codes):
                        break
                    time.sleep(1)
                    row = sampler.sample()
                    if row["elapsed_s"] > args.duration + 60:
                        raise TimeoutError("Client did not finish within the experiment and drain limit")
            metrics = combine_metrics([json.loads(path.read_text(encoding="utf-8")) for path in metric_paths])
            with opener.open(url + "/api/v1/dbstats", timeout=4) as response:
                metrics["dbstats"] = json.load(response)
            if len(clients) > 1:
                (run / "client-metrics.json").write_text(json.dumps(metrics, ensure_ascii=False, indent=2),
                                                         encoding="utf-8")
        finally:
            for process in (*clients, server):
                if process.poll() is None:
                    process.terminate()
                    process.wait(timeout=10)
    code = max(codes, key=abs)
    summary = summarize(run, args, resource_samples, code, metrics, start_unix)
    (run / "summary.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({k: summary[k] for k in ("distinct_acks_in_window", "elapsed_s", "http", "database")},
                     ensure_ascii=False), flush=True)
    return 0 if (code == 0 or args.variant == "original" and code == 1) else code


if __name__ == "__main__":
    sys.exit(main())
