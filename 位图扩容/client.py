#!/usr/bin/env python3
"""bootstrap 并发压测客户端：模拟学生「看座位页 → 拉取清单 → 随机抢座」。

流程与 exercise/simulate_student.py 保持一致：
GET /status -> GET /api/v1/list?free=1 -> sleep --delay-ms -> 随机选座 POST /api/v1/lock。
抢到座位的用户退出；409/失败则重试整个流程；看不到空闲座位则退出。

用法：
  uv run exercise/bootstrap/client.py --base-url http://127.0.0.1:19120 --users 300

退出码：0 = 未观察到一致性/可用性异常；1 = 观察到异常或服务不可达。
"""

from __future__ import annotations

import argparse
import asyncio
import builtins
import gzip
import json
import math
import os
import random
import sys
import time
import zlib
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

from bitmap_seats import BitmapSeats

try:
    import aiohttp
    import orjson
except ImportError:  # pragma: no cover
    print("[错误] 缺少依赖 aiohttp/orjson：请先在仓库根目录执行 uv sync，再用 uv run 运行")
    sys.exit(2)

LIST_PATH = "/api/v1/list?free=1"
LIST_ALL_PATH = "/api/v1/list"
LOCK_PATH = "/api/v1/lock"
STATUS_PATH = "/status"
DBSTATS_PATH = "/api/v1/dbstats"


def print(*args, **kw):  # 所有输出行最左边加 datetime
    text = " ".join(str(x) for x in args)
    lead = "\n" if text.startswith("\n") else ""
    builtins.print(f"{lead}{datetime.now():%Y-%m-%d %H:%M:%S.%f}"[:len(lead) + 23] + " " + text.lstrip("\n"), **kw)


async def fetch_final_list(base: str, timeout: aiohttp.ClientTimeout, attempts: int = 12):
    """压测结束后重新拉取全量座位；watchdog 窗口期可能 503，所以重试几次。"""
    connector = aiohttp.TCPConnector(limit=4)
    async with aiohttp.ClientSession(connector=connector, timeout=timeout) as session:
        last = None
        for _ in range(attempts):
            try:
                async with session.get(base + LIST_ALL_PATH) as resp:
                    body = await resp.read()
                    if resp.status == 200:
                        return orjson.loads(body), None
                    last = f"HTTP {resp.status}: {body[:160]!r}"
            except (aiohttp.ClientError, asyncio.TimeoutError, ValueError) as exc:
                last = f"{type(exc).__name__}: {exc}"
            await asyncio.sleep(0.25)
    return None, last or "unknown"


async def fetch_dbstats(base: str, timeout: aiohttp.ClientTimeout):
    connector = aiohttp.TCPConnector(limit=2)
    async with aiohttp.ClientSession(connector=connector, timeout=timeout) as session:
        try:
            async with session.get(base + DBSTATS_PATH) as resp:
                if resp.status == 200:
                    return await resp.json()
        except (aiohttp.ClientError, asyncio.TimeoutError, ValueError):
            pass
    return None


async def run(args) -> int:
    base = args.base_url.rstrip("/")
    timeout = aiohttp.ClientTimeout(total=args.timeout)
    delay = args.delay_ms / 1000.0
    list_path = LIST_PATH + "&format=numbers" if args.compact else LIST_PATH
    candidate_reads = args.seat_lookup == "candidate"
    bitmap_reads = not candidate_reads and args.compact and os.getenv("SEAT_STUDY_BITMAP_READ") == "1"
    if bitmap_reads:
        list_path = LIST_PATH + "&format=bitmap"
    if candidate_reads:
        list_path = LIST_PATH + "&format=candidate"
    started = time.perf_counter()
    started_at = datetime.now(timezone.utc)
    if args.start_unix is not None:
        offset = args.start_unix - started_at.timestamp()
        started += offset
        started_at = datetime.fromtimestamp(args.start_unix, tz=timezone.utc)
        if offset > 0:
            await asyncio.sleep(offset)
    deadline = started + args.duration_sec

    stats = Counter()
    errors = Counter()
    successes: list[tuple[str, str]] = []
    receipts = []
    unresolved = []
    observations = {"status": [], "list": [], "lock": []}
    response_bytes = Counter()
    list_decode = {"calls": 0, "elapsed_ms": 0.0}
    list_snapshot: tuple[str, list[str]] | None = None
    window_outcomes = Counter()
    attempts = Counter()
    admitted = []
    finished_users = 0
    got_users = 0
    state_lock = asyncio.Lock()
    sem = asyncio.Semaphore(args.concurrency)

    connector = aiohttp.TCPConnector(limit=max(args.concurrency * 2, 20), ttl_dns_cache=300)
    async with aiohttp.ClientSession(connector=connector, timeout=timeout) as session:

        async def one_user(index: int) -> None:
            nonlocal finished_users, got_users, list_snapshot
            name = f"user{index}"
            got = False
            retry_seat = None
            async with sem:
                if args.metrics and time.perf_counter() < deadline:
                    admitted.append((time.perf_counter() - started) * 1000)
                while time.perf_counter() < deadline:
                    sent_seat = None
                    route = "status"
                    try:
                        request_started = start_request(route)
                        async with session.get(base + STATUS_PATH) as resp:
                            content = await resp.read()
                            observe("status", resp.status, request_started, len(content))
                            stats["status_req"] += 1
                            stats[f"status_{resp.status}"] += 1
                            if resp.status != 200:
                                errors[f"GET /status HTTP {resp.status}"] += 1
                                await asyncio.sleep(0.03)
                                continue

                        route = "list"
                        # Keep the exact snapshot advertised by this request. Another
                        # coroutine may replace the shared snapshot before the reply.
                        requested_snapshot = list_snapshot
                        headers = ({"If-None-Match": requested_snapshot[0]}
                                   if requested_snapshot is not None else None)
                        if args.gzip_seat_lists:
                            headers = (headers or {}) | {"Accept-Encoding": "gzip"}
                        request_started = start_request(route)
                        async with session.get(base + list_path, headers=headers,
                                               auto_decompress=False if args.gzip_seat_lists else None) as resp:
                            body = await resp.read()
                            observe("list", resp.status, request_started, len(body))
                            stats["list_req"] += 1
                            stats[f"list_{resp.status}"] += 1
                            list_status = resp.status
                            etag = resp.headers.get("ETag") if args.conditional_list else None
                            if bitmap_reads and list_status == 200 and resp.content_type != "application/vnd.seat-bitmap":
                                errors["GET list unexpected representation"] += 1
                                await asyncio.sleep(0.03)
                                continue
                            encoded = args.gzip_seat_lists and resp.headers.get("Content-Encoding") == "gzip"
                            if encoded and list_status == 200:
                                stats["list_gzip_200"] += 1
                            if list_status not in (200, 304):
                                detail = body[:120].decode("utf-8", "replace")
                                errors[f"GET list HTTP {list_status} {detail}"] += 1
                                await asyncio.sleep(0.03)
                                continue
                        if candidate_reads:
                            if (list_status != 200 or resp.content_type != "text/plain"
                                    or body and (not 4 <= len(body) <= 8 or not body.isdigit())):
                                errors["GET list invalid candidate"] += 1
                                await asyncio.sleep(0.03)
                                continue
                            seats = (body.decode("ascii"),) if body else ()
                        elif list_status == 304:
                            if requested_snapshot is None or requested_snapshot[0] != etag:
                                errors["GET list unmatched 304"] += 1
                                await asyncio.sleep(0.03)
                                continue
                            seats = requested_snapshot[1]
                        elif list_snapshot is not None and list_snapshot[0] == etag:
                            seats = list_snapshot[1]
                        else:
                            decode_started = time.perf_counter()
                            try:
                                if encoded:
                                    body = gzip.decompress(body)
                                seats = BitmapSeats(body) if bitmap_reads else orjson.loads(body)
                            except (OSError, EOFError, zlib.error):
                                errors["GET list invalid-gzip"] += 1
                                await asyncio.sleep(0.03)
                                continue
                            except ValueError:
                                errors["GET list invalid-json"] += 1
                                await asyncio.sleep(0.03)
                                continue
                            decoded_at = time.perf_counter()
                            if args.metrics and decoded_at <= deadline:
                                list_decode["calls"] += 1
                                list_decode["elapsed_ms"] += (decoded_at - decode_started) * 1000
                            if etag is not None:
                                list_snapshot = (etag, seats)
                        requested_snapshot = None
                        free = seats if args.compact else [
                            x["number"] for x in seats if isinstance(x, dict) and x.get("status", 0) >= 1
                        ]
                        if not free and retry_seat is None:
                            break

                        if delay > 0:
                            await asyncio.sleep(delay)
                        if time.perf_counter() >= deadline:
                            break
                        number = retry_seat if retry_seat is not None else random.choice(free)

                        sent_seat = number
                        route = "lock"
                        request_started = start_request(route)
                        async with session.post(
                            base + LOCK_PATH,
                            data=orjson.dumps({"number": number, "user": name}),
                            headers={"Content-Type": "application/json"},
                        ) as resp:
                            body = await resp.read()
                            observe("lock", resp.status, request_started, len(body))
                            stats["lock_req"] += 1
                            stats[f"lock_{resp.status}"] += 1
                            result = None
                            try:
                                payload = orjson.loads(body)
                                if isinstance(payload, dict):
                                    result = payload.get("result")
                            except ValueError:
                                pass
                            if resp.status == 200 and result == "success":
                                successes.append((name, number))
                                if args.metrics:
                                    receipts.append({"user": name, "seat": number, "elapsed_s": time.perf_counter() - started})
                                got = True
                                break
                            if resp.status in (404, 409):
                                retry_seat = None
                            if resp.status != 409:
                                detail = body[:120].decode("utf-8", "replace")
                                errors[f"POST lock HTTP {resp.status} {detail}"] += 1
                                await asyncio.sleep(0.03)
                    except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
                        if sent_seat is not None:
                            retry_seat = sent_seat
                        stats["network_error"] += 1
                        stats[f"{route}_network_error"] += 1
                        errors[f"{type(exc).__name__}: {str(exc)[:80] or '(无消息)'}"] += 1
                        await asyncio.sleep(0.05)

            async with state_lock:
                finished_users += 1
                if got:
                    got_users += 1
                elif retry_seat is not None:
                    unresolved.append({"user": name, "seat": retry_seat})

        def start_request(route):
            now = time.perf_counter()
            if args.metrics and now <= deadline:
                attempts[route] += 1
            return now

        def observe(route, status, request_started, size):
            if args.metrics:
                now = time.perf_counter()
                if now <= deadline:
                    observations[route].append((now - request_started) * 1000)
                    response_bytes[route] += size
                    window_outcomes[f"{route}_{status}"] += 1

        async def worker(user_ids):
            while time.perf_counter() < deadline:
                index = next(user_ids, None)
                if index is None:
                    break
                await one_user(index)

        print(f"[开始] users={args.users} concurrency={args.concurrency} delay_ms={args.delay_ms} "
              f"duration_sec={args.duration_sec} base={base}", flush=True)
        user_ids = range(args.user_start, args.user_start + args.users)
        if args.eager_users:
            await asyncio.gather(*(one_user(index) for index in user_ids))
        else:
            remaining = iter(user_ids)
            await asyncio.gather(*(worker(remaining) for _ in range(min(args.users, args.concurrency))))
        wall = time.perf_counter() - started

    final, final_error = await fetch_final_list(base, timeout)
    dbstats = await fetch_dbstats(base, timeout)

    by_seat = Counter(number for _user, number in successes)
    duplicated = {number: count for number, count in by_seat.items() if count > 1}
    duplicate_extra = sum(count - 1 for count in duplicated.values())
    negative = []
    occupied = 0
    total_seats = 0
    if isinstance(final, list):
        total_seats = len(final)
        negative = [(x.get("number"), x.get("status")) for x in final
                    if isinstance(x, dict) and isinstance(x.get("status"), int) and x["status"] < 0]
        occupied = sum(1 for x in final if isinstance(x, dict) and x.get("status", 1) < 1)

    sqlite_500 = sum(v for k, v in stats.items() if k in {"lock_500", "list_500"})
    unavailable_503 = sum(v for k, v in stats.items() if k in {"lock_503", "list_503", "status_503"})
    expected_lock_outcomes = stats["lock_200"] + stats["lock_409"]
    unexpected_lock = stats["lock_req"] - expected_lock_outcomes
    total_errors = sum(errors.values())

    print("\n================ 压测报告 ================")
    print(f"总用时        : {wall:.2f}s；完成用户 {finished_users}/{args.users}，抢到座位 {got_users}/{args.users}")
    print(f"请求分布      : status={stats['status_req']} list={stats['list_req']} lock={stats['lock_req']}；"
          f"网络异常={stats['network_error']}")
    print(f"lock 结果     : 200={stats['lock_200']} 409={stats['lock_409']} 500={stats['lock_500']} "
          f"503={stats['lock_503']} 其他={unexpected_lock - stats['lock_500'] - stats['lock_503']}")
    list_other = stats["list_req"] - sum(stats[f"list_{status}"] for status in (200, 304, 500, 503))
    print(f"list 结果     : 200={stats['list_200']} 304={stats['list_304']} 500={stats['list_500']} "
          f"503={stats['list_503']} 其他={list_other}")
    print(f"故障计数      : sqlite/5xx 约 {sqlite_500} 次；identity 503 共 {unavailable_503} 次；错误明细合计 {total_errors} 条")
    if dbstats:
        print(f"服务端 dbstats: {dbstats}")
    if final_error:
        print(f"运行后核对    : list 复核失败：{final_error}")
    else:
        print(f"运行后核对    : 座位 {total_seats} 个，已占用 {occupied} 个，status<0 有 {len(negative)} 个")
    print(f"超卖核对      : 成功响应 {len(successes)} 个；同一座位被多个用户成功锁定 {len(duplicated)} 个"
          f"（多卖出 {duplicate_extra} 张）")
    if duplicated:
        sample = sorted(duplicated.items(), key=lambda kv: (-kv[1], kv[0]))[:12]
        print("  重复售出示例:", ", ".join(f"{n}×{c}" for n, c in sample))
    if negative:
        sample = sorted(negative, key=lambda x: x[1])[:12]
        print("  status<0 示例:", ", ".join(f"{n}={s}" for n, s in sample))
    if errors:
        print("错误明细 Top 12:")
        for line, count in errors.most_common(12):
            print(f"  {count:5d} × {line}")

    anomaly = bool(duplicated or negative or sqlite_500 or unavailable_503 or final_error
                   or unexpected_lock or stats["network_error"] or errors["GET list unmatched 304"]
                   or errors["GET list invalid-gzip"])
    if args.metrics:
        def percentiles(samples):
            ordered = sorted(samples)
            return {f"p{pct}": round(ordered[math.ceil(len(ordered) * pct / 100) - 1], 3)
                    for pct in (50, 95, 99)} if ordered else {}

        Path(args.metrics).write_text(json.dumps({
            "started_at_utc": started_at.isoformat(), "duration_limit_s": args.duration_sec,
            "active_elapsed_s": wall, "users": args.users, "concurrency": args.concurrency,
            "user_start": args.user_start, "eager_users": args.eager_users,
            "gzip_seat_lists": args.gzip_seat_lists,
            "seat_lookup": args.seat_lookup,
            "scheduled_tasks": args.users if args.eager_users else min(args.users, args.concurrency),
            "delay_ms": args.delay_ms, "finished_users": finished_users, "ack_users": got_users,
            "counts": dict(stats), "window_outcomes": dict(window_outcomes),
            "window_attempts": dict(attempts),
            "errors": dict(errors), "dbstats": dbstats, "final_list_error": final_error,
            "whole_run_occupied": occupied, "duplicate_seats": duplicated, "negative_seats": negative,
            "response_bytes_in_window": dict(response_bytes),
            "list_decode_in_window": list_decode,
            "request_latency_ms": {route: percentiles(values) for route, values in observations.items()},
            "admission_elapsed_ms": percentiles(admitted),
            "receipts": receipts, "unresolved": unresolved, "admitted_users": len(admitted),
            **({"latency_samples_ms": observations} if args.raw_latency else {}),
        }, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"结果: {'观察到异常（起点项目的预期现象）' if anomaly else '未观察到异常'}，退出码 {1 if anomaly else 0}")
    return 1 if anomaly else 0


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description="bootstrap 并发抢座压测客户端")
    parser.add_argument("--base-url", default="http://127.0.0.1:19120")
    parser.add_argument("--users", type=int, default=300)
    parser.add_argument("--user-start", type=int, default=1, help="多进程对照时本分片用户的起始编号")
    parser.add_argument("--concurrency", type=int, default=300,
                        help="同时活跃的用户协程上限（默认 %(default)s）")
    parser.add_argument("--delay-ms", type=int, default=100,
                        help="list→lock 之间的固定延迟毫秒（默认 %(default)s，作业要求 100ms）")
    parser.add_argument("--duration-sec", type=float, default=90.0,
                        help="单个用户最长重试时间（默认 %(default)s 秒）")
    parser.add_argument("--timeout", type=float, default=10.0)
    parser.add_argument("--metrics", help="保存有时间戳的回执和压测统计（JSON）")
    parser.add_argument("--raw-latency", action="store_true", help="保留请求延迟样本，用于跨进程合并")
    parser.add_argument("--start-unix", type=float, help="多进程对照的共同开始时间（Unix 秒）")
    parser.add_argument("--eager-users", action="store_true", help="用旧方式预先为所有用户创建任务，供对照")
    parser.add_argument("--compact", action="store_true", help="查座只请求空座编号，仍由客户端随机选座")
    parser.add_argument("--seat-lookup", choices=("bitmap", "candidate"), default="bitmap")
    parser.add_argument("--conditional-list", action="store_true", help="按 ETag 复用解析后的空座清单")
    parser.add_argument("--gzip-seat-lists", action="store_true",
                        help="接受 gzip 紧凑空座清单并统计压缩后的实际响应字节")
    args = parser.parse_args(argv)
    if args.seat_lookup == "candidate" and not args.compact:
        parser.error("--seat-lookup candidate requires --compact")
    if args.conditional_list and not args.compact:
        parser.error("--conditional-list requires --compact")
    if args.gzip_seat_lists and not args.compact:
        parser.error("--gzip-seat-lists requires --compact")
    return args


def main() -> int:
    args = parse_args()
    try:
        return asyncio.run(run(args))
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    sys.exit(main())
