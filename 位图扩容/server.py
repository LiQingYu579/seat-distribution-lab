#!/usr/bin/env python3
"""订座作业的 Python + SQLite 单机实现。

只用 Python 标准库实现：http.server + sqlite3，无第三方依赖。

座位模型：
- 默认 300 个座位：0001..0300（可用 --seats 调整）
- status 整型语义：status >= 1 可抢；status < 1 已占用
- 首次启动自动建表并播种；重复启动复用已有 seat.db

API（与 exercise 演示保持一致）：
- GET  /status           -> 静态 HTML 座位页
- GET  /api/v1/list      -> 全部座位 [{id, number, status}, ...]；?free=1 只返回空闲座位
- POST /api/v1/lock      -> body JSON {"number": "0001", "user": "u1"(可选)}
    成功: 200 {"number": ..., "result": "success",   "code": 0}
    冲突: 409 {"number": ..., "result": "conflict",  "code": 409}
    无座: 404 {"number": ..., "result": "not_found", "code": 404}

运行：python3 server.py [--port 19120]
"""

from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import logging
import os
import queue
import random
import re
import sqlite3
import sys
import threading
import time
from concurrent.futures import Future
from dataclasses import dataclass
from datetime import datetime, timezone
from functools import lru_cache
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from itertools import chain
from pathlib import Path
from typing import NamedTuple
from urllib.parse import parse_qs, urlparse

from bitmap_seats import BitmapSeats

BASE_DIR = Path(__file__).resolve().parent
DB_PATH = BASE_DIR / "seat.db"
LOG_PATH = BASE_DIR / "server.log"

DEFAULT_SEATS = 300
SEED_STATUS = 1
STATUS_AVAILABLE_MIN = 1
NUMBER_RE = re.compile(r"^\d{4,8}$")

# 审计准备窗口：真实系统里抢座除了改状态，还要整理审计上下文、
# 账号流水号、风控指纹等材料。教学版用固定的小延迟代表这部分工作。
AUDIT_PREPARE_SEC = 0.012
WRITE_WAIT_SEC = 2.0

# ---------------------------------------------------------------------------
# 日志：同时写 stderr 与 server.log，方便课后复盘
# ---------------------------------------------------------------------------

_logger = logging.getLogger("seatlock-bootstrap")
_logger.setLevel(logging.INFO)
if not _logger.handlers:
    _fmt = logging.Formatter(
        "%(asctime)s %(levelname)s pid=%(process)d thread=%(threadName)s %(message)s")
    _sh = logging.StreamHandler()
    _sh.setFormatter(_fmt)
    _logger.addHandler(_sh)
    _fh = logging.FileHandler(LOG_PATH, encoding="utf-8")
    _fh.setFormatter(_fmt)
    _logger.addHandler(_fh)
_logger.propagate = False

_stats_lock = threading.Lock()
_writer_lock = threading.Lock()
_stats = {
    "locked_errors": 0,
    "lock_success": 0,
    "conflict": 0,
    "committed": 0,
    "snapshot_recycled": 0,
    "snapshot_rebuilt": 0,
    "unavailable_503": 0,
    "connection_bursts": 0,
    "peak_connections_per_tick": 0,
    "write_attempts": 0,
    "writer_wait_total_ms": 0.0,
    "writer_wait_max_ms": 0.0,
    "writer_section_total_ms": 0.0,
    "writer_section_max_ms": 0.0,
    "writer_batches": 0,
    "writer_max_batch": 0,
    "writer_commits": 0,
    "compact_rebuilds": 0,
    "compact_rebuild_total_ms": 0.0,
    "compact_rebuild_max_ms": 0.0,
    'compact_observations': 0,
    'compact_age_sum_ms': 0.0,
    'compact_age_max_ms': 0.0,
    'compact_selection_sum_ms': 0.0,
    'compact_selection_max_ms': 0.0,
    'compact_background_waits': 0,
    'compact_background_failures': 0,
    'compact_background_active': False,
    'profile_transactions': 0,
    'profile_begin_ns': 0,
    'profile_seat_ns': 0,
    'profile_count_ns': 0,
    'profile_audit_ns': 0,
    'profile_commit_ns': 0,
    'profile_rollback_ns': 0,
    'profile_group_counts': os.getenv('SEAT_STUDY_GROUP_COUNTS') == '1',
    'profile_group_audit': os.getenv('SEAT_STUDY_GROUP_AUDIT') == '1',
    'profile_log_expected_http': False,
}


def bump(key: str) -> None:
    with _stats_lock:
        _stats[key] += 1


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


# ---------------------------------------------------------------------------
# SQLite 连接管理
# ---------------------------------------------------------------------------
def connect(*, shared=False, db_path=DB_PATH) -> sqlite3.Connection:
    note_connection_opened()
    conn = sqlite3.connect(db_path, timeout=WRITE_WAIT_SEC, autocommit=True, check_same_thread=not shared)
    conn.row_factory = sqlite3.Row
    return conn


def init_db(seats: int, db_path=DB_PATH, first_seat=1) -> None:
    conn = sqlite3.connect(db_path, timeout=5.0, autocommit=True)
    conn.row_factory = sqlite3.Row
    try:
        conn.execute("PRAGMA journal_mode=WAL").fetchone()
        conn.execute("BEGIN IMMEDIATE")
        conn.execute(
            "CREATE TABLE IF NOT EXISTS seat ("
            "id INTEGER PRIMARY KEY AUTOINCREMENT, "
            "number VARCHAR(8) NOT NULL UNIQUE, "
            "status INTEGER NOT NULL DEFAULT 1, "
            "occupy_at TIMESTAMP NULL, "
            "owner TEXT NULL)")
        conn.execute(
            "CREATE TABLE IF NOT EXISTS audit ("
            "id INTEGER PRIMARY KEY AUTOINCREMENT, "
            "number VARCHAR(8) NOT NULL, "
            "action VARCHAR(16) NOT NULL, "
            "at TIMESTAMP NOT NULL, "
            "detail TEXT NULL)")
        row = conn.execute("SELECT COUNT(*) AS c FROM seat").fetchone()
        if row["c"] == 0:
            conn.executemany(
                "INSERT OR IGNORE INTO seat (id, number, status) VALUES (?, ?, ?)",
                ((i, f"{i:04d}", SEED_STATUS) for i in range(first_seat, first_seat + seats)),
            )
        conn.execute(
            "CREATE TABLE IF NOT EXISTS booking_totals ("
            "id INTEGER PRIMARY KEY CHECK (id = 1), occupied INTEGER NOT NULL)"
        )
        conn.execute(
            "INSERT INTO booking_totals (id, occupied) "
            "VALUES (1, (SELECT COUNT(*) FROM seat WHERE status < 1)) "
            "ON CONFLICT(id) DO UPDATE SET occupied = excluded.occupied"
        )
        conn.execute("COMMIT")
    finally:
        conn.close()
    _logger.info("数据库就绪: %s", DB_PATH)


# ---------------------------------------------------------------------------
# 身份快照（auth snapshot）
# ---------------------------------------------------------------------------
# 统一身份目录的内存投影：每个请求都要先查快照确认调用方身份有效，
# 避免每次都回源身份服务。快照构建是纯 CPU 重活（要对全目录逐行
# 规范化+哈希链校验），所以做成后台重建 + 全局共享。
#
# 并发安全说明：快照对象本身不可变，安装用一次性赋值，Python 的
# 引用赋值是原子的，读者要么拿到旧版要么拿到新版，不会拿到半个。

class Snapshot:
    __slots__ = ("generation", "digest", "built_at", "entries")

    def __init__(self, generation: int, digest: str, entries: dict):
        self.generation = generation
        self.digest = digest
        self.built_at = utc_now_iso()
        self.entries = entries


_snapshot_lock = threading.Lock()
_snapshot: Snapshot | None = None


def build_directory_snapshot(generation: int) -> Snapshot:
    """重建身份快照：逐行规范化 + 哈希链 + 索引，CPU 密集。"""
    entries: dict[str, str] = {}
    chain = hashlib.sha256()
    # 8000 条身份记录 × 每行规范化与两轮哈希（模拟真实目录投影成本）
    for i in range(8000):
        raw = f"uid:{i:05d}|name:user{i:05d}|dept:dept{i % 37:02d}|role:student"
        normalized = raw.strip().lower().replace("|", ";")
        chain.update(normalized.encode("utf-8"))
        check = hashlib.sha256(normalized.encode("utf-8")).hexdigest()
        entries[f"u{i:05d}"] = check[:16]
    return Snapshot(generation, chain.hexdigest()[:32], entries)


def install_snapshot(snap: Snapshot) -> None:
    global _snapshot
    with _snapshot_lock:
        _snapshot = snap
    bump("snapshot_rebuilt")
    _logger.info("auth snapshot installed: generation=%d digest=%s entries=%d",
                 snap.generation, snap.digest, len(snap.entries))


def require_identity() -> bool:
    """请求鉴权：快照必须存在；不在则记为不可用。"""
    with _snapshot_lock:
        snap = _snapshot
    if snap is None:
        return False
    # 真实系统里这里会校验调用方 token 是否在目录内，教学版传入即合法
    return True


# ---------------------------------------------------------------------------
# 资源看门狗（watchdog）
# ---------------------------------------------------------------------------
# 记录数据库连接创建的速率。身份目录由业务变更驱动更新。

_conn_counter_lock = threading.Lock()
_connections_recent = 0  # 最近一个巡检周期内打开的数据库连接数


def note_connection_opened() -> None:
    global _connections_recent
    with _conn_counter_lock:
        _connections_recent += 1


def watchdog_loop() -> None:
    """记录连接高峰，供容量测试对照。"""
    global _connections_recent
    while True:
        time.sleep(1.0)
        with _conn_counter_lock:
            recent = _connections_recent
            _connections_recent = 0
        with _stats_lock:
            _stats["peak_connections_per_tick"] = max(_stats["peak_connections_per_tick"], recent)
            if recent > 64:
                _stats["connection_bursts"] += 1


# ---------------------------------------------------------------------------
# 业务逻辑
# ---------------------------------------------------------------------------

def validate_number(number: str) -> bool:
    """座位号格式校验：4~8 位数字。"""
    if not isinstance(number, str) or len(number) > 8:
        return False
    return bool(NUMBER_RE.match(number))


def lock_seat(number: str, user: str | None, server=None) -> tuple[int, dict]:
    """单进程内先排队，到 SQLite 事务入口时只放行一笔写入。"""
    time.sleep(AUDIT_PREPARE_SEC)
    queued_at = time.perf_counter()
    if server is not None and server.batch_writer is not None:
        return server.writer_for(number).submit(number, user, queued_at)
    with _writer_lock:
        admitted_at = time.perf_counter()
        connection = server.writer if server is not None else None
        try:
            if connection is not None:
                return commit_booking(connection, number, user)
            connection = connect()
            try:
                return commit_booking(connection, number, user)
            finally:
                connection.close()
        finally:
            record_writer_section(admitted_at, [queued_at])


def record_writer_section(admitted_at, queued_times, writer_profile=None):
    section_ms = (time.perf_counter() - admitted_at) * 1000
    waits = [(admitted_at - queued_at) * 1000 for queued_at in queued_times]
    with _stats_lock:
        _stats["write_attempts"] += len(waits)
        _stats["writer_wait_total_ms"] += sum(waits)
        _stats["writer_wait_max_ms"] = max(_stats["writer_wait_max_ms"], max(waits))
        _stats["writer_section_total_ms"] += section_ms
        _stats["writer_section_max_ms"] = max(_stats["writer_section_max_ms"], section_ms)
        _stats["writer_batches"] += 1
        _stats["writer_max_batch"] = max(_stats["writer_max_batch"], len(waits))
        if writer_profile is not None:
            writer_profile["busy_ms"] += section_ms
            writer_profile["batches"] += 1
            writer_profile["attempts"] += len(waits)


@dataclass(slots=True)
class WritePhaseTimes:
    seat_ns: int = 0
    count_ns: int = 0
    audit_ns: int = 0


@dataclass(slots=True)
class BatchOccupied:
    initial: int | None = None
    current: int | None = None

    def record(self, conn: sqlite3.Connection, newly_occupied: bool) -> int:
        if self.current is None:
            self.initial = self.current = conn.execute('SELECT occupied FROM booking_totals WHERE id = 1').fetchone()[0]
        self.current += int(newly_occupied)
        return self.current

    def flush(self, conn: sqlite3.Connection):
        if self.current != self.initial:
            conn.execute('UPDATE booking_totals SET occupied = ? WHERE id = 1', (self.current,))


AuditRow = tuple[str, str, str, str]
AUDIT_INSERT = "INSERT INTO audit (number, action, at, detail) VALUES "


@lru_cache(maxsize=32)
def audit_insert_sql(row_count: int) -> str:
    return AUDIT_INSERT + ", ".join(["(?, ?, ?, ?)"] * row_count)


class FreeSeatBitmap:
    media_type = "application/vnd.seat-bitmap"

    def __init__(self, connections, cache_seconds):
        count = sum(conn.execute("SELECT COUNT(*) FROM seat").fetchone()[0] for conn in connections)
        self.bits = bytearray((count + 63) // 64 * 8)
        rows = chain.from_iterable(conn.execute("SELECT number, status FROM seat ORDER BY id")
                                   for conn in connections)
        for index, row in enumerate(rows):
            if row["number"] != f"{index + 1:04d}":
                raise ValueError("bitmap variant requires consecutive numeric seat numbers")
            if row["status"] >= STATUS_AVAILABLE_MIN:
                self.bits[index // 8] |= 1 << (index % 8)
        self.cache_seconds = cache_seconds
        self.cached = None
        self.cached_until = 0
        self.candidate_snapshot = None
        self.candidates = None
        self.lock = threading.Lock()

    def snapshot(self):
        with self.lock:
            return self.refresh_snapshot()

    def refresh_snapshot(self):
        now = time.monotonic()
        if self.cached is None or now >= self.cached_until:
            body = bytes(self.bits)
            etag = '"' + hashlib.blake2s(body, digest_size=16).hexdigest() + '"'
            self.cached = (body, etag)
            self.cached_until = now + self.cache_seconds
        return self.cached

    def candidate(self):
        with self.lock:
            body, etag = self.refresh_snapshot()
            if self.candidate_snapshot != etag:
                self.candidates = BitmapSeats(body)
                self.candidate_snapshot = etag
            return random.choice(self.candidates).encode("ascii") if self.candidates else b""

    def remove_booked(self, numbers):
        with self.lock:
            for number in numbers:
                index = int(number) - 1
                self.bits[index // 8] &= ~(1 << (index % 8))


def apply_booking(conn: sqlite3.Connection, number: str, user: str | None, phases: WritePhaseTimes,
                  batch_occupied: BatchOccupied | None = None, audit_rows: list[AuditRow] | None = None,
                  newly_unavailable: list[str] | None = None):
    """在当前事务内尝试订座，返回 HTTP 结果及是否新建了订单。"""
    seat_started = time.perf_counter_ns()
    at = utc_now_iso()
    updated = conn.execute(
        "UPDATE seat SET status = status - 1, occupy_at = ?, owner = ?"
        " WHERE number = ? AND status >= ? RETURNING status",
        (at, user, number, STATUS_AVAILABLE_MIN),
    ).fetchall()
    if not updated:
        existing = conn.execute("SELECT owner FROM seat WHERE number = ?", (number,)).fetchone()
        phases.seat_ns += time.perf_counter_ns() - seat_started
        if existing is None:
            return 404, {"number": number, "result": "not_found", "code": 404}, False
        if user is not None and existing["owner"] == user:
            return 200, {"number": number, "result": "success", "code": 0}, False
        return 409, {"number": number, "result": "conflict", "code": 409}, False

    count_started = time.perf_counter_ns()
    phases.seat_ns += count_started - seat_started
    after = updated[0]["status"]
    newly_occupied = after < STATUS_AVAILABLE_MIN
    if newly_occupied and newly_unavailable is not None:
        newly_unavailable.append(number)
    if batch_occupied is not None:
        occupied = batch_occupied.record(conn, newly_occupied)
    else:
        if newly_occupied:
            conn.execute("UPDATE booking_totals SET occupied = occupied + 1 WHERE id = 1")
        occupied = conn.execute("SELECT occupied FROM booking_totals WHERE id = 1").fetchone()[0]
    audit_started = time.perf_counter_ns()
    phases.count_ns += audit_started - count_started
    rows = (
        (number, "lock", at, json.dumps({"before": after + 1, "after": after, "user": user})),
        ("*", "snapshot", at, json.dumps({"occupied": occupied})),
    )
    if audit_rows is None:
        for row in rows:
            conn.execute(audit_insert_sql(1), row)
    else:
        audit_rows.extend(rows)
    phases.audit_ns += time.perf_counter_ns() - audit_started
    return 200, {"number": number, "result": "success", "code": 0}, True


def commit_bookings(conn: sqlite3.Connection, orders: list[tuple[str, str | None]],
                    free_seats: FreeSeatBitmap | None = None, writer_profile=None):
    """按队列次序写入，整批提交后才返回各订单的结果。"""
    phases = WritePhaseTimes()
    batch_occupied = BatchOccupied() if _stats['profile_group_counts'] else None
    audit_rows = [] if _stats['profile_group_audit'] else None
    newly_unavailable = [] if free_seats is not None else None
    try:
        begin_started = time.perf_counter_ns()
        conn.execute("BEGIN IMMEDIATE")
        begin_ns = time.perf_counter_ns() - begin_started
        try:
            results = [
                apply_booking(conn, number, user, phases, batch_occupied, audit_rows, newly_unavailable)
                for number, user in orders
            ]
            changed = sum(booked for _, _, booked in results)
            if batch_occupied is not None:
                count_started = time.perf_counter_ns()
                batch_occupied.flush(conn)
                phases.count_ns += time.perf_counter_ns() - count_started
            if audit_rows:
                audit_started = time.perf_counter_ns()
                conn.execute(audit_insert_sql(len(audit_rows)), tuple(chain.from_iterable(audit_rows)))
                phases.audit_ns += time.perf_counter_ns() - audit_started
            finish_started = time.perf_counter_ns()
            conn.execute("COMMIT" if changed else "ROLLBACK")
            finish_ns = time.perf_counter_ns() - finish_started
        except BaseException:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise

        if newly_unavailable:
            free_seats.remove_booked(newly_unavailable)

        with _stats_lock:
            _stats["committed"] += changed
            _stats["lock_success"] += changed
            _stats["conflict"] += sum(status == 409 for status, _, _ in results)
            _stats["writer_commits"] += int(bool(changed))
            _stats['profile_transactions'] += 1
            _stats['profile_begin_ns'] += begin_ns
            _stats['profile_seat_ns'] += phases.seat_ns
            _stats['profile_count_ns'] += phases.count_ns
            _stats['profile_audit_ns'] += phases.audit_ns
            _stats['profile_commit_ns' if changed else 'profile_rollback_ns'] += finish_ns
            if writer_profile is not None and changed:
                writer_profile["commits"] += 1
                writer_profile["commit_ns"] += finish_ns
                writer_profile["orders"] += changed
        return [(status, payload) for status, payload, _ in results]
    except sqlite3.OperationalError as exc:
        if "locked" in str(exc).lower() or "busy" in str(exc).lower():
            with _stats_lock:
                _stats["locked_errors"] += len(orders)
            _logger.warning("sqlite busy, client may retry: %s | orders=%d", exc, len(orders))
        else:
            _logger.error("sqlite error: %s | orders=%d", exc, len(orders))
        return [(500, {"number": number, "result": "error", "code": 500, "detail": str(exc)})
                for number, _ in orders]


def commit_booking(conn: sqlite3.Connection, number: str, user: str | None) -> tuple[int, dict]:
    return commit_bookings(conn, [(number, user)])[0]


class PendingBooking(NamedTuple):
    number: str
    user: str | None
    queued_at: float
    reply: Future


class BatchWriter:
    def __init__(self, connection, batch_size, free_seats=None):
        self.connection = connection
        self.batch_size = batch_size
        self.free_seats = free_seats
        self.profile = dict.fromkeys(("busy_ms", "batches", "attempts", "commits", "commit_ns", "orders"), 0)
        self.pending: queue.Queue[PendingBooking | None] = queue.Queue(maxsize=512)
        self.submit_lock = threading.Lock()
        self.closed = False
        self.worker = threading.Thread(target=self.run, name="booking-writer", daemon=True)
        self.worker.start()

    def submit(self, number, user, queued_at):
        request = PendingBooking(number, user, queued_at, Future())
        with self.submit_lock:
            if self.closed:
                return 503, {"number": number, "result": "error", "code": 503,
                             "detail": "writer_shutting_down"}
            self.pending.put(request)
        return request.reply.result()

    def run(self):
        stopping = False
        while not stopping:
            first = self.pending.get()
            if first is None:
                break
            batch = [first]
            # 只合并已经在等的请求。低负载时，首单无需等待凑齐。
            while len(batch) < self.batch_size:
                try:
                    pending = self.pending.get_nowait()
                except queue.Empty:
                    break
                if pending is None:
                    stopping = True
                    break
                batch.append(pending)

            admitted_at = time.perf_counter()
            try:
                results = commit_bookings(
                    self.connection, [(job.number, job.user) for job in batch], self.free_seats, self.profile
                )
            except Exception as exc:
                record_writer_section(admitted_at, [job.queued_at for job in batch], self.profile)
                for job in batch:
                    job.reply.set_exception(exc)
            else:
                record_writer_section(admitted_at, [job.queued_at for job in batch], self.profile)
                for job, result in zip(batch, results, strict=True):
                    job.reply.set_result(result)

    def close(self):
        with self.submit_lock:
            if not self.closed:
                self.closed = True
                self.pending.put(None)
        self.worker.join()


def list_seats(free_only: bool = False, *, numbers_only: bool = False,
               compact_json: bool = False, db_path=DB_PATH) -> list[dict] | list[str] | bytes:
    columns = "number" if numbers_only or compact_json else "id, number, status"
    where = " WHERE status >= ?" if free_only else ""
    params = (STATUS_AVAILABLE_MIN,) if free_only else ()
    select = f"SELECT {columns} FROM seat{where} ORDER BY id"
    conn = connect(db_path=db_path)
    try:
        if compact_json:
            raw = conn.execute(f"SELECT json_group_array(number) FROM ({select})", params).fetchone()[0]
            body = raw.encode("utf-8")
            if body.translate(None, b'0123456789[],"'):
                # Preserve the existing JSON bytes for any imported non-ASCII or escaped number.
                body = json.dumps(json.loads(raw), separators=(",", ":")).encode("utf-8")
            return body
        rows = conn.execute(select, params)
        if numbers_only:
            return [row[0] for row in rows]
        return [
            {"id": row["id"], "number": row["number"], "status": int(row["status"])}
            for row in rows
        ]
    except sqlite3.OperationalError as exc:
        if "locked" in str(exc).lower() or "busy" in str(exc).lower():
            bump("locked_errors")
        _logger.warning("sqlite transient error on list: %s", exc)
        raise
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# HTTP 层
# ---------------------------------------------------------------------------

STATUS_HTML = """<!doctype html><html lang="zh"><head><meta charset="utf-8"><title>座位状态</title>
<style>body{font-family:sans-serif;margin:16px}#grid{display:flex;flex-wrap:wrap;gap:6px}
.seat{width:56px;padding:6px 0;text-align:center;border-radius:4px;font-size:13px;border:1px solid}
.free{background:#d4f8d4;border-color:#2a9d2a;color:#145214}
.taken{background:#f8d4d4;border-color:#b33;color:#6b1111;text-decoration:line-through}
canvas{max-width:100%;height:auto;image-rendering:pixelated}
</style></head><body><h2>座位状态</h2>
<p><span class="free">空闲</span> <span class="taken">已占用</span></p>
<p id="summary" aria-live="polite">加载中…</p><div id="grid"></div>
<canvas id="map" aria-label="座位状态色图" hidden></canvas>
<script>
const summary = document.getElementById('summary');
const grid = document.getElementById('grid');
const map = document.getElementById('map');
async function load(){
  try {
    const response = await fetch('/api/v1/list', {cache: 'no-store'});
    if (!response.ok) throw new Error('HTTP ' + response.status);
    const seats = await response.json();
    const free = seats.filter(s => s.status >= 1).length;
    summary.textContent = '总数 ' + seats.length + '，空闲 ' + free + '，已占用 ' + (seats.length - free);
    if (seats.length <= 1500) {
      map.hidden = true;
      grid.innerHTML = seats.map(s =>
        '<div class="seat ' + (s.status >= 1 ? 'free' : 'taken') + '">' + s.number + '</div>').join('');
    } else {
      grid.replaceChildren();
      map.hidden = false;
      const columns = Math.ceil(Math.sqrt(seats.length));
      map.width = columns * 4;
      map.height = Math.ceil(seats.length / columns) * 4;
      const ctx = map.getContext('2d');
      seats.forEach((seat, i) => {
        ctx.fillStyle = seat.status >= 1 ? '#70bf83' : '#da6c6c';
        ctx.fillRect((i % columns) * 4, Math.floor(i / columns) * 4, 4, 4);
      });
    }
  } catch (error) {
    summary.textContent = '暂时无法刷新，将继续尝试';
  } finally {
    setTimeout(load, 350);
  }
}
load();
</script></body></html>"""


def accepts_gzip(header: str) -> bool:
    qualities = {}
    for entry in header.split(","):
        coding, *parameters = entry.strip().lower().split(";")
        coding = coding.strip()
        if coding not in ("gzip", "*"):
            continue
        quality = 1.0
        for parameter in parameters:
            key, _, value = parameter.strip().partition("=")
            if key == "q":
                try:
                    quality = float(value)
                except ValueError:
                    quality = 0.0
                break
        qualities[coding] = quality if 0 <= quality <= 1 else 0.0
    return qualities.get("gzip", qualities.get("*", 0.0)) > 0.0


class SeatHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    disable_nagle_algorithm = True

    def log_request(self, code="-", size="-") -> None:
        if code not in (200, 304, 409):
            super().log_request(code, size)

    def log_message(self, fmt: str, *args) -> None:  # noqa: A003
        _logger.info("access " + fmt, *args)

    def _send_json(self, status: int, payload) -> None:
        body = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        self._send_body(status, body, "application/json; charset=utf-8")

    def _send_html(self, status: int, html: str) -> None:
        self._send_body(status, html.encode("utf-8"), "text/html; charset=utf-8")

    def _send_body(self, status: int, body: bytes, content_type: str, etag: str | None = None,
                   *, encoded: bool = False, negotiated: bool = False, no_store: bool = False) -> None:
        try:
            self.send_response(status)
            if status != 304:
                self.send_header("Content-Type", content_type)
                self.send_header("Content-Length", str(len(body)))
                if encoded:
                    self.send_header("Content-Encoding", "gzip")
            if negotiated:
                self.send_header("Vary", "Accept-Encoding")
            if etag is not None:
                self.send_header("ETag", etag)
                self.send_header("Cache-Control", "private, no-cache")
            if no_store:
                self.send_header("Cache-Control", "no-store")
            if self.close_connection:
                self.send_header("Connection", "close")
            self.end_headers()
            if status != 304:
                self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def _read_json(self) -> dict | None:
        try:
            length = int(self.headers.get("Content-Length") or 0)
        except ValueError:
            self.close_connection = True
            return None
        if length <= 0 or length > 4096:
            self.close_connection = True
            return None
        try:
            return json.loads(self.rfile.read(length).decode("utf-8"))
        except (ValueError, UnicodeDecodeError):
            return None

    def _auth_gate(self) -> bool:
        """所有业务请求的入口鉴权。返回 True 表示放行。"""
        if require_identity():
            return True
        bump("unavailable_503")
        self._send_json(503, {"result": "error", "code": 503,
                              "detail": "identity_snapshot_unavailable"})
        return False

    def do_GET(self) -> None:  # noqa: N802
        parsed = urlparse(self.path)
        if parsed.path == "/status":
            self._send_html(200, STATUS_HTML)
            return
        if parsed.path == "/api/v1/dbstats":
            with _stats_lock:
                snapshot = dict(_stats)
                snapshot["writers"] = [writer.profile.copy() for writer in self.server.writers]
            snapshot["optimized"] = True
            self._send_json(200, snapshot)
            return
        if parsed.path == "/api/v1/list":
            if not self._auth_gate():
                return
            query = parse_qs(parsed.query)
            free_only = query.get("free", ["0"])[0] == "1"
            response_format = query.get("format", [""])[0]
            if free_only and response_format == "candidate" and self.server.free_seats is not None:
                self._send_body(200, self.server.free_seats.candidate(), "text/plain; charset=ascii",
                                no_store=True)
                return
            bitmap = free_only and response_format == "bitmap" and self.server.free_seats is not None
            numbers_only = free_only and response_format == "numbers"
            negotiated = numbers_only and self.server.gzip_seat_lists
            encoded = negotiated and accepts_gzip(",".join(self.headers.get_all("Accept-Encoding", [])))
            try:
                if bitmap:
                    body, etag = self.server.free_seats.snapshot()
                    content_type = FreeSeatBitmap.media_type
                else:
                    body, etag = self.server.seat_list(free_only=free_only, numbers_only=numbers_only,
                                                       encoded=encoded)
                    content_type = "application/json; charset=utf-8"
                not_modified = False
                if etag is not None:
                    condition = self.headers.get("If-None-Match", "").strip()
                    tags = re.findall(r'(?:W/)?"[^"]*"', condition)
                    not_modified = condition == "*" or any(tag.removeprefix("W/") == etag for tag in tags)
                self._send_body(304 if not_modified else 200, body, content_type, etag,
                                encoded=encoded, negotiated=negotiated)
            except sqlite3.OperationalError as exc:
                self._send_json(500, {"result": "error", "code": 500,
                                      "detail": str(exc)})
            return
        self._send_json(404, {"result": "not_found", "code": 404})

    def do_POST(self) -> None:  # noqa: N802
        parsed = urlparse(self.path)
        if parsed.path != "/api/v1/lock":
            self.close_connection = True
            self._send_json(404, {"result": "not_found", "code": 404})
            return
        payload = self._read_json()
        if not self._auth_gate():
            return
        number = payload.get("number") if isinstance(payload, dict) else None
        user = payload.get("user") if isinstance(payload, dict) else None
        if user is not None and not isinstance(user, str):
            user = str(user)
        if not validate_number(number or ""):
            self._send_json(404, {"number": number, "result": "not_found",
                                  "code": 404})
            return
        try:
            status, body = lock_seat(number, user, self.server)
        except sqlite3.Error as exc:
            _logger.error("unexpected sqlite error: %s | number=%s", exc, number)
            self._send_json(500, {"number": number, "result": "error",
                                  "code": 500, "detail": str(exc)})
            return
        self._send_json(status, body)


class SeatHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    request_queue_size = 512
    background_key = (True, True, True)
    max_background_age_s = 0.5

    def __init__(self, address, handler, list_cache_ms=0, reuse_writer=False, conditional_list=False,
                 write_batch_size=1, project_seat_numbers=False, gzip_seat_lists=False,
                 sql_json_seat_lists=False, db_paths=(DB_PATH,), seats_per_shard=DEFAULT_SEATS):
        self.writer = None
        self.batch_writer = None
        self.free_seats = None
        self.db_paths = db_paths
        self.seats_per_shard = seats_per_shard
        self.connections = []
        self.writers = []
        self.snapshot_condition = threading.Condition()
        self.snapshot_stop = threading.Event()
        self.snapshot_thread = None
        super().__init__(address, handler)
        self.list_cache_s = list_cache_ms / 1000
        self.conditional_list = conditional_list
        self.project_seat_numbers = project_seat_numbers
        self.gzip_seat_lists = gzip_seat_lists
        self.sql_json_seat_lists = sql_json_seat_lists
        self.list_cache = {}
        self.cache_lock = threading.Lock()
        bitmap_reads = os.getenv("SEAT_STUDY_BITMAP_READ") == "1"
        if bitmap_reads and (not reuse_writer or write_batch_size < 2):
            self.server_close()
            raise ValueError("bitmap reads require batch writers")
        if reuse_writer:
            try:
                tuning = os.environ["SEAT_STUDY_WRITER_TUNING"]
                for path in self.db_paths:
                    connection = connect(shared=True, db_path=path)
                    self.connections.append(connection)
                    if tuning == "checkpoint":
                        connection.execute("PRAGMA synchronous = FULL")
                        connection.execute("PRAGMA wal_autocheckpoint = 10000")
                    elif tuning == "normal":
                        connection.execute("PRAGMA synchronous = NORMAL")
                    else:
                        raise ValueError("unknown isolated tuning experiment")
                self.writer = self.connections[0]
                _stats["writer_synchronous"] = self.writer.execute("PRAGMA synchronous").fetchone()[0]
                _stats["writer_checkpoint_pages"] = self.writer.execute("PRAGMA wal_autocheckpoint").fetchone()[0]
                _stats["shard_synchronous"] = [
                    conn.execute("PRAGMA synchronous").fetchone()[0] for conn in self.connections
                ]
                _stats["shard_checkpoint_pages"] = [
                    conn.execute("PRAGMA wal_autocheckpoint").fetchone()[0] for conn in self.connections
                ]
                if bitmap_reads:
                    self.free_seats = FreeSeatBitmap(self.connections, self.list_cache_s)
                _stats["free_bitmap_enabled"] = bitmap_reads
                if write_batch_size > 1:
                    for conn in self.connections:
                        self.writers.append(BatchWriter(conn, write_batch_size, self.free_seats))
                    self.batch_writer = self.writers[0]
            except BaseException:
                self.server_close()
                raise
        if os.getenv('SEAT_STUDY_BACKGROUND') == '1':
            if not (self.list_cache_s and self.gzip_seat_lists and self.sql_json_seat_lists):
                self.server_close()
                raise ValueError('background snapshot requires cached, gzipped SQLite JSON')
            self.snapshot_thread = threading.Thread(target=self.refresh_compact_snapshots,
                                                    name='seat-snapshot-refresh', daemon=True)
            self.snapshot_thread.start()
            _stats['compact_background_active'] = True

    def server_close(self):
        self.snapshot_stop.set()
        with self.snapshot_condition:
            self.snapshot_condition.notify_all()
        if self.snapshot_thread is not None:
            self.snapshot_thread.join()
        super().server_close()
        for writer in self.writers:
            writer.close()
        with _writer_lock:
            for connection in self.connections:
                connection.close()
            self.connections.clear()
            self.writer = None

    def writer_for(self, number):
        if len(self.writers) == 1:
            return self.writers[0]
        shard = min(max((int(number) - 1) // self.seats_per_shard, 0), len(self.writers) - 1)
        return self.writers[shard]

    def seat_list(self, free_only, numbers_only=False, *, encoded=False):
        if not self.list_cache_s:
            return self.list_representation(free_only, numbers_only, encoded=encoded)
        key = (free_only, numbers_only, encoded)
        request_started = time.monotonic()
        if self.snapshot_thread is not None and key == self.background_key:
            entry = self.background_snapshot()
            return self.observe_compact_snapshot(entry, request_started)

        entry = self.list_cache.get(key)
        if not entry or request_started - entry[0] > self.list_cache_s:
            with self.cache_lock:
                entry = self.list_cache.get(key)
                if not entry or time.monotonic() - entry[0] > self.list_cache_s:
                    entry = self.build_snapshot(key)
                    self.list_cache[key] = entry
        if key == self.background_key:
            return self.observe_compact_snapshot(entry, request_started)
        return entry[1]

    def build_snapshot(self, key):
        free_only, numbers_only, encoded = key
        started = time.monotonic()
        representation = self.list_representation(free_only, numbers_only, encoded=encoded)
        published_at = time.monotonic()
        if numbers_only:
            elapsed_ms = (published_at - started) * 1000
            with _stats_lock:
                _stats['compact_rebuilds'] += 1
                _stats['compact_rebuild_total_ms'] += elapsed_ms
                _stats['compact_rebuild_max_ms'] = max(_stats['compact_rebuild_max_ms'], elapsed_ms)
        return published_at, representation, started

    def refresh_compact_snapshots(self):
        while not self.snapshot_stop.is_set():
            try:
                entry = self.build_snapshot(self.background_key)
            except sqlite3.OperationalError:
                bump('compact_background_failures')
            else:
                with self.snapshot_condition:
                    self.list_cache[self.background_key] = entry
                    self.snapshot_condition.notify_all()
            self.snapshot_stop.wait(self.list_cache_s)

    def usable_background_snapshot(self):
        entry = self.list_cache.get(self.background_key)
        if entry and time.monotonic() - entry[2] <= self.max_background_age_s:
            return entry
        return None

    def background_snapshot(self):
        entry = self.usable_background_snapshot()
        if entry:
            return entry
        bump('compact_background_waits')
        with self.snapshot_condition:
            ready = self.snapshot_condition.wait_for(
                lambda: self.snapshot_stop.is_set() or self.usable_background_snapshot(), timeout=2.0)
            if ready and not self.snapshot_stop.is_set():
                return ready
        raise sqlite3.OperationalError('no fresh background seat snapshot')

    def observe_compact_snapshot(self, entry, request_started):
        now = time.monotonic()
        age_ms = (now - entry[2]) * 1000
        wait_ms = (now - request_started) * 1000
        with _stats_lock:
            _stats['compact_observations'] += 1
            _stats['compact_age_sum_ms'] += age_ms
            _stats['compact_age_max_ms'] = max(_stats['compact_age_max_ms'], age_ms)
            _stats['compact_selection_sum_ms'] += wait_ms
            _stats['compact_selection_max_ms'] = max(_stats['compact_selection_max_ms'], wait_ms)
        return entry[1]

    def list_representation(self, free_only, numbers_only, *, encoded=False):
        if numbers_only and self.sql_json_seat_lists:
            bodies = (list_seats(free_only, compact_json=True, db_path=path) for path in self.db_paths)
            body = b"[" + b",".join(body[1:-1] for body in bodies if body != b"[]") + b"]"
        else:
            if numbers_only and self.project_seat_numbers:
                payload = [number for path in self.db_paths
                           for number in list_seats(free_only, numbers_only=True, db_path=path)]
            else:
                seats = [seat for path in self.db_paths for seat in list_seats(free_only, db_path=path)]
                payload = [seat["number"] for seat in seats] if numbers_only else seats
            body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        if encoded:
            body = gzip.compress(body, compresslevel=1, mtime=0)
        etag = f'"{hashlib.sha256(body).hexdigest()}"' if numbers_only and self.conditional_list else None
        return body, etag


def main() -> int:
    parser = argparse.ArgumentParser(description="seatlock-bootstrap 座位锁定服务（课后作业起点版）")
    parser.add_argument("--port", type=int, default=19120)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--seats", type=int, default=DEFAULT_SEATS)
    parser.add_argument("--shards", type=int, choices=(1, 2), default=1)
    parser.add_argument("--list-cache-ms", type=int, choices=range(1001), metavar="0..1000", default=0)
    parser.add_argument("--conditional-list", action="store_true",
                        help="为空闲座位编号清单启用 ETag 条件请求")
    parser.add_argument("--reuse-writer", action="store_true",
                        help="在单写队列后复用同一 SQLite 写连接")
    parser.add_argument("--write-batch-size", type=int, choices=range(1, 33), default=1, metavar="1..32",
                        help="一次提交最多合并多少个已排队的下单请求")
    parser.add_argument("--project-seat-numbers", action="store_true",
                        help="紧凑空座清单直接从 SQLite 读取座位编号")
    parser.add_argument("--gzip-seat-lists", action="store_true",
                        help="为明确接受 gzip 的客户端预压缩并缓存紧凑空座清单")
    parser.add_argument("--sql-json-seat-lists", action="store_true",
                        help="在 SQLite 内生成紧凑空座 JSON")
    args = parser.parse_args()
    if args.write_batch_size > 1 and not args.reuse_writer:
        parser.error("--write-batch-size > 1 requires --reuse-writer")

    if args.shards > 1 and (args.seats < args.shards or args.write_batch_size < 2
                            or os.getenv("SEAT_STUDY_BITMAP_READ") != "1"):
        parser.error("two shards require at least two seats and bitmap batch writers")
    db_paths = (DB_PATH,) if args.shards == 1 else (DB_PATH, DB_PATH.with_name("seat-2.db"))
    seats_per_shard = (args.seats + args.shards - 1) // args.shards
    for index, path in enumerate(db_paths):
        offset = index * seats_per_shard
        init_db(min(seats_per_shard, args.seats - offset), path, offset + 1)

    # 启动即建一次快照，服务起来就是可用的
    install_snapshot(build_directory_snapshot(1))
    threading.Thread(target=watchdog_loop, daemon=True,
                     name="resource-watchdog").start()

    server = SeatHTTPServer((args.host, args.port), SeatHandler, args.list_cache_ms,
                            args.reuse_writer, args.conditional_list, args.write_batch_size,
                            project_seat_numbers=args.project_seat_numbers,
                            gzip_seat_lists=args.gzip_seat_lists,
                            sql_json_seat_lists=args.sql_json_seat_lists,
                            db_paths=db_paths, seats_per_shard=seats_per_shard)
    _logger.info("seatlock-bootstrap listening on http://%s:%d (threads, stdlib, watchdog)",
                 args.host, args.port)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
