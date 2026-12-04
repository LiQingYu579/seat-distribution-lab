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
import queue
import re
import sqlite3
import sys
import threading
import time
from concurrent.futures import Future
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import NamedTuple
from urllib.parse import parse_qs, urlparse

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
}


def bump(key: str) -> None:
    with _stats_lock:
        _stats[key] += 1


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


# ---------------------------------------------------------------------------
# SQLite 连接管理
# ---------------------------------------------------------------------------
def connect(*, shared=False) -> sqlite3.Connection:
    note_connection_opened()
    conn = sqlite3.connect(DB_PATH, timeout=WRITE_WAIT_SEC, autocommit=True, check_same_thread=not shared)
    conn.row_factory = sqlite3.Row
    return conn


def init_db(seats: int) -> None:
    conn = sqlite3.connect(DB_PATH, timeout=5.0, autocommit=True)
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
                "INSERT OR IGNORE INTO seat (number, status) VALUES (?, ?)",
                [(f"{i:04d}", SEED_STATUS) for i in range(1, seats + 1)],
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
        return server.batch_writer.submit(number, user, queued_at)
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


def record_writer_section(admitted_at, queued_times):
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


def apply_booking(conn: sqlite3.Connection, number: str, user: str | None):
    """在当前事务内尝试订座，返回 HTTP 结果及是否新建了订单。"""
    at = utc_now_iso()
    updated = conn.execute(
        "UPDATE seat SET status = status - 1, occupy_at = ?, owner = ?"
        " WHERE number = ? AND status >= ? RETURNING status",
        (at, user, number, STATUS_AVAILABLE_MIN),
    ).fetchall()
    if not updated:
        existing = conn.execute("SELECT owner FROM seat WHERE number = ?", (number,)).fetchone()
        if existing is None:
            return 404, {"number": number, "result": "not_found", "code": 404}, False
        if user is not None and existing["owner"] == user:
            return 200, {"number": number, "result": "success", "code": 0}, False
        return 409, {"number": number, "result": "conflict", "code": 409}, False

    after = updated[0]["status"]
    if after < STATUS_AVAILABLE_MIN:
        conn.execute("UPDATE booking_totals SET occupied = occupied + 1 WHERE id = 1")
    occupied = conn.execute("SELECT occupied FROM booking_totals WHERE id = 1").fetchone()[0]
    conn.execute(
        "INSERT INTO audit (number, action, at, detail) VALUES (?, ?, ?, ?)",
        (number, "lock", at, json.dumps({"before": after + 1, "after": after, "user": user})),
    )
    conn.execute(
        "INSERT INTO audit (number, action, at, detail) VALUES (?, ?, ?, ?)",
        ("*", "snapshot", at, json.dumps({"occupied": occupied})),
    )
    return 200, {"number": number, "result": "success", "code": 0}, True


def commit_bookings(conn: sqlite3.Connection, orders: list[tuple[str, str | None]]):
    """按队列次序写入，整批提交后才返回各订单的结果。"""
    try:
        conn.execute("BEGIN IMMEDIATE")
        try:
            results = [apply_booking(conn, number, user) for number, user in orders]
            changed = sum(booked for _, _, booked in results)
            conn.execute("COMMIT" if changed else "ROLLBACK")
        except BaseException:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise

        with _stats_lock:
            _stats["committed"] += changed
            _stats["lock_success"] += changed
            _stats["conflict"] += sum(status == 409 for status, _, _ in results)
            _stats["writer_commits"] += int(bool(changed))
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
    def __init__(self, connection, batch_size):
        self.connection = connection
        self.batch_size = batch_size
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
                results = commit_bookings(self.connection, [(job.number, job.user) for job in batch])
            except Exception as exc:
                record_writer_section(admitted_at, [job.queued_at for job in batch])
                for job in batch:
                    job.reply.set_exception(exc)
            else:
                record_writer_section(admitted_at, [job.queued_at for job in batch])
                for job, result in zip(batch, results, strict=True):
                    job.reply.set_result(result)

    def close(self):
        with self.submit_lock:
            if not self.closed:
                self.closed = True
                self.pending.put(None)
        self.worker.join()


def list_seats(free_only: bool = False, *, numbers_only: bool = False,
               compact_json: bool = False) -> list[dict] | list[str] | bytes:
    columns = "number" if numbers_only or compact_json else "id, number, status"
    where = " WHERE status >= ?" if free_only else ""
    params = (STATUS_AVAILABLE_MIN,) if free_only else ()
    select = f"SELECT {columns} FROM seat{where} ORDER BY id"
    conn = connect()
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


def seat_map():
    conn = connect()
    try:
        states, free = conn.execute(
            "SELECT COALESCE(group_concat(available, ''), ''), COALESCE(SUM(available), 0) "
            "FROM (SELECT status >= ? AS available FROM seat ORDER BY id)",
            (STATUS_AVAILABLE_MIN,),
        ).fetchone()
        return {"states": states, "free": free}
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
let compactMap = true;
let mapFrame;

function drawMap(states, free) {
  const columns = Math.ceil(Math.sqrt(states.length));
  const rows = Math.ceil(states.length / columns);
  if (!mapFrame || map.width !== columns || map.height !== rows) {
    map.width = columns;
    map.height = rows;
    map.style.width = (columns * 4) + 'px';
    map.dataset.seatPixelSize = '1';
    mapFrame = map.getContext('2d').createImageData(columns, rows);
  }
  const pixels = mapFrame.data;
  for (let i = 0; i < states.length; i++) {
    const available = states.charCodeAt(i) === 49;
    const pixel = i * 4;
    pixels[pixel] = available ? 112 : 218;
    pixels[pixel+1] = available ? 191 : 108;
    pixels[pixel+2] = available ? 131 : 108;
    pixels[pixel+3] = 255;
  }
  map.getContext('2d').putImageData(mapFrame, 0, 0);
  map.hidden = false;
  summary.textContent = '总数 ' + states.length + '，空闲 ' + free + '，已占用 ' + (states.length - free);
}

async function load(){
  try {
    if (compactMap) {
      const overview = await fetch('/api/v1/seat-map', {cache: 'no-store'});
      if (!overview.ok) throw new Error('HTTP ' + overview.status);
      const {states, free} = await overview.json();
      if (states.length > 1500) {
        drawMap(states, free);
        return;
      }
      compactMap = false;
    }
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

    def log_message(self, fmt: str, *args) -> None:  # noqa: A003
        _logger.info("access " + fmt, *args)

    def _send_json(self, status: int, payload) -> None:
        body = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        self._send_body(status, body, "application/json; charset=utf-8")

    def _send_html(self, status: int, html: str) -> None:
        self._send_body(status, html.encode("utf-8"), "text/html; charset=utf-8")

    def _send_body(self, status: int, body: bytes, content_type: str, etag: str | None = None,
                   *, encoded: bool = False, negotiated: bool = False) -> None:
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
            snapshot["optimized"] = True
            self._send_json(200, snapshot)
            return
        if parsed.path == "/api/v1/seat-map":
            if not self._auth_gate():
                return
            try:
                self._send_json(200, seat_map())
            except sqlite3.OperationalError as exc:
                self._send_json(500, {"result": "error", "code": 500, "detail": str(exc)})
            return
        if parsed.path == "/api/v1/list":
            if not self._auth_gate():
                return
            query = parse_qs(parsed.query)
            free_only = query.get("free", ["0"])[0] == "1"
            numbers_only = free_only and query.get("format", [""])[0] == "numbers"
            negotiated = numbers_only and self.server.gzip_seat_lists
            encoded = negotiated and accepts_gzip(",".join(self.headers.get_all("Accept-Encoding", [])))
            try:
                body, etag = self.server.seat_list(free_only=free_only, numbers_only=numbers_only, encoded=encoded)
                not_modified = False
                if etag is not None:
                    condition = self.headers.get("If-None-Match", "").strip()
                    tags = re.findall(r'(?:W/)?"[^"]*"', condition)
                    not_modified = condition == "*" or any(tag.removeprefix("W/") == etag for tag in tags)
                self._send_body(304 if not_modified else 200, body, "application/json; charset=utf-8", etag,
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

    def __init__(self, address, handler, list_cache_ms=0, reuse_writer=False, conditional_list=False,
                 write_batch_size=1, project_seat_numbers=False, gzip_seat_lists=False,
                 sql_json_seat_lists=False):
        self.writer = None
        self.batch_writer = None
        super().__init__(address, handler)
        self.list_cache_s = list_cache_ms / 1000
        self.conditional_list = conditional_list
        self.project_seat_numbers = project_seat_numbers
        self.gzip_seat_lists = gzip_seat_lists
        self.sql_json_seat_lists = sql_json_seat_lists
        self.list_cache = {}
        self.cache_lock = threading.Lock()
        if reuse_writer:
            try:
                self.writer = connect(shared=True)
                _stats["writer_synchronous"] = self.writer.execute("PRAGMA synchronous").fetchone()[0]
                if write_batch_size > 1:
                    self.batch_writer = BatchWriter(self.writer, write_batch_size)
            except BaseException:
                self.server_close()
                raise

    def server_close(self):
        super().server_close()
        if self.batch_writer is not None:
            self.batch_writer.close()
        with _writer_lock:
            if self.writer is not None:
                self.writer.close()
                self.writer = None

    def seat_list(self, free_only, numbers_only=False, *, encoded=False):
        if not self.list_cache_s:
            return self.list_representation(free_only, numbers_only, encoded=encoded)
        key = (free_only, numbers_only, encoded)
        entry = self.list_cache.get(key)
        if entry and time.monotonic() - entry[0] <= self.list_cache_s:
            return entry[1]
        with self.cache_lock:
            entry = self.list_cache.get(key)
            now = time.monotonic()
            if not entry or now - entry[0] > self.list_cache_s:
                representation = self.list_representation(free_only, numbers_only, encoded=encoded)
                # 刷新可能比缓存期限还长。清单从可用时开始计龄。
                published_at = time.monotonic()
                entry = (published_at, representation)
                self.list_cache[key] = entry
                if numbers_only:
                    elapsed_ms = (published_at - now) * 1000
                    with _stats_lock:
                        _stats["compact_rebuilds"] += 1
                        _stats["compact_rebuild_total_ms"] += elapsed_ms
                        _stats["compact_rebuild_max_ms"] = max(_stats["compact_rebuild_max_ms"], elapsed_ms)
            return entry[1]

    def list_representation(self, free_only, numbers_only, *, encoded=False):
        if numbers_only and self.sql_json_seat_lists:
            body = list_seats(free_only, compact_json=True)
        else:
            if numbers_only and self.project_seat_numbers:
                payload = list_seats(free_only, numbers_only=True)
            else:
                seats = list_seats(free_only)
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

    init_db(args.seats)

    # 启动即建一次快照，服务起来就是可用的
    install_snapshot(build_directory_snapshot(1))
    threading.Thread(target=watchdog_loop, daemon=True,
                     name="resource-watchdog").start()

    server = SeatHTTPServer((args.host, args.port), SeatHandler, args.list_cache_ms,
                            args.reuse_writer, args.conditional_list, args.write_batch_size,
                            project_seat_numbers=args.project_seat_numbers,
                            gzip_seat_lists=args.gzip_seat_lists,
                            sql_json_seat_lists=args.sql_json_seat_lists)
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
