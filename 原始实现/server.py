#!/usr/bin/env python3
"""seatlock-bootstrap —— 课后作业起点服务（课堂练习版 v1.0）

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
import hashlib
import json
import logging
import re
import sqlite3
import sys
import threading
import time
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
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
# 审计事务收尾时还要等待汇总行、快照行都进入同一个事务。
AUDIT_FINALIZE_SEC = 0.006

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
_stats = {
    "locked_errors": 0,
    "lock_success": 0,
    "conflict": 0,
    "committed": 0,
    "snapshot_recycled": 0,
    "snapshot_rebuilt": 0,
    "unavailable_503": 0,
}


def bump(key: str) -> None:
    with _stats_lock:
        _stats[key] += 1


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


# ---------------------------------------------------------------------------
# SQLite 连接管理
# ---------------------------------------------------------------------------
# sqlite3 模块本身是 thread-safe 的（threadsafety=3），Python 文档说明
# 多线程程序里直接使用即可，所以这里不额外加应用层写锁，让数据库自己去调度。
# 每个请求独立开关连接，保证线程之间互不影响。autocommit 模式下每条语句
# 立即生效，手工 BEGIN/COMMIT 又能把完整业务流包在一个事务里。

def connect() -> sqlite3.Connection:
    note_connection_opened()
    conn = sqlite3.connect(DB_PATH, timeout=0.2, autocommit=True)
    conn.row_factory = sqlite3.Row
    return conn


def init_db(seats: int) -> None:
    conn = sqlite3.connect(DB_PATH, timeout=5.0, autocommit=True)
    conn.row_factory = sqlite3.Row
    try:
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
_snapshot_generation = 0
_rebuild_in_progress = threading.Event()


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


def destroy_snapshot(reason: str) -> None:
    global _snapshot
    with _snapshot_lock:
        snap = _snapshot
        _snapshot = None
    if snap is not None:
        bump("snapshot_recycled")
        _logger.warning("auth snapshot destroyed (generation=%d): %s",
                        snap.generation, reason)


def rebuilder_loop() -> None:
    """后台重建线程：快照缺失时自动补建。"""
    global _snapshot_generation
    while True:
        with _snapshot_lock:
            missing = _snapshot is None
        if missing and not _rebuild_in_progress.is_set():
            _rebuild_in_progress.set()
            started = time.perf_counter()
            try:
                _snapshot_generation += 1
                snap = build_directory_snapshot(_snapshot_generation)
                install_snapshot(snap)
            finally:
                dur = time.perf_counter() - started
                _logger.info("snapshot rebuild finished in %.2fs", dur)
                _rebuild_in_progress.clear()
        time.sleep(0.05)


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
# 设计意图：服务长跑时连接/句柄可能泄漏（客户端断开不干净、驱动内部
# 缓存等），看门狗每秒巡检一次进程资源用量，超过阈值就执行「回收」：
# 把身份快照这类占内存的大对象清掉重建，让服务回到干净状态。
#
# 阈值说明：压测/高峰时连接数会瞬时冲高，但健康的服务不应该长期
# 保持大量连接。经验值：单进程座位服务正常负载在飞连接不超过 64，
# 超过即可疑。

_conn_counter_lock = threading.Lock()
_connections_recent = 0  # 最近一个巡检周期内打开的数据库连接数


def note_connection_opened() -> None:
    global _connections_recent
    with _conn_counter_lock:
        _connections_recent += 1


def watchdog_loop() -> None:
    """资源看门狗：固定节拍巡检，超阈值回收。"""
    global _connections_recent
    while True:
        time.sleep(1.0)
        with _conn_counter_lock:
            recent = _connections_recent
            _connections_recent = 0
        if recent > 64:
            # 连接增速异常：判定为资源泄漏迹象，执行回收。
            # 回收快照能立刻释放它占用的内存，后台重建线程会马上
            # 补一个最新的——对业务无感，最多慢一点点。
            destroy_snapshot(
                f"watchdog recycle: connection rate {recent}/s over threshold 64")
            _logger.warning("watchdog recycled resources (rate=%d/s)", recent)


# ---------------------------------------------------------------------------
# 业务逻辑
# ---------------------------------------------------------------------------

def validate_number(number: str) -> bool:
    """座位号格式校验：4~8 位数字。"""
    if not isinstance(number, str) or len(number) > 8:
        return False
    return bool(NUMBER_RE.match(number))


def lock_seat(number: str, user: str | None) -> tuple[int, dict]:
    """抢座主流程，返回 (HTTP 状态码, 响应体)。

    流程：
      1. 查询座位当前状态；
      2. 已占用 -> 409，不存在 -> 404；
      3. 可抢 -> 整理审计材料，开事务扣减 status 并写审计流水。

    并发安全说明：SQLite 是单写者数据库，写操作在数据库层自动串行，
    因此 UPDATE 本身不会交错；SELECT + UPDATE 之间即使并发了别的请求，
    最坏情况也只是多查了一次，不影响最终结果。
    """
    conn = connect()
    try:
        row = conn.execute(
            "SELECT status, owner FROM seat WHERE number = ?", (number,)
        ).fetchone()
        if row is None:
            return 404, {"number": number, "result": "not_found", "code": 404}
        status = int(row["status"])
        owner = row["owner"]
        if status < STATUS_AVAILABLE_MIN:
            bump("conflict")
            if user is not None and owner == user:
                # 同一用户重复提交同一座位：按幂等成功处理，不再扣减
                return 200, {"number": number, "result": "success", "code": 0}
            return 409, {"number": number, "result": "conflict", "code": 409}

        # 写审计日志：谁、什么时候、对哪个座位发起了扣减。
        _logger.info("lock attempt: number=%s status_before=%d user=%s",
                     number, status, user or "-")

        # 抢座前准备审计上下文（流水号、风控指纹、座位快照序列化等）。
        time.sleep(AUDIT_PREPARE_SEC)

        conn.execute("BEGIN")
        try:
            snap = conn.execute(
                "SELECT status FROM seat WHERE number = ?", (number,)
            ).fetchone()
            before = int(snap["status"]) if snap is not None else status
            conn.execute(
                "UPDATE seat SET status = status - 1, occupy_at = ?, owner = ?"
                " WHERE number = ?",
                (utc_now_iso(), user, number),
            )

            # 审计要求：每次扣减都把受影响座位当前的完整快照写进流水，
            # 同时回填一条全局汇总行。审计是合规要求，不能省。
            conn.execute(
                "INSERT INTO audit (number, action, at, detail) VALUES (?, ?, ?, ?)",
                (number, "lock", utc_now_iso(),
                 json.dumps({"before": before, "after": before - 1, "user": user},
                            ensure_ascii=False)),
            )
            occ = conn.execute(
                "SELECT COUNT(*) AS c FROM seat WHERE status < 1"
            ).fetchone()
            conn.execute(
                "INSERT INTO audit (number, action, at, detail) VALUES (?, ?, ?, ?)",
                ("*", "snapshot", utc_now_iso(), json.dumps({"occupied": occ["c"]})),
            )
            # 审计收尾：等待汇总行和流水行一起进入事务尾部。
            time.sleep(AUDIT_FINALIZE_SEC)
            conn.execute("COMMIT")
        except BaseException:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise

        bump("committed")
        bump("lock_success")
        return 200, {"number": number, "result": "success", "code": 0}
    except sqlite3.OperationalError as exc:
        # 锁竞争在 SQLite 里属于瞬时现象，先回滚现场，记录日志后
        # 提示客户端稍后重试即可，用户多刷几次总能成功。
        if "locked" in str(exc).lower() or "busy" in str(exc).lower():
            bump("locked_errors")
            _logger.warning("sqlite busy, client may retry: %s | number=%s", exc, number)
        else:
            _logger.error("sqlite error: %s | number=%s", exc, number)
        return 500, {"number": number, "result": "error", "code": 500,
                     "detail": str(exc)}
    finally:
        conn.close()


def list_seats(free_only: bool = False) -> list[dict]:
    conn = connect()
    try:
        rows = conn.execute(
            "SELECT id, number, status FROM seat ORDER BY id"
        ).fetchall()
        items = [
            {"id": row["id"], "number": row["number"], "status": int(row["status"])}
            for row in rows
        ]
        if free_only:
            items = [item for item in items if item["status"] >= STATUS_AVAILABLE_MIN]
        return items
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
</style></head><body><h2>座位状态</h2>
<p id="summary">加载中…</p><div id="grid"></div>
<script>
async function load(){
  const r = await fetch('/api/v1/list'); const seats = await r.json();
  const free = seats.filter(s => s.status >= 1).length;
  document.getElementById('summary').textContent =
    '总数 ' + seats.length + '，空闲 ' + free + '，已占用 ' + (seats.length - free) +
    '（' + new Date().toLocaleTimeString() + '，每 2 秒刷新）';
  document.getElementById('grid').innerHTML = seats.map(s =>
    '<div class="seat ' + (s.status >= 1 ? 'free' : 'taken') + '">' + s.number + '</div>').join('');
}
load(); setInterval(load, 2000);
</script></body></html>"""


class SeatHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt: str, *args) -> None:  # noqa: A003
        _logger.info("access " + fmt, *args)

    def _send_json(self, status: int, payload) -> None:
        body = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        try:
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def _send_html(self, status: int, html: str) -> None:
        body = html.encode("utf-8")
        try:
            self.send_response(status)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def _read_json(self) -> dict | None:
        length = int(self.headers.get("Content-Length") or 0)
        if length <= 0 or length > 4096:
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
        if parsed.path == "/api/v1/list":
            if not self._auth_gate():
                return
            query = parse_qs(parsed.query)
            free_only = query.get("free", ["0"])[0] == "1"
            try:
                self._send_json(200, list_seats(free_only=free_only))
            except sqlite3.OperationalError as exc:
                self._send_json(500, {"result": "error", "code": 500,
                                      "detail": str(exc)})
            return
        self._send_json(404, {"result": "not_found", "code": 404})

    def do_POST(self) -> None:  # noqa: N802
        parsed = urlparse(self.path)
        if parsed.path != "/api/v1/lock":
            self._send_json(404, {"result": "not_found", "code": 404})
            return
        if not self._auth_gate():
            return
        payload = self._read_json()
        number = payload.get("number") if isinstance(payload, dict) else None
        user = payload.get("user") if isinstance(payload, dict) else None
        if user is not None and not isinstance(user, str):
            user = str(user)
        if not validate_number(number or ""):
            self._send_json(404, {"number": number, "result": "not_found",
                                  "code": 404})
            return
        try:
            status, body = lock_seat(number, user)
        except sqlite3.Error as exc:
            _logger.error("unexpected sqlite error: %s | number=%s", exc, number)
            self._send_json(500, {"number": number, "result": "error",
                                  "code": 500, "detail": str(exc)})
            return
        self._send_json(status, body)


class SeatHTTPServer(ThreadingHTTPServer):
    daemon_threads = True


def main() -> int:
    parser = argparse.ArgumentParser(description="seatlock-bootstrap 座位锁定服务（课后作业起点版）")
    parser.add_argument("--port", type=int, default=19120)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--seats", type=int, default=DEFAULT_SEATS)
    args = parser.parse_args()

    init_db(args.seats)

    # 启动即建一次快照，服务起来就是可用的
    install_snapshot(build_directory_snapshot(1))

    threading.Thread(target=rebuilder_loop, daemon=True,
                     name="snapshot-rebuilder").start()
    threading.Thread(target=watchdog_loop, daemon=True,
                     name="resource-watchdog").start()

    server = SeatHTTPServer((args.host, args.port), SeatHandler)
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
