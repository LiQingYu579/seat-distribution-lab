"""Focused regressions against the real HTTP handler and an isolated SQLite database."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import gzip
import hashlib
import http.client
import importlib.util
import json
from pathlib import Path
import shutil
import socket
import sqlite3
import subprocess
import sys
import threading
import time


def request(port, method, route, body=None):
    with closing(Connection(port)) as conn:
        conn.request(method, route, json.dumps(body) if body else None,
                     {"Content-Type": "application/json"} if body else {})
        reply = conn.getresponse()
        return reply.status, reply.read()


class Connection(http.client.HTTPConnection):
    def __init__(self, port):
        super().__init__("127.0.0.1", port, timeout=5)


def check_list_version(app, port, cache_seconds):
    compact = "/api/v1/list?free=1&format=numbers"
    with closing(Connection(port)) as conn:
        conn.request("GET", compact)
        response = conn.getresponse()
        body = response.read()
        etag = response.getheader("ETag")
        assert response.status == 200 and etag == f'"{hashlib.sha256(body).hexdigest()}"'
        conn.request("GET", compact, headers={"If-None-Match": f'"other,tag", W/{etag}'})
        response = conn.getresponse()
        assert response.status == 304 and response.read() == b""
        assert response.getheader("ETag") == etag and response.getheader("Content-Length") is None
        conn.request("GET", "/api/v1/list?free=1", headers={"If-None-Match": etag})
        response = conn.getresponse()
        seat = json.loads(body)[0]
        assert response.status == 200 and response.getheader("ETag") is None
        assert seat in {row["number"] for row in json.loads(response.read())}
        assert request(port, "POST", "/api/v1/lock", {"number": seat, "user": "before"})[0] == 200
        assert request(port, "POST", "/api/v1/lock", {"number": seat, "user": "after"})[0] == 409

        time.sleep(cache_seconds)
        conn.request("GET", compact, headers={"If-None-Match": etag})
        response = conn.getresponse()
        updated = response.read()
        updated_tag = response.getheader("ETag")
        assert response.status == 200 and updated_tag == f'"{hashlib.sha256(updated).hexdigest()}"'
        assert updated_tag != etag and seat not in json.loads(updated)
        snapshot = app._snapshot
        app._snapshot = None
        try:
            conn.request("GET", compact, headers={"If-None-Match": updated_tag})
            response = conn.getresponse()
            assert response.status == 503
            response.read()
        finally:
            app.install_snapshot(snapshot)
    return {"unchanged_304_empty": True, "changed_200_new_tag": True,
            "cached_seat_conflict_409": True, "legacy_full_list": True,
            "identity_gate_before_304": True}


def check_slow_list_refresh(server, port):
    original = server.list_representation
    builds = 0

    def slow_refresh(free_only, numbers_only, **options):
        nonlocal builds
        builds += 1
        time.sleep(server.list_cache_s + 0.05)
        return original(free_only, numbers_only, **options)

    path = "/api/v1/list?free=1&format=numbers"
    with server.cache_lock:
        server.list_cache.clear()
        server.list_representation = slow_refresh
    try:
        with closing(Connection(port)) as conn:
            conn.request("GET", path)
            response = conn.getresponse()
            etag = response.getheader("ETag")
            assert response.status == 200 and etag and response.read()
            conn.request("GET", path, headers={"If-None-Match": etag})
            response = conn.getresponse()
            assert response.status == 304 and response.read() == b"" and builds == 1
    finally:
        server.list_representation = original
    return {"slow_list_refresh_reused_after_publication": True}


def check_seat_number_projection(app, server, port):
    extra_numbers = ["10001", "9999"]
    if server.sql_json_seat_lists:
        extra_numbers += ["١٢٣٤", 'escaped"\t']
    with closing(sqlite3.connect(app.DB_PATH, autocommit=True)) as conn:
        conn.executemany("INSERT INTO seat (number) VALUES (?)", [(number,) for number in extra_numbers])
        occupied = {row[0] for row in conn.execute("SELECT number FROM seat WHERE status < 1")}
    assert occupied

    def get(route):
        with closing(Connection(port)) as conn:
            conn.request("GET", route)
            response = conn.getresponse()
            return response.status, response.getheader("ETag"), response.read()

    paths = ("/api/v1/list?free=1&format=numbers", "/api/v1/list?free=1", "/api/v1/list")
    original = (server.project_seat_numbers, server.sql_json_seat_lists)
    modes = [(False, False), (True, False)]
    if server.sql_json_seat_lists:
        modes.append((True, True))
    representations = []
    try:
        for project, sql_json in modes:
            with server.cache_lock:
                server.project_seat_numbers = project
                server.sql_json_seat_lists = sql_json
                server.list_cache.clear()
            representations.append([get(path) for path in paths])
    finally:
        with server.cache_lock:
            server.project_seat_numbers, server.sql_json_seat_lists = original
            server.list_cache.clear()

    assert all(rep == representations[0] for rep in representations[1:])
    (status, etag, compact), (free_status, _, free), (all_status, _, all_seats) = representations[1]
    assert status == free_status == all_status == 200
    numbers = json.loads(compact)
    assert etag == f'"{hashlib.sha256(compact).hexdigest()}"'
    assert numbers[-len(extra_numbers):] == extra_numbers
    assert numbers == [row["number"] for row in json.loads(free)]
    assert occupied.isdisjoint(numbers)
    assert occupied <= {row["number"] for row in json.loads(all_seats)}
    return {"projection_same_body_order_etag": True, "projection_legacy_lists_unchanged": True,
            **({"sqlite_json_same_body_order_etag": True} if server.sql_json_seat_lists else {})}


def check_gzip_lists(port):
    compact = "/api/v1/list?free=1&format=numbers"

    def get(encoding, tag=None, path=compact):
        headers = {"Accept-Encoding": encoding}
        if tag is not None:
            headers["If-None-Match"] = tag
        with closing(Connection(port)) as conn:
            conn.request("GET", path, headers=headers)
            response = conn.getresponse()
            return response.status, dict(response.getheaders()), response.read()

    plain_status, plain_headers, plain = get("gzip;q=0, *;q=1")
    gzip_status, gzip_headers, compressed = get("gzip")
    assert plain_status == gzip_status == 200
    assert plain_headers["Vary"] == gzip_headers["Vary"] == "Accept-Encoding"
    assert "Content-Encoding" not in plain_headers and gzip_headers["Content-Encoding"] == "gzip"
    assert gzip.decompress(compressed) == plain
    assert plain_headers["ETag"] != gzip_headers["ETag"]
    assert gzip_headers["ETag"] == f'"{hashlib.sha256(compressed).hexdigest()}"'

    unchanged, headers_304, no_body = get("gzip", gzip_headers["ETag"])
    assert unchanged == 304 and not no_body
    assert headers_304["Vary"] == "Accept-Encoding" and headers_304["ETag"] == gzip_headers["ETag"]
    assert get("gzip", plain_headers["ETag"])[0] == 200
    assert "Content-Encoding" not in get("gzip", path="/api/v1/list")[1]
    return {"gzip_representation_matches_plain": True, "gzip_has_distinct_etag_and_vary": True,
            "gzip_304_empty": True, "gui_list_encoding_unchanged": True}


def check_batch_rollback(app, server, port):
    with closing(sqlite3.connect(app.DB_PATH, autocommit=True)) as conn:
        blocker, first, second = [row[0] for row in conn.execute(
            "SELECT number FROM seat WHERE status >= 1 ORDER BY number LIMIT 3"
        )]
        conn.execute("""
            CREATE TRIGGER fail_batch_check BEFORE UPDATE ON seat
            WHEN NEW.owner = 'batch-fault'
            BEGIN SELECT RAISE(ABORT, 'injected middle-of-batch error'); END
        """)

    original_commit = app.commit_bookings
    blocker_entered, release_blocker = threading.Event(), threading.Event()

    def pause_first(conn, orders):
        if orders == [(blocker, "batch-blocker")]:
            blocker_entered.set()
            if not release_blocker.wait(5):
                raise TimeoutError("batch test did not release the writer")
        return original_commit(conn, orders)

    def send(number, user):
        return request(port, "POST", "/api/v1/lock", {"number": number, "user": user})[0]

    def issue_batch(orders):
        blocker_entered.clear()
        release_blocker.clear()
        with ThreadPoolExecutor(len(orders) + 1) as pool:
            initial = pool.submit(send, blocker, "batch-blocker")
            try:
                assert blocker_entered.wait(4)
                requests = []
                for count, (number, user) in enumerate(orders, 1):
                    requests.append(pool.submit(send, number, user))
                    deadline = time.monotonic() + 3
                    while server.batch_writer.pending.qsize() < count:
                        assert time.monotonic() < deadline, "HTTP request failed to enqueue"
                        time.sleep(.005)
            finally:
                release_blocker.set()
            assert initial.result() == 200
            return [result.result() for result in requests]

    app.commit_bookings = pause_first
    try:
        failed = issue_batch([(first, "batch-first"), (second, "batch-fault")])
        assert failed == [500, 500], failed
        with closing(sqlite3.connect(app.DB_PATH, autocommit=True)) as conn:
            states = conn.execute(
                "SELECT status, owner FROM seat WHERE number IN (?, ?) ORDER BY number", (first, second)
            ).fetchall()
            assert states == [(1, None), (1, None)], states
            assert conn.execute(
                "SELECT COUNT(*) FROM audit WHERE action='lock' AND number IN (?, ?)", (first, second)
            ).fetchone() == (0,)
            conn.execute("DROP TRIGGER fail_batch_check")

        committed_before = app._stats["writer_commits"]
        retried = issue_batch([(first, "batch-first"), (second, "batch-fault"), (first, "rival")])
        assert retried == [200, 200, 409], retried
        assert app._stats["writer_commits"] == committed_before + 1
        with closing(sqlite3.connect(app.DB_PATH)) as conn:
            rows = conn.execute(
                "SELECT number, owner FROM seat WHERE number IN (?, ?) ORDER BY number", (first, second)
            ).fetchall()
            assert rows == [(first, "batch-first"), (second, "batch-fault")]
            assert conn.execute(
                "SELECT COUNT(*) FROM audit WHERE action='lock' AND number IN (?, ?)", (first, second)
            ).fetchone() == (2,)
    finally:
        app.commit_bookings = original_commit
    return {"batch_failure_http": failed, "batch_retry_and_conflict_http": retried,
            "batch_rollback_unchanged": True, "two_bookings_one_commit": True,
            "writer_synchronous": app._stats["writer_synchronous"]}


def run_checks(app, reuse_writer, conditional_list, batch_size=1, project_seat_numbers=False,
               gzip_seat_lists=False, sql_json_seat_lists=False):
    app.init_db(320)
    app.install_snapshot(app.build_directory_snapshot(1))
    dropped = threading.Event()
    drop_next = threading.Event()
    dropped_again = []

    class TestHandler(app.SeatHandler):
        def _send_json(self, status, payload):
            if status == 200 and payload.get("number") and drop_next.is_set():
                drop_next.clear()
                dropped_again.append(payload["number"])
                self.close_connection = True
                self.connection.shutdown(socket.SHUT_RDWR)
                return
            if status == 200 and payload.get("number") == "0002" and not dropped.is_set():
                dropped.set()
                self.close_connection = True
                self.connection.shutdown(socket.SHUT_RDWR)
                return
            super()._send_json(status, payload)

    threading.Thread(target=app.watchdog_loop, daemon=True).start()
    with app.SeatHTTPServer(("127.0.0.1", 0), TestHandler, reuse_writer=reuse_writer,
                            conditional_list=conditional_list, write_batch_size=batch_size,
                            project_seat_numbers=project_seat_numbers, gzip_seat_lists=gzip_seat_lists,
                            sql_json_seat_lists=sql_json_seat_lists) as server:
        worker = threading.Thread(target=server.serve_forever, daemon=True)
        worker.start()
        port = server.server_port
        try:
            full = request(port, "GET", "/api/v1/list?free=1")
            compact = request(port, "GET", "/api/v1/list?free=1&format=numbers")
            assert full[0] == compact[0] == 200
            assert [row["number"] for row in json.loads(full[1])] == json.loads(compact[1])
            assert len(compact[1]) < len(full[1])
            with ThreadPoolExecutor(2) as pool:
                gate = threading.Barrier(2)

                def compete(user):
                    gate.wait(timeout=2)
                    return request(port, "POST", "/api/v1/lock", {"number": "0001", "user": user})[0]

                statuses = list(pool.map(compete, ["first", "second"]))
            assert sorted(statuses) == [200, 409], statuses

            payload = {"number": "0002", "user": "retry"}
            try:
                request(port, "POST", "/api/v1/lock", payload)
            except http.client.RemoteDisconnected:
                assert dropped.is_set()
            else:
                raise AssertionError("Expected the first response to be dropped after commit")
            status, body = request(port, "POST", "/api/v1/lock", payload)
            assert status == 200 and json.loads(body)["number"] == "0002"
            with sqlite3.connect(app.DB_PATH) as conn:
                db = conn.execute("SELECT number, status, owner FROM seat WHERE number IN ('0001','0002') ORDER BY number").fetchall()
                assert db == [("0001", 0, "first" if statuses[0] == 200 else "second"), ("0002", 0, "retry")], db
                assert conn.execute("SELECT COUNT(*) FROM audit WHERE action='lock'").fetchone()[0] == 2
                assert conn.execute("SELECT occupied FROM booking_totals").fetchone()[0] == 2

            with ThreadPoolExecutor(24) as pool:
                responses = list(pool.map(lambda _: request(port, "GET", "/api/v1/list?free=1")[0], range(120)))
            assert set(responses) == {200}, set(responses)
            deadline = time.monotonic() + 2.5
            while app._stats["connection_bursts"] < 1 and time.monotonic() < deadline:
                time.sleep(.02)
            assert app._stats["connection_bursts"] and app._stats["unavailable_503"] == 0, app._stats

            replacement_started, release_replacement = threading.Event(), threading.Event()

            def refresh():
                replacement_started.set()
                if release_replacement.wait(timeout=4):
                    app.install_snapshot(app.build_directory_snapshot(2))

            builder = threading.Thread(target=refresh)
            builder.start()
            try:
                assert replacement_started.wait(2)
                assert app._snapshot.generation == 1
                assert request(port, "GET", "/api/v1/list")[0] == 200
                assert request(port, "POST", "/api/v1/lock", {"number": "0003", "user": "refresh"})[0] == 200
            finally:
                release_replacement.set()
                builder.join(5)
            assert app._snapshot.generation == 2
            assert request(port, "GET", "/api/v1/list")[0] == 200

            # Force the teaching gate closed to verify a 503 leaves the next HTTP request readable.
            app._snapshot = None
            with closing(Connection(port)) as conn:
                conn.request("POST", "/api/v1/lock", json.dumps({"number": "0004", "user": "rejected"}))
                response = conn.getresponse()
                assert response.status == 503
                response.read()
                conn.request("GET", "/status")
                response = conn.getresponse()
                assert response.status == 200
                response.read()
            app.install_snapshot(app.build_directory_snapshot(3))
            run = app.DB_PATH.parent
            drop_next.set()
            options = ["--conditional-list", "--gzip-seat-lists"] if gzip_seat_lists else []
            client = subprocess.run(
                [sys.executable, "-X", "utf8", str(Path(__file__).with_name("client.py")),
                 "--base-url", f"http://127.0.0.1:{port}", "--users", "1", "--concurrency", "1",
                 "--duration-sec", "5", "--compact", "--metrics", str(run / "wire-client.json"), *options],
                capture_output=True, timeout=15,
            )
            (run / "wire-client.log").write_bytes(client.stdout + client.stderr)
            metrics = json.loads((run / "wire-client.json").read_text(encoding="utf-8"))
            assert client.returncode == 1 and metrics["counts"]["network_error"] == 1
            if gzip_seat_lists:
                assert metrics["counts"]["list_gzip_200"] >= 1
            assert len(dropped_again) == 1 and len(metrics["receipts"]) == 1 and not metrics["unresolved"]
            assert metrics["receipts"][0]["seat"] == dropped_again[0]
            with sqlite3.connect(app.DB_PATH) as conn:
                records = conn.execute(
                    "SELECT number FROM audit WHERE action='lock' AND json_extract(detail, '$.user')='user1'"
                ).fetchall()
                assert records == [(dropped_again[0],)], records
            version = {}
            if conditional_list:
                server.list_cache_s = 0.1
                version = check_list_version(app, port, server.list_cache_s)
                version.update(check_slow_list_refresh(server, port))
            batch = check_batch_rollback(app, server, port) if batch_size > 1 else {}
            projection = check_seat_number_projection(app, server, port) if (
                project_seat_numbers or sql_json_seat_lists
            ) else {}
            compression = check_gzip_lists(port) if gzip_seat_lists else {}
            return {"same_seat_http_statuses": statuses, "dropped_success_retried": True,
                    "retry_ledger_entries": 1, "read_burst_requests": len(responses),
                    "observed_connection_bursts": app._stats["connection_bursts"],
                    "slow_refresh_read_and_write_passed": True, "keep_alive_after_503_passed": True,
                    "full_and_compact_free_lists_match": True,
                    "actual_load_client_retried_original_seat": dropped_again[0],
                    **version, **batch, **projection, **compression}
        finally:
            server.shutdown()
            worker.join(5)


def main():
    run = Path(sys.argv[1]).resolve()
    run.mkdir(parents=True, exist_ok=False)
    source = run / "server.py"
    shutil.copy2(Path(__file__).with_name("server.py"), source)
    spec = importlib.util.spec_from_file_location("seat_repair_check", source)
    app = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(app)
    options = sys.argv[2:]
    batch_size = 8 if "--batch-writer" in options else 1
    gzip_seat_lists = "--gzip-seat-lists" in options
    result = run_checks(app, "--reuse-writer" in options or batch_size > 1,
                        "--conditional-list" in options or gzip_seat_lists, batch_size,
                        "--project-seat-numbers" in options, gzip_seat_lists,
                        "--sql-json-seat-lists" in options)
    (run / "checks.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    print(json.dumps(result))


if __name__ == "__main__":
    main()
