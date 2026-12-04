import hashlib
import json
import sqlite3
import sys
from collections import Counter
from contextlib import closing
from pathlib import Path


def read(path):
    return json.loads(path.read_text(encoding="utf-8"))


def verify(run):
    summary = read(run / "summary.json")
    config = summary["configuration"]
    stats = summary["dbstats"]
    assert config["implementation"] == "bitmap"
    assert config["duration"] == 300 and config["seats"] * 10 == config["users"] * 9
    assert config["client_processes"] == 2 and config["concurrency"] == 256
    assert stats["writer_synchronous"] == 2 and stats["profile_group_counts"]
    assert stats["profile_group_audit"] and stats["free_bitmap_enabled"]
    assert stats["writer_checkpoint_pages"] == 10000
    assert not stats["profile_log_expected_http"]
    assert stats["profile_transactions"] == stats["writer_batches"]
    assert summary["client_exit"] == 0 and not summary["errors"], summary["errors"]
    assert stats["locked_errors"] == stats["unavailable_503"] == 0
    for field in ("negative", "ack_without_final_owner", "ack_without_ledger",
                  "ledger_without_ack", "users_with_multiple_seats"):
        assert not summary["database"][field], field
    for index in (1, 2):
        client = read(run / f"client-metrics-{index}.json")
        assert client["users"] * 2 == config["users"]
        assert client["concurrency"] == 128 and client["delay_ms"] == 100
    receipts = read(run / "client-metrics.json")["receipts"]
    owners = {receipt["seat"]: receipt["user"] for receipt in receipts}
    assert len(owners) == len(receipts) == len(set(owners.values()))
    assert config["seats"] >= len(owners)
    counts = Counter(min(int(receipt["elapsed_s"] // 60), 4)
                     if receipt["elapsed_s"] <= 300 else 5 for receipt in receipts)
    assert sum(counts[index] for index in range(5)) == summary["distinct_acks_in_window"]
    assert counts[5] == summary["late_acks"]
    with closing(sqlite3.connect((run.resolve() / "seat.db").as_uri() + "?mode=ro", uri=True)) as db:
        assert db.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
        assert db.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
        assert db.execute("SELECT COUNT(*) FROM seat").fetchone()[0] == config["seats"]
        assert dict(db.execute("SELECT number, owner FROM seat WHERE status = 0")) == owners
        assert db.execute("SELECT occupied FROM booking_totals").fetchone()[0] == len(owners)
        audit = db.execute("SELECT number, action, detail FROM audit "
                           "WHERE action IN ('lock', 'snapshot') ORDER BY id")
        remaining = owners.copy()
        for occupied in range(1, len(owners) + 1):
            number, action, detail = next(audit)
            payload = json.loads(detail)
            assert action == "lock" and payload == {"before": 1, "after": 0, "user": remaining.pop(number)}
            number, action, detail = next(audit)
            assert (number, action) == ("*", "snapshot")
            assert json.loads(detail) == {"occupied": occupied}
        assert not remaining and next(audit, None) is None

    result = {
        "case": run.name, "users": config["users"], "seats": config["seats"],
        "bitmap_reads": stats.get("free_bitmap_enabled", False),
        "grouped_audit": stats.get("profile_group_audit", False), "batch": config["write_batch_size"],
        "synchronous": "FULL",
        "checkpoint_pages": stats.get("writer_checkpoint_pages"),
        "acks": summary["distinct_acks_in_window"], "late": counts[5],
        "last_ack_s": summary["last_distinct_ack_s"], "admitted": summary["admitted_users"],
        "per_minute": [counts[i] for i in range(5)],
        "full": summary["distinct_acks_in_window"] == config["seats"],
        "list_p95_ms": summary["request_latency_ms"]["list"]["p95"],
        "lock_p95_ms": summary["request_latency_ms"]["lock"]["p95"],
        "list_body_gb": summary["response_bytes_in_window"]["list"] / 1e9,
        "writer_busy_s_including_drain": stats["writer_section_total_ms"] / 1000,
        "commits": stats["writer_commits"],
        "mean_commit_ms": stats["profile_commit_ns"] / stats["writer_commits"] / 1e6,
        "mean_audit_ms": stats["profile_audit_ns"] / stats["profile_transactions"] / 1e6,
        "min_memory_mib": summary["resource"]["available_mib"]["min"],
        "host_mean_cpu_pct": summary["resource"]["system_cpu_pct"]["mean"],
        "server_sha256": hashlib.sha256((run / "server.py").read_bytes()).hexdigest(),
        "client_sha256": hashlib.sha256((run / "client.py").read_bytes()).hexdigest(),
    }
    (run / "verified.json").write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(result))


if __name__ == "__main__":
    verify(Path(sys.argv[1]))
