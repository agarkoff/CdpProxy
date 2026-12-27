"""SQLite-backed statistics store for cdp-proxy.

All writes go through a single background writer thread (the proxy event loop
never blocks on SQLite). Dashboard reads use the same connection under a lock.
Raw requests are kept for `retention_days` (0 = forever); daily aggregates by
source/method/status are kept forever.
"""

from __future__ import annotations

import contextlib
import logging
import queue
import sqlite3
import threading
import time
from pathlib import Path
from typing import Any

log = logging.getLogger("cdp_proxy.stats")

SCHEMA = """
CREATE TABLE IF NOT EXISTS connections (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    client_id INTEGER NOT NULL,
    kind TEXT NOT NULL,
    peer TEXT,
    target_id TEXT,
    connected_at REAL NOT NULL,
    disconnected_at REAL,
    close_reason TEXT,
    requests INTEGER NOT NULL DEFAULT 0
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_connections_run_client ON connections(run_id, client_id);
CREATE INDEX IF NOT EXISTS idx_connections_connected ON connections(connected_at);

CREATE TABLE IF NOT EXISTS requests (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    client_id INTEGER,
    conn_kind TEXT,
    source TEXT NOT NULL,
    method TEXT NOT NULL,
    domain TEXT,
    session_id TEXT,
    target_id TEXT,
    target_type TEXT,
    target_url TEXT,
    target_title TEXT,
    detail TEXT,
    started_at REAL NOT NULL,
    duration_ms REAL,
    status TEXT NOT NULL,
    error_code INTEGER,
    error_message TEXT
);
CREATE INDEX IF NOT EXISTS idx_requests_started ON requests(started_at);
CREATE INDEX IF NOT EXISTS idx_requests_method ON requests(method);
CREATE INDEX IF NOT EXISTS idx_requests_source_started ON requests(source, started_at);
CREATE INDEX IF NOT EXISTS idx_requests_client ON requests(run_id, client_id, started_at);

CREATE TABLE IF NOT EXISTS aggregates (
    day TEXT NOT NULL,
    source TEXT NOT NULL,
    method TEXT NOT NULL,
    status TEXT NOT NULL,
    count INTEGER NOT NULL,
    total_ms REAL NOT NULL,
    PRIMARY KEY (day, source, method, status)
);
"""

INSERT_REQUEST = """
INSERT INTO requests(
    run_id, client_id, conn_kind, source, method, domain, session_id,
    target_id, target_type, target_url, target_title, detail,
    started_at, duration_ms, status, error_code, error_message
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
"""

UPSERT_AGGREGATE = """
INSERT INTO aggregates(day, source, method, status, count, total_ms)
VALUES (?, ?, ?, ?, 1, ?)
ON CONFLICT(day, source, method, status)
DO UPDATE SET count = count + 1, total_ms = total_ms + excluded.total_ms
"""

INSERT_CONNECTION = """
INSERT INTO connections(run_id, client_id, kind, peer, target_id, connected_at)
VALUES (?, ?, ?, ?, ?, ?)
ON CONFLICT(run_id, client_id) DO UPDATE SET
    kind = excluded.kind,
    peer = excluded.peer,
    target_id = excluded.target_id,
    connected_at = excluded.connected_at,
    disconnected_at = NULL,
    close_reason = NULL
"""

CLOSE_CONNECTION = """
UPDATE connections
SET disconnected_at = COALESCE(disconnected_at, ?),
    close_reason = COALESCE(close_reason, ?)
WHERE run_id = ? AND client_id = ?
"""


def _rows_to_dicts(rows: list[sqlite3.Row]) -> list[dict]:
    return [dict(r) for r in rows]


class StatsStore:
    def __init__(self, db_path: str | Path, run_id: str, retention_days: int = 14):
        self.db_path = str(db_path)
        self.run_id = run_id
        self.retention_days = max(0, int(retention_days or 0))
        Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._queue: queue.Queue = queue.Queue()
        self._stop = object()
        self._conn = sqlite3.connect(self.db_path, check_same_thread=False, timeout=10.0)
        self._conn.row_factory = sqlite3.Row
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.execute("PRAGMA synchronous=NORMAL")
            self._conn.execute("PRAGMA busy_timeout=5000")
            self._conn.executescript(SCHEMA)
            # Previous proxy processes may have died without closing client rows.
            self._conn.execute(
                "UPDATE connections SET disconnected_at = ?, close_reason = COALESCE(close_reason, 'proxy restarted') "
                "WHERE disconnected_at IS NULL",
                (time.time(),),
            )
            self._conn.commit()
        self._last_cleanup = 0.0
        self._cleanup_old_raw(force=True)
        self._writer = threading.Thread(target=self._writer_loop, name="cdp-proxy-stats", daemon=True)
        self._writer.start()

    # -- producer API (non-blocking) --------------------------------------

    def record_connection_open(self, client_id: int, kind: str, peer: str | None, target_id: str | None, connected_at: float) -> None:
        self._queue.put(("conn_open", (self.run_id, int(client_id), kind, peer, target_id, connected_at)))

    def record_connection_close(self, client_id: int, disconnected_at: float, reason: str | None) -> None:
        self._queue.put(("conn_close", (self.run_id, int(client_id), disconnected_at, reason or "closed")))

    def record_request(self, row: dict) -> None:
        self._queue.put(("request", row))

    # -- writer thread ---------------------------------------------------

    def _writer_loop(self) -> None:
        stop = False
        while not stop:
            try:
                first = self._queue.get(timeout=0.3)
            except queue.Empty:
                self._maybe_cleanup()
                continue
            if first is self._stop:
                break
            batch = [first]
            while len(batch) < 300:
                try:
                    nxt = self._queue.get_nowait()
                except queue.Empty:
                    break
                if nxt is self._stop:
                    stop = True
                    break
                batch.append(nxt)
            try:
                self._flush(batch)
            except Exception:
                log.exception("failed to write statistics batch (%d items)", len(batch))
        self._close_connection()

    def _flush(self, batch: list[tuple[str, Any]]) -> None:
        with self._lock:
            conn = self._conn
            try:
                for op, payload in batch:
                    if op == "conn_open":
                        conn.execute(INSERT_CONNECTION, payload)
                    elif op == "conn_close":
                        run_id, client_id, when, reason = payload
                        conn.execute(CLOSE_CONNECTION, (when, reason, run_id, client_id))
                    elif op == "request":
                        r = payload
                        conn.execute(
                            INSERT_REQUEST,
                            (
                                r["run_id"],
                                r.get("client_id"),
                                r.get("conn_kind"),
                                r["source"],
                                r["method"],
                                r.get("domain"),
                                r.get("session_id"),
                                r.get("target_id"),
                                r.get("target_type"),
                                r.get("target_url"),
                                r.get("target_title"),
                                r.get("detail"),
                                r["started_at"],
                                r.get("duration_ms"),
                                r["status"],
                                r.get("error_code"),
                                r.get("error_message"),
                            ),
                        )
                        day = time.strftime("%Y-%m-%d", time.localtime(r["started_at"]))
                        conn.execute(
                            UPSERT_AGGREGATE,
                            (day, r["source"], r["method"], r["status"], r.get("duration_ms") or 0.0),
                        )
                        if r.get("source") == "client" and r.get("client_id") is not None:
                            conn.execute(
                                "UPDATE connections SET requests = requests + 1 "
                                "WHERE run_id = ? AND client_id = ? AND disconnected_at IS NULL",
                                (r["run_id"], r["client_id"]),
                            )
                conn.commit()
            except Exception:
                conn.rollback()
                raise

    def _cleanup_old_raw(self, *, force: bool = False) -> None:
        if self.retention_days <= 0:
            return
        now = time.time()
        if not force and now - self._last_cleanup < 3600:
            return
        cutoff = now - self.retention_days * 86400
        with self._lock:
            try:
                self._conn.execute("DELETE FROM requests WHERE started_at < ?", (cutoff,))
                self._conn.commit()
                self._last_cleanup = now
            except Exception:
                self._conn.rollback()
                log.exception("raw statistics cleanup failed")

    def _maybe_cleanup(self) -> None:
        try:
            self._cleanup_old_raw()
        except Exception:
            log.exception("statistics cleanup check failed")

    def _close_connection(self) -> None:
        with contextlib.suppress(Exception):
            with self._lock:
                self._conn.close()

    def close(self, timeout: float = 5.0) -> None:
        with contextlib.suppress(Exception):
            self._queue.put(self._stop)
        if self._writer.is_alive():
            self._writer.join(timeout)

    # -- queries (used from asyncio.to_thread) ---------------------------

    def get_recent_connections(self, limit: int = 30) -> list[dict]:
        limit = max(1, min(int(limit), 200))
        with self._lock:
            rows = self._conn.execute(
                "SELECT id, run_id, client_id, kind, peer, target_id, connected_at, disconnected_at, "
                "close_reason, requests FROM connections ORDER BY connected_at DESC LIMIT ?",
                (limit,),
            ).fetchall()
        out = _rows_to_dicts(rows)
        for row in out:
            row["is_current_run"] = bool(row.get("run_id") == self.run_id)
        return out

    def stats_snapshot(
        self,
        *,
        source: str = "client",
        window: str = "all",
        method: str | None = None,
        status: str | None = None,
        client_id: int | None = None,
        limit: int = 100,
    ) -> dict:
        now = time.time()
        source = source if source in ("client", "proxy", "all") else "client"
        windows = {"1h": 3600.0, "24h": 86400.0, "7d": 7 * 86400.0, "30d": 30 * 86400.0}
        cutoff = now - windows[window] if window in windows else None
        limit = max(1, min(int(limit), 500))

        source_sql = "" if source == "all" else "source = ?"
        source_args: list[Any] = [] if source == "all" else [source]

        with self._lock:
            # --- totals (all-time from aggregates, windowed from raw) ----
            if cutoff is None:
                q = (
                    "SELECT source, SUM(count) AS total, "
                    "SUM(CASE WHEN status='ok' THEN count ELSE 0 END) AS ok, "
                    "SUM(CASE WHEN status='error' THEN count ELSE 0 END) AS errors, "
                    "SUM(CASE WHEN status='cancelled' THEN count ELSE 0 END) AS cancelled, "
                    "COALESCE(SUM(total_ms), 0) AS total_ms "
                    "FROM aggregates"
                )
                if source_sql:
                    q += " WHERE " + source_sql
                q += " GROUP BY source"
                total_rows = _rows_to_dicts(self._conn.execute(q, source_args).fetchall())
            else:
                q = (
                    "SELECT source, COUNT(*) AS total, "
                    "SUM(CASE WHEN status='ok' THEN 1 ELSE 0 END) AS ok, "
                    "SUM(CASE WHEN status='error' THEN 1 ELSE 0 END) AS errors, "
                    "SUM(CASE WHEN status='cancelled' THEN 1 ELSE 0 END) AS cancelled, "
                    "COALESCE(SUM(duration_ms), 0) AS total_ms "
                    "FROM requests WHERE started_at >= ?"
                )
                args: list[Any] = [cutoff]
                if source_sql:
                    q += " AND " + source_sql
                    args += source_args
                q += " GROUP BY source"
                total_rows = _rows_to_dicts(self._conn.execute(q, args).fetchall())

            totals = {"total": 0, "ok": 0, "errors": 0, "cancelled": 0, "total_ms": 0.0}
            by_source: dict[str, dict] = {}
            for row in total_rows:
                src = row.get("source") or "unknown"
                for key in ("total", "ok", "errors", "cancelled"):
                    row[key] = int(row.get(key) or 0)
                row["total_ms"] = round(float(row.get("total_ms") or 0.0), 2)
                row["avg_ms"] = round(row["total_ms"] / row["total"], 2) if row["total"] else 0.0
                by_source[src] = row
                for key in ("total", "ok", "errors", "cancelled"):
                    totals[key] += row[key]
                totals["total_ms"] += row["total_ms"]
            totals["total_ms"] = round(totals["total_ms"], 2)
            totals["avg_ms"] = round(totals["total_ms"] / totals["total"], 2) if totals["total"] else 0.0

            # --- by method ------------------------------------------------
            if cutoff is None:
                q = (
                    "SELECT source, method, SUM(count) AS count, "
                    "SUM(CASE WHEN status='error' THEN count ELSE 0 END) AS errors, "
                    "SUM(CASE WHEN status='cancelled' THEN count ELSE 0 END) AS cancelled, "
                    "COALESCE(SUM(total_ms), 0) AS total_ms "
                    "FROM aggregates"
                )
                if source_sql:
                    q += " WHERE " + source_sql
                q += " GROUP BY source, method ORDER BY count DESC, method LIMIT 250"
                method_rows = _rows_to_dicts(self._conn.execute(q, source_args).fetchall())
            else:
                q = (
                    "SELECT source, method, COUNT(*) AS count, "
                    "SUM(CASE WHEN status='error' THEN 1 ELSE 0 END) AS errors, "
                    "SUM(CASE WHEN status='cancelled' THEN 1 ELSE 0 END) AS cancelled, "
                    "COALESCE(SUM(duration_ms), 0) AS total_ms "
                    "FROM requests WHERE started_at >= ?"
                )
                args = [cutoff]
                if source_sql:
                    q += " AND " + source_sql
                    args += source_args
                q += " GROUP BY source, method ORDER BY count DESC, method LIMIT 250"
                method_rows = _rows_to_dicts(self._conn.execute(q, args).fetchall())
            methods: list[dict] = []
            for row in method_rows:
                row["count"] = int(row.get("count") or 0)
                row["errors"] = int(row.get("errors") or 0)
                row["cancelled"] = int(row.get("cancelled") or 0)
                row["total_ms"] = round(float(row.get("total_ms") or 0.0), 2)
                row["avg_ms"] = round(row["total_ms"] / row["count"], 2) if row["count"] else 0.0
                methods.append(row)

            # --- recent raw requests --------------------------------------
            where: list[str] = []
            args = []
            if cutoff is not None:
                where.append("r.started_at >= ?")
                args.append(cutoff)
            if source != "all":
                where.append("r.source = ?")
                args.append(source)
            if method:
                where.append("r.method = ?")
                args.append(method)
            if status in ("ok", "error", "cancelled"):
                where.append("r.status = ?")
                args.append(status)
            if client_id is not None:
                where.append("r.client_id = ?")
                args.append(int(client_id))
            q = (
                "SELECT r.id, r.run_id, r.client_id, r.conn_kind, r.source, r.method, r.domain, "
                "r.session_id, r.target_id, r.target_type, r.target_url, r.target_title, r.detail, "
                "r.started_at, r.duration_ms, r.status, r.error_code, r.error_message, "
                "c.peer AS peer, c.kind AS connection_kind "
                "FROM requests r LEFT JOIN connections c ON c.run_id = r.run_id AND c.client_id = r.client_id"
            )
            if where:
                q += " WHERE " + " AND ".join(where)
            q += " ORDER BY r.started_at DESC, r.id DESC LIMIT ?"
            args.append(limit)
            recent = _rows_to_dicts(self._conn.execute(q, args).fetchall())
            for row in recent:
                if row.get("duration_ms") is not None:
                    row["duration_ms"] = round(float(row["duration_ms"]), 2)

            # --- hourly timeline for the last 24h -------------------------
            tl_cutoff = now - 86400.0
            q = (
                "SELECT strftime('%Y-%m-%d %H:00', started_at, 'unixepoch', 'localtime') AS hour, "
                "COUNT(*) AS count, SUM(CASE WHEN status='error' THEN 1 ELSE 0 END) AS errors "
                "FROM requests WHERE started_at >= ?"
            )
            args = [tl_cutoff]
            if source_sql:
                q += " AND " + source_sql
                args += source_args
            q += " GROUP BY hour ORDER BY hour"
            timeline = _rows_to_dicts(self._conn.execute(q, args).fetchall())

            # --- filter helpers / connection history ----------------------
            methods_available = [
                r["method"]
                for r in self._conn.execute("SELECT DISTINCT method FROM aggregates ORDER BY method").fetchall()
            ]

        return {
            "source": source,
            "window": window if cutoff is not None or window == "all" else "all",
            "limit": limit,
            "generated_at": now,
            "totals": totals,
            "by_source": by_source,
            "methods": methods,
            "recent": recent,
            "timeline": timeline,
            "methods_available": methods_available,
            "connections": self.get_recent_connections(30),
            "retention_days": self.retention_days,
            "db_path": self.db_path,
        }


def stale_summary(db_path: str | Path) -> dict:
    """Small helper for diagnostics without opening the live DB."""
    return {"db_path": str(db_path)}
