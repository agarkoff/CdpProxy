#!/usr/bin/env python3
"""Self-contained integration test for cdp-proxy.

Starts an isolated headless Chrome (random port, temp profile) and cdp-proxy,
then exercises the proxy as multiple concurrent raw CDP clients.

Run: python tests/proxy_selftest.py
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import shutil
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

import aiohttp

PROJECT_DIR = Path(__file__).resolve().parent.parent
PROXY_SCRIPT = PROJECT_DIR / "cdp_proxy.py"


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def find_chrome() -> str:
    candidates = [
        os.environ.get("CHROME_EXE"),
        r"C:\Program Files\Google\Chrome\Application\chrome.exe",
        r"C:\Program Files (x86)\Google\Chrome\Application\chrome.exe",
        shutil.which("chrome"),
        shutil.which("chrome.exe"),
        shutil.which("google-chrome"),
        shutil.which("chromium"),
        "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
    ]
    for cand in candidates:
        if cand and Path(cand).exists():
            return str(cand)
    raise RuntimeError("Chrome executable not found; set CHROME_EXE")


def launch_chrome(port: int, user_data_dir: Path, log_path: Path) -> subprocess.Popen:
    cmd = [
        find_chrome(),
        "--headless=new",
        f"--remote-debugging-port={port}",
        f"--user-data-dir={user_data_dir}",
        "--no-first-run",
        "--no-default-browser-check",
        "--disable-gpu",
        "--disable-extensions",
        "about:blank",
    ]
    kwargs: dict = {"stdin": subprocess.DEVNULL}
    if os.name == "nt":
        kwargs["creationflags"] = getattr(subprocess, "CREATE_NO_WINDOW", 0) | getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)
    with open(log_path, "wb") as logf:
        return subprocess.Popen(cmd, stdout=logf, stderr=subprocess.STDOUT, **kwargs)


def http_get_text(url: str, timeout: float = 3.0) -> tuple[int, str]:
    try:
        with urllib.request.urlopen(url, timeout=timeout) as resp:
            return resp.status, resp.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode("utf-8", errors="replace")


def http_put_text(url: str, timeout: float = 5.0) -> tuple[int, str]:
    req = urllib.request.Request(url, data=b"", method="PUT")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, resp.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode("utf-8", errors="replace")


async def wait_http_json(url: str, predicate, timeout: float = 15.0) -> dict | list:
    deadline = time.time() + timeout
    last_exc: Exception | None = None
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=3)) as http:
        while time.time() < deadline:
            try:
                async with http.get(url) as resp:
                    if resp.status == 200:
                        data = await resp.json(content_type=None)
                        if predicate(data):
                            return data
            except Exception as exc:
                last_exc = exc
            await asyncio.sleep(0.15)
    raise AssertionError(f"timeout waiting for {url} ({last_exc})")


class CdpClient:
    """Minimal browser-level or page-level CDP WebSocket client with event buffering."""

    def __init__(self, http: aiohttp.ClientSession, ws_url: str, *, raw_headers: dict | None = None, label: str = "client"):
        self.http = http
        self.ws_url = ws_url
        self.raw_headers = raw_headers
        self.label = label
        self.ws: aiohttp.ClientWebSocketResponse | None = None
        self.pending: dict[int, asyncio.Future] = {}
        self.events: asyncio.Queue = asyncio.Queue()
        self.event_buffer: list[dict] = []
        self.next_id = 0
        self.reader_task: asyncio.Task | None = None

    async def connect(self) -> None:
        self.ws = await self.http.ws_connect(self.ws_url, max_msg_size=0, headers=self.raw_headers)
        self.reader_task = asyncio.create_task(self._reader())

    async def _reader(self) -> None:
        assert self.ws is not None
        async for msg in self.ws:
            if msg.type != aiohttp.WSMsgType.TEXT:
                continue
            data = json.loads(msg.data)
            if "id" in data and data["id"] in self.pending:
                fut = self.pending.pop(data["id"])
                if not fut.done():
                    fut.set_result(data)
            else:
                await self.events.put(data)

    async def send_raw(self, payload: dict) -> None:
        assert self.ws is not None
        await self.ws.send_str(json.dumps(payload))

    async def call(self, method: str, params: dict | None = None, session_id: str | None = None, timeout: float = 10.0, msg_id: int | None = None) -> dict:
        if msg_id is None:
            self.next_id += 1
            msg_id = self.next_id
        fut = asyncio.get_running_loop().create_future()
        self.pending[msg_id] = fut
        payload: dict = {"id": msg_id, "method": method, "params": params or {}}
        if session_id:
            payload["sessionId"] = session_id
        await self.send_raw(payload)
        return await asyncio.wait_for(fut, timeout)

    async def wait_event(self, predicate, timeout: float = 8.0) -> dict:
        for i, ev in enumerate(self.event_buffer):
            if predicate(ev):
                return self.event_buffer.pop(i)
        deadline = time.time() + timeout
        while True:
            remaining = deadline - time.time()
            if remaining <= 0:
                raise AssertionError(
                    f"[{self.label}] timeout waiting for event; buffered events: "
                    + str([(e.get("method"), (e.get("params") or {}).get("targetInfo", {}).get("type")) for e in self.event_buffer])
                )
            ev = await asyncio.wait_for(self.events.get(), remaining)
            if predicate(ev):
                return ev
            self.event_buffer.append(ev)

    def drain_events(self) -> None:
        self.event_buffer.clear()
        while not self.events.empty():
            with contextlib.suppress(asyncio.QueueEmpty):
                self.events.get_nowait()

    async def close(self) -> None:
        if self.ws is not None and not self.ws.closed:
            with contextlib.suppress(Exception):
                await self.ws.close()
        if self.reader_task is not None:
            self.reader_task.cancel()
            with contextlib.suppress(Exception):
                await self.reader_task


async def discover_and_autoattach(client: CdpClient, label: str) -> tuple[str, dict[str, str]]:
    """Simulate Puppeteer's TargetManager.initialize().

    Returns (browser-level session id for the 'page' target, map pageTargetId -> child session id).
    """
    resp = await client.call("Target.setDiscoverTargets", {"discover": True, "filter": [{}]})
    assert "error" not in resp, resp
    # Collect initial targetCreated replay.
    seen: dict[str, dict] = {}
    deadline = time.time() + 2.0
    while time.time() < deadline:
        try:
            ev = await client.wait_event(lambda e: e.get("method") == "Target.targetCreated", timeout=0.25)
        except asyncio.TimeoutError:
            break
        ti = ev["params"]["targetInfo"]
        seen[ti["targetId"]] = ti
    assert any(t.get("type") == "page" for t in seen.values()), f"[{label}] no page target discovered: {seen}"
    assert any(t.get("type") == "tab" for t in seen.values()), f"[{label}] no tab target discovered: {seen}"

    resp = await client.call(
        "Target.setAutoAttach",
        {"autoAttach": True, "waitForDebuggerOnStart": True, "flatten": True, "filter": [{"type": "page", "exclude": True}, {}]},
    )
    assert "error" not in resp, resp
    # Browser-level auto-attach must deliver tab target sessions (pages are excluded).
    tab_events: list[dict] = []
    deadline = time.time() + 5.0
    while time.time() < deadline:
        try:
            ev = await client.wait_event(lambda e: e.get("method") == "Target.attachedToTarget", timeout=0.3)
        except asyncio.TimeoutError:
            if tab_events:
                break
            continue
        ti = ev["params"]["targetInfo"]
        if ti.get("type") == "tab":
            tab_events.append(ev)
            assert ev["params"].get("waitingForDebugger") in (True, False)
        elif ti.get("type") == "page":
            raise AssertionError(f"[{label}] page target was auto-attached at browser level despite exclude filter")
    assert tab_events, f"[{label}] no tab target auto-attached"

    # Session-level auto-attach on each tab session must deliver child page sessions.
    page_target_to_child: dict[str, str] = {}
    for tab_ev in tab_events:
        tab_sid = tab_ev["params"]["sessionId"]
        tab_target_id = tab_ev["params"]["targetInfo"]["targetId"]
        resp = await client.call(
            "Target.setAutoAttach",
            {"autoAttach": True, "waitForDebuggerOnStart": True, "flatten": True, "filter": [{}]},
            session_id=tab_sid,
        )
        assert "error" not in resp, resp
        # Find page child attached under this tab session.
        child = await client.wait_event(
            lambda e, ts=tab_sid: e.get("method") == "Target.attachedToTarget"
            and e.get("sessionId") == ts
            and (e.get("params") or {}).get("targetInfo", {}).get("type") == "page",
            timeout=5.0,
        )
        page_target_to_child[child["params"]["targetInfo"]["targetId"]] = child["params"]["sessionId"]
        # Also run runIfWaitingForDebugger on the tab session as Puppeteer does.
        await client.call("Runtime.runIfWaitingForDebugger", {}, session_id=tab_sid)
    return tab_events[0]["params"]["sessionId"], page_target_to_child


async def eval_title(client: CdpClient, session_id: str, expected: str, timeout: float = 8.0) -> None:
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        resp = await client.call("Runtime.evaluate", {"expression": "document.title", "returnByValue": True}, session_id=session_id)
        last = resp
        val = (((resp.get("result") or {}).get("result") or {}).get("value"))
        if val == expected:
            return
        await asyncio.sleep(0.15)
    raise AssertionError(f"expected title {expected!r}, last response: {last}")


# ---------------------------------------------------------------------------
# Test body
# ---------------------------------------------------------------------------


async def run_tests(proxy_url: str, proxy_port: int, chrome_port: int, stats_db_path: Path) -> None:
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=None, sock_connect=5)) as http:
        # --- HTTP endpoints -------------------------------------------------
        async with http.get(proxy_url + "/json/version") as r:
            assert r.status == 200
            version = await r.json()
        assert "/devtools/browser/" in version["webSocketDebuggerUrl"], version
        assert f":{proxy_port}/" in version["webSocketDebuggerUrl"], version
        async with http.get(proxy_url + "/json/list") as r:
            assert r.status == 200
            targets = await r.json()
        page = next(t for t in targets if t["type"] == "page")
        assert page["webSocketDebuggerUrl"].startswith(f"ws://127.0.0.1:{proxy_port}/devtools/page/")
        print("PASS: HTTP /json/version and /json/list expose proxy endpoints")

        async with http.get(proxy_url + "/proxy/status") as r:
            status = await r.json()
        assert status["upstream"]["ready"] is True
        print("PASS: /proxy/status reports ready upstream")

        # --- Security: bad Host / Origin rejected ---------------------------
        async with http.get(proxy_url + "/json/version", headers={"Host": "evil.example"}) as r:
            assert r.status == 403, r.status
        try:
            await http.ws_connect(version["webSocketDebuggerUrl"], headers={"Origin": "http://evil.example"}, max_msg_size=0)
            raise AssertionError("WS with Origin header was accepted")
        except aiohttp.WSServerHandshakeError as exc:
            assert exc.status == 403, exc.status
        print("PASS: invalid Host and cross-origin WS are rejected with 403")

        # --- Two browser-level clients (Puppeteer-like) ---------------------
        a = CdpClient(http, version["webSocketDebuggerUrl"], label="A")
        b = CdpClient(http, version["webSocketDebuggerUrl"], label="B")
        await asyncio.gather(a.connect(), b.connect())
        try:
            _, a_children = await discover_and_autoattach(a, "A")
            _, b_children = await discover_and_autoattach(b, "B")
            # Both clients must be able to evaluate on the original page via their own child page session.
            original_page_id = page["id"]
            assert original_page_id in a_children, f"A missed page child: {a_children}"
            assert original_page_id in b_children, f"B missed page child: {b_children}"
            assert a_children[original_page_id] != b_children[original_page_id]
            resp = await a.call("Runtime.evaluate", {"expression": "1+1", "returnByValue": True}, session_id=a_children[original_page_id])
            assert resp["result"]["result"]["value"] == 2, resp
            resp = await b.call("Runtime.evaluate", {"expression": "2+2", "returnByValue": True}, session_id=b_children[original_page_id])
            assert resp["result"]["result"]["value"] == 4, resp
            print("PASS: two browser clients each get independent tab->page auto-attach sessions")

            # Both clients used ids 1..N for their commands; responses were routed independently.
            # Explicitly test same downstream id in flight on both connections.
            r1, r2 = await asyncio.gather(
                a.call("Browser.getVersion", {}, msg_id=4242),
                b.call("Browser.getVersion", {}, msg_id=4242),
            )
            assert "result" in r1 and "result" in r2, (r1, r2)
            print("PASS: identical command ids on both clients are routed independently")

            # Create a new tab from A; both clients must discover + auto-attach it end to end.
            url_a = "data:text/html,<title>SharedTabA</title><h1>A</h1>"
            resp = await a.call("Target.createTarget", {"url": url_a})
            assert "result" in resp, resp
            new_page_id = resp["result"]["targetId"]

            for client, children in ((a, a_children), (b, b_children)):
                # First the browser-level auto-attach delivers the new tab session.
                tab_ev = await client.wait_event(
                    lambda e: e.get("method") == "Target.attachedToTarget"
                    and (e.get("params") or {}).get("targetInfo", {}).get("type") == "tab",
                    timeout=10.0,
                )
                # Puppeteer reacts to every auto-attached tab by enabling session-level auto-attach on it.
                new_tab_sid = tab_ev["params"]["sessionId"]
                resp = await client.call(
                    "Target.setAutoAttach",
                    {"autoAttach": True, "waitForDebuggerOnStart": True, "flatten": True, "filter": [{}]},
                    session_id=new_tab_sid,
                )
                assert "error" not in resp, resp
                await client.call("Runtime.runIfWaitingForDebugger", {}, session_id=new_tab_sid)
                # Then the child page session must arrive for each client independently.
                child_ev = await client.wait_event(
                    lambda e, tid=new_page_id: e.get("method") == "Target.attachedToTarget"
                    and (e.get("params") or {}).get("targetInfo", {}).get("targetId") == tid
                    and (e.get("params") or {}).get("targetInfo", {}).get("type") == "page",
                    timeout=10.0,
                )
                children[new_page_id] = child_ev["params"]["sessionId"]
                await eval_title(client, children[new_page_id], "SharedTabA")
            assert a_children[new_page_id] != b_children[new_page_id]
            print("PASS: new target created by A is auto-attached and usable by both A and B")

            # --- Explicit attach/detach --------------------------------------
            reset_before = len(b.event_buffer)
            resp = await a.call("Target.attachToTarget", {"targetId": original_page_id, "flatten": True})
            assert "result" in resp and resp["result"].get("sessionId"), resp
            manual_sid = resp["result"]["sessionId"]
            att_ev = await a.wait_event(
                lambda e: e.get("method") == "Target.attachedToTarget" and (e.get("params") or {}).get("sessionId") == manual_sid,
                timeout=5.0,
            )
            assert att_ev["params"]["targetInfo"]["targetId"] == original_page_id
            resp = await a.call("Runtime.evaluate", {"expression": "3*3", "returnByValue": True}, session_id=manual_sid)
            assert resp["result"]["result"]["value"] == 9, resp
            # Explicit attach event must be visible only to A, never leaked to B.
            await asyncio.sleep(0.1)
            while not b.events.empty():
                b.event_buffer.append(b.events.get_nowait())
            assert not any(
                e.get("method") == "Target.attachedToTarget" and (e.get("params") or {}).get("sessionId") == manual_sid
                for e in b.event_buffer
            )
            detach = await a.call("Target.detachFromTarget", {"sessionId": manual_sid})
            assert "error" not in detach, detach
            await a.wait_event(
                lambda e: e.get("method") == "Target.detachedFromTarget" and (e.get("params") or {}).get("sessionId") == manual_sid,
                timeout=5.0,
            )
            after_detach = await a.call("Runtime.evaluate", {"expression": "1", "returnByValue": True}, session_id=manual_sid)
            assert "error" in after_detach, after_detach
            print("PASS: explicit attach/detach, event routing and stale-session rejection")

            # Invalid flatten rejected.
            bad = await a.call("Target.attachToTarget", {"targetId": original_page_id, "flatten": False})
            assert "error" in bad, bad
            # Foreign/unknown session rejected.
            bad = await a.call("Runtime.evaluate", {"expression": "1"}, session_id="does-not-exist")
            assert "error" in bad, bad
            print("PASS: non-flat attach and unknown session return CDP errors")

            # Browser.close/crash are blocked and do not kill the shared browser.
            blocked = await a.call("Browser.close")
            assert "error" in blocked and "Blocked" in blocked["error"]["message"], blocked
            blocked = await a.call("Browser.crash")
            assert "error" in blocked, blocked
            async with http.get(proxy_url + "/healthz") as r:
                assert r.status == 200
            print("PASS: Browser.close / Browser.crash are blocked")

            # --- Page-level WebSocket client directly on the original page ----
            page_ws = None
            for _ in range(20):
                async with http.get(proxy_url + "/json/list") as r:
                    lst = await r.json()
                pd = next((t for t in lst if t["id"] == original_page_id), None)
                if pd:
                    break
                await asyncio.sleep(0.1)
            assert pd is not None
            page_client = CdpClient(http, pd["webSocketDebuggerUrl"], label="page")
            await page_client.connect()
            try:
                r = await page_client.call("Runtime.evaluate", {"expression": "6*7", "returnByValue": True})
                assert "sessionId" not in r, r
                assert r["result"]["result"]["value"] == 42, r
                await page_client.call("Runtime.enable")
                ev = await page_client.wait_event(lambda e: e.get("method") == "Runtime.executionContextCreated", timeout=5.0)
                assert "sessionId" not in ev, ev
                print("PASS: page-level WebSocket client receives session-less responses/events")
            finally:
                await page_client.close()

            # A and B still work after the page-level client disconnected.
            for client, children in ((a, a_children), (b, b_children)):
                r = await client.call("Runtime.evaluate", {"expression": "5+5", "returnByValue": True}, session_id=children[original_page_id])
                assert r["result"]["result"]["value"] == 10, r
            print("PASS: browser clients unaffected by page client connect/disconnect")

            # --- HTTP /json/new (PUT), /json/close ------------------------------
            code, body = http_get_text(proxy_url + "/json/new?url=about:blank")
            assert code == 405, (code, body)
            code, body = await asyncio.to_thread(http_put_text, proxy_url + "/json/new?url=data:text/html,<title>HttpNew</title>")
            assert code == 200, (code, body)
            new_desc = json.loads(body)
            assert new_desc["type"] == "page" and new_desc["webSocketDebuggerUrl"].startswith(f"ws://127.0.0.1:{proxy_port}/devtools/page/"), new_desc
            # Use the returned page-level WS URL.
            pc = CdpClient(http, new_desc["webSocketDebuggerUrl"], label="http-new")
            await pc.connect()
            try:
                deadline = time.time() + 6
                ok = False
                while time.time() < deadline:
                    r = await pc.call("Runtime.evaluate", {"expression": "document.title", "returnByValue": True})
                    if r.get("result", {}).get("result", {}).get("value") == "HttpNew":
                        ok = True
                        break
                    await asyncio.sleep(0.1)
                assert ok, "PUT /json/new page did not load expected title"
            finally:
                await pc.close()
            code, body = await asyncio.to_thread(http_get_text, proxy_url + "/json/close/" + new_desc["id"])
            assert code == 200, (code, body)
            deadline = time.time() + 5
            while time.time() < deadline:
                async with http.get(proxy_url + "/json/list") as r:
                    lst = await r.json()
                if all(t["id"] != new_desc["id"] for t in lst):
                    break
                await asyncio.sleep(0.1)
            assert all(t["id"] != new_desc["id"] for t in lst), "closed target still listed"
            print("PASS: HTTP /json/new (PUT only) and /json/close work")

            # --- Dashboard and SQLite statistics -------------------------------
            async with http.get(proxy_url + "/dashboard") as r:
                assert r.status == 200, r.status
                html = await r.text()
                assert "CDP Proxy Dashboard" in html, html[:200]
            async with http.get(proxy_url + "/dashboard/api/live") as r:
                assert r.status == 200, r.status
                live = await r.json()
            assert live["upstream"]["ready"] is True, live["upstream"]
            assert live["proxy"]["stats_enabled"] is True, live["proxy"]
            assert live["clients_total"] >= 2, live["clients"]
            assert all({"id", "kind", "peer", "sessions", "requests", "pending"} <= set(c) for c in live["clients"]), live["clients"]
            assert live["proxy"]["stats_db"].endswith("stats.db")

            await asyncio.sleep(0.6)  # let the stats writer thread flush its queue
            async with http.get(proxy_url + "/dashboard/api/stats?source=client&window=all&limit=50") as r:
                assert r.status == 200, r.status
                stats_client = await r.json()
            assert stats_client["totals"]["total"] > 0, stats_client["totals"]
            methods = {m["method"]: m for m in stats_client["methods"]}
            assert "Target.setAutoAttach" in methods, list(methods)
            assert methods["Target.setAutoAttach"]["count"] >= 2, methods["Target.setAutoAttach"]
            assert "Target.attachToTarget" in methods, list(methods)
            assert "Runtime.evaluate" in methods, list(methods)
            assert stats_client["recent"], "recent requests list is empty"
            assert stats_client["timeline"], "timeline is empty"
            assert any(c["kind"] == "browser" and c["is_current_run"] for c in stats_client["connections"]), stats_client["connections"]
            async with http.get(proxy_url + "/dashboard/api/stats?source=proxy&window=all&limit=20") as r:
                stats_proxy = await r.json()
            assert stats_proxy["totals"]["total"] > 0, stats_proxy["totals"]
            assert any(m["method"] == "Target.attachToTarget" for m in stats_proxy["methods"]), stats_proxy["methods"][:5]
            async with http.get(proxy_url + "/dashboard/api/stats?source=all&window=1h&method=Runtime.evaluate&status=ok&limit=10") as r:
                stats_filtered = await r.json()
            assert stats_filtered["totals"]["total"] > 0, stats_filtered["totals"]
            assert all(r["method"] == "Runtime.evaluate" and r["status"] == "ok" for r in stats_filtered["recent"])
            async with http.get(proxy_url + "/dashboard/api/stats?source=client&window=all&limit=5") as r:
                stats_limited = await r.json()
            assert len(stats_limited["recent"]) <= 5
            # SQLite file is populated and readable.
            con = sqlite3.connect(str(stats_db_path))
            try:
                req_count = con.execute("SELECT COUNT(*) FROM requests").fetchone()[0]
                agg_count = con.execute("SELECT COUNT(*) FROM aggregates").fetchone()[0]
                conn_count = con.execute("SELECT COUNT(*) FROM connections").fetchone()[0]
            finally:
                con.close()
            assert req_count > 0 and agg_count > 0 and conn_count >= 2, (req_count, agg_count, conn_count)
            print("PASS: /dashboard, live/stats API and SQLite statistics work")

            # --- Disconnect cleanup ---------------------------------------------
            await a.close()
            await asyncio.sleep(0.3)
            r = await b.call("Runtime.evaluate", {"expression": "7*7", "returnByValue": True}, session_id=b_children[original_page_id])
            assert r["result"]["result"]["value"] == 49, r
            async with http.get(proxy_url + "/proxy/status") as r:
                st = await r.json()
            assert [c["kind"] for c in st["clients"]] == ["browser"], st["clients"]
            print("PASS: A disconnected; B keeps working, sessions cleaned up on proxy")

            await b.close()
            await asyncio.sleep(0.4)
            async with http.get(proxy_url + "/proxy/status") as r:
                st = await r.json()
            assert st["clients"] == [], st["clients"]
            assert st["upstream"]["connected"] is True and st["upstream"]["ready"] is True
            assert st["stats"]["enabled"] is True and st["stats"]["inflight"] == 0, st["stats"]
            print("PASS: all clients disconnected; upstream connection is still alive")

            await asyncio.sleep(0.4)
            con = sqlite3.connect(str(stats_db_path))
            try:
                open_connections = con.execute("SELECT COUNT(*) FROM connections WHERE disconnected_at IS NULL").fetchone()[0]
            finally:
                con.close()
            assert open_connections == 0, f"open connections left in DB: {open_connections}"
            print("PASS: connection close events are recorded in SQLite")

            # New client after all previous clients left.
            c = CdpClient(http, version["webSocketDebuggerUrl"], label="C")
            await c.connect()
            try:
                resp = await c.call("Target.getTargets", {})
                assert "result" in resp and resp["result"]["targetInfos"], resp
                print("PASS: fresh client connects after all previous clients left")
            finally:
                await c.close()
        finally:
            await asyncio.gather(a.close(), b.close(), return_exceptions=True)

    # --- Upstream restart / reconnect ---------------------------------------
    # (handled by caller because it owns the Chrome process)


def proxy_status(proxy_url: str) -> dict:
    code, body = http_get_text(proxy_url + "/proxy/status")
    assert code == 200, (code, body)
    return json.loads(body)


async def restart_chrome_test(proxy_url: str, chrome_port: int, user_data_dir: Path, chrome_log: Path, chrome_proc: list) -> None:
    # Kill Chrome and verify proxy reports upstream loss, then restart and reconnect.
    proc = chrome_proc[0]
    proc.kill()
    with contextlib.suppress(Exception):
        proc.wait(timeout=10)
    deadline = time.time() + 10
    while time.time() < deadline:
        st = proxy_status(proxy_url)
        if not st["upstream"]["connected"] and not st["upstream"]["ready"]:
            break
        await asyncio.sleep(0.2)
    else:
        raise AssertionError("proxy did not notice Chrome shutdown")
    print("PASS: proxy detects upstream Chrome disconnect")

    new_proc = launch_chrome(chrome_port, user_data_dir, chrome_log)
    chrome_proc[0] = new_proc
    await wait_http_json(f"http://127.0.0.1:{chrome_port}/json/version", lambda d: "webSocketDebuggerUrl" in d, timeout=15)
    deadline = time.time() + 20
    while time.time() < deadline:
        st = proxy_status(proxy_url)
        if st["upstream"]["connected"] and st["upstream"]["ready"]:
            break
        await asyncio.sleep(0.3)
    else:
        raise AssertionError("proxy did not reconnect to restarted Chrome: " + json.dumps(proxy_status(proxy_url).get("upstream")))
    print("PASS: proxy reconnects automatically to restarted Chrome")

    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=None, sock_connect=5)) as http:
        async with http.get(proxy_url + "/json/version") as r:
            ver = await r.json()
        client = CdpClient(http, ver["webSocketDebuggerUrl"], label="after-restart")
        await client.connect()
        try:
            resp = await client.call("Browser.getVersion")
            assert "result" in resp, resp
            print("PASS: client works after proxy reconnect")
        finally:
            await client.close()


async def async_main() -> int:
    chrome_port = free_port()
    proxy_port = free_port()
    tmp = Path(tempfile.mkdtemp(prefix="cdp-proxy-selftest-"))
    user_data_dir = tmp / "chrome-profile"
    chrome_log = tmp / "chrome.log"
    proxy_log = tmp / "proxy.log"
    stats_db = tmp / "stats.db"
    chrome_proc: list[subprocess.Popen] = []
    proxy_proc: subprocess.Popen | None = None
    proxy_url = f"http://127.0.0.1:{proxy_port}"
    ok = False
    try:
        chrome_proc.append(launch_chrome(chrome_port, user_data_dir, chrome_log))
        await wait_http_json(f"http://127.0.0.1:{chrome_port}/json/version", lambda d: "webSocketDebuggerUrl" in d, timeout=15)
        print(f"Chrome test instance on :{chrome_port}, profile {user_data_dir}")

        proxy_cmd = [
            sys.executable,
            str(PROXY_SCRIPT),
            "serve",
            "--port",
            str(proxy_port),
            "--upstream-url",
            f"http://127.0.0.1:{chrome_port}",
            "--log-file",
            str(proxy_log),
            "--log-level",
            "INFO",
            "--stats-db",
            str(stats_db),
            "--stats-retention-days",
            "14",
        ]
        proxy_proc = subprocess.Popen(
            proxy_cmd,
            cwd=str(PROJECT_DIR),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        await wait_http_json(proxy_url + "/proxy/status", lambda d: d.get("upstream", {}).get("ready") is True, timeout=15)
        print(f"cdp-proxy test instance on :{proxy_port}")

        await run_tests(proxy_url, proxy_port, chrome_port, stats_db)
        await restart_chrome_test(proxy_url, chrome_port, user_data_dir, chrome_log, chrome_proc)

        # Stop via HTTP endpoint and ensure the process exits.
        code, body = await asyncio.to_thread(http_post_text, proxy_url + "/proxy/shutdown")
        assert code == 200, (code, body)
        proxy_proc.wait(timeout=10)
        con = sqlite3.connect(str(stats_db))
        try:
            assert con.execute("SELECT COUNT(*) FROM requests").fetchone()[0] > 0
            assert con.execute("SELECT COUNT(*) FROM aggregates").fetchone()[0] > 0
            assert con.execute("SELECT COUNT(*) FROM connections WHERE disconnected_at IS NULL").fetchone()[0] == 0
        finally:
            con.close()
        print("PASS: /proxy/shutdown stops cdp-proxy cleanly and flushes SQLite stats")
        ok = True
        return 0
    finally:
        if proxy_proc is not None and proxy_proc.poll() is None:
            proxy_proc.terminate()
            with contextlib.suppress(Exception):
                proxy_proc.wait(timeout=5)
            if proxy_proc.poll() is None:
                proxy_proc.kill()
        for cp in chrome_proc:
            if cp.poll() is None:
                with contextlib.suppress(Exception):
                    cp.terminate()
                    cp.wait(timeout=5)
                if cp.poll() is None:
                    with contextlib.suppress(Exception):
                        cp.kill()
        if not ok:
            for label, path in (("proxy.log", proxy_log), ("chrome.log", chrome_log)):
                if path.exists():
                    print(f"--- {label} tail ---")
                    lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
                    print("\n".join(lines[-40:]))
        # Best-effort cleanup of the temp profile (Chrome may keep files locked briefly).
        for _ in range(10):
            try:
                shutil.rmtree(tmp)
                break
            except Exception:
                time.sleep(0.3)


def http_post_text(url: str, timeout: float = 5.0) -> tuple[int, str]:
    req = urllib.request.Request(url, data=b"", method="POST")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, resp.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode("utf-8", errors="replace")


def main() -> int:
    try:
        return asyncio.run(async_main())
    except AssertionError as exc:
        import traceback

        traceback.print_exc()
        print("FAIL:", exc)
        return 1
    except Exception as exc:
        import traceback

        traceback.print_exc()
        print(f"FAIL: {type(exc).__name__}: {exc}")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
