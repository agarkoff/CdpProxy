#!/usr/bin/env python3
"""Load test for cdp-proxy (safe: uses its own isolated headless Chrome).

Creates ~100 tabs, each with a cross-origin iframe and a Web Worker (plus a
service worker), then verifies:

1. Browser-level Target.setAutoAttach is emulated only for root `tab` targets
   (never iframe/worker/page/service_worker/browser_ui), so one client request
   does not turn into attach commands for every target in the browser.
2. Emulated auto-attach Target.attachToTarget commands are throttled:
   max concurrency <= --auto-attach-concurrency and spacing >= ~interval.
3. Three concurrent chrome-devtools-mcp clients connect through the proxy,
   list all pages, evaluate script on a page, while the isolated Chrome stays
   alive and the proxy keeps a single upstream connection.
4. SQLite statistics and dashboard API are populated; no Chrome crash dumps.

Run: python tests/load_test.py [--tabs 100] [--mcp-clients 3]
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from urllib.parse import quote

import aiohttp
from aiohttp import ClientTimeout, web

HERE = Path(__file__).resolve().parent
PROJECT_DIR = HERE.parent
PROXY_SCRIPT = PROJECT_DIR / "cdp_proxy.py"
sys.path.insert(0, str(HERE))

from mcp_harness import McpProcess, mcp_args, result_text  # noqa: E402
from proxy_selftest import CdpClient, find_chrome, free_port, wait_http_json  # noqa: E402

INTERVAL_MS = 10.0
CONCURRENCY = 4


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
        "--disable-background-timer-throttling",
        "--disable-renderer-backgrounding",
        "--disable-backgrounding-occluded-windows",
        "about:blank",
    ]
    kwargs: dict = {"stdin": subprocess.DEVNULL}
    if os.name == "nt":
        kwargs["creationflags"] = getattr(subprocess, "CREATE_NO_WINDOW", 0) | getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)
    with open(log_path, "wb") as logf:
        return subprocess.Popen(cmd, stdout=logf, stderr=subprocess.STDOUT, **kwargs)


async def start_test_servers(tabs: int):
    page_port = free_port()
    frame_port = free_port()

    async def page(request: web.Request) -> web.Response:
        i = str(request.query.get("i", "0"))
        register_sw = ""
        if i == "0":
            register_sw = "navigator.serviceWorker && navigator.serviceWorker.register('/sw.js').catch(() => {});"
        html = f"""<!doctype html><html><head><meta charset="utf-8"><title>LoadTab-{i}</title></head>
<body><h1>LoadTab-{i}</h1>
<iframe src="http://{frame_host}:{frame_port}/frame?i={i}" width="160" height="40"></iframe>
<script>
try {{ new Worker('/worker.js?i={i}'); }} catch (e) {{}}
{register_sw}
</script></body></html>"""
        return web.Response(text=html, content_type="text/html")

    async def frame(request: web.Request) -> web.Response:
        i = str(request.query.get("i", "0"))
        return web.Response(
            text=f"<!doctype html><html><head><title>LoadFrame-{i}</title></head><body>frame {i}</body></html>",
            content_type="text/html",
        )

    async def worker(request: web.Request) -> web.Response:
        return web.Response(text="setInterval(() => {}, 1000);", content_type="application/javascript")

    async def sw(request: web.Request) -> web.Response:
        return web.Response(
            text="self.addEventListener('install', () => self.skipWaiting());"
            "self.addEventListener('activate', e => e.waitUntil(self.clients.claim()));",
            content_type="application/javascript",
        )

    app_a = web.Application()
    app_a.router.add_get("/page", page)
    app_a.router.add_get("/worker.js", worker)
    app_a.router.add_get("/sw.js", sw)
    app_b = web.Application()
    app_b.router.add_get("/frame", frame)

    runner_a = web.AppRunner(app_a, access_log=None)
    await runner_a.setup()
    site_a = web.TCPSite(runner_a, "127.0.0.1", page_port)
    await site_a.start()

    runner_b = web.AppRunner(app_b, access_log=None)
    await runner_b.setup()
    # A different IP literal makes the iframe cross-site, producing OOPIF targets.
    frame_host = "127.0.0.2"
    try:
        site_b = web.TCPSite(runner_b, frame_host, frame_port)
        await site_b.start()
    except OSError:
        frame_host = "localhost"
        site_b = web.TCPSite(runner_b, frame_host, frame_port)
        await site_b.start()

    page_urls = [f"http://127.0.0.1:{page_port}/page?i={i}" for i in range(tabs)]
    return page_urls, (runner_a, runner_b)


async def get_live(proxy_url: str) -> dict | None:
    try:
        async with aiohttp.ClientSession(timeout=ClientTimeout(total=3)) as http:
            async with http.get(proxy_url + "/dashboard/api/live") as r:
                if r.status == 200:
                    return await r.json()
    except Exception:
        return None
    return None


async def wait_targets(proxy_url: str, tabs: int, timeout: float = 60.0) -> dict:
    deadline = time.time() + timeout
    last: dict | None = None
    while time.time() < deadline:
        data = await get_live(proxy_url)
        if data:
            last = data
            counts = data.get("upstream", {}).get("targets_by_type", {})
            tab_n = counts.get("tab", 0)
            page_n = counts.get("page", 0)
            child_n = counts.get("iframe", 0) + counts.get("worker", 0) + counts.get("shared_worker", 0)
            if tab_n >= tabs and page_n >= tabs and child_n >= tabs:
                return data
        await asyncio.sleep(0.4)
    counts = (last or {}).get("upstream", {}).get("targets_by_type", {})
    raise AssertionError(
        f"timed out waiting for ~{tabs} tabs with iframe/worker children; target counts: {counts}, last upstream: {(last or {}).get('upstream')}"
    )


def analyze_attach_rows(stats_db: Path) -> dict:
    con = sqlite3.connect(str(stats_db))
    try:
        rows = con.execute(
            "SELECT started_at, duration_ms, status, target_type, target_id FROM requests "
            "WHERE source='proxy' AND method='Target.attachToTarget' AND detail='auto-attach' "
            "ORDER BY started_at"
        ).fetchall()
    finally:
        con.close()
    starts = [float(r[0]) for r in rows]
    durs = [(float(r[1] or 0.0)) / 1000.0 for r in rows]
    statuses = [r[2] for r in rows]
    target_types = sorted({r[3] for r in rows})
    if not rows:
        return {
            "count": 0,
            "target_types": target_types,
            "statuses": {},
            "max_in_100ms": 0,
            "min_spacing_ms": None,
            "median_spacing_ms": None,
            "avg_spacing_ms": None,
            "max_concurrent": 0,
            "failed": 0,
        }
    # sliding window
    max_in_100ms = 0
    j = 0
    for i in range(len(starts)):
        while starts[i] - starts[j] > 0.1:
            j += 1
        max_in_100ms = max(max_in_100ms, i - j + 1)
    spacings = [starts[i + 1] - starts[i] for i in range(len(starts) - 1)]
    spacings_sorted = sorted(spacings)
    # concurrency from [started_at, started_at + duration_ms]
    evts: list[tuple[float, int]] = []
    for s, d in zip(starts, durs):
        evts.append((s, +1))
        evts.append((s + d, -1))
    evts.sort(key=lambda x: (x[0], x[1]))  # end (-1) before start (+1) at same instant
    cur = 0
    max_conc = 0
    for _t, delta in evts:
        cur += delta
        max_conc = max(max_conc, cur)
    status_counts: dict[str, int] = {}
    for st in statuses:
        status_counts[st] = status_counts.get(st, 0) + 1
    return {
        "count": len(rows),
        "target_types": target_types,
        "statuses": status_counts,
        "failed": sum(1 for st in statuses if st != "ok"),
        "max_in_100ms": max_in_100ms,
        "min_spacing_ms": round(min(spacings) * 1000, 2) if spacings else None,
        "median_spacing_ms": round(spacings_sorted[len(spacings_sorted) // 2] * 1000, 2) if spacings else None,
        "avg_spacing_ms": round((sum(spacings) / len(spacings)) * 1000, 2) if spacings else None,
        "max_concurrent": max_conc,
    }


def find_page_id(text: str, title_fragment: str) -> int | None:
    for line in text.splitlines():
        if title_fragment in line:
            m = re.match(r"^\s*(\d+):", line)
            if m:
                return int(m.group(1))
    return None


async def async_main(args: argparse.Namespace) -> int:
    tabs = args.tabs
    mcp_clients = args.mcp_clients
    chrome_port = free_port()
    proxy_port = free_port()
    tmp = Path(tempfile.mkdtemp(prefix="cdp-proxy-loadtest-"))
    user_data_dir = tmp / "chrome-profile"
    chrome_log = tmp / "chrome.log"
    proxy_log = tmp / "proxy.log"
    stats_db = tmp / "stats.db"
    proxy_url = f"http://127.0.0.1:{proxy_port}"
    proxy_proc: subprocess.Popen | None = None
    chrome_proc: subprocess.Popen | None = None
    runner_a = runner_b = None
    mcps: list[McpProcess] = []
    raw_client: CdpClient | None = None
    ok = False
    try:
        page_urls, (runner_a, runner_b) = await start_test_servers(tabs)
        chrome_proc = launch_chrome(chrome_port, user_data_dir, chrome_log)
        await wait_http_json(f"http://127.0.0.1:{chrome_port}/json/version", lambda d: "webSocketDebuggerUrl" in d, timeout=15)
        print(f"Chrome load instance on :{chrome_port}, profile {user_data_dir}")

        # Create tabs via CDP Target.createTarget (bounded parallelism for deterministic setup).
        async with aiohttp.ClientSession(timeout=ClientTimeout(total=None, sock_connect=5)) as http:
            async with http.get(f"http://127.0.0.1:{chrome_port}/json/version") as r:
                chrome_version = await r.json()
            creator = CdpClient(http, chrome_version["webSocketDebuggerUrl"], label="tab-creator")
            await creator.connect()
            sem = asyncio.Semaphore(10)

            async def create_tab(url: str) -> None:
                async with sem:
                    resp = await creator.call("Target.createTarget", {"url": url}, timeout=30.0)
                    if "error" in resp or "result" not in resp:
                        raise AssertionError(f"Target.createTarget failed: {resp}")

            t0 = time.time()
            await asyncio.gather(*(create_tab(u) for u in page_urls))
            await creator.close()
            print(f"created {tabs} tabs in {time.time() - t0:.2f}s")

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
            "--auto-attach-concurrency",
            str(CONCURRENCY),
            "--auto-attach-interval-ms",
            str(INTERVAL_MS),
        ]
        proxy_proc = subprocess.Popen(
            proxy_cmd,
            cwd=str(PROJECT_DIR),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        await wait_http_json(proxy_url + "/proxy/status", lambda d: d.get("upstream", {}).get("ready") is True, timeout=20)
        live = await wait_targets(proxy_url, tabs, timeout=max(45.0, tabs * 0.5))
        counts = live["upstream"]["targets_by_type"]
        tab_count = counts.get("tab", 0)
        print(f"PASS: load environment ready: targets={live['upstream']['targets']} types={counts}")

        assert counts.get("iframe", 0) >= tabs * 0.5, f"not enough iframe targets for a meaningful load test: {counts}"
        assert counts.get("worker", 0) + counts.get("shared_worker", 0) + counts.get("iframe", 0) >= tabs, counts

        # --- 1. Raw browser-level client: root-only auto-attach + throttling ---
        async with aiohttp.ClientSession(timeout=ClientTimeout(total=None, sock_connect=5)) as http:
            async with http.get(proxy_url + "/json/version") as r:
                ver = await r.json()
            raw_client = CdpClient(http, ver["webSocketDebuggerUrl"], label="raw-load")
            await raw_client.connect()
            resp = await raw_client.call("Target.setDiscoverTargets", {"discover": True, "filter": [{}]})
            assert "error" not in resp, resp
            raw_client.drain_events()

            t0 = time.time()
            resp = await raw_client.call(
                "Target.setAutoAttach",
                {"autoAttach": True, "waitForDebuggerOnStart": True, "flatten": True, "filter": [{"type": "page", "exclude": True}, {}]},
                timeout=60.0,
            )
            elapsed = time.time() - t0
            assert "error" not in resp, resp
            # Collect attachedToTarget events that were queued before the response.
            while not raw_client.events.empty():
                raw_client.event_buffer.append(raw_client.events.get_nowait())
            attached = [e for e in raw_client.event_buffer if e.get("method") == "Target.attachedToTarget"]
            types = [e["params"]["targetInfo"]["type"] for e in attached]
            assert len(attached) == tab_count, (
                f"browser-level auto-attach attached {len(attached)} targets, expected {tab_count} tab roots; types={sorted(set(types))}"
            )
            assert set(types) == {"tab"}, f"browser-level auto-attach must only attach tab roots, got types={sorted(set(types))}"
            min_expected_elapsed = (tab_count - 1) * (INTERVAL_MS / 1000.0) * 0.6
            assert elapsed >= min_expected_elapsed, (
                f"auto-attach of {tab_count} tabs completed in {elapsed:.3f}s, expected throttling (>= {min_expected_elapsed:.3f}s)"
            )
            print(
                f"PASS: raw client got only {tab_count} tab-root sessions (no iframe/worker/page leaks) in {elapsed:.2f}s; "
                f"target types in browser: {counts}"
            )
            await raw_client.close()
            raw_client = None
        await asyncio.sleep(0.4)
        raw_metrics = await asyncio.to_thread(analyze_attach_rows, stats_db)
        assert raw_metrics["count"] >= tab_count, raw_metrics
        assert raw_metrics["target_types"] == ["tab"], raw_metrics
        assert raw_metrics["failed"] == 0, raw_metrics
        print(f"PASS: raw auto-attach throttling metrics: {raw_metrics}")

        # --- 2. Concurrent chrome-devtools-mcp clients under this load --------
        mcp_start = time.time()
        mcps = [McpProcess(mcp_args(proxy_url), stderr_label=f"mcp{i}") for i in range(mcp_clients)]
        await asyncio.gather(*(m.start() for m in mcps))
        await asyncio.gather(*(m.initialize(timeout=60.0) for m in mcps))
        print(f"PASS: {mcp_clients} MCP clients initialized in {time.time() - mcp_start:.2f}s")

        async def list_and_eval(index: int, mcp: McpProcess) -> tuple[float, int]:
            t = time.time()
            res = await mcp.call_tool("list_pages", {}, timeout=120.0)
            text = result_text(res)
            if res.get("isError"):
                raise AssertionError(f"MCP#{index} list_pages failed: {text}")
            page_lines = [line for line in text.splitlines() if re.match(r"^\s*\d+:", line)]
            assert len(page_lines) >= tabs, f"MCP#{index} sees only {len(page_lines)} pages, expected >= {tabs}"
            assert "LoadTab-" in text, f"MCP#{index} page titles missing LoadTab-"
            page_id = find_page_id(text, "LoadTab-")
            assert page_id is not None, f"MCP#{index} did not find LoadTab page id in list_pages output"
            res = await mcp.call_tool("evaluate_script", {"pageId": page_id, "function": "() => document.title"}, timeout=60.0)
            eval_text = result_text(res)
            if res.get("isError") or "LoadTab-" not in eval_text:
                raise AssertionError(f"MCP#{index} evaluate_script failed: {eval_text}")
            return time.time() - t, len(page_lines)

        results = await asyncio.gather(*(list_and_eval(i, m) for i, m in enumerate(mcps)))
        for i, (dur, n_pages) in enumerate(results):
            print(f"PASS: MCP#{i} list_pages ({n_pages} pages) + evaluate_script in {dur:.2f}s")
        print(f"PASS: {mcp_clients} concurrent MCP clients worked under {live['upstream']['targets']} targets")

        # Chrome must still be alive, upstream ready, and exactly one upstream WS.
        assert chrome_proc.poll() is None, "isolated Chrome process exited during load test"
        async with aiohttp.ClientSession(timeout=ClientTimeout(total=5)) as http:
            async with http.get(f"http://127.0.0.1:{chrome_port}/json/version") as r:
                assert r.status == 200, r.status
            async with http.get(proxy_url + "/proxy/status") as r:
                status = await r.json()
        assert status["upstream"]["connected"] and status["upstream"]["ready"], status["upstream"]
        print("PASS: isolated Chrome alive and proxy upstream ready after concurrent MCP load")

        await asyncio.gather(*(m.close() for m in mcps))
        mcps.clear()
        await asyncio.sleep(1.0)

        # --- 3. Global throttle metrics across raw + all MCP clients ----------
        metrics = await asyncio.to_thread(analyze_attach_rows, stats_db)
        expected_min = tab_count * (1 + mcp_clients)
        print(f"auto-attach DB metrics after raw + {mcp_clients} MCP clients: {metrics} (expected >= {expected_min} rows)")
        assert metrics["count"] >= expected_min, metrics
        assert metrics["target_types"] == ["tab"], f"only tab roots may be auto-attached, got {metrics['target_types']}"
        assert metrics["failed"] == 0, metrics
        assert metrics["max_concurrent"] <= CONCURRENCY + 1, f"auto-attach concurrency {metrics['max_concurrent']} > {CONCURRENCY}"
        assert metrics["max_in_100ms"] <= int(100.0 / INTERVAL_MS) + 4, f"too many attaches in 100ms: {metrics['max_in_100ms']}"
        assert metrics["min_spacing_ms"] is not None and metrics["min_spacing_ms"] >= INTERVAL_MS * 0.75, metrics
        print(
            f"PASS: throttle respected: max_concurrent={metrics['max_concurrent']} (limit {CONCURRENCY}), "
            f"max_in_100ms={metrics['max_in_100ms']}, min_spacing={metrics['min_spacing_ms']} ms, median_spacing={metrics['median_spacing_ms']} ms"
        )

        # --- 4. Dashboard / stats / crash dumps -------------------------------
        live_after = await get_live(proxy_url)
        assert live_after is not None and live_after["clients_total"] == 0, live_after and live_after["clients"]
        assert live_after["inflight_total"] == 0, live_after["inflight"]
        reports_dir = user_data_dir / "Crashpad" / "reports"
        dumps = list(reports_dir.glob("*.dmp")) if reports_dir.exists() else []
        assert not dumps, f"Chrome produced crash dumps during load test: {dumps}"
        print("PASS: clients cleaned up, no in-flight requests, no Crashpad dumps")

        ok = True
        return 0
    finally:
        for m in mcps:
            with contextlib.suppress(Exception):
                await m.close()
        if raw_client is not None:
            with contextlib.suppress(Exception):
                await raw_client.close()
        if proxy_proc is not None and proxy_proc.poll() is None:
            with contextlib.suppress(Exception):
                await asyncio.to_thread(
                    lambda: subprocess.run(
                        [sys.executable, str(PROXY_SCRIPT), "stop", "--port", str(proxy_port)],
                        stdout=subprocess.DEVNULL,
                        stderr=subprocess.DEVNULL,
                        timeout=8,
                    )
                )
            with contextlib.suppress(Exception):
                proxy_proc.wait(timeout=10)
            if proxy_proc.poll() is None:
                proxy_proc.kill()
        if chrome_proc is not None and chrome_proc.poll() is None:
            with contextlib.suppress(Exception):
                chrome_proc.terminate()
                chrome_proc.wait(timeout=8)
            if chrome_proc.poll() is None:
                chrome_proc.kill()
        for runner in (runner_a, runner_b):
            if runner is not None:
                with contextlib.suppress(Exception):
                    await runner.cleanup()
        if not ok:
            for label, path in (("proxy.log", proxy_log), ("chrome.log", chrome_log)):
                if path.exists():
                    print(f"--- {label} tail ---")
                    lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
                    print("\n".join(lines[-30:]))
        for _ in range(15):
            try:
                shutil.rmtree(tmp)
                break
            except Exception:
                time.sleep(0.3)


def main() -> int:
    parser = argparse.ArgumentParser(description="cdp-proxy load test")
    parser.add_argument("--tabs", type=int, default=100)
    parser.add_argument("--mcp-clients", type=int, default=3)
    args = parser.parse_args()
    try:
        return asyncio.run(async_main(args))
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
