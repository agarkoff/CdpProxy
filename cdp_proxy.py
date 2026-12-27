#!/usr/bin/env python3
"""cdp-proxy: a local Chrome DevTools Protocol multiplexer.

Holds a single persistent WebSocket connection to Chrome's remote debugging
endpoint (the one that asks the user for permission) and exposes a standard
CDP HTTP + WebSocket interface on localhost for any number of local clients
(chrome-devtools-mcp, Playwright, Puppeteer, scripts).

Only the Python standard library and aiohttp are required.
"""

from __future__ import annotations

import argparse
import asyncio
import collections
import contextlib
import dataclasses
import json
import logging
import logging.handlers
import os
import signal
import sys
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path
from typing import Any

import aiohttp
from aiohttp import ClientSession, ClientTimeout, WSMsgType, web

from stats_store import StatsStore

VERSION = "0.3.0"
DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 9223
DEFAULT_LOCALAPPDATA = os.environ.get("LOCALAPPDATA") or str(Path.home())
DEFAULT_USER_DATA_DIR = Path(DEFAULT_LOCALAPPDATA) / "Google" / "Chrome" / "User Data"
DEFAULT_LOG_DIR = Path(DEFAULT_LOCALAPPDATA) / "CdpProxy"
DEFAULT_LOG_FILE = DEFAULT_LOG_DIR / "proxy.log"
DEFAULT_STATS_DB = DEFAULT_LOG_DIR / "stats.db"
DASHBOARD_HTML = Path(__file__).resolve().parent / "dashboard.html"

# Chrome's default browser-level auto-attach filter (when no `filter` is given)
# excludes tab targets and attaches to pages directly, matching Chrome 159.
DEFAULT_AUTOATTACH_FILTER = [{"type": "tab", "exclude": True}, {}]

BLOCKED_BROWSER_METHODS = {"Browser.close", "Browser.crash"}

log = logging.getLogger("cdp_proxy")


# ---------------------------------------------------------------------------
# Target filter matching
# ---------------------------------------------------------------------------


def _filter_entry_matches(entry: Any, info: dict) -> bool:
    if not isinstance(entry, dict):
        return False
    wanted_type = entry.get("type")
    if wanted_type is not None and wanted_type != info.get("type"):
        return False
    return True


def target_filter_matches(
    flt: Any,
    info: dict,
    *,
    default: Any = None,
    exclude_browser: bool = True,
) -> bool:
    """Approximate Chrome's TargetFilter matching for discovery/auto-attach.

    A target is matched when at least one non-exclude entry matches and no
    exclude entry matches. `None` means the caller's default filter. An empty
    list matches nothing (as observed for Target.setAutoAttach in Chrome 159).
    """
    if exclude_browser and info.get("type") == "browser":
        return False
    if flt is None:
        flt = default
    if flt is None:
        return True
    if not isinstance(flt, list):
        return True
    if not flt:
        return False
    has_positive = False
    included = False
    for entry in flt:
        if not isinstance(entry, dict):
            continue
        if not entry.get("exclude"):
            has_positive = True
        if not _filter_entry_matches(entry, info):
            continue
        if entry.get("exclude"):
            return False
        included = True
    if not has_positive:
        # Only exclude-entries were supplied: everything not excluded matches.
        return True
    return included


def browser_auto_attach_root_type(flt: Any) -> str | None:
    """Which root target type to emulate for browser-level setAutoAttach.

    Chrome's native browser-level auto-attach only attaches top-level targets
    (tab targets, or pages in the legacy no-tab mode); child frames and workers
    arrive via session-level auto-attach of their parent. Emulating that with
    explicit sessions for *every* non-page target created duplicate session
    trees and huge attach bursts. We now attach only the root type the client's
    filter asks for:
      - tab allowed (e.g. Puppeteer's [{type:"page",exclude:true}, {}]) -> "tab"
      - otherwise page allowed (default filter / page-only) -> "page"
      - neither allowed -> None
    """
    tab_allowed = target_filter_matches(flt, {"type": "tab"}, default=DEFAULT_AUTOATTACH_FILTER)
    page_allowed = target_filter_matches(flt, {"type": "page"}, default=DEFAULT_AUTOATTACH_FILTER)
    if tab_allowed:
        return "tab"
    if page_allowed:
        return "page"
    return None


def should_emulate_browser_auto_attach(flt: Any, info: dict) -> bool:
    root = browser_auto_attach_root_type(flt)
    if root is None:
        return False
    return info.get("type") == root


# ---------------------------------------------------------------------------
# State objects
# ---------------------------------------------------------------------------


@dataclasses.dataclass
class SessionRecord:
    session_id: str
    target_id: str
    owner: Any
    kind: str  # manual | auto | page | child
    parent_session: str | None = None


def extract_detail(method: str, params: Any) -> str | None:
    """A short, non-sensitive detail for the request log (e.g. navigation URL)."""
    if isinstance(params, dict):
        url = params.get("url")
        if isinstance(url, str) and url:
            return url[:600]
    return None


@dataclasses.dataclass
class RequestCtx:
    id: int
    run_id: str
    source: str  # client | proxy
    client: Any
    client_id: int | None
    conn_kind: str | None
    method: str
    domain: str
    started_at: float
    session_id: str | None = None
    target_id: str | None = None
    target_type: str | None = None
    target_url: str | None = None
    target_title: str | None = None
    detail: str | None = None
    done: bool = False


@dataclasses.dataclass
class PendingRequest:
    kind: str  # client | internal | attach
    client: Any = None
    down_id: Any = None
    future: asyncio.Future | None = None
    job: "AttachJob | None" = None
    ctx: RequestCtx | None = None


@dataclasses.dataclass
class AttachJob:
    kind: str  # manual | auto | page
    target_id: str
    client: Any = None
    down_id: Any = None
    filter_snapshot: Any = None
    done_future: asyncio.Future | None = None
    session_id: str | None = None
    response: dict | None = None
    done: bool = False
    fallback_handle: asyncio.TimerHandle | None = None
    ctx: RequestCtx | None = None
    slot_held: bool = False


@dataclasses.dataclass
class BrowserClient:
    id: int
    ws: web.WebSocketResponse
    peer: str
    kind: str = "browser"
    connected: bool = True
    cleaned: bool = False
    discover: bool = False
    discover_filter: Any = None
    auto_attach: bool = False
    auto_wait: bool = False
    auto_filter: Any = None
    auto_sessions: set[str] = dataclasses.field(default_factory=set)
    auto_target_ids: dict[str, str | None] = dataclasses.field(default_factory=dict)
    root_sessions: set[str] = dataclasses.field(default_factory=set)
    all_sessions: set[str] = dataclasses.field(default_factory=set)
    connected_at: float = 0.0
    stats_closed: bool = False
    close_reason: str = "client closed"
    requests_total: int = 0
    errors_total: int = 0


@dataclasses.dataclass
class PageClient:
    id: int
    ws: web.WebSocketResponse | None
    peer: str
    target_id: str
    root_session: str
    kind: str = "page"
    connected: bool = True
    cleaned: bool = False
    root_sessions: set[str] = dataclasses.field(default_factory=set)
    all_sessions: set[str] = dataclasses.field(default_factory=set)
    connected_at: float = 0.0
    stats_closed: bool = False
    close_reason: str = "client closed"
    requests_total: int = 0
    errors_total: int = 0


class UpstreamError(Exception):
    pass


class UpstreamDisconnected(UpstreamError):
    pass


# ---------------------------------------------------------------------------
# Upstream connection: single WebSocket to Chrome
# ---------------------------------------------------------------------------


class Upstream:
    def __init__(self, proxy: "Proxy", http: ClientSession):
        self.proxy = proxy
        self.http = http
        self.ws: aiohttp.ClientWebSocketResponse | None = None
        self.connected = False
        self.ready = asyncio.Event()
        self.connected_at: float | None = None
        self.ready_at: float | None = None
        self.browser: dict | None = None
        self.targets: dict[str, dict] = {}
        self.sessions: dict[str, SessionRecord] = {}
        self.pending: dict[int, PendingRequest] = {}
        self.attach_by_session: dict[str, AttachJob] = {}
        self.attach_event_buffer: dict[str, dict] = {}
        self._recent_finalized: collections.deque[str] = collections.deque(maxlen=500)
        self._recent_finalized_set: set[str] = set()
        self.next_id = 0
        self.last_error: str | None = None
        self.stopped = False
        # Browser-level auto-attach emulation is throttled globally per upstream
        # connection so that a new client (or a large set of new targets) cannot
        # fire hundreds of Target.attachToTarget commands in one burst.
        concurrency = getattr(proxy.config, "auto_attach_concurrency", 4)
        try:
            concurrency = int(concurrency)
        except (TypeError, ValueError):
            concurrency = 4
        interval_ms = getattr(proxy.config, "auto_attach_interval_ms", 10.0)
        try:
            interval_ms = float(interval_ms)
        except (TypeError, ValueError):
            interval_ms = 10.0
        self._auto_sem = asyncio.Semaphore(max(1, concurrency))
        self._auto_interval = max(0.0, interval_ms) / 1000.0
        self._auto_next_start = 0.0
        # Serializes the actual send/pacing of emulated auto-attach requests.
        # Without it several tasks can wake from sleep in the same OS timer tick
        # and send a mini-burst, which is exactly what must be avoided.
        self._auto_send_lock = asyncio.Lock()

    # -- helpers ---------------------------------------------------------

    def _next_id(self) -> int:
        self.next_id += 1
        return self.next_id

    def _remember_finalized(self, session_id: str) -> None:
        if len(self._recent_finalized) >= self._recent_finalized.maxlen:
            old = self._recent_finalized.popleft()
            self._recent_finalized_set.discard(old)
        self._recent_finalized.append(session_id)
        self._recent_finalized_set.add(session_id)

    def stop(self) -> None:
        self.stopped = True

    async def resolve_url(self) -> str:
        cfg = self.proxy.config
        if cfg.upstream_ws:
            return cfg.upstream_ws
        if cfg.upstream_url:
            base = cfg.upstream_url.rstrip("/")
            async with self.http.get(base + "/json/version", timeout=ClientTimeout(total=5)) as resp:
                if resp.status != 200:
                    raise UpstreamError(f"GET {base}/json/version -> HTTP {resp.status}")
                data = await resp.json(content_type=None)
            url = data.get("webSocketDebuggerUrl")
            if not url:
                raise UpstreamError(f"{base}/json/version has no webSocketDebuggerUrl")
            return url
        user_data_dir = Path(cfg.user_data_dir) if cfg.user_data_dir else DEFAULT_USER_DATA_DIR
        port_file = user_data_dir / "DevToolsActivePort"
        try:
            lines = [line.strip() for line in port_file.read_text(encoding="utf-8", errors="replace").splitlines() if line.strip()]
        except OSError as exc:
            raise UpstreamError(f"cannot read {port_file}: {exc}") from exc
        if len(lines) < 2:
            raise UpstreamError(f"invalid DevToolsActivePort file: {port_file}")
        try:
            port = int(lines[0])
        except ValueError as exc:
            raise UpstreamError(f"invalid port in {port_file}: {lines[0]!r}") from exc
        ws_path = lines[1]
        if not ws_path.startswith("/"):
            ws_path = "/" + ws_path
        return f"ws://127.0.0.1:{port}{ws_path}"

    # -- lifecycle -------------------------------------------------------

    async def run(self) -> None:
        backoff = 2.0
        while not self.stopped:
            ws: aiohttp.ClientWebSocketResponse | None = None
            try:
                url = await self.resolve_url()
                log.info("connecting to Chrome upstream at %s (if Chrome asks to allow remote debugging, click Allow once)", url)
                ws = await self.http.ws_connect(url, max_msg_size=0, autoping=True)
                self.ws = ws
                self.connected = True
                self.connected_at = time.time()
                self.last_error = None
                backoff = 2.0
                init_task = asyncio.create_task(self._initialize(), name="upstream-init")
                try:
                    await self._reader_loop(ws)
                finally:
                    init_task.cancel()
                    with contextlib.suppress(asyncio.CancelledError, Exception):
                        await init_task
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # connection / handshake / read errors
                self.last_error = f"{type(exc).__name__}: {exc}"
                log.warning("upstream connection error: %s", self.last_error)
            finally:
                if ws is not None:
                    with contextlib.suppress(Exception):
                        await ws.close()
                if self.connected:
                    await self._handle_disconnected()
            if self.stopped:
                break
            log.info("retrying upstream connection in %.1fs", backoff)
            try:
                await asyncio.sleep(backoff)
            except asyncio.CancelledError:
                break
            backoff = min(backoff * 1.6, 30.0)

    async def _initialize(self) -> None:
        try:
            resp = await self.request("Target.setDiscoverTargets", {"discover": True, "filter": [{}]}, timeout=15)
            if "error" in resp:
                raise UpstreamError(f"Target.setDiscoverTargets failed: {resp['error']}")
            resp = await self.request("Target.getTargets", {}, timeout=15)
            if "error" in resp:
                raise UpstreamError(f"Target.getTargets failed: {resp['error']}")
            for info in resp.get("result", {}).get("targetInfos", []):
                tid = info.get("targetId")
                if tid:
                    self.targets[tid] = info
            resp = await self.request("Browser.getVersion", {}, timeout=15)
            if "error" in resp or "result" not in resp:
                raise UpstreamError(f"Browser.getVersion failed: {resp.get('error')}")
            self.browser = resp["result"]
            if self.stopped or not self.connected:
                return
            self.ready_at = time.time()
            self.ready.set()
            log.info(
                "upstream ready: %s; targets known: %d",
                (self.browser or {}).get("product", "Chrome"),
                len(self.targets),
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.last_error = f"initialization failed: {type(exc).__name__}: {exc}"
            log.warning("%s", self.last_error)
            if self.ws is not None:
                with contextlib.suppress(Exception):
                    await self.ws.close()

    async def _handle_disconnected(self) -> None:
        self.connected = False
        self.ready.clear()
        self.ws = None
        log.warning("upstream Chrome connection closed")
        pending = list(self.pending.values())
        self.pending.clear()
        for pend in pending:
            if pend.kind == "internal":
                self.proxy.finish_request(pend.ctx, status="cancelled", error_message="upstream Chrome connection closed")
                if pend.future is not None and not pend.future.done():
                    pend.future.set_exception(UpstreamDisconnected("upstream Chrome connection closed"))
            elif pend.kind == "client":
                self.proxy.finish_request(pend.ctx, status="cancelled", error_message="upstream Chrome connection closed")
            elif pend.kind == "attach" and pend.job is not None and not pend.job.done:
                job = pend.job
                self._release_attach_slot(job)
                job.done = True
                self.proxy.finish_request(job.ctx, status="cancelled", error_message="upstream Chrome connection closed")
                if job.fallback_handle:
                    job.fallback_handle.cancel()
                    job.fallback_handle = None
                if job.kind == "auto" and job.client is not None:
                    if job.client.auto_target_ids.get(job.target_id) is None:
                        job.client.auto_target_ids.pop(job.target_id, None)
                if job.done_future is not None and not job.done_future.done():
                    job.done_future.set_result({"ok": False, "error": {"code": -32000, "message": "upstream Chrome connection closed"}} if job.kind == "page" else None)
        self.sessions.clear()
        self.targets.clear()
        self.attach_by_session.clear()
        self.attach_event_buffer.clear()
        self._recent_finalized.clear()
        self._recent_finalized_set.clear()
        await self.proxy.handle_upstream_disconnected()

    # -- sending / requesting --------------------------------------------

    async def _send(self, msg: dict) -> None:
        if not self.connected or self.ws is None:
            raise UpstreamDisconnected("upstream Chrome is not connected")
        try:
            await self.ws.send_str(json.dumps(msg, separators=(",", ":"), ensure_ascii=False))
        except Exception as exc:
            raise UpstreamDisconnected(f"upstream send failed: {exc}") from exc

    async def request(
        self,
        method: str,
        params: dict | None = None,
        *,
        session_id: str | None = None,
        timeout: float = 15.0,
        detail: str | None = None,
    ) -> dict:
        if not self.connected or self.ws is None:
            raise UpstreamDisconnected("upstream Chrome is not connected")
        ctx = self.proxy.start_request(method, source="proxy", session_id=session_id, params=params, detail=detail)
        up_id = self._next_id()
        fut = asyncio.get_running_loop().create_future()
        self.pending[up_id] = PendingRequest(kind="internal", future=fut, ctx=ctx)
        msg: dict[str, Any] = {"id": up_id, "method": method, "params": params or {}}
        if session_id:
            msg["sessionId"] = session_id
        try:
            await self._send(msg)
        except Exception as exc:
            self.pending.pop(up_id, None)
            self.proxy.finish_request(ctx, status="error", error_code=-32000, error_message=str(exc))
            raise
        try:
            resp = await asyncio.wait_for(fut, timeout)
        except asyncio.TimeoutError:
            self.pending.pop(up_id, None)
            self.proxy.finish_request(ctx, status="error", error_code=-32000, error_message=f"timeout waiting for {method}")
            raise UpstreamError(f"timeout waiting for {method}") from None
        except UpstreamDisconnected:
            self.pending.pop(up_id, None)
            self.proxy.finish_request(ctx, status="cancelled", error_message="upstream Chrome connection closed")
            raise
        except asyncio.CancelledError:
            self.pending.pop(up_id, None)
            self.proxy.finish_request(ctx, status="cancelled", error_message="cancelled")
            raise
        self.proxy.finish_request_response(ctx, resp)
        return resp

    async def forward_client_command(self, client: Any, msg: dict, ctx: "RequestCtx | None" = None) -> None:
        if not self.connected or self.ws is None:
            raise UpstreamDisconnected("upstream Chrome is not connected")
        up_id = self._next_id()
        self.pending[up_id] = PendingRequest(kind="client", client=client, down_id=msg.get("id"), ctx=ctx)
        out = dict(msg)
        out["id"] = up_id
        if log.isEnabledFor(logging.DEBUG):
            sid = str(out.get("sessionId") or "-")
            log.debug("client #%s -> upstream id=%s session=%s %s", getattr(client, "id", "?"), up_id, sid[:8], out.get("method"))
        try:
            await self._send(out)
        except Exception:
            self.pending.pop(up_id, None)
            raise

    def detach_session_quietly(self, session_id: str) -> None:
        async def _detach() -> None:
            if not self.connected:
                return
            with contextlib.suppress(Exception):
                await self.request("Target.detachFromTarget", {"sessionId": session_id}, timeout=5, detail="detach session")

        self.proxy.spawn(_detach())

    # -- attach jobs -----------------------------------------------------

    def _release_attach_slot(self, job: AttachJob | None) -> None:
        if job is not None and job.slot_held:
            job.slot_held = False
            self._auto_sem.release()

    async def _send_attach_command(self, job: AttachJob, target_id: str) -> bool:
        if not self.connected or self.ws is None:
            await self._fail_attach_job(job, "upstream Chrome is not connected", {"code": -32000, "message": "upstream Chrome is not connected"})
            return False
        up_id = self._next_id()
        self.pending[up_id] = PendingRequest(kind="attach", job=job)
        msg = {"id": up_id, "method": "Target.attachToTarget", "params": {"targetId": target_id, "flatten": True}}
        try:
            await self._send(msg)
        except Exception as exc:
            self.pending.pop(up_id, None)
            await self._fail_attach_job(job, f"upstream send failed: {exc}", {"code": -32000, "message": f"upstream send failed: {exc}"})
            return False
        return True

    async def start_attach_job(
        self,
        *,
        kind: str,
        target_id: str,
        client: Any = None,
        down_id: Any = None,
        filter_snapshot: Any = None,
        done_future: asyncio.Future | None = None,
        ctx: RequestCtx | None = None,
    ) -> AttachJob | None:
        job = AttachJob(
            kind=kind,
            target_id=target_id,
            client=client,
            down_id=down_id,
            filter_snapshot=filter_snapshot,
            done_future=done_future,
            ctx=ctx,
        )
        if kind == "auto" and client is not None:
            client.auto_target_ids[target_id] = None

        if kind == "auto":
            # Throttle browser-level auto-attach: limit in-flight attach
            # requests and space them out, so joining a browser with hundreds
            # of targets never sends a burst of Target.attachToTarget.
            await self._auto_sem.acquire()
            job.slot_held = True
            async with self._auto_send_lock:
                loop = asyncio.get_running_loop()
                while True:
                    wait = self._auto_next_start - loop.time()
                    if wait <= 0:
                        break
                    try:
                        await asyncio.sleep(wait)
                    except asyncio.CancelledError:
                        self._release_attach_slot(job)
                        raise
                ti = self.targets.get(target_id)
                still_wanted = (
                    self.connected
                    and self.ws is not None
                    and client is not None
                    and getattr(client, "connected", False)
                    and client.auto_attach
                    and target_id in client.auto_target_ids
                    and client.auto_target_ids.get(target_id) is None
                    and ti is not None
                    and should_emulate_browser_auto_attach(client.auto_filter, ti)
                )
                if not still_wanted:
                    err = {"code": -32000, "message": "auto-attach cancelled before sending (target gone or client changed)"}
                    await self._fail_attach_job(job, err["message"], err)
                    return None
                job.ctx = self.proxy.start_request(
                    "Target.attachToTarget",
                    source="proxy",
                    params={"targetId": target_id},
                    detail="auto-attach",
                )
                ok = await self._send_attach_command(job, target_id)
                if ok:
                    self._auto_next_start = loop.time() + self._auto_interval
                return job if ok else None

        if job.ctx is None and kind == "page":
            job.ctx = self.proxy.start_request(
                "Target.attachToTarget",
                source="proxy",
                params={"targetId": target_id},
                detail="page websocket attach",
            )
        ok = await self._send_attach_command(job, target_id)
        return job if ok else None

    async def _fail_attach_job(self, job: AttachJob, message: str, error_obj: dict | None = None) -> None:
        self._release_attach_slot(job)
        if job.done:
            return
        job.done = True
        if job.fallback_handle:
            job.fallback_handle.cancel()
            job.fallback_handle = None
        if job.session_id:
            self.attach_by_session.pop(job.session_id, None)
            self.attach_event_buffer.pop(job.session_id, None)
        client = job.client
        err = error_obj or {"code": -32000, "message": message}
        self.proxy.finish_request(
            job.ctx,
            status="error",
            error_code=err.get("code"),
            error_message=str(err.get("message", message)),
        )
        if job.kind == "auto" and client is not None:
            if client.auto_target_ids.get(job.target_id) is None:
                client.auto_target_ids.pop(job.target_id, None)
        elif job.kind == "manual" and client is not None and getattr(client, "connected", False):
            await self.proxy.send_payload(client, {"id": job.down_id, "error": err})
        if job.done_future is not None and not job.done_future.done():
            if job.kind == "page":
                job.done_future.set_result({"ok": False, "error": err})
            else:
                job.done_future.set_result(None)

    async def _finish_attach_job(self, job: AttachJob) -> None:
        self._release_attach_slot(job)
        if job.done:
            return
        if job.fallback_handle:
            job.fallback_handle.cancel()
            job.fallback_handle = None
        sid = job.session_id
        if sid:
            self.attach_by_session.pop(sid, None)
        ev = self.attach_event_buffer.pop(sid, None) if sid else None
        resp = job.response or {}
        if "error" in resp or "result" not in resp:
            err = resp.get("error") or {"code": -32000, "message": "attachToTarget failed"}
            await self._fail_attach_job(job, err.get("message", "attachToTarget failed"), err)
            return
        if not sid:
            err = {"code": -32000, "message": "attachToTarget returned no sessionId"}
            await self._fail_attach_job(job, err["message"], err)
            return
        job.done = True
        self._remember_finalized(sid)
        if ev is None:
            log.debug("no attachedToTarget event for session %s; using cached target info", sid[:8])
        ti = (ev or {}).get("targetInfo") or self.targets.get(job.target_id) or {
            "targetId": job.target_id,
            "type": "unknown",
            "title": "",
            "url": "",
        }
        ti = dict(ti)
        ti.setdefault("attached", True)
        waiting = bool((ev or {}).get("waitingForDebugger", False))
        target_id = ti.get("targetId") or job.target_id
        client = job.client
        if job.ctx is not None:
            job.ctx.target_id = target_id
            job.ctx.target_type = ti.get("type")
            job.ctx.target_url = ti.get("url")
            job.ctx.target_title = ti.get("title")

        if job.kind == "auto":
            eligible = (
                client is not None
                and getattr(client, "connected", False)
                and client.auto_attach
                and client.auto_target_ids.get(target_id) is None
                and should_emulate_browser_auto_attach(client.auto_filter, ti)
            )
            if not eligible:
                if client is not None and client.auto_target_ids.get(target_id) is None:
                    client.auto_target_ids.pop(target_id, None)
                self.proxy.finish_request(job.ctx, status="ok")
                self.detach_session_quietly(sid)
                if job.done_future is not None and not job.done_future.done():
                    job.done_future.set_result(None)
                return
            rec = SessionRecord(sid, target_id, client, "auto")
            self.sessions[sid] = rec
            client.all_sessions.add(sid)
            client.root_sessions.add(sid)
            client.auto_sessions.add(sid)
            client.auto_target_ids[target_id] = sid
            self.proxy.finish_request(job.ctx, status="ok")
            await self.proxy.send_payload(
                client,
                {
                    "method": "Target.attachedToTarget",
                    "params": {"sessionId": sid, "targetInfo": ti, "waitingForDebugger": waiting},
                },
            )
            if job.done_future is not None and not job.done_future.done():
                job.done_future.set_result(None)
            return

        if job.kind == "manual":
            if client is None or not getattr(client, "connected", False):
                self.proxy.finish_request(job.ctx, status="cancelled", error_message="client disconnected")
                self.detach_session_quietly(sid)
                if job.done_future is not None and not job.done_future.done():
                    job.done_future.set_result(None)
                return
            rec = SessionRecord(sid, target_id, client, "manual")
            self.sessions[sid] = rec
            client.all_sessions.add(sid)
            client.root_sessions.add(sid)
            self.proxy.finish_request(job.ctx, status="ok")
            await self.proxy.send_payload(
                client,
                {
                    "method": "Target.attachedToTarget",
                    "params": {"sessionId": sid, "targetInfo": ti, "waitingForDebugger": waiting},
                },
            )
            await self.proxy.send_payload(client, {"id": job.down_id, "result": {"sessionId": sid}})
            if job.done_future is not None and not job.done_future.done():
                job.done_future.set_result({"ok": True, "session_id": sid, "target_info": ti})
            return

        # kind == "page": caller registers the session and owns the client.
        self.proxy.finish_request(job.ctx, status="ok")
        if job.done_future is not None and not job.done_future.done():
            job.done_future.set_result({"ok": True, "session_id": sid, "target_info": ti})

    async def _fallback_finish_attach(self, job: AttachJob) -> None:
        if not job.done:
            log.debug("timed out waiting for attachedToTarget event for %s; finalizing attach", job.target_id[:8])
            await self._finish_attach_job(job)

    async def attach_for_page(self, target_id: str) -> dict:
        fut = asyncio.get_running_loop().create_future()
        await self.start_attach_job(kind="page", target_id=target_id, done_future=fut)
        return await asyncio.wait_for(fut, 15)

    # -- receiving -------------------------------------------------------

    async def _reader_loop(self, ws: aiohttp.ClientWebSocketResponse) -> None:
        async for msg in ws:
            if msg.type == WSMsgType.TEXT:
                try:
                    data = json.loads(msg.data)
                except Exception:
                    log.debug("upstream sent invalid JSON")
                    continue
                if not isinstance(data, dict):
                    continue
                try:
                    await self._on_message(data)
                except Exception:
                    log.exception("error handling upstream message %s", data.get("method") or data.get("id"))
            elif msg.type == WSMsgType.BINARY:
                log.debug("upstream sent unexpected binary frame (%d bytes)", len(msg.data))
            elif msg.type == WSMsgType.ERROR:
                log.warning("upstream WebSocket error: %s", ws.exception())
                break
        log.debug("upstream reader loop finished (close code %s)", ws.close_code)

    async def _on_message(self, data: dict) -> None:
        if data.get("id") is not None:
            pend = self.pending.pop(data["id"], None)
            if pend is None:
                log.debug("upstream response for unknown id %s", data.get("id"))
                return
            if pend.kind == "internal":
                self.proxy.finish_request_response(pend.ctx, data)
                if pend.future is not None and not pend.future.done():
                    pend.future.set_result(data)
            elif pend.kind == "attach":
                log.debug("upstream attach response id=%s %s", data["id"], "ERROR" if "error" in data else "ok")
                await self._on_attach_response(pend.job, data)
            elif pend.kind == "client":
                client = pend.client
                self.proxy.finish_request_response(pend.ctx, data)
                if log.isEnabledFor(logging.DEBUG):
                    log.debug(
                        "upstream response id=%s -> client #%s down_id=%s %s",
                        data["id"],
                        getattr(client, "id", "?"),
                        pend.down_id,
                        "ERROR" if "error" in data else "ok",
                    )
                if client is None or not getattr(client, "connected", False):
                    return
                out = dict(data)
                out["id"] = pend.down_id
                if isinstance(client, PageClient) and out.get("sessionId") == client.root_session:
                    out.pop("sessionId", None)
                await self.proxy.send_payload(client, out)
            return

        if log.isEnabledFor(logging.DEBUG):
            sid = str(data.get("sessionId") or "-")
            log.debug("upstream event %s session=%s", data.get("method"), sid[:8])
        sid = data.get("sessionId")
        if sid:
            await self._on_session_event(data, sid)
        else:
            await self._on_browser_event(data)

    async def _on_attach_response(self, job: AttachJob, data: dict) -> None:
        job.response = data
        if "error" in data or "result" not in data:
            await self._finish_attach_job(job)
            return
        sid = (data.get("result") or {}).get("sessionId")
        if not sid:
            await self._finish_attach_job(job)
            return
        job.session_id = sid
        self.attach_by_session[sid] = job
        if sid in self.attach_event_buffer:
            await self._finish_attach_job(job)
        else:
            loop = asyncio.get_running_loop()
            job.fallback_handle = loop.call_later(
                0.75, lambda j=job: asyncio.create_task(self._fallback_finish_attach(j))
            )

    async def _on_session_event(self, data: dict, sid: str) -> None:
        rec = self.sessions.get(sid)
        if rec is None:
            log.debug("dropping event for unknown session %s: %s", sid[:8], data.get("method"))
            return
        owner = rec.owner
        method = data.get("method")
        params = data.get("params") or {}
        if method == "Target.attachedToTarget":
            child = params.get("sessionId")
            ti = params.get("targetInfo") or {}
            if child and owner is not None:
                child_target_id = ti.get("targetId", "")
                self.sessions[child] = SessionRecord(child, child_target_id, owner, "child", sid)
                owner.all_sessions.add(child)
        elif method == "Target.detachedFromTarget":
            child = params.get("sessionId")
            if child:
                self.remove_session(child)
        if isinstance(owner, PageClient) and sid == owner.root_session:
            out = {k: v for k, v in data.items() if k != "sessionId"}
        else:
            out = data
        await self.proxy.send_payload(owner, out)

    async def _on_browser_event(self, data: dict) -> None:
        method = data.get("method")
        params = data.get("params") or {}

        if method == "Target.attachedToTarget":
            sid = params.get("sessionId")
            if not sid:
                return
            if sid in self._recent_finalized_set:
                return
            self.attach_event_buffer[sid] = params
            job = self.attach_by_session.get(sid)
            if job is not None and job.response is not None and not job.done:
                await self._finish_attach_job(job)
            # Otherwise the matching attachToTarget response has not been
            # processed yet (Chrome sends the event before the response).
            return

        if method == "Target.detachedFromTarget":
            sid = params.get("sessionId")
            if not sid:
                return
            rec = self.sessions.get(sid)
            if rec is None:
                return
            owner = rec.owner
            target_id = params.get("targetId") or rec.target_id
            self.remove_session(sid)
            if isinstance(owner, PageClient) and sid == owner.root_session:
                owner.close_reason = "target detached"
                ws = owner.ws
                if ws is not None and not ws.closed:
                    with contextlib.suppress(Exception):
                        await ws.close(code=1001, message=b"target detached")
                return
            out = dict(data)
            out["params"] = {"sessionId": sid, "targetId": target_id}
            await self.proxy.send_payload(owner, out)
            return

        if method == "Target.targetCreated":
            ti = params.get("targetInfo") or {}
            tid = ti.get("targetId")
            if not tid:
                return
            self.targets[tid] = ti
            await self.proxy.broadcast_target_event(method, {"targetInfo": ti})
            await self.proxy.on_target_created(ti)
            return

        if method == "Target.targetInfoChanged":
            ti = params.get("targetInfo") or {}
            tid = ti.get("targetId")
            if not tid:
                return
            self.targets[tid] = ti
            await self.proxy.broadcast_target_event(method, {"targetInfo": ti})
            return

        if method == "Target.targetDestroyed":
            tid = params.get("targetId")
            if not tid:
                return
            old = self.targets.pop(tid, None)
            await self.proxy.broadcast_target_event(method, {"targetId": tid}, fallback_info=old)
            await self.proxy.on_target_destroyed(tid)
            return

        if method == "Target.targetCrashed":
            ti = params.get("targetInfo") or {}
            tid = ti.get("targetId")
            if tid:
                self.targets.setdefault(tid, ti)
            await self.proxy.broadcast_target_event(method, params, fallback_info=ti)
            return

        # Every other browser-level event is broadcast to browser-level clients.
        await self.proxy.broadcast_browser_event(data)

    # -- session bookkeeping ---------------------------------------------

    def remove_session(self, session_id: str) -> SessionRecord | None:
        rec = self.sessions.pop(session_id, None)
        if rec is None:
            return None
        owner = rec.owner
        if owner is not None:
            owner.all_sessions.discard(session_id)
            if rec.kind in ("manual", "auto", "page"):
                owner.root_sessions.discard(session_id)
            if rec.kind == "auto":
                owner.auto_sessions.discard(session_id)
                if getattr(owner, "auto_target_ids", {}).get(rec.target_id) == session_id:
                    owner.auto_target_ids.pop(rec.target_id, None)
        children = [cs for cs, child_rec in list(self.sessions.items()) if child_rec.parent_session == session_id]
        for child_sid in children:
            self.remove_session(child_sid)
        return rec


# ---------------------------------------------------------------------------
# Proxy: downstream clients, HTTP API, message routing
# ---------------------------------------------------------------------------


class Proxy:
    def __init__(self, config: argparse.Namespace):
        self.config = config
        self.run_id = uuid.uuid4().hex
        self.started_at = time.time()
        self.stop_event = asyncio.Event()
        self.http = ClientSession(timeout=ClientTimeout(total=None, sock_connect=10))
        self.upstream = Upstream(self, self.http)
        self.clients: dict[int, BrowserClient | PageClient] = {}
        self._next_client_id = 0
        self._bg_tasks: set[asyncio.Task] = set()
        self._shutting_down = False
        self.browser_ws_path = f"/devtools/browser/{uuid.uuid4()}"
        self.allowed_hosts = self._allowed_hosts()
        self._req_seq = 0
        self.inflight: dict[int, RequestCtx] = {}
        stats_db = getattr(config, "stats_db", None) or str(DEFAULT_STATS_DB)
        self.stats_db_path = str(stats_db)
        retention_days = int(getattr(config, "stats_retention_days", 14) or 0)
        try:
            self.stats: StatsStore | None = StatsStore(self.stats_db_path, self.run_id, retention_days=retention_days)
        except Exception:
            log.exception("cannot open statistics database %s; request statistics disabled", self.stats_db_path)
            self.stats = None

    def _allowed_hosts(self) -> set[str]:
        cfg = self.config
        hosts: set[str] = set()
        if cfg.host in ("0.0.0.0", "::", ""):
            hosts.update({"127.0.0.1", "localhost", "[::1]"})
        else:
            hosts.add(cfg.host)
            if cfg.host in ("127.0.0.1", "localhost"):
                hosts.update({"127.0.0.1", "localhost", "[::1]"})
        allowed: set[str] = set()
        for h in hosts:
            allowed.add(f"{h}:{cfg.port}".lower())
            if cfg.port == 80:
                allowed.add(h.lower())
        return allowed

    # -- infrastructure --------------------------------------------------

    def request_shutdown(self) -> None:
        self.stop_event.set()

    def spawn(self, coro) -> asyncio.Task:
        task = asyncio.create_task(coro)
        self._bg_tasks.add(task)

        def _done(t: asyncio.Task) -> None:
            self._bg_tasks.discard(t)
            if not t.cancelled():
                exc = t.exception()
                if exc is not None:
                    log.warning("background task failed: %r", exc)

        task.add_done_callback(_done)
        return task

    def _new_client_id(self) -> int:
        self._next_client_id += 1
        return self._next_client_id

    # -- request statistics ----------------------------------------------

    def start_request(
        self,
        method: str,
        *,
        source: str = "client",
        client: Any = None,
        session_id: str | None = None,
        params: Any = None,
        detail: str | None = None,
        target_id: str | None = None,
    ) -> RequestCtx:
        self._req_seq += 1
        now = time.time()
        if target_id is None and session_id:
            rec = self.upstream.sessions.get(session_id)
            if rec is not None:
                target_id = rec.target_id
        if target_id is None and client is not None and getattr(client, "kind", None) == "page":
            target_id = getattr(client, "target_id", None)
        if target_id is None and isinstance(params, dict):
            psid = params.get("sessionId")
            if isinstance(psid, str) and psid:
                rec = self.upstream.sessions.get(psid)
                if rec is not None:
                    target_id = rec.target_id
        if target_id is None and isinstance(params, dict) and method in (
            "Target.attachToTarget",
            "Target.activateTarget",
            "Target.closeTarget",
            "Target.getDevToolsTarget",
        ):
            tid = params.get("targetId")
            if isinstance(tid, str) and tid:
                target_id = tid
        info = self.upstream.targets.get(target_id) if target_id else None
        if detail is None:
            detail = extract_detail(method, params)
        domain = method.split(".", 1)[0] if method else ""
        ctx = RequestCtx(
            id=self._req_seq,
            run_id=self.run_id,
            source=source,
            client=client,
            client_id=getattr(client, "id", None),
            conn_kind=getattr(client, "kind", None),
            method=method,
            domain=domain,
            started_at=now,
            session_id=session_id,
            target_id=target_id or (info or {}).get("targetId"),
            target_type=(info or {}).get("type"),
            target_url=(info or {}).get("url"),
            target_title=(info or {}).get("title"),
            detail=detail,
        )
        self.inflight[ctx.id] = ctx
        return ctx

    def finish_request(
        self,
        ctx: RequestCtx | None,
        *,
        status: str | None = None,
        error: Any = None,
        error_code: Any = None,
        error_message: str | None = None,
    ) -> None:
        if ctx is None or ctx.done:
            return
        ctx.done = True
        self.inflight.pop(ctx.id, None)
        duration_ms = max(0.0, (time.time() - ctx.started_at) * 1000.0)
        if error is not None:
            status = "error"
            if isinstance(error, dict):
                if error_code is None:
                    error_code = error.get("code")
                if error_message is None:
                    error_message = str(error.get("message", ""))
            elif error_message is None:
                error_message = str(error)
        status = status or "ok"
        if error_message:
            error_message = str(error_message)[:800]
        if error_code is not None:
            try:
                error_code = int(error_code)
            except (TypeError, ValueError):
                error_code = None
        if ctx.source == "client" and ctx.client is not None:
            ctx.client.requests_total += 1
            if status != "ok":
                ctx.client.errors_total += 1
        if self.stats is None:
            return
        try:
            self.stats.record_request(
                {
                    "run_id": ctx.run_id,
                    "client_id": ctx.client_id,
                    "conn_kind": ctx.conn_kind,
                    "source": ctx.source,
                    "method": ctx.method,
                    "domain": ctx.domain,
                    "session_id": ctx.session_id,
                    "target_id": ctx.target_id,
                    "target_type": ctx.target_type,
                    "target_url": ctx.target_url,
                    "target_title": ctx.target_title,
                    "detail": ctx.detail,
                    "started_at": ctx.started_at,
                    "duration_ms": round(duration_ms, 2),
                    "status": status,
                    "error_code": error_code,
                    "error_message": error_message,
                }
            )
        except Exception:
            log.exception("failed to enqueue request statistics")

    def finish_request_response(self, ctx: RequestCtx | None, response: Any) -> None:
        if ctx is None or ctx.done:
            return
        if isinstance(response, dict) and response.get("error") is not None:
            self.finish_request(ctx, error=response["error"])
        else:
            self.finish_request(ctx, status="ok")

    async def send_payload(self, client: Any, payload: dict) -> bool:
        if not getattr(client, "connected", False):
            return False
        ws = getattr(client, "ws", None)
        if ws is None or ws.closed:
            return False
        try:
            await ws.send_str(json.dumps(payload, separators=(",", ":"), ensure_ascii=False))
            return True
        except Exception as exc:
            log.debug("send to client #%s failed: %s", getattr(client, "id", "?"), exc)
            return False

    async def send_result(self, client: Any, request_id: Any, result: dict | None = None) -> None:
        await self.send_payload(client, {"id": request_id, "result": result or {}})

    async def send_error(self, client: Any, request_id: Any, code: int, message: str) -> None:
        await self.send_payload(client, {"id": request_id, "error": {"code": code, "message": message}})

    async def send_event(self, client: Any, method: str, params: dict | None = None) -> None:
        await self.send_payload(client, {"method": method, "params": params or {}})

    def _validate_http(self, request: web.Request) -> bool:
        host = (request.headers.get("Host") or "").lower()
        if host not in self.allowed_hosts:
            return False
        origin = request.headers.get("Origin")
        if origin:
            normalized = origin.rstrip("/").lower()
            if normalized not in (f"http://{host}", f"https://{host}"):
                return False
        return True

    @staticmethod
    def _forbidden() -> web.Response:
        return web.Response(status=403, text="forbidden: invalid Host/Origin for local cdp-proxy")

    async def _wait_ready(self, timeout: float) -> bool:
        if self.upstream.ready.is_set():
            return True
        if timeout <= 0:
            return False
        try:
            await asyncio.wait_for(self.upstream.ready.wait(), timeout)
            return True
        except asyncio.TimeoutError:
            return False

    # -- target events ---------------------------------------------------

    async def broadcast_target_event(self, method: str, params: dict, fallback_info: dict | None = None) -> None:
        for client in list(self.clients.values()):
            if getattr(client, "kind", None) != "browser" or not client.connected or not client.discover:
                continue
            if method == "Target.targetDestroyed":
                info = fallback_info
                if info is not None and not target_filter_matches(
                    client.discover_filter, info, default=None, exclude_browser=False
                ):
                    continue
            else:
                info = params.get("targetInfo") or params
                if not target_filter_matches(client.discover_filter, info, default=None, exclude_browser=False):
                    continue
            await self.send_payload(client, {"method": method, "params": params})

    async def broadcast_browser_event(self, data: dict) -> None:
        for client in list(self.clients.values()):
            if getattr(client, "kind", None) == "browser" and client.connected:
                await self.send_payload(client, data)

    async def on_target_created(self, ti: dict) -> None:
        if ti.get("type") == "browser":
            return
        tid = ti.get("targetId")
        if not tid:
            return
        for client in list(self.clients.values()):
            if getattr(client, "kind", None) != "browser" or not client.connected or not client.auto_attach:
                continue
            if tid in client.auto_target_ids:
                continue
            if not should_emulate_browser_auto_attach(client.auto_filter, ti):
                continue
            self.spawn(
                self.upstream.start_attach_job(
                    kind="auto", target_id=tid, client=client, filter_snapshot=client.auto_filter
                )
            )

    async def on_target_destroyed(self, tid: str) -> None:
        for client in list(self.clients.values()):
            if getattr(client, "kind", None) == "browser":
                client.auto_target_ids.pop(tid, None)
        self.spawn(self._cleanup_sessions_for_target_later(tid))

    async def _cleanup_sessions_for_target_later(self, tid: str) -> None:
        await asyncio.sleep(0.5)
        for sid, rec in list(self.upstream.sessions.items()):
            if rec.target_id == tid:
                await self._synthesize_detach(sid, rec)

    async def _synthesize_detach(self, sid: str, rec: SessionRecord) -> None:
        owner = rec.owner
        parent = rec.parent_session
        target_id = rec.target_id
        self.upstream.remove_session(sid)
        if owner is None or not getattr(owner, "connected", False):
            return
        if isinstance(owner, PageClient) and sid == owner.root_session:
            owner.close_reason = "target closed"
            ws = owner.ws
            if ws is not None and not ws.closed:
                with contextlib.suppress(Exception):
                    await ws.close(code=1001, message=b"target closed")
            return
        params = {"sessionId": sid, "targetId": target_id}
        payload: dict[str, Any] = {"method": "Target.detachedFromTarget", "params": params}
        if parent and parent in owner.all_sessions:
            payload["sessionId"] = parent
            if isinstance(owner, PageClient) and parent == owner.root_session:
                payload.pop("sessionId", None)
        await self.send_payload(owner, payload)

    # -- client cleanup --------------------------------------------------

    async def cleanup_client(self, client: BrowserClient | PageClient) -> None:
        if client.cleaned:
            return
        client.cleaned = True
        client.connected = False
        self.clients.pop(client.id, None)
        # Cancel statistics for requests from this client that are still in flight.
        for up_id, pend in list(self.upstream.pending.items()):
            if pend.kind == "client" and pend.client is client:
                self.upstream.pending.pop(up_id, None)
                self.finish_request(pend.ctx, status="cancelled", error_message="client disconnected")
            elif pend.kind == "attach" and pend.job is not None and pend.job.client is client:
                self.finish_request(pend.job.ctx, status="cancelled", error_message="client disconnected")
        owned = [(sid, rec) for sid, rec in list(self.upstream.sessions.items()) if rec.owner is client]
        roots = [sid for sid, rec in owned if rec.kind in ("manual", "auto", "page")]
        for sid, _rec in owned:
            self.upstream.remove_session(sid)
        client.root_sessions.clear()
        client.all_sessions.clear()
        if isinstance(client, BrowserClient):
            client.auto_sessions.clear()
            client.auto_target_ids.clear()
        for sid in roots:
            self.upstream.detach_session_quietly(sid)
        if self.stats is not None and not client.stats_closed:
            client.stats_closed = True
            try:
                self.stats.record_connection_close(client.id, time.time(), client.close_reason)
            except Exception:
                log.exception("failed to record connection close")

    async def handle_upstream_disconnected(self) -> None:
        for client in list(self.clients.values()):
            client.connected = False
            client.close_reason = "upstream disconnected"
            ws = getattr(client, "ws", None)
            if ws is not None and not ws.closed:
                with contextlib.suppress(Exception):
                    await ws.close(code=1011, message=b"upstream Chrome connection closed")

    # -- browser-level WebSocket clients ---------------------------------

    async def handle_browser_ws(self, request: web.Request) -> web.StreamResponse:
        if not self._validate_http(request):
            return self._forbidden()
        if not self.upstream.ready.is_set():
            return web.Response(status=503, text="upstream Chrome is not ready")
        ws = web.WebSocketResponse(max_msg_size=0)
        await ws.prepare(request)
        client = BrowserClient(id=self._new_client_id(), ws=ws, peer=request.remote or "", connected_at=time.time())
        self.clients[client.id] = client
        if self.stats is not None:
            with contextlib.suppress(Exception):
                self.stats.record_connection_open(client.id, "browser", client.peer, None, client.connected_at)
        log.info("browser client #%d connected (%s)", client.id, client.peer)
        try:
            async for msg in ws:
                if msg.type == WSMsgType.TEXT:
                    await self.on_browser_message(client, msg.data)
                elif msg.type == WSMsgType.BINARY:
                    log.debug("browser client #%d sent binary frame; ignored", client.id)
                elif msg.type == WSMsgType.ERROR:
                    log.debug("browser client #%d ws error: %s", client.id, ws.exception())
                    break
        finally:
            await self.cleanup_client(client)
            log.info("browser client #%d disconnected", client.id)
        return ws

    async def on_browser_message(self, client: BrowserClient, raw: str) -> None:
        try:
            msg = json.loads(raw)
        except Exception:
            log.debug("browser client #%d sent invalid JSON", client.id)
            return
        if not isinstance(msg, dict):
            return
        method = msg.get("method")
        msg_id = msg.get("id")
        if not method or msg_id is None:
            return

        sid = msg.get("sessionId")
        params = msg.get("params") or {}
        if sid:
            rec = self.upstream.sessions.get(sid)
            if rec is None or rec.owner is not client:
                ctx = self.start_request(method, client=client, session_id=sid, params=params)
                self.finish_request(ctx, error={"code": -32000, "message": f"Session with given id not found: {sid}"})
                await self.send_error(client, msg_id, -32000, f"Session with given id not found: {sid}")
                return
            await self._forward_browser_command(client, msg)
            return

        if method == "Target.setDiscoverTargets":
            await self._virt_set_discover(client, msg)
        elif method == "Target.setAutoAttach":
            await self._virt_set_auto_attach(client, msg)
        elif method == "Target.attachToTarget":
            await self._virt_attach_to_target(client, msg)
        elif method in BLOCKED_BROWSER_METHODS:
            message = f"Blocked by cdp-proxy: shared browser cannot be closed or crashed by a client ({method})"
            ctx = self.start_request(method, client=client, params=params)
            self.finish_request(ctx, error={"code": -32000, "message": message})
            await self.send_error(client, msg_id, -32000, message)
        elif method == "Target.autoAttachRelated":
            message = "Target.autoAttachRelated is not supported by cdp-proxy; use Target.setAutoAttach"
            ctx = self.start_request(method, client=client, params=params)
            self.finish_request(ctx, error={"code": -32601, "message": message})
            await self.send_error(client, msg_id, -32601, message)
        else:
            await self._forward_browser_command(client, msg)

    async def _forward_browser_command(self, client: BrowserClient, msg: dict) -> None:
        method = msg.get("method", "")
        params = msg.get("params") or {}
        ctx = self.start_request(method, client=client, session_id=msg.get("sessionId"), params=params)
        if not self.upstream.connected:
            error = {"code": -32000, "message": "upstream Chrome is not connected"}
            self.finish_request(ctx, error=error)
            await self.send_error(client, msg.get("id"), -32000, error["message"])
            return
        try:
            await self.upstream.forward_client_command(client, msg, ctx)
        except Exception as exc:
            log.debug("forward from client #%d failed: %s", client.id, exc)
            message = f"upstream send failed: {exc}"
            self.finish_request(ctx, error={"code": -32000, "message": message})
            await self.send_error(client, msg.get("id"), -32000, message)

    async def _virt_set_discover(self, client: BrowserClient, msg: dict) -> None:
        method = "Target.setDiscoverTargets"
        params = msg.get("params") or {}
        ctx = self.start_request(method, client=client, params=params)
        discover = bool(params.get("discover"))
        if discover:
            flt = params.get("filter")
            client.discover = True
            client.discover_filter = flt if isinstance(flt, list) else None
            for ti in list(self.upstream.targets.values()):
                if target_filter_matches(client.discover_filter, ti, default=None, exclude_browser=False):
                    await self.send_event(client, "Target.targetCreated", {"targetInfo": ti})
        else:
            client.discover = False
            client.discover_filter = None
        self.finish_request(ctx, status="ok")
        await self.send_result(client, msg.get("id"), {})

    async def _stop_client_auto_sessions(self, client: BrowserClient, *, notify: bool) -> None:
        old = list(client.auto_sessions)
        client.auto_target_ids.clear()
        for sid in old:
            rec = self.upstream.sessions.get(sid)
            if rec is None:
                continue
            target_id = rec.target_id
            self.upstream.remove_session(sid)
            if notify and client.connected:
                await self.send_event(client, "Target.detachedFromTarget", {"sessionId": sid, "targetId": target_id})
            self.upstream.detach_session_quietly(sid)

    async def _virt_set_auto_attach(self, client: BrowserClient, msg: dict) -> None:
        method = "Target.setAutoAttach"
        params = msg.get("params") or {}
        ctx = self.start_request(method, client=client, params=params)
        msg_id = msg.get("id")
        if params.get("flatten") is not True:
            message = "cdp-proxy supports only flatten: true for Target.setAutoAttach"
            self.finish_request(ctx, error={"code": -32602, "message": message})
            await self.send_error(client, msg_id, -32602, message)
            return
        auto = bool(params.get("autoAttach"))
        if not auto:
            client.auto_attach = False
            client.auto_wait = False
            client.auto_filter = None
            await self._stop_client_auto_sessions(client, notify=True)
            self.finish_request(ctx, status="ok")
            await self.send_result(client, msg_id, {})
            return
        flt = params.get("filter") if isinstance(params.get("filter"), list) else None
        wait = bool(params.get("waitForDebuggerOnStart"))
        if client.auto_attach and client.auto_filter == flt and client.auto_wait == wait:
            self.finish_request(ctx, status="ok")
            await self.send_result(client, msg_id, {})
            return
        if client.auto_attach:
            await self._stop_client_auto_sessions(client, notify=True)
        client.auto_attach = True
        client.auto_wait = wait
        client.auto_filter = flt
        jobs: list[asyncio.Future] = []
        loop = asyncio.get_running_loop()
        for ti in list(self.upstream.targets.values()):
            tid = ti.get("targetId")
            if not tid or tid in client.auto_target_ids:
                continue
            if not should_emulate_browser_auto_attach(flt, ti):
                continue
            done = loop.create_future()
            jobs.append(done)
            await self.upstream.start_attach_job(
                kind="auto", target_id=tid, client=client, filter_snapshot=flt, done_future=done
            )
        if jobs:
            # Throttled attach jobs may legitimately take a while for browsers
            # with hundreds of tabs; wait proportionally with a safety margin.
            wait_timeout = max(15.0, min(60.0, len(jobs) * self.upstream._auto_interval * 2.0 + 15.0))
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(asyncio.gather(*jobs, return_exceptions=True), timeout=wait_timeout)
        self.finish_request(ctx, status="ok")
        await self.send_result(client, msg_id, {})

    async def _virt_attach_to_target(self, client: BrowserClient, msg: dict) -> None:
        method = "Target.attachToTarget"
        params = msg.get("params") or {}
        msg_id = msg.get("id")
        ctx = self.start_request(method, client=client, params=params)
        if params.get("flatten") is not True:
            message = "cdp-proxy supports only flatten: true for Target.attachToTarget"
            self.finish_request(ctx, error={"code": -32602, "message": message})
            await self.send_error(client, msg_id, -32602, message)
            return
        target_id = params.get("targetId")
        if not isinstance(target_id, str) or not target_id:
            message = "targetId is required"
            self.finish_request(ctx, error={"code": -32602, "message": message})
            await self.send_error(client, msg_id, -32602, message)
            return
        await self.upstream.start_attach_job(kind="manual", target_id=target_id, client=client, down_id=msg_id, ctx=ctx)

    # -- page-level WebSocket clients ------------------------------------

    async def handle_page_ws(self, request: web.Request) -> web.StreamResponse:
        if not self._validate_http(request):
            return self._forbidden()
        if not self.upstream.ready.is_set():
            return web.Response(status=503, text="upstream Chrome is not ready")
        target_id = request.match_info.get("target_id", "")
        if not target_id:
            return web.Response(status=400, text="target id is required")
        result = await self.upstream.attach_for_page(target_id)
        if not result.get("ok"):
            err = result.get("error") or {}
            msg = str(err.get("message", "cannot attach to target"))
            status = 404 if ("No target" in msg or "not found" in msg.lower()) else 502
            return web.Response(status=status, text=f"cannot attach to target {target_id}: {msg}")
        sid = result["session_id"]
        client = PageClient(
            id=self._new_client_id(),
            ws=None,
            peer=request.remote or "",
            target_id=target_id,
            root_session=sid,
        )
        rec = SessionRecord(sid, target_id, client, "page")
        self.upstream.sessions[sid] = rec
        client.root_sessions.add(sid)
        client.all_sessions.add(sid)
        ws = web.WebSocketResponse(max_msg_size=0)
        try:
            await ws.prepare(request)
        except Exception:
            self.upstream.remove_session(sid)
            self.upstream.detach_session_quietly(sid)
            raise
        client.ws = ws
        client.connected_at = time.time()
        self.clients[client.id] = client
        if self.stats is not None:
            with contextlib.suppress(Exception):
                self.stats.record_connection_open(client.id, "page", client.peer, target_id, client.connected_at)
        log.info("page client #%d connected (%s) -> target %s", client.id, client.peer, target_id[:8])
        try:
            async for msg in ws:
                if msg.type == WSMsgType.TEXT:
                    await self.on_page_message(client, msg.data)
                elif msg.type == WSMsgType.ERROR:
                    log.debug("page client #%d ws error: %s", client.id, ws.exception())
                    break
        finally:
            await self.cleanup_client(client)
            log.info("page client #%d disconnected", client.id)
        return ws

    async def on_page_message(self, client: PageClient, raw: str) -> None:
        try:
            data = json.loads(raw)
        except Exception:
            return
        if not isinstance(data, dict) or data.get("id") is None:
            return
        if not self.upstream.connected or self.upstream.ws is None:
            await self.send_error(client, data.get("id"), -32000, "upstream Chrome is not connected")
            return
        up_id = self.upstream._next_id()
        out = dict(data)
        out["id"] = up_id
        sid = data.get("sessionId")
        if not sid or sid not in client.all_sessions:
            sid = client.root_session
        out["sessionId"] = sid
        ctx = self.start_request(data.get("method", ""), client=client, session_id=sid, params=data.get("params") or {})
        self.upstream.pending[up_id] = PendingRequest(kind="client", client=client, down_id=data.get("id"), ctx=ctx)
        if log.isEnabledFor(logging.DEBUG):
            log.debug("page client #%s -> upstream id=%s session=%s %s", client.id, up_id, sid[:8], out.get("method"))
        try:
            await self.upstream._send(out)
        except Exception as exc:
            self.upstream.pending.pop(up_id, None)
            message = f"upstream send failed: {exc}"
            self.finish_request(ctx, error={"code": -32000, "message": message})
            await self.send_error(client, data.get("id"), -32000, message)

    # -- HTTP API --------------------------------------------------------

    def _revision(self) -> str:
        bv = self.upstream.browser or {}
        return str(bv.get("revision", "")).lstrip("@")

    def version_payload(self, host: str) -> dict:
        bv = self.upstream.browser or {}
        rev = self._revision()
        return {
            "Browser": bv.get("product", "Chrome"),
            "Protocol-Version": bv.get("protocolVersion", "1.3"),
            "User-Agent": bv.get("userAgent", ""),
            "V8-Version": bv.get("jsVersion", ""),
            "WebKit-Version": f"537.36 (@{rev})" if rev else "537.36",
            "webSocketDebuggerUrl": f"ws://{host}{self.browser_ws_path}",
        }

    def target_descriptor(self, info: dict, host: str) -> dict:
        tid = info.get("targetId", "")
        rev = self._revision()
        frontend = ""
        if rev:
            frontend = f"https://chrome-devtools-frontend.appspot.com/serve_rev/@{rev}/inspector.html?ws={host}/devtools/page/{tid}"
        return {
            "description": info.get("description", ""),
            "devtoolsFrontendUrl": frontend,
            "id": tid,
            "title": info.get("title", ""),
            "type": info.get("type", ""),
            "url": info.get("url", ""),
            "webSocketDebuggerUrl": f"ws://{host}/devtools/page/{tid}",
        }

    def _listed_targets(self) -> list[dict]:
        return [
            ti
            for ti in list(self.upstream.targets.values())
            if ti.get("targetId") and ti.get("type") not in ("browser", "tab")
        ]

    def _upstream_not_ready_response(self) -> web.Response:
        reason = self.upstream.last_error or "waiting for Chrome remote debugging connection"
        return web.json_response({"error": f"upstream Chrome is not ready: {reason}"}, status=503)

    async def handle_json_version(self, request: web.Request) -> web.StreamResponse:
        if not self._validate_http(request):
            return self._forbidden()
        if not await self._wait_ready(self.config.http_wait):
            return self._upstream_not_ready_response()
        return web.json_response(self.version_payload(request.host), headers={"Cache-Control": "no-cache"})

    async def handle_json_list(self, request: web.Request) -> web.StreamResponse:
        if not self._validate_http(request):
            return self._forbidden()
        if not await self._wait_ready(min(self.config.http_wait, 10.0)):
            return self._upstream_not_ready_response()
        host = request.host
        return web.json_response(
            [self.target_descriptor(ti, host) for ti in self._listed_targets()],
            headers={"Cache-Control": "no-cache"},
        )

    async def handle_json_protocol(self, request: web.Request) -> web.StreamResponse:
        if not self._validate_http(request):
            return self._forbidden()
        return web.Response(status=404, text="/json/protocol is not provided by cdp-proxy")

    async def handle_json_new(self, request: web.Request) -> web.StreamResponse:
        if not self._validate_http(request):
            return self._forbidden()
        if request.method != "PUT":
            return web.Response(
                status=405,
                text="Using unsafe HTTP verb GET to invoke /json/new. This action supports only PUT verb.",
            )
        if not self.upstream.ready.is_set():
            return self._upstream_not_ready_response()
        url = request.query.get("url")
        target_url = url if url is not None else "about:blank"
        try:
            resp = await self.upstream.request("Target.createTarget", {"url": target_url}, timeout=15)
        except UpstreamError as exc:
            return web.json_response({"error": str(exc)}, status=503)
        if "error" in resp or "result" not in resp:
            return web.json_response({"error": resp.get("error", "createTarget failed")}, status=500)
        target_id = resp["result"].get("targetId")
        ti = None
        if target_id:
            for _ in range(60):
                ti = self.upstream.targets.get(target_id)
                if ti is not None:
                    break
                await asyncio.sleep(0.02)
        if ti is None and target_id:
            with contextlib.suppress(Exception):
                r2 = await self.upstream.request("Target.getTargets", {}, timeout=5)
                for cand in r2.get("result", {}).get("targetInfos", []):
                    if cand.get("targetId") == target_id:
                        ti = cand
                        break
        if ti is None:
            ti = {"targetId": target_id or "", "type": "page", "title": "", "url": target_url}
        return web.json_response(self.target_descriptor(ti, request.host))

    async def handle_json_activate(self, request: web.Request) -> web.StreamResponse:
        if not self._validate_http(request):
            return self._forbidden()
        if not self.upstream.ready.is_set():
            return self._upstream_not_ready_response()
        target_id = request.match_info.get("target_id", "")
        try:
            resp = await self.upstream.request("Target.activateTarget", {"targetId": target_id}, timeout=10)
        except UpstreamError as exc:
            return web.Response(status=503, text=str(exc))
        if "error" in resp:
            return web.Response(status=404, text=f"No such target id: {target_id}")
        return web.Response(text="Target activated")

    async def handle_json_close(self, request: web.Request) -> web.StreamResponse:
        if not self._validate_http(request):
            return self._forbidden()
        if not self.upstream.ready.is_set():
            return self._upstream_not_ready_response()
        target_id = request.match_info.get("target_id", "")
        try:
            resp = await self.upstream.request("Target.closeTarget", {"targetId": target_id}, timeout=10)
        except UpstreamError as exc:
            return web.Response(status=503, text=str(exc))
        if "error" in resp:
            return web.Response(status=404, text=f"No such target id: {target_id}")
        return web.Response(text="Target is closing")

    async def handle_root(self, request: web.Request) -> web.StreamResponse:
        if not self._validate_http(request):
            return self._forbidden()
        return web.json_response(
            {
                "name": "cdp-proxy",
                "version": VERSION,
                "status": "/proxy/status",
                "dashboard": "/dashboard",
                "version_endpoint": "/json/version",
                "targets_endpoint": "/json/list",
                "websocket_browser": self.browser_ws_path,
            }
        )

    async def handle_status(self, request: web.Request) -> web.StreamResponse:
        if not self._validate_http(request):
            return self._forbidden()
        up = self.upstream
        return web.json_response(
            {
                "name": "cdp-proxy",
                "version": VERSION,
                "pid": os.getpid(),
                "run_id": self.run_id,
                "listen": f"http://{self.config.host}:{self.config.port}",
                "uptime_sec": round(time.time() - self.started_at, 1),
                "upstream": {
                    "connected": up.connected,
                    "ready": up.ready.is_set(),
                    "connected_at": up.connected_at,
                    "ready_at": up.ready_at,
                    "last_error": up.last_error,
                    "browser": (up.browser or {}).get("product"),
                    "targets": len(up.targets),
                    "sessions": len(up.sessions),
                    "pending": len(up.pending),
                },
                "clients": [
                    {
                        "id": c.id,
                        "kind": c.kind,
                        "peer": c.peer,
                        "connected_at": c.connected_at,
                        "sessions": len(c.all_sessions),
                        "root_sessions": len(c.root_sessions),
                        "target_id": getattr(c, "target_id", None),
                        "requests": c.requests_total,
                        "errors": c.errors_total,
                    }
                    for c in list(self.clients.values())
                ],
                "stats": {
                    "enabled": self.stats is not None,
                    "db": self.stats_db_path,
                    "inflight": len(self.inflight),
                },
                "targets": [
                    {
                        "id": ti.get("targetId"),
                        "type": ti.get("type"),
                        "title": ti.get("title"),
                        "url": ti.get("url"),
                    }
                    for ti in self._listed_targets()
                ],
                "log_file": str(self.config.log_file) if getattr(self.config, "log_file", None) else None,
            }
        )

    # -- dashboard -------------------------------------------------------

    def _live_snapshot(self, recent_connections: list[dict] | None = None) -> dict:
        up = self.upstream
        now = time.time()
        session_counts: dict[int, collections.Counter] = {c.id: collections.Counter() for c in self.clients.values()}
        sessions_by_type: collections.Counter = collections.Counter()
        for rec in list(up.sessions.values()):
            info = up.targets.get(rec.target_id) or {}
            ttype = info.get("type") or ("page" if isinstance(rec.owner, PageClient) else "unknown")
            sessions_by_type[ttype] += 1
            if rec.owner is not None and rec.owner.id in session_counts:
                session_counts[rec.owner.id][ttype] += 1
        clients: list[dict] = []
        for c in list(self.clients.values()):
            target_info = up.targets.get(getattr(c, "target_id", None) or "") or {}
            pending_count = sum(1 for ctx in self.inflight.values() if ctx.client is c)
            clients.append(
                {
                    "id": c.id,
                    "kind": c.kind,
                    "peer": c.peer,
                    "connected_at": c.connected_at,
                    "uptime_sec": round(max(0.0, now - c.connected_at), 1) if c.connected_at else None,
                    "target_id": getattr(c, "target_id", None),
                    "target_title": target_info.get("title"),
                    "target_url": target_info.get("url"),
                    "sessions": len(c.all_sessions),
                    "root_sessions": len(c.root_sessions),
                    "sessions_by_type": dict(session_counts.get(c.id, {})),
                    "requests": c.requests_total,
                    "errors": c.errors_total,
                    "pending": pending_count,
                    "discover": getattr(c, "discover", None),
                    "auto_attach": getattr(c, "auto_attach", None),
                    "auto_wait": getattr(c, "auto_wait", None),
                }
            )
        clients.sort(key=lambda item: item["id"])
        inflight = []
        for ctx in sorted(self.inflight.values(), key=lambda x: x.started_at):
            inflight.append(
                {
                    "id": ctx.id,
                    "source": ctx.source,
                    "client_id": ctx.client_id,
                    "client_kind": ctx.conn_kind,
                    "method": ctx.method,
                    "domain": ctx.domain,
                    "session_id": ctx.session_id,
                    "target_id": ctx.target_id,
                    "target_type": ctx.target_type,
                    "target_url": ctx.target_url,
                    "target_title": ctx.target_title,
                    "detail": ctx.detail,
                    "started_at": ctx.started_at,
                    "elapsed_ms": round(max(0.0, (now - ctx.started_at) * 1000.0), 1),
                }
            )
        target_types: collections.Counter = collections.Counter()
        for ti in list(up.targets.values()):
            target_types[ti.get("type") or "unknown"] += 1
        return {
            "proxy": {
                "name": "cdp-proxy",
                "version": VERSION,
                "pid": os.getpid(),
                "run_id": self.run_id,
                "started_at": self.started_at,
                "uptime_sec": round(max(0.0, now - self.started_at), 1),
                "listen": f"http://{self.config.host}:{self.config.port}",
                "log_file": str(self.config.log_file) if getattr(self.config, "log_file", None) else None,
                "stats_db": self.stats_db_path,
                "stats_enabled": self.stats is not None,
                "stats_retention_days": int(getattr(self.config, "stats_retention_days", 14) or 0),
            },
            "upstream": {
                "connected": up.connected,
                "ready": up.ready.is_set(),
                "connected_at": up.connected_at,
                "ready_at": up.ready_at,
                "last_error": up.last_error,
                "browser": (up.browser or {}).get("product"),
                "product": up.browser,
                "targets": len(up.targets),
                "sessions": len(up.sessions),
                "pending": len(up.pending),
                "sessions_by_type": dict(sessions_by_type),
                "targets_by_type": dict(target_types),
            },
            "clients": clients,
            "clients_total": len(clients),
            "inflight": inflight[:300],
            "inflight_total": len(self.inflight),
            "recent_connections": recent_connections if recent_connections is not None else [],
            "generated_at": now,
        }

    async def handle_dashboard(self, request: web.Request) -> web.StreamResponse:
        if not self._validate_http(request):
            return self._forbidden()
        try:
            html = DASHBOARD_HTML.read_text(encoding="utf-8")
        except OSError as exc:
            return web.Response(status=500, text=f"dashboard.html not found: {exc}")
        return web.Response(text=html, content_type="text/html", charset="utf-8", headers={"Cache-Control": "no-store"})

    async def handle_dashboard_live(self, request: web.Request) -> web.StreamResponse:
        if not self._validate_http(request):
            return self._forbidden()
        recent: list[dict] = []
        if self.stats is not None:
            try:
                recent = await asyncio.to_thread(self.stats.get_recent_connections, 30)
            except Exception:
                log.exception("dashboard: failed to read recent connections")
        return web.json_response(self._live_snapshot(recent), headers={"Cache-Control": "no-store"})

    async def handle_dashboard_stats(self, request: web.Request) -> web.StreamResponse:
        if not self._validate_http(request):
            return self._forbidden()
        if self.stats is None:
            return web.json_response(
                {
                    "error": "statistics database is not available",
                    "source": "client",
                    "window": "all",
                    "totals": {"total": 0, "ok": 0, "errors": 0, "cancelled": 0, "total_ms": 0.0, "avg_ms": 0.0},
                    "by_source": {},
                    "methods": [],
                    "recent": [],
                    "timeline": [],
                    "methods_available": [],
                    "connections": [],
                },
                status=503,
            )
        q = request.query
        source = q.get("source", "client")
        window = q.get("window", "all")
        method = q.get("method") or None
        status = q.get("status") or None
        client_id_raw = q.get("client_id")
        client_id: int | None = None
        if client_id_raw:
            with contextlib.suppress(ValueError):
                client_id = int(client_id_raw)
        limit = 100
        with contextlib.suppress(ValueError):
            limit = int(q.get("limit", "100"))
        try:
            snapshot = await asyncio.to_thread(
                self.stats.stats_snapshot,
                source=source,
                window=window,
                method=method,
                status=status,
                client_id=client_id,
                limit=limit,
            )
        except Exception as exc:
            log.exception("dashboard: stats query failed")
            return web.json_response({"error": str(exc)}, status=500)
        return web.json_response(snapshot, headers={"Cache-Control": "no-store"})

    async def handle_healthz(self, request: web.Request) -> web.StreamResponse:
        if not self._validate_http(request):
            return self._forbidden()
        if self.upstream.ready.is_set():
            return web.Response(text="ok")
        return web.Response(status=503, text=f"upstream not ready: {self.upstream.last_error or 'connecting'}")

    async def handle_shutdown(self, request: web.Request) -> web.StreamResponse:
        if not self._validate_http(request):
            return self._forbidden()
        self.request_shutdown()
        return web.json_response({"ok": True, "message": "shutting down"})

    def build_app(self) -> web.Application:
        app = web.Application()
        r = app.router
        r.add_get("/", self.handle_root)
        r.add_get("/json/version", self.handle_json_version)
        r.add_get("/json/list", self.handle_json_list)
        r.add_get("/json", self.handle_json_list)
        r.add_get("/json/protocol", self.handle_json_protocol)
        r.add_put("/json/new", self.handle_json_new)
        r.add_get("/json/new", self.handle_json_new)
        r.add_get("/json/activate/{target_id}", self.handle_json_activate)
        r.add_get("/json/close/{target_id}", self.handle_json_close)
        r.add_get("/proxy/status", self.handle_status)
        r.add_post("/proxy/shutdown", self.handle_shutdown)
        r.add_get("/dashboard", self.handle_dashboard)
        r.add_get("/dashboard/api/live", self.handle_dashboard_live)
        r.add_get("/dashboard/api/stats", self.handle_dashboard_stats)
        r.add_get("/healthz", self.handle_healthz)
        r.add_get("/devtools/browser", self.handle_browser_ws)
        r.add_get("/devtools/browser/{tail:.*}", self.handle_browser_ws)
        r.add_get("/devtools/page/{target_id}", self.handle_page_ws)
        return app

    # -- shutdown --------------------------------------------------------

    async def shutdown(self) -> None:
        if self._shutting_down:
            return
        self._shutting_down = True
        self.upstream.stop()
        clients = list(self.clients.values())
        for client in clients:
            client.close_reason = "proxy shutdown"
            client.connected = False
            ws = getattr(client, "ws", None)
            if ws is not None and not ws.closed:
                with contextlib.suppress(Exception):
                    await ws.close(code=1001, message=b"proxy shutting down")
        for client in clients:
            with contextlib.suppress(Exception):
                await self.cleanup_client(client)
        tasks = list(self._bg_tasks)
        for task in tasks:
            task.cancel()
        if tasks:
            with contextlib.suppress(Exception):
                await asyncio.gather(*tasks, return_exceptions=True)
        ws = self.upstream.ws
        if ws is not None and not ws.closed:
            with contextlib.suppress(Exception):
                await ws.close()
        with contextlib.suppress(Exception):
            await self.http.close()

    def close_stats(self) -> None:
        if self.stats is not None:
            with contextlib.suppress(Exception):
                self.stats.close()
            self.stats = None


# ---------------------------------------------------------------------------
# CLI / process entry point
# ---------------------------------------------------------------------------


def setup_logging(level_name: str, log_file: str | None) -> None:
    level = getattr(logging, level_name.upper(), logging.INFO)
    root = logging.getLogger()
    root.handlers.clear()
    root.setLevel(level)
    fmt = logging.Formatter("%(asctime)s %(levelname)s %(message)s")
    if sys.stderr is not None:
        handler = logging.StreamHandler(sys.stderr)
        handler.setFormatter(fmt)
        root.addHandler(handler)
    if log_file:
        path = Path(log_file)
        path.parent.mkdir(parents=True, exist_ok=True)
        handler = logging.handlers.RotatingFileHandler(
            path, maxBytes=5 * 1024 * 1024, backupCount=3, encoding="utf-8"
        )
        handler.setFormatter(fmt)
        root.addHandler(handler)
    if not root.handlers:
        root.addHandler(logging.NullHandler())


def describe_upstream_source(args: argparse.Namespace) -> str:
    if args.upstream_ws:
        return args.upstream_ws
    if args.upstream_url:
        return args.upstream_url
    user_data_dir = Path(args.user_data_dir) if args.user_data_dir else DEFAULT_USER_DATA_DIR
    return f"DevToolsActivePort in {user_data_dir}"


async def amain(args: argparse.Namespace) -> None:
    setup_logging(args.log_level, args.log_file)
    proxy = Proxy(args)
    app = proxy.build_app()
    runner = web.AppRunner(app, access_log=None)
    await runner.setup()
    # Windows SO_REUSEADDR allows multiple processes to bind the same port at once,
    # which would start several proxies / upstream connections. Bind exclusively there.
    site = web.TCPSite(runner, args.host, args.port, reuse_address=(os.name != "nt"))
    await site.start()
    upstream_task = asyncio.create_task(proxy.upstream.run(), name="upstream")
    log.info("cdp-proxy %s listening on http://%s:%d (upstream: %s)", VERSION, args.host, args.port, describe_upstream_source(args))

    loop = asyncio.get_running_loop()

    def _stop() -> None:
        proxy.request_shutdown()

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, _stop)
        except (NotImplementedError, RuntimeError):
            try:
                signal.signal(sig, lambda *_a: loop.call_soon_threadsafe(_stop))
            except Exception:
                pass

    try:
        await proxy.stop_event.wait()
    finally:
        log.info("shutting down cdp-proxy")
        await proxy.shutdown()
        upstream_task.cancel()
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await upstream_task
        await runner.cleanup()
        proxy.close_stats()
    log.info("cdp-proxy stopped")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="cdp_proxy.py", description="Local Chrome DevTools Protocol multiplexing proxy")
    sub = parser.add_subparsers(dest="command")

    serve = sub.add_parser("serve", help="run the proxy")
    serve.add_argument("--host", default=DEFAULT_HOST, help="listen host (default: 127.0.0.1)")
    serve.add_argument("--port", type=int, default=DEFAULT_PORT, help="listen port (default: 9223)")
    serve.add_argument("--upstream-ws", default=None, help="fixed upstream CDP WebSocket URL")
    serve.add_argument("--upstream-url", default=None, help="upstream Chrome HTTP devtools URL, e.g. http://127.0.0.1:9333 (uses /json/version)")
    serve.add_argument("--user-data-dir", default=None, help="Chrome user data dir containing DevToolsActivePort (default: %%LOCALAPPDATA%%\\Google\\Chrome\\User Data)")
    serve.add_argument("--log-file", default=None, help="write logs to this file (rotating, 5 MB x 3)")
    serve.add_argument("--log-level", default="INFO", choices=["DEBUG", "INFO", "WARNING", "ERROR"], help="log level")
    serve.add_argument("--http-wait", type=float, default=20.0, help="seconds /json/version waits for upstream readiness")
    serve.add_argument("--stats-db", default=None, help="SQLite statistics DB path (default: %%LOCALAPPDATA%%\\CdpProxy\\stats.db)")
    serve.add_argument("--stats-retention-days", type=int, default=14, help="days to keep raw request rows; aggregates are kept forever (0 = keep raw forever)")
    serve.add_argument("--auto-attach-concurrency", type=int, default=4, help="max in-flight emulated browser auto-attach requests to Chrome (default: 4)")
    serve.add_argument("--auto-attach-interval-ms", type=float, default=10.0, help="minimum interval between emulated auto-attach Target.attachToTarget requests, ms (default: 10)")

    status = sub.add_parser("status", help="show status of a running proxy")
    status.add_argument("--host", default=DEFAULT_HOST)
    status.add_argument("--port", type=int, default=DEFAULT_PORT)

    stop = sub.add_parser("stop", help="ask a running proxy to shut down")
    stop.add_argument("--host", default=DEFAULT_HOST)
    stop.add_argument("--port", type=int, default=DEFAULT_PORT)

    return parser


def _http_json(url: str, *, method: str = "GET", timeout: float = 5.0) -> tuple[int, str]:
    data = b"" if method == "POST" else None
    headers = {"Accept": "application/json"}
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, resp.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode("utf-8", errors="replace")


def main(argv: list[str] | None = None) -> int:
    raw_argv = list(sys.argv[1:] if argv is None else argv)
    if not raw_argv or raw_argv[0] not in ("serve", "status", "stop"):
        raw_argv = ["serve"] + raw_argv
    parser = build_parser()
    args = parser.parse_args(raw_argv)

    if args.command == "status":
        url = f"http://{args.host}:{args.port}/proxy/status"
        try:
            _status, body = _http_json(url)
        except Exception as exc:
            print(f"cdp-proxy is not reachable at {args.host}:{args.port}: {exc}", file=sys.stderr)
            return 1
        try:
            print(json.dumps(json.loads(body), indent=2, ensure_ascii=False))
        except Exception:
            print(body)
        return 0

    if args.command == "stop":
        url = f"http://{args.host}:{args.port}/proxy/shutdown"
        try:
            _status, body = _http_json(url, method="POST")
        except Exception as exc:
            print(f"cdp-proxy is not reachable at {args.host}:{args.port}: {exc}", file=sys.stderr)
            return 1
        print(body)
        return 0

    try:
        asyncio.run(amain(args))
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
