#!/usr/bin/env python3
"""Small asyncio MCP stdio client used to smoke-test chrome-devtools-mcp via cdp-proxy."""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import sys
from pathlib import Path
from typing import Any


class McpError(Exception):
    pass


class McpProcess:
    def __init__(self, args: list[str], *, env: dict | None = None, stderr_label: str = "mcp"):
        self.args = args
        self.env = env
        self.stderr_label = stderr_label
        self.proc: asyncio.subprocess.Process | None = None
        self._pending: dict[int, asyncio.Future] = {}
        self._next_id = 0
        self._reader_task: asyncio.Task | None = None
        self._stderr_task: asyncio.Task | None = None
        self.stderr_lines: list[str] = []
        self.notifications: list[dict] = []

    async def start(self) -> None:
        self.proc = await asyncio.create_subprocess_exec(
            *self.args,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env=self.env,
        )
        self._reader_task = asyncio.create_task(self._read_stdout())
        self._stderr_task = asyncio.create_task(self._read_stderr())

    async def _read_stdout(self) -> None:
        assert self.proc is not None and self.proc.stdout is not None
        while True:
            line = await self.proc.stdout.readline()
            if not line:
                break
            text = line.decode("utf-8", errors="replace").strip()
            if not text:
                continue
            try:
                msg = json.loads(text)
            except Exception:
                self.stderr_lines.append(f"[non-json stdout] {text[:300]}")
                continue
            if "id" in msg and msg["id"] in self._pending:
                fut = self._pending.pop(msg["id"])
                if not fut.done():
                    fut.set_result(msg)
            else:
                self.notifications.append(msg)
        for fut in self._pending.values():
            if not fut.done():
                fut.set_exception(McpError("MCP process exited before response"))
        self._pending.clear()

    async def _read_stderr(self) -> None:
        assert self.proc is not None and self.proc.stderr is not None
        while True:
            line = await self.proc.stderr.readline()
            if not line:
                break
            self.stderr_lines.append(line.decode("utf-8", errors="replace").rstrip())

    async def send(self, method: str, params: dict | None = None) -> dict:
        assert self.proc is not None and self.proc.stdin is not None
        self._next_id += 1
        msg_id = self._next_id
        fut = asyncio.get_running_loop().create_future()
        self._pending[msg_id] = fut
        payload = {"jsonrpc": "2.0", "id": msg_id, "method": method}
        if params is not None:
            payload["params"] = params
        self.proc.stdin.write((json.dumps(payload) + "\n").encode("utf-8"))
        await self.proc.stdin.drain()
        return await fut

    async def notify(self, method: str, params: dict | None = None) -> None:
        assert self.proc is not None and self.proc.stdin is not None
        payload = {"jsonrpc": "2.0", "method": method}
        if params is not None:
            payload["params"] = params
        self.proc.stdin.write((json.dumps(payload) + "\n").encode("utf-8"))
        await self.proc.stdin.drain()

    async def initialize(self, timeout: float = 90.0) -> dict:
        resp = await asyncio.wait_for(
            self.send(
                "initialize",
                {
                    "protocolVersion": "2025-06-18",
                    "capabilities": {},
                    "clientInfo": {"name": "cdp-proxy-smoke", "version": "0.1"},
                },
            ),
            timeout,
        )
        if "error" in resp:
            raise McpError(f"initialize error: {resp['error']}\nstderr:\n" + "\n".join(self.stderr_lines[-30:]))
        await self.notify("notifications/initialized", {})
        return resp

    async def list_tools(self, timeout: float = 30.0) -> list[dict]:
        resp = await asyncio.wait_for(self.send("tools/list", {}), timeout)
        if "error" in resp:
            raise McpError(f"tools/list error: {resp['error']}")
        return resp.get("result", {}).get("tools", [])

    async def call_tool(self, name: str, arguments: dict | None = None, timeout: float = 90.0) -> dict:
        resp = await asyncio.wait_for(self.send("tools/call", {"name": name, "arguments": arguments or {}}), timeout)
        if "error" in resp:
            raise McpError(f"tools/call {name} error: {resp['error']}")
        result = resp.get("result", {})
        return result

    @staticmethod
    def result_text(result: dict) -> str:
        parts = []
        for item in result.get("content", []) or []:
            if item.get("type") == "text":
                parts.append(item.get("text", ""))
        return "\n".join(parts)

    async def close(self) -> None:
        if self.proc is None:
            return
        if self.proc.stdin is not None:
            with contextlib.suppress(Exception):
                self.proc.stdin.close()
        try:
            await asyncio.wait_for(self.proc.wait(), 5)
        except asyncio.TimeoutError:
            self.proc.terminate()
            try:
                await asyncio.wait_for(self.proc.wait(), 5)
            except asyncio.TimeoutError:
                self.proc.kill()
                await self.proc.wait()
        for task in (self._reader_task, self._stderr_task):
            if task is not None:
                task.cancel()
                with contextlib.suppress(Exception):
                    await task


def result_text(result: dict) -> str:
    return McpProcess.result_text(result)


def find_chrome_devtools_mcp_args() -> list[str]:
    node = os.environ.get("NODE_EXE") or "node"
    js = os.environ.get("CHROME_DEVTOOLS_MCP_JS")
    if not js:
        appdata = os.environ.get("APPDATA")
        if appdata:
            cand = Path(appdata) / "npm" / "node_modules" / "chrome-devtools-mcp" / "out" / "Default" / "gen" / "src" / "bin" / "chrome-devtools-mcp.js"
            if cand.exists():
                js = str(cand)
    if not js:
        raise SystemExit("chrome-devtools-mcp not found; set CHROME_DEVTOOLS_MCP_JS")
    return [node, js]


def mcp_args(browser_url: str, extra: list[str] | None = None) -> list[str]:
    args = find_chrome_devtools_mcp_args() + [
        "--browserUrl",
        browser_url,
        "--no-usage-statistics",
        "--no-performance-crux",
        "--screenshot-format",
        "jpeg",
        "--screenshot-quality",
        "80",
    ]
    if extra:
        args += extra
    return args


async def main() -> int:
    url = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:9224"
    mcp = McpProcess(mcp_args(url))
    await mcp.start()
    try:
        init = await mcp.initialize()
        print("server:", init.get("result", {}).get("serverInfo"))
        tools = await mcp.list_tools()
        print(f"tools ({len(tools)}):")
        for t in tools:
            print(" -", t.get("name"))
        res = await mcp.call_tool("list_pages", {})
        print("list_pages:", res.get("isError"), McpProcess.result_text(res)[:500])
        res = await mcp.call_tool("new_page", {"url": "data:text/html,<title>Probe</title><h1>Hello proxy</h1>"})
        print("new_page:", res.get("isError"), McpProcess.result_text(res)[:600])
        res = await mcp.call_tool("take_snapshot", {})
        print("take_snapshot:", res.get("isError"), McpProcess.result_text(res)[:600])
    finally:
        await mcp.close()
        if mcp.stderr_lines:
            print("--- stderr tail ---")
            for line in mcp.stderr_lines[-20:]:
                print(line)
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
