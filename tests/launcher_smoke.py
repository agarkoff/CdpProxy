#!/usr/bin/env python3
"""Smoke test for mcp_launcher.py: starts chrome-devtools-mcp through the launcher."""

from __future__ import annotations

import asyncio
import os
import sys
import tempfile
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
PROJECT_DIR = HERE.parent
sys.path.insert(0, str(HERE))

from mcp_harness import McpProcess, result_text  # noqa: E402
from mcp_smoke import call_ok, find_page_id  # noqa: E402


async def main() -> int:
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 9224
    log_file = Path(tempfile.gettempdir()) / "cdp-proxy-launcher-test.log"
    args = [
        sys.executable,
        str(PROJECT_DIR / "mcp_launcher.py"),
        "--port",
        str(port),
        "--log-file",
        str(log_file),
        "--",
        "--no-usage-statistics",
        "--no-performance-crux",
        "--screenshot-format",
        "jpeg",
        "--screenshot-quality",
        "80",
    ]
    mcp = McpProcess(args, stderr_label="launcher")
    await mcp.start()
    title = f"LauncherSmoke_{os.getpid()}_{int(time.time()) % 100000}"
    try:
        init = await mcp.initialize()
        print("PASS: launcher started MCP via proxy; server =", (init.get("result") or {}).get("serverInfo", {}).get("name"))
        await mcp.list_tools()
        res = await call_ok(mcp, "new_page", {"url": f"data:text/html,<title>{title}</title><h1>launcher ok</h1>"})
        pid = find_page_id(result_text(res), title)
        res = await call_ok(mcp, "evaluate_script", {"pageId": pid, "function": "() => document.title"})
        assert title in result_text(res), result_text(res)
        print("PASS: new_page + evaluate_script through launcher")
        await call_ok(mcp, "close_page", {"pageId": pid})
        print("PASS: close_page through launcher")
        return 0
    except Exception as exc:
        print("FAIL:", type(exc).__name__, exc)
        for line in mcp.stderr_lines[-25:]:
            print("STDERR:", line)
        return 1
    finally:
        await mcp.close()


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
