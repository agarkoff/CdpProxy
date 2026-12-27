#!/usr/bin/env python3
"""MCP launcher: ensure cdp-proxy is running, then run chrome-devtools-mcp
connected to the proxy instead of directly to Chrome.

Usage seen by OpenCode MCP config:
    python mcp_launcher.py --port 9223 --log-file ... -- \
        --no-usage-statistics --no-performance-crux \
        --screenshot-format jpeg --screenshot-quality 80

Everything after `--` is passed to chrome-devtools-mcp; --browserUrl is added
automatically and points at the local proxy.
"""

from __future__ import annotations

import argparse
import os
import shutil
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from ensure_proxy import DEFAULT_HOST, DEFAULT_LOG_FILE, DEFAULT_PORT, ensure_running  # noqa: E402


def find_chrome_devtools_mcp() -> tuple[str | None, str | None]:
    """Return (node_path, entry_path). node_path None means run entry directly/via cmd."""
    node = shutil.which("node") or shutil.which("node.exe")
    override = os.environ.get("CHROME_DEVTOOLS_MCP_JS")
    if override:
        return (node, override)

    shim = shutil.which("chrome-devtools-mcp.cmd") or shutil.which("chrome-devtools-mcp")
    candidates: list[Path] = []
    if shim:
        candidates.append(Path(shim).resolve().parent)
    if os.name == "nt":
        appdata = os.environ.get("APPDATA")
        if appdata:
            candidates.append(Path(appdata) / "npm")
    else:
        prefix = os.environ.get("npm_config_prefix")
        if prefix:
            candidates.append(Path(prefix) / "lib" / "node_modules" / ".bin")

    for base in candidates:
        js = base / "node_modules" / "chrome-devtools-mcp" / "out" / "Default" / "gen" / "src" / "bin" / "chrome-devtools-mcp.js"
        if js.exists() and node:
            return (node, str(js))
    if shim:
        return (None, shim)
    return (None, None)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run chrome-devtools-mcp through the local cdp-proxy")
    parser.add_argument("--host", default=DEFAULT_HOST)
    parser.add_argument("--port", type=int, default=DEFAULT_PORT)
    parser.add_argument("--log-file", default=str(DEFAULT_LOG_FILE))
    parser.add_argument("--user-data-dir", default=None, help="Chrome user data dir for proxy upstream autodetect")
    parser.add_argument("passthrough", nargs=argparse.REMAINDER, help="arguments passed to chrome-devtools-mcp (after --)")
    args = parser.parse_args(argv)

    passthrough = list(args.passthrough)
    if passthrough and passthrough[0] == "--":
        passthrough = passthrough[1:]

    if not ensure_running(
        host=args.host,
        port=args.port,
        log_file=args.log_file,
        user_data_dir=args.user_data_dir,
        verbose=False,
    ):
        return 1

    node, entry = find_chrome_devtools_mcp()
    if not entry:
        print(
            "mcp_launcher: chrome-devtools-mcp not found in PATH; install it with: npm i -g chrome-devtools-mcp",
            file=sys.stderr,
        )
        return 1

    proxy_url = f"http://{args.host}:{args.port}"
    mcp_args = ["--browserUrl", proxy_url, *passthrough]

    if node:
        cmd = [node, entry, *mcp_args]
    elif entry.lower().endswith((".cmd", ".bat")):
        cmd = [os.environ.get("COMSPEC", "cmd.exe"), "/c", entry, *mcp_args]
    else:
        cmd = [entry, *mcp_args]

    if os.name != "nt":
        os.execvp(cmd[0], cmd)
        return 1  # unreachable

    proc = subprocess.Popen(cmd, stdin=sys.stdin, stdout=sys.stdout, stderr=sys.stderr)
    try:
        return proc.wait()
    except KeyboardInterrupt:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except Exception:
            proc.kill()
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
