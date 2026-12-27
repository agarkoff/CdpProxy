#!/usr/bin/env python3
"""Ensure the local cdp-proxy process is running; start it detached if needed.

Standard library only, so mcp_launcher.py can import it cheaply.
"""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 9223
DEFAULT_LOCALAPPDATA = os.environ.get("LOCALAPPDATA") or str(Path.home())
DEFAULT_LOG_FILE = Path(DEFAULT_LOCALAPPDATA) / "CdpProxy" / "proxy.log"
SCRIPT_DIR = Path(__file__).resolve().parent
PROXY_SCRIPT = SCRIPT_DIR / "cdp_proxy.py"


def get_status(host: str = DEFAULT_HOST, port: int = DEFAULT_PORT, timeout: float = 1.5) -> dict | None:
    url = f"http://{host}:{port}/proxy/status"
    try:
        with urllib.request.urlopen(url, timeout=timeout) as resp:
            if resp.status == 200:
                data = json.loads(resp.read().decode("utf-8", errors="replace"))
                if isinstance(data, dict) and data.get("name") == "cdp-proxy":
                    return data
    except Exception:
        return None
    return None


def _open_lock_file(lock_path: Path):
    try:
        f = open(lock_path, "a+b")
    except OSError:
        return None
    with contextlib.suppress(Exception):
        f.seek(0, os.SEEK_END)
        if f.tell() == 0:
            f.write(b"\0")
            f.flush()
    return f


def _try_lock_file(f) -> bool:
    try:
        f.seek(0)
        if os.name == "nt":
            import msvcrt

            msvcrt.locking(f.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl

            fcntl.flock(f.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        return True
    except OSError:
        return False


def _unlock_file(f) -> None:
    with contextlib.suppress(Exception):
        f.seek(0)
        if os.name == "nt":
            import msvcrt

            msvcrt.locking(f.fileno(), msvcrt.LK_UNLCK, 1)
        else:
            import fcntl

            fcntl.flock(f.fileno(), fcntl.LOCK_UN)
    with contextlib.suppress(Exception):
        f.close()


def _wait_for_status(host: str, port: int, timeout: float) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if get_status(host, port) is not None:
            return True
        time.sleep(0.15)
    return get_status(host, port) is not None


def ensure_running(
    host: str = DEFAULT_HOST,
    port: int = DEFAULT_PORT,
    log_file: str | os.PathLike | None = None,
    user_data_dir: str | os.PathLike | None = None,
    startup_timeout: float = 8.0,
    verbose: bool = False,
    upstream_url: str | None = None,
    upstream_ws: str | None = None,
) -> bool:
    if get_status(host, port) is not None:
        return True

    log_path = Path(log_file) if log_file else DEFAULT_LOG_FILE
    try:
        log_path.parent.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        print(f"cdp-proxy: cannot create log directory {log_path.parent}: {exc}", file=sys.stderr)
        return False

    # Several launchers can start at the same time (for example, when OpenCode
    # reloads its MCP config with several sessions open). Serialize startup with
    # a cross-process lock so only one of them spawns the proxy.
    lock_f = _open_lock_file(log_path.parent / f"ensure-{port}.lock")
    locked = False
    try:
        if lock_f is not None:
            lock_deadline = time.time() + startup_timeout
            while not _try_lock_file(lock_f):
                if get_status(host, port) is not None:
                    return True
                if time.time() >= lock_deadline:
                    break
                time.sleep(0.1)
            else:
                locked = True
            if not locked:
                # Another launcher is starting the proxy; wait for it instead of spawning a duplicate.
                if _wait_for_status(host, port, startup_timeout):
                    return True
                print(
                    f"cdp-proxy: timed out waiting for another launcher to start the proxy on http://{host}:{port}; see log {log_path}",
                    file=sys.stderr,
                )
                return False

        # Re-check after acquiring the lock: the proxy might have been started while we waited.
        if get_status(host, port) is not None:
            return True

        py = Path(sys.executable)
        pythonw = py.with_name("pythonw.exe")
        exe = pythonw if pythonw.exists() else py
        cmd = [
            str(exe),
            str(PROXY_SCRIPT),
            "serve",
            "--host",
            host,
            "--port",
            str(port),
            "--log-file",
            str(log_path),
        ]
        if user_data_dir:
            cmd += ["--user-data-dir", str(user_data_dir)]
        if upstream_ws:
            cmd += ["--upstream-ws", upstream_ws]
        if upstream_url:
            cmd += ["--upstream-url", upstream_url]

        kwargs: dict = {
            "stdin": subprocess.DEVNULL,
            "stdout": subprocess.DEVNULL,
            "stderr": subprocess.DEVNULL,
            "close_fds": True,
            "cwd": str(SCRIPT_DIR),
        }
        if os.name == "nt":
            flags = 0
            flags |= getattr(subprocess, "DETACHED_PROCESS", 0)
            flags |= getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)
            kwargs["creationflags"] = flags
        else:
            kwargs["start_new_session"] = True

        try:
            proc = subprocess.Popen(cmd, **kwargs)
        except Exception as exc:
            print(f"cdp-proxy: failed to start {cmd[0]}: {exc}", file=sys.stderr)
            return False

        deadline = time.time() + startup_timeout
        while time.time() < deadline:
            time.sleep(0.15)
            status = get_status(host, port)
            if status is not None:
                if verbose:
                    print(f"cdp-proxy started (pid {status.get('pid')}) on http://{host}:{port}")
                return True
            if proc.poll() is not None:
                status = get_status(host, port)
                if status is not None:
                    return True
                break

        print(
            f"cdp-proxy: did not become ready on http://{host}:{port}; see log {log_path}",
            file=sys.stderr,
        )
        return False
    finally:
        if lock_f is not None:
            if locked:
                _unlock_file(lock_f)
            else:
                with contextlib.suppress(Exception):
                    lock_f.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Ensure local cdp-proxy is running")
    parser.add_argument("--host", default=DEFAULT_HOST)
    parser.add_argument("--port", type=int, default=DEFAULT_PORT)
    parser.add_argument("--log-file", default=str(DEFAULT_LOG_FILE))
    parser.add_argument("--user-data-dir", default=None)
    parser.add_argument("--upstream-url", default=None, help="upstream Chrome HTTP devtools URL (for tests/custom setups)")
    parser.add_argument("--upstream-ws", default=None, help="fixed upstream CDP WebSocket URL (for tests/custom setups)")
    parser.add_argument("--startup-timeout", type=float, default=8.0)
    parser.add_argument("--print-status", action="store_true", help="print /proxy/status JSON on success")
    args = parser.parse_args(argv)

    ok = ensure_running(
        host=args.host,
        port=args.port,
        log_file=args.log_file,
        user_data_dir=args.user_data_dir,
        startup_timeout=args.startup_timeout,
        verbose=True,
        upstream_url=args.upstream_url,
        upstream_ws=args.upstream_ws,
    )
    if not ok:
        return 1
    if args.print_status:
        status = get_status(args.host, args.port)
        print(json.dumps(status, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
