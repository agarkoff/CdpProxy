#!/usr/bin/env python3
"""End-to-end smoke test: two concurrent chrome-devtools-mcp clients via cdp-proxy."""

from __future__ import annotations

import asyncio
import os
import re
import sys
import time

from mcp_harness import McpError, McpProcess, mcp_args, result_text

PAGE_RE = re.compile(r"^\s*(\d+):\s*(.*)$")


def parse_pages(text: str) -> dict[int, str]:
    pages: dict[int, str] = {}
    for line in text.splitlines():
        m = PAGE_RE.match(line)
        if m:
            pages[int(m.group(1))] = m.group(2)
    return pages


def find_page_id(text: str, title: str) -> int:
    pages = parse_pages(text)
    for pid, desc in pages.items():
        if title in desc:
            return pid
    raise AssertionError(f"page with title {title!r} not found in:\n{text}")


async def call_ok(mcp: McpProcess, name: str, args: dict | None = None, timeout: float = 60.0) -> dict:
    result = await mcp.call_tool(name, args or {}, timeout=timeout)
    text = result_text(result)
    if result.get("isError"):
        raise AssertionError(f"{name} failed: {text}\nstderr:\n" + "\n".join(mcp.stderr_lines[-20:]))
    return result


async def main() -> int:
    url = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:9224"
    a = McpProcess(mcp_args(url), stderr_label="A")
    b = McpProcess(mcp_args(url), stderr_label="B")
    suffix = f"{os.getpid()}_{int(time.time() * 1000) % 100000}"
    title_a = f"PageA_{suffix}"
    title_a2 = f"PageA2_{suffix}"
    title_b = f"PageB_{suffix}"
    await asyncio.gather(a.start(), b.start())
    try:
        await asyncio.gather(a.initialize(), b.initialize())
        print("PASS: two MCP clients initialized through", url)

        await a.list_tools()
        await b.list_tools()
        print("PASS: tools/list on both")

        res = await call_ok(a, "list_pages")
        print("A list_pages before:", result_text(res).replace("\n", " | ")[:200])

        res = await call_ok(
            a,
            "new_page",
            {"url": f"data:text/html,<title>{title_a}</title><h1>Alpha content</h1><button>Alpha button</button>"},
        )
        id_a = find_page_id(result_text(res), title_a)
        print("PASS: A new_page id", id_a)

        res = await call_ok(a, "take_snapshot", {"pageId": id_a})
        assert "Alpha content" in result_text(res), result_text(res)[:500]
        print("PASS: A take_snapshot sees Alpha content")

        res = await call_ok(a, "evaluate_script", {"pageId": id_a, "function": "() => document.title"})
        assert title_a in result_text(res), result_text(res)[:300]
        print("PASS: A evaluate_script title =", result_text(res).strip()[:80])

        # B starts while A is active; it must see A's page and work independently.
        res = await call_ok(b, "list_pages")
        assert title_a in result_text(res), result_text(res)
        print("PASS: B list_pages sees A's page")

        res = await call_ok(
            b,
            "new_page",
            {"url": f"data:text/html,<title>{title_b}</title><h1>Beta content</h1>"},
        )
        id_b = find_page_id(result_text(res), title_b)
        assert id_b != id_a
        res = await call_ok(b, "take_snapshot", {"pageId": id_b})
        assert "Beta content" in result_text(res), result_text(res)[:500]
        print("PASS: B new_page + take_snapshot id", id_b)

        # A's session must still be usable after B attached to the same browser.
        res = await call_ok(a, "evaluate_script", {"pageId": id_a, "function": "() => document.title"})
        assert title_a in result_text(res), result_text(res)[:300]
        print("PASS: A still evaluates on its page after B joined")

        # Bring A's tab back to the foreground: headless Chrome does not produce
        # compositor frames for background tabs, so Page.captureScreenshot on a
        # background tab would wait forever even without the proxy.
        await call_ok(a, "select_page", {"pageId": id_a, "bringToFront": True})

        res = await call_ok(
            a,
            "navigate_page",
            {"pageId": id_a, "type": "url", "url": f"data:text/html,<title>{title_a2}</title><h1>Second</h1>"},
        )
        res = await call_ok(a, "evaluate_script", {"pageId": id_a, "function": "() => document.title"})
        assert title_a2 in result_text(res), result_text(res)[:300]
        print("PASS: A navigate + evaluate title")

        res = await call_ok(a, "take_screenshot", {"pageId": id_a, "format": "jpeg", "quality": 60}, timeout=20)
        kinds = [c.get("type") for c in res.get("content", [])]
        assert "image" in kinds, f"screenshot content kinds: {kinds}"
        print("PASS: A take_screenshot content kinds:", kinds)

        # A closes its page; B and the browser remain functional.
        await call_ok(a, "close_page", {"pageId": id_a})
        res = await call_ok(b, "list_pages")
        assert title_a2 not in result_text(res), result_text(res)
        assert title_b in result_text(res), result_text(res)
        res = await call_ok(b, "evaluate_script", {"pageId": id_b, "function": "() => document.title"})
        assert title_b in result_text(res), result_text(res)[:300]
        print("PASS: A close_page; B still works and sees only PageB")

        # Disconnect A; B keeps working and a new client C can join.
        await a.close()
        res = await call_ok(b, "evaluate_script", {"pageId": id_b, "function": "() => document.title"})
        assert title_b in result_text(res), result_text(res)[:300]
        print("PASS: B still works after A disconnected")

        c = McpProcess(mcp_args(url), stderr_label="C")
        await c.start()
        try:
            await c.initialize()
            res = await call_ok(c, "list_pages")
            assert title_b in result_text(res), result_text(res)
            print("PASS: new client C connects and sees PageB")
            # cleanup B's page via C to keep the test browser tidy
            id_b2 = find_page_id(result_text(res), title_b)
            await call_ok(c, "close_page", {"pageId": id_b2})
        finally:
            await c.close()
        res = await call_ok(b, "list_pages")
        assert title_b not in result_text(res), result_text(res)
        print("PASS: all proxy MCP checks passed")
        return 0
    except Exception as exc:
        print("FAIL:", type(exc).__name__, exc)
        for label, mcp in (("A", a), ("B", b)):
            if mcp.stderr_lines:
                print(f"--- {label} stderr tail ---")
                for line in mcp.stderr_lines[-25:]:
                    print(line)
        return 1
    finally:
        await asyncio.gather(a.close(), b.close(), return_exceptions=True)


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
