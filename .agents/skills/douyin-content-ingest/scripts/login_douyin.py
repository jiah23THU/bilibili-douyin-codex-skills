#!/usr/bin/env python3
"""Open visible Chrome once and store Douyin cookies outside the project.

This helper is intentionally separate from extraction.  The normal fast path
never imports Playwright or opens a window; run this only after the extractor
returns ``auth_required``. It uses a dedicated persistent Chrome profile,
explicitly excludes Edge, and polls browser state so no hidden terminal Enter
prompt is required.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
import time
from pathlib import Path
from typing import Any

from chrome_douyin import (
    DOUYIN_URL,
    browser_candidates,
    chrome_profile_path,
    external_cookie_path,
    select_browser_executable,
)


if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8")


DEFAULT_TIMEOUT_SECONDS = 300
SESSION_KEYS = ("sessionid", "sessionid_ss", "sid_guard", "sid_tt")
SUPPORTING_KEYS = ("ttwid", "passport_csrf_token", "odin_tt", "msToken")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="仅在 auth_required 后打开可见浏览器并保存抖音登录态。"
    )
    parser.add_argument(
        "--timeout",
        type=int,
        default=DEFAULT_TIMEOUT_SECONDS,
        help="等待登录的秒数；默认 300",
    )
    return parser.parse_args(argv)


def cookie_map(cookies: list[dict[str, Any]]) -> dict[str, str]:
    result: dict[str, str] = {}
    for cookie in cookies:
        domain = str(cookie.get("domain") or "").lstrip(".").lower()
        name = str(cookie.get("name") or "").strip()
        value = str(cookie.get("value") or "")
        if domain.endswith("douyin.com") and name and value:
            result[name] = value
    return result


def login_complete(cookies: dict[str, str]) -> bool:
    return any(cookies.get(key) for key in SESSION_KEYS) and any(
        cookies.get(key) for key in SUPPORTING_KEYS
    )


def atomic_write_private_json(path: Path, value: dict[str, str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{os.getpid()}.{time.time_ns()}.tmp")
    try:
        with temporary.open("w", encoding="utf-8", newline="\n") as handle:
            json.dump(value, handle, ensure_ascii=False, indent=2)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        if os.name != "nt":
            os.chmod(temporary, 0o600)
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


async def capture_login(timeout_seconds: int) -> dict[str, Any]:
    if timeout_seconds < 30:
        raise ValueError("登录等待时间不能少于 30 秒。")
    try:
        from playwright.async_api import async_playwright
    except ImportError as exc:
        raise RuntimeError("登录组件未安装；请先重跑本 skill 的 setup.cmd。") from exc

    executable = select_browser_executable()
    destination = external_cookie_path()
    profile = chrome_profile_path()
    profile.mkdir(parents=True, exist_ok=True)
    if os.name != "nt":
        os.chmod(profile, 0o700)
    deadline = time.monotonic() + timeout_seconds

    async with async_playwright() as playwright:
        context = await playwright.chromium.launch_persistent_context(
            user_data_dir=str(profile),
            headless=False,
            executable_path=str(executable),
            no_viewport=True,
            args=["--start-maximized"],
        )
        page = context.pages[0] if context.pages else await context.new_page()
        try:
            try:
                await page.goto(DOUYIN_URL, wait_until="domcontentloaded", timeout=60_000)
            except Exception:
                # The visible page may still be usable while long-running site
                # resources keep navigation from reaching the requested state.
                pass
            while time.monotonic() < deadline:
                if page.is_closed():
                    raise RuntimeError("登录窗口已关闭，未保存 Cookie。")
                values = cookie_map(await context.cookies([DOUYIN_URL]))
                if login_complete(values):
                    atomic_write_private_json(destination, values)
                    return {
                        "ok": True,
                        "status": "login_complete",
                        "cookie_path": str(destination),
                        "cookie_count": len(values),
                    }
                await asyncio.sleep(2)
            raise TimeoutError(f"{timeout_seconds} 秒内未检测到完整抖音登录态。")
        finally:
            await context.close()


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    try:
        result = asyncio.run(capture_login(args.timeout))
    except Exception as exc:
        result = {
            "ok": False,
            "status": "login_failed",
            "error": f"{type(exc).__name__}: {exc}",
        }
        print(json.dumps(result, ensure_ascii=False))
        return 1
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
