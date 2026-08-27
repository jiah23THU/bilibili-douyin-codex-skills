#!/usr/bin/env python3
"""Chrome-only helpers for authenticated Douyin browser capture.

The browser profile and cookies live outside the project.  The capture helper
accepts a result only when a JSON object carries the exact requested aweme ID
and a video payload, which prevents search-page preloads from being mistaken
for the selected work.
"""

from __future__ import annotations

import argparse
import asyncio
import html
import json
import os
import sys
import time
import urllib.parse
from collections import Counter
from pathlib import Path
from typing import Any


if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8")


DOUYIN_URL = "https://www.douyin.com/"
DEFAULT_CAPTURE_TIMEOUT_SECONDS = 45
MAX_JSON_RESPONSE_BYTES = 32 * 1024 * 1024
JSON_RESOURCE_TYPES = {"document", "fetch", "xhr", "script"}


def external_data_root() -> Path:
    local_app_data = os.environ.get("LOCALAPPDATA")
    if local_app_data:
        return Path(local_app_data) / "Codex" / "douyin-content-ingest"
    config_root = os.environ.get("XDG_CONFIG_HOME")
    if config_root:
        return Path(config_root) / "codex" / "douyin-content-ingest"
    return Path.home() / ".config" / "codex" / "douyin-content-ingest"


def external_cookie_path() -> Path:
    return external_data_root() / "cookies.json"


def chrome_profile_path() -> Path:
    return external_data_root() / "chrome-profile"


def browser_candidates() -> list[Path]:
    candidates: list[Path] = []
    if os.name == "nt":
        for root in (
            os.environ.get("PROGRAMFILES(X86)"),
            os.environ.get("PROGRAMFILES"),
            os.environ.get("LOCALAPPDATA"),
        ):
            if root:
                candidates.append(
                    Path(root) / "Google" / "Chrome" / "Application" / "chrome.exe"
                )
    else:
        candidates.extend(
            Path(value)
            for value in (
                "/usr/bin/google-chrome",
                "/usr/bin/chromium",
                "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
            )
        )
    seen: set[str] = set()
    result: list[Path] = []
    for candidate in candidates:
        key = str(candidate).lower()
        if key not in seen:
            seen.add(key)
            result.append(candidate)
    return result


def select_browser_executable() -> Path:
    for candidate in browser_candidates():
        if candidate.is_file():
            return candidate
    raise FileNotFoundError("未找到本机 Google Chrome/Chromium；本流程明确不使用 Edge。")


def find_target_aweme(value: Any, aweme_id: str) -> dict[str, Any] | None:
    """Recursively find the exact ordinary-video object in a JSON value."""
    pending = [value]
    seen: set[int] = set()
    visited = 0
    while pending and visited < 250_000:
        current = pending.pop()
        if isinstance(current, (dict, list)):
            identity = id(current)
            if identity in seen:
                continue
            seen.add(identity)
        visited += 1
        if isinstance(current, dict):
            if (
                str(current.get("aweme_id") or "") == aweme_id
                and isinstance(current.get("video"), dict)
                and current["video"]
            ):
                return current
            pending.extend(current.values())
        elif isinstance(current, list):
            pending.extend(current)
    return None


def parse_json_document(text: str) -> Any:
    stripped = text.strip().lstrip("\ufeff")
    if stripped.startswith(")]}'"):
        stripped = stripped.split("\n", 1)[-1]
    return json.loads(stripped)


def find_target_in_script(text: str, aweme_id: str) -> dict[str, Any] | None:
    """Handle plain and URL-encoded JSON hydration script bodies."""
    if aweme_id not in text and urllib.parse.quote(aweme_id) not in text:
        return None
    candidates = [text, html.unescape(text)]
    for candidate in tuple(candidates):
        decoded = urllib.parse.unquote(candidate)
        if decoded != candidate:
            candidates.append(decoded)
    for candidate in candidates:
        try:
            value = parse_json_document(candidate)
        except (TypeError, ValueError, json.JSONDecodeError):
            continue
        detail = find_target_aweme(value, aweme_id)
        if detail is not None:
            return detail
    return None


def sanitized_url(url: str) -> str:
    parsed = urllib.parse.urlsplit(url)
    query_keys = sorted(urllib.parse.parse_qs(parsed.query, keep_blank_values=True))
    suffix = f"keys={','.join(query_keys)}" if query_keys else ""
    return urllib.parse.urlunsplit((parsed.scheme, parsed.netloc, parsed.path, suffix, ""))


async def capture_aweme_detail(
    source_url: str,
    aweme_id: str,
    *,
    timeout_seconds: int = DEFAULT_CAPTURE_TIMEOUT_SECONDS,
    headless: bool = False,
) -> tuple[dict[str, Any] | None, dict[str, Any]]:
    """Capture one exact aweme JSON object from authenticated Chrome traffic."""
    if timeout_seconds < 10:
        raise ValueError("浏览器捕获等待时间不能少于 10 秒。")
    try:
        from playwright.async_api import async_playwright
    except ImportError as exc:
        raise RuntimeError("Chrome 捕获组件未安装；请先重跑本 skill 的 setup.cmd。") from exc

    executable = select_browser_executable()
    profile = chrome_profile_path()
    profile.mkdir(parents=True, exist_ok=True)
    if os.name != "nt":
        os.chmod(profile, 0o700)

    result: dict[str, Any] | None = None
    result_source: str | None = None
    response_counts: Counter[str] = Counter()
    response_statuses: Counter[str] = Counter()
    target_request_paths: Counter[str] = Counter()
    target_duration_ms: float | None = None
    pending_tasks: set[asyncio.Task[Any]] = set()
    found = asyncio.Event()
    started = time.perf_counter()

    async def inspect_response(response: Any) -> None:
        nonlocal result, result_source, target_duration_ms
        if result is not None:
            return
        try:
            parsed = urllib.parse.urlsplit(response.url)
            query = urllib.parse.parse_qs(parsed.query, keep_blank_values=True)
            target_values = {
                value
                for key in ("aweme_id", "item_id", "group_id")
                for value in query.get(key, [])
            }
            if aweme_id in target_values:
                target_request_paths[parsed.path or "/"] += 1
                for candidate in query.get("duration", []):
                    try:
                        duration = float(candidate)
                    except (TypeError, ValueError):
                        continue
                    if duration > 0:
                        target_duration_ms = duration
                        break
            resource_type = str(response.request.resource_type or "")
            content_type = str((await response.all_headers()).get("content-type") or "")
            is_json_candidate = (
                resource_type in JSON_RESOURCE_TYPES
                and (
                    "json" in content_type.lower()
                    or "/aweme/" in parsed.path
                    or "/search/" in parsed.path
                    or "douyin.com" in parsed.netloc.lower()
                )
            )
            if not is_json_candidate:
                return
            key = parsed.path or "/"
            response_counts[key] += 1
            response_statuses[f"{response.status} {key}"] += 1
            body = await response.body()
            if not body or len(body) > MAX_JSON_RESPONSE_BYTES:
                return
            try:
                value = parse_json_document(body.decode("utf-8", errors="strict"))
            except (UnicodeDecodeError, ValueError, json.JSONDecodeError):
                return
            detail = find_target_aweme(value, aweme_id)
            if detail is not None:
                result = detail
                result_source = f"response:{key}"
                found.set()
        except Exception:
            # Responses can disappear during navigation/closure; the browser
            # fallback is best-effort and accepts only a positively matched ID.
            return

    def schedule_response(response: Any) -> None:
        task = asyncio.create_task(inspect_response(response))
        pending_tasks.add(task)
        task.add_done_callback(pending_tasks.discard)

    async def inspect_hydration(page: Any) -> None:
        nonlocal result, result_source
        if result is not None:
            return
        for frame in page.frames:
            try:
                scripts = await frame.locator("script").all_text_contents()
            except Exception:
                continue
            for script_text in scripts:
                detail = find_target_in_script(script_text, aweme_id)
                if detail is not None:
                    result = detail
                    result_source = "dom:hydration-script"
                    found.set()
                    return

    async def active_video_snapshot(page: Any) -> dict[str, Any] | None:
        """Return the largest visible video; never accepts it without ID proof."""
        try:
            value = await page.evaluate(
                """
                () => {
                  const items = [...document.querySelectorAll('video')].map((video) => {
                    const rect = video.getBoundingClientRect();
                    const style = getComputedStyle(video);
                    const visible = rect.width > 0 && rect.height > 0 &&
                      style.display !== 'none' && style.visibility !== 'hidden' &&
                      Number(style.opacity || 1) > 0;
                    return {
                      src: video.currentSrc || video.src || '',
                      duration: Number.isFinite(video.duration) ? video.duration : 0,
                      width: video.videoWidth || Math.round(rect.width),
                      height: video.videoHeight || Math.round(rect.height),
                      area: visible ? rect.width * rect.height : 0,
                      paused: video.paused,
                      readyState: video.readyState,
                    };
                  }).filter((item) => item.area > 0 && item.src);
                  items.sort((a, b) => (b.area - a.area) ||
                    (Number(a.paused) - Number(b.paused)) ||
                    (b.readyState - a.readyState));
                  const video = items[0] || null;
                  if (!video) return null;
                  const meta = (selector) =>
                    document.querySelector(selector)?.getAttribute('content') || '';
                  const author = document.querySelector(
                    '[data-e2e="video-author-name"], [data-e2e="search-card-user-name"], a[href*="/user/"] span'
                  )?.textContent?.trim() || '';
                  return {
                    ...video,
                    title: meta('meta[property="og:title"]') || document.title || '',
                    description: meta('meta[property="og:description"]') ||
                      meta('meta[name="description"]') || '',
                    author,
                  };
                }
                """
            )
        except Exception:
            return None
        return value if isinstance(value, dict) else None

    async with async_playwright() as playwright:
        context = await playwright.chromium.launch_persistent_context(
            user_data_dir=str(profile),
            headless=headless,
            executable_path=str(executable),
            no_viewport=True,
            args=["--start-maximized", "--disable-blink-features=AutomationControlled"],
        )
        page = context.pages[0] if context.pages else await context.new_page()
        page.on("response", schedule_response)
        try:
            canonical = f"https://www.douyin.com/video/{aweme_id}"
            navigation_targets = [canonical]
            if source_url.rstrip("/") != canonical:
                navigation_targets.append(source_url)
            deadline = time.monotonic() + timeout_seconds
            for target in navigation_targets:
                if result is not None or time.monotonic() >= deadline:
                    break
                try:
                    remaining_ms = max(1_000, int((deadline - time.monotonic()) * 1000))
                    await page.goto(
                        target,
                        wait_until="domcontentloaded",
                        timeout=min(20_000, remaining_ms),
                    )
                except Exception:
                    pass
                try:
                    await asyncio.wait_for(found.wait(), timeout=2.0)
                except asyncio.TimeoutError:
                    await inspect_hydration(page)
                if result is None:
                    remaining = max(0.0, deadline - time.monotonic())
                    per_target = min(12.0, remaining)
                    if per_target > 0:
                        try:
                            await asyncio.wait_for(found.wait(), timeout=per_target)
                        except asyncio.TimeoutError:
                            await inspect_hydration(page)
            if pending_tasks:
                _, unfinished = await asyncio.wait(tuple(pending_tasks), timeout=3.0)
                for task in unfinished:
                    task.cancel()
                if unfinished:
                    await asyncio.gather(*unfinished, return_exceptions=True)
            active_video = await active_video_snapshot(page)
            try:
                title = await page.title()
            except Exception:
                title = ""
            try:
                current_page = sanitized_url(page.url)
            except Exception:
                current_page = ""

            # Some search/modal pages expose only target-specific comment and
            # danmaku requests, not the detail JSON.  A media element is safe
            # to use only when the page URL and an observed request both prove
            # the exact ID, and its duration agrees with the target request.
            parsed_page = urllib.parse.urlsplit(page.url)
            page_query = urllib.parse.parse_qs(parsed_page.query)
            page_proves_target = (
                aweme_id in page_query.get("modal_id", [])
                or parsed_page.path.rstrip("/").endswith(f"/video/{aweme_id}")
            )
            if result is None and page_proves_target and target_request_paths and active_video:
                src = str(active_video.get("src") or "")
                duration_seconds = float(active_video.get("duration") or 0.0)
                duration_agrees = target_duration_ms is None or abs(
                    duration_seconds * 1000.0 - target_duration_ms
                ) <= max(3_000.0, target_duration_ms * 0.02)
                if (
                    urllib.parse.urlsplit(src).scheme in {"http", "https"}
                    and duration_seconds > 0
                    and duration_agrees
                ):
                    description = str(active_video.get("description") or "").strip()
                    page_title = str(active_video.get("title") or "").strip()
                    result = {
                        "aweme_id": aweme_id,
                        "aweme_type": 0,
                        "desc": description or page_title,
                        "author": {"nickname": str(active_video.get("author") or "").strip()},
                        "video": {
                            "duration": round(duration_seconds * 1000),
                            "width": int(active_video.get("width") or 0),
                            "height": int(active_video.get("height") or 0),
                            "play_addr": {"url_list": [src]},
                        },
                        "browser_capture_proof": {
                            "page_url": sanitized_url(page.url),
                            "target_request_paths": dict(target_request_paths),
                            "target_duration_ms": target_duration_ms,
                            "selection": "largest_visible_video",
                        },
                    }
                    result_source = "dom:exact-target-active-video"
        finally:
            await context.close()

    diagnostics = {
        "target_found": result is not None,
        "result_source": result_source,
        "elapsed_seconds": round(time.perf_counter() - started, 4),
        "page_url": current_page,
        "page_title": title,
        "response_paths": dict(response_counts.most_common(30)),
        "response_statuses": dict(response_statuses.most_common(30)),
        "target_request_paths": dict(target_request_paths),
        "target_duration_ms": target_duration_ms,
        "active_video": (
            {
                "source": sanitized_url(str(active_video.get("src") or "")),
                "duration_seconds": active_video.get("duration"),
                "width": active_video.get("width"),
                "height": active_video.get("height"),
                "paused": active_video.get("paused"),
                "ready_state": active_video.get("readyState"),
            }
            if active_video
            else None
        ),
    }
    return result, diagnostics


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="诊断已登录 Chrome 能否捕获精确抖音作品。")
    parser.add_argument("source_url")
    parser.add_argument("aweme_id")
    parser.add_argument("--timeout", type=int, default=DEFAULT_CAPTURE_TIMEOUT_SECONDS)
    parser.add_argument("--headless", action="store_true")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    try:
        detail, diagnostics = asyncio.run(
            capture_aweme_detail(
                args.source_url,
                args.aweme_id,
                timeout_seconds=args.timeout,
                headless=args.headless,
            )
        )
        summary = {
            "ok": detail is not None,
            "status": "target_captured" if detail is not None else "target_not_found",
            "aweme_id": str((detail or {}).get("aweme_id") or args.aweme_id),
            "title": str((detail or {}).get("desc") or "")[:160],
            "author": str(((detail or {}).get("author") or {}).get("nickname") or "")[:80],
            "diagnostics": diagnostics,
        }
        print(json.dumps(summary, ensure_ascii=False, indent=2))
        return 0 if detail is not None else 1
    except Exception as exc:
        print(
            json.dumps(
                {
                    "ok": False,
                    "status": "browser_capture_failed",
                    "error": f"{type(exc).__name__}: {exc}",
                },
                ensure_ascii=False,
            )
        )
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
