#!/usr/bin/env python3
"""Fast, fail-closed Douyin video capture and local-ASR pipeline.

The downloader implementation is pinned by ``setup.ps1``.  Successful captures
are immutable snapshots under ``raw/douyin/<aweme_id>/<capture-time>/``; this
entry point only reuses a snapshot after validating every recorded digest and
the transcript timeline.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import hashlib
import importlib.util
import json
import math
import os
import re
import shutil
import subprocess
import sys
import time
import traceback
import urllib.error
import urllib.parse
import urllib.request
import uuid
import wave
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Iterable

_SCRIPT_DIR = Path(__file__).resolve().parent
if str(_SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(_SCRIPT_DIR))


if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8")


PINNED_BACKEND_COMMIT = "ef3ad18c2b50e38e534f72aabe2b3fbb0b3fadd7"
PIPELINE_VERSION = "1"
TIMING_SCHEMA_VERSION = "1"
ARTIFACT_SCHEMA_VERSION = "1"
DEFAULT_MODEL = "large-v3-turbo"
DEFAULT_LANGUAGE = "zh"
DEFAULT_PROMPT = (
    "以下是抖音视频中的中文口播。请忠实转写原话，保留数字、专有名词和语气，"
    "不要总结、改写或补充视频中没有的内容。"
)
ANONYMOUS_MOBILE_USER_AGENT = (
    "Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) "
    "AppleWebKit/605.1.15 (KHTML, like Gecko) Mobile/15E148"
)
ANONYMOUS_SHARE_URL = "https://www.iesdouyin.com/share/video/{aweme_id}/"
ANONYMOUS_PLAY_URL = (
    "https://aweme.snssdk.com/aweme/v1/play/"
    "?line=0&ratio=540p&video_id={video_id}"
)
MAX_SHARE_PAGE_BYTES = 4 * 1024 * 1024
_ROUTER_ASSIGNMENT_RE = re.compile(
    r"<script\b[^>]*>\s*window\._ROUTER_DATA\s*=\s*",
    flags=re.IGNORECASE,
)
REQUIRED_CAPTURE_FILES = (
    "request.json",
    "source-response.json",
    "metadata.json",
    "manifest.md",
    "media/video.mp4",
    "audio/seg_000.wav",
    "transcript.txt",
    "transcript.srt",
    "transcript.json",
    "asr-artifacts.json",
)
STAGE_NAMES = (
    "resolve",
    "cache_lookup",
    "metadata",
    "video_download",
    "media_validate_audio_extract",
    "local_asr",
    "packaging",
)
DOUYIN_HOSTS = {
    "douyin.com",
    "www.douyin.com",
    "v.douyin.com",
    "v.iesdouyin.com",
    "iesdouyin.com",
    "www.iesdouyin.com",
}
_CAPTURE_LOCK_DESCRIPTORS: list[int] = []


class CaptureError(RuntimeError):
    """A closed failure which must never be reported as a successful capture."""


class AuthRequiredError(CaptureError):
    """Douyin denied anonymous acquisition; interactive login stays disabled."""


def acquire_capture_lock(lock_path: Path, timeout_seconds: float = 10_000.0) -> None:
    """Hold a per-aweme OS lock until the short-lived extractor process exits."""
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    descriptor = os.open(lock_path, os.O_CREAT | os.O_RDWR)
    if os.fstat(descriptor).st_size == 0:
        os.write(descriptor, b"\0")
        os.fsync(descriptor)
    deadline = time.monotonic() + timeout_seconds
    try:
        while True:
            try:
                os.lseek(descriptor, 0, os.SEEK_SET)
                if os.name == "nt":
                    import msvcrt

                    msvcrt.locking(descriptor, msvcrt.LK_NBLCK, 1)
                else:
                    import fcntl

                    fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
                _CAPTURE_LOCK_DESCRIPTORS.append(descriptor)
                return
            except OSError:
                if time.monotonic() >= deadline:
                    raise TimeoutError(f"等待同作品采集锁超时：{lock_path.name}")
                time.sleep(0.1)
    except Exception:
        os.close(descriptor)
        raise


def release_capture_locks() -> None:
    while _CAPTURE_LOCK_DESCRIPTORS:
        descriptor = _CAPTURE_LOCK_DESCRIPTORS.pop()
        try:
            os.lseek(descriptor, 0, os.SEEK_SET)
            if os.name == "nt":
                import msvcrt

                msvcrt.locking(descriptor, msvcrt.LK_UNLCK, 1)
            else:
                import fcntl

                fcntl.flock(descriptor, fcntl.LOCK_UN)
        finally:
            os.close(descriptor)


def project_root_from_script() -> Path:
    return Path(__file__).resolve().parents[4]


def canonical_json_bytes(value: Any) -> bytes:
    return json.dumps(
        value, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    ).encode("utf-8")


def file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def write_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )


def atomic_write_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{os.getpid()}.{time.time_ns()}.tmp")
    try:
        temporary.write_text(
            json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
        )
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


def project_relative(path: Path, project_root: Path) -> str:
    try:
        return path.resolve().relative_to(project_root.resolve()).as_posix()
    except ValueError as exc:
        raise CaptureError(f"产物路径越出项目根目录：{path}") from exc


def round_seconds(value: float) -> float:
    return round(max(0.0, float(value)), 3)


def empty_stage_timings() -> dict[str, float]:
    return {name: 0.0 for name in STAGE_NAMES}


def extract_douyin_url(source: str) -> str:
    """Extract one supported Douyin URL from a URL or copied share text."""
    text = (source or "").strip()
    if not text:
        raise CaptureError("没有收到抖音链接或分享文本。")
    if re.fullmatch(r"\d{15,20}", text):
        return canonical_url(text)

    candidates = re.findall(r"https?://[^\s<>\"']+", text, flags=re.IGNORECASE)
    if not candidates:
        candidates = re.findall(
            r"(?:www\.)?(?:v\.douyin\.com|v\.iesdouyin\.com|douyin\.com)/[^\s<>\"']+",
            text,
            flags=re.IGNORECASE,
        )
    trailing = "，。！？；：、）)]}】〉》'\""
    for candidate in candidates:
        cleaned = candidate.rstrip(trailing)
        if not re.match(r"^https?://", cleaned, flags=re.IGNORECASE):
            cleaned = "https://" + cleaned
        parsed = urllib.parse.urlparse(cleaned)
        host = (parsed.hostname or "").lower()
        if host in DOUYIN_HOSTS or host.endswith(".douyin.com"):
            return cleaned
    raise CaptureError("分享文本中没有可识别的抖音 URL。")


def aweme_id_from_url(url: str) -> str | None:
    parsed = urllib.parse.urlparse(url)
    match = re.search(r"/(?:video|note)/(\d{15,20})(?:[/#?]|$)", parsed.path + "/")
    if match:
        return match.group(1)
    query = urllib.parse.parse_qs(parsed.query)
    for key in ("modal_id", "aweme_id"):
        values = query.get(key) or []
        if values and re.fullmatch(r"\d{15,20}", values[0]):
            return values[0]
    return None


def canonical_url(aweme_id: str) -> str:
    return f"https://www.douyin.com/video/{aweme_id}"


def search_keyword_from_url(url: str) -> str | None:
    parsed = urllib.parse.urlparse(url)
    match = re.search(r"/root/search/([^/?#]+)", parsed.path, re.IGNORECASE)
    if not match:
        return None
    keyword = urllib.parse.unquote(match.group(1)).strip()
    return keyword or None


def is_short_douyin_url(url: str) -> bool:
    return (urllib.parse.urlparse(url).hostname or "").lower() in {
        "v.douyin.com",
        "v.iesdouyin.com",
    }


def alias_path(alias_root: Path, short_url: str) -> Path:
    digest = hashlib.sha256(short_url.encode("utf-8")).hexdigest()
    return alias_root / f"{digest}.json"


def load_short_alias(alias_root: Path, short_url: str) -> tuple[str, str] | None:
    path = alias_path(alias_root, short_url)
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    expected_hash = hashlib.sha256(short_url.encode("utf-8")).hexdigest()
    aweme_id = str(payload.get("aweme_id") or "") if isinstance(payload, dict) else ""
    if (
        not isinstance(payload, dict)
        or payload.get("schema_version") != "1"
        or payload.get("short_url_sha256") != expected_hash
        or payload.get("short_url") != short_url
        or not re.fullmatch(r"\d{15,20}", aweme_id)
        or payload.get("canonical_url") != canonical_url(aweme_id)
    ):
        return None
    return aweme_id, canonical_url(aweme_id)


def save_short_alias(alias_root: Path, short_url: str, aweme_id: str) -> None:
    if not is_short_douyin_url(short_url) or not re.fullmatch(r"\d{15,20}", aweme_id):
        return
    atomic_write_json(
        alias_path(alias_root, short_url),
        {
            "schema_version": "1",
            "short_url_sha256": hashlib.sha256(short_url.encode("utf-8")).hexdigest(),
            "short_url": short_url,
            "aweme_id": aweme_id,
            "canonical_url": canonical_url(aweme_id),
            "recorded_at": datetime.now().astimezone().isoformat(timespec="seconds"),
        },
    )


def verify_backend_commit(backend_root: Path) -> None:
    git_dir = backend_root / ".git"
    if not git_dir.exists():
        raise CaptureError(
            f"抖音后端未安装：{backend_root}。请先运行本 skill 的 setup.ps1。"
        )
    process = subprocess.run(
        [
            "git",
            "-c",
            f"safe.directory={backend_root.resolve().as_posix()}",
            "-C",
            str(backend_root),
            "rev-parse",
            "HEAD",
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        encoding="utf-8",
        errors="replace",
        check=False,
    )
    current = process.stdout.strip()
    if process.returncode != 0 or current != PINNED_BACKEND_COMMIT:
        raise CaptureError(
            "抖音后端版本不匹配，拒绝使用未固定源码："
            f"expected={PINNED_BACKEND_COMMIT}, actual={current or 'unavailable'}。"
        )
    dirty = subprocess.run(
        [
            "git",
            "-c",
            f"safe.directory={backend_root.resolve().as_posix()}",
            "-C",
            str(backend_root),
            "status",
            "--porcelain",
            "--untracked-files=no",
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        encoding="utf-8",
        errors="replace",
        check=False,
    )
    if dirty.returncode != 0 or dirty.stdout.strip():
        raise CaptureError(
            "抖音后端 tracked working tree 不是固定提交的干净状态，拒绝运行。"
        )


def _load_backend_modules(backend_root: Path) -> dict[str, Any]:
    if not (backend_root / "core" / "api_client.py").is_file():
        raise CaptureError(
            f"抖音后端未安装：{backend_root}。请先运行本 skill 的 setup.ps1。"
        )
    verify_backend_commit(backend_root)
    backend_string = str(backend_root.resolve())
    if backend_string not in sys.path:
        sys.path.insert(0, backend_string)
    try:
        from auth import CookieManager
        from config import ConfigLoader
        from core import DouyinAPIClient, URLParser
        from core.video_downloader import VideoDownloader
        from storage import FileManager
        from utils.validators import is_short_url, normalize_short_url
    except Exception as exc:  # pragma: no cover - dependency failures are environment-specific.
        raise CaptureError(
            "抖音后端依赖不可用；请运行 setup.ps1 后重试："
            f"{type(exc).__name__}: {exc}"
        ) from exc
    return {
        "CookieManager": CookieManager,
        "ConfigLoader": ConfigLoader,
        "DouyinAPIClient": DouyinAPIClient,
        "URLParser": URLParser,
        "VideoDownloader": VideoDownloader,
        "FileManager": FileManager,
        "is_short_url": is_short_url,
        "normalize_short_url": normalize_short_url,
    }


def _backend_runtime(backend_root: Path) -> tuple[dict[str, Any], Any, Any]:
    from chrome_douyin import external_cookie_path

    modules = _load_backend_modules(backend_root)
    config = modules["ConfigLoader"](None)
    config.update(
        music=False,
        cover=False,
        avatar=False,
        json=False,
        folderstyle=False,
        group_by_mode=False,
        database=False,
        auto_cookie=False,
        retry_times=3,
        rate_limit=20,
        thread=1,
        video_quality="lowest",
        transcript={"enabled": False},
        comments={"enabled": False},
        browser_fallback={
            "enabled": False,
            "headless": True,
            "max_scrolls": 0,
            "idle_rounds": 0,
            "wait_timeout_seconds": 1,
        },
    )

    cookies = config.get_cookies()
    cookie_path = external_cookie_path()
    if not cookies and cookie_path.is_file():
        try:
            loaded = json.loads(cookie_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            loaded = None
        if isinstance(loaded, dict):
            cookies = {str(key): str(value) for key, value in loaded.items() if value}

    cookie_manager = modules["CookieManager"](str(cookie_path))
    # Assign directly: set_cookies() persists to disk, while capture is read-only
    # with respect to the user's login material.
    cookie_manager.cookies = dict(cookies)
    return modules, config, cookie_manager


async def fast_video_detail(
    api_client: Any,
    aweme_id: str,
    *,
    authenticated: bool,
    search_keyword: str | None = None,
) -> dict[str, Any] | None:
    """Fetch an ordinary video with one request plus one authenticated fallback.

    Anonymous anti-bot failures get exactly one ``aid=1128`` request. An
    authenticated session may make one additional ``aid=6383`` request, which
    covers search-modal/content-type differences and lets the downstream media
    gate distinguish an unsupported gallery from an unavailable work.
    """
    aids = ("1128", "6383") if authenticated else ("1128",)
    for aid in aids:
        params = await api_client._default_query()
        params.update({"aweme_id": aweme_id, "aid": aid})
        data = await api_client._request_json(
            "/aweme/v1/web/aweme/detail/",
            params,
            suppress_error=True,
            max_retries=1,
        )
        if not isinstance(data, dict):
            continue
        detail = data.get("aweme_detail")
        if isinstance(detail, dict) and detail:
            return detail
    if authenticated and search_keyword:
        result = await api_client.search_aweme(search_keyword, count=20)
        items = result.get("items") if isinstance(result, dict) else None
        for item in items if isinstance(items, list) else []:
            if (
                isinstance(item, dict)
                and str(item.get("aweme_id") or "") == aweme_id
            ):
                return item
    return None


async def video_detail_with_browser_fallback(
    api_client: Any,
    aweme_id: str,
    *,
    authenticated: bool,
    search_keyword: str | None = None,
    browser_source_url: str | None = None,
) -> tuple[dict[str, Any] | None, bool]:
    """Use Chrome once only after every bounded authenticated API path is empty."""
    from chrome_douyin import capture_aweme_detail

    detail = await fast_video_detail(
        api_client,
        aweme_id,
        authenticated=authenticated,
        search_keyword=search_keyword,
    )
    if detail is not None or not authenticated or not browser_source_url:
        return detail, False
    detail, diagnostics = await capture_aweme_detail(browser_source_url, aweme_id)
    if detail is None:
        return None, False
    captured = dict(detail)
    captured["_codex_capture"] = {
        "method": "chrome_network_or_exact_active_video",
        "result_source": diagnostics.get("result_source"),
        "elapsed_seconds": diagnostics.get("elapsed_seconds"),
        "page_url": diagnostics.get("page_url"),
    }
    return captured, True


async def _resolve_source_async(url: str, backend_root: Path) -> tuple[str, str]:
    immediate_id = aweme_id_from_url(url)
    if immediate_id:
        return immediate_id, canonical_url(immediate_id)

    modules, config, cookie_manager = _backend_runtime(backend_root)
    normalized = url
    async with modules["DouyinAPIClient"](
        cookie_manager.get_cookies(), proxy=config.get("proxy")
    ) as api_client:
        if modules["is_short_url"](normalized):
            normalized = modules["normalize_short_url"](normalized)
            normalized = await api_client.resolve_short_url(normalized)
            if not normalized:
                raise CaptureError("抖音短链解析失败。")

    parsed = modules["URLParser"].parse(normalized)
    aweme_id = str((parsed or {}).get("aweme_id") or "")
    if not re.fullmatch(r"\d{15,20}", aweme_id):
        aweme_id = aweme_id_from_url(normalized) or ""
    if not aweme_id:
        raise CaptureError(f"解析后的链接没有单视频作品 ID：{normalized}")
    return aweme_id, canonical_url(aweme_id)


def resolve_short_url_anonymous(short_url: str) -> tuple[str, str]:
    """Expand one public short URL without loading cookies or backend API state."""
    request = urllib.request.Request(
        short_url,
        headers={"User-Agent": ANONYMOUS_MOBILE_USER_AGENT},
        method="GET",
    )
    try:
        with urllib.request.urlopen(request, timeout=10) as response:
            resolved = response.geturl()
    except (urllib.error.HTTPError, urllib.error.URLError, TimeoutError, OSError) as exc:
        raise CaptureError(
            "抖音短链匿名展开失败；不会使用登录态或启动浏览器："
            f"{type(exc).__name__}: {exc}"
        ) from exc
    aweme_id = aweme_id_from_url(resolved) or ""
    if not re.fullmatch(r"\d{15,20}", aweme_id):
        raise CaptureError(f"匿名展开后的短链没有单视频作品 ID：{resolved}")
    return aweme_id, canonical_url(aweme_id)


def resolve_source(
    source: str, backend_root: Path, alias_root: Path | None = None
) -> tuple[str, str, str]:
    extracted_url = extract_douyin_url(source)
    extracted_path = urllib.parse.urlparse(extracted_url).path.lower()
    if any(token in extracted_path for token in ("/note/", "/gallery/", "/slides/")):
        raise CaptureError("当前极速知识入库仅接受普通单视频，图文作品已拒绝。")
    if alias_root is not None and is_short_douyin_url(extracted_url):
        cached = load_short_alias(alias_root, extracted_url)
        if cached is not None:
            return extracted_url, cached[0], cached[1]
    immediate_id = aweme_id_from_url(extracted_url)
    if immediate_id:
        aweme_id, resolved = immediate_id, canonical_url(immediate_id)
    elif is_short_douyin_url(extracted_url):
        aweme_id, resolved = resolve_short_url_anonymous(extracted_url)
    else:
        raise CaptureError(f"链接没有单视频作品 ID：{extracted_url}")
    if alias_root is not None:
        save_short_alias(alias_root, extracted_url, aweme_id)
    return extracted_url, aweme_id, resolved


def select_anonymous_video_id(video: dict[str, Any]) -> str:
    """Choose the smallest public audio-bearing rendition identifier."""
    def bitrate_value(item: dict[str, Any]) -> int:
        try:
            value = int(item.get("bit_rate") or 0)
        except (TypeError, ValueError):
            return 2**63 - 1
        return value if value > 0 else 2**63 - 1

    rates = video.get("bit_rate")
    ordered_rates = sorted(
        (item for item in rates if isinstance(item, dict))
        if isinstance(rates, list)
        else [],
        key=bitrate_value,
    )
    addresses: list[Any] = [
        *(item.get("play_addr") for item in ordered_rates),
        video.get("play_addr_h264"),
        video.get("play_addr"),
    ]
    for address in addresses:
        video_id = str(address.get("uri") or "") if isinstance(address, dict) else ""
        if re.fullmatch(r"[A-Za-z0-9_-]{16,200}", video_id):
            return video_id
    raise CaptureError("匿名分享页没有提供可验证的视频播放标识。")


def parse_anonymous_share_page(html_text: str, aweme_id: str) -> tuple[dict[str, Any], str]:
    """Parse one exact public video from Douyin's mobile share-page SSR payload."""
    assignment = _ROUTER_ASSIGNMENT_RE.search(html_text)
    if assignment is None:
        raise CaptureError("抖音匿名分享页缺少 ROUTER_DATA，拒绝进入登录或浏览器降级。")
    payload = html_text[assignment.end() :]
    try:
        router_data, consumed = json.JSONDecoder().raw_decode(payload)
    except (TypeError, ValueError, json.JSONDecodeError) as exc:
        raise CaptureError(f"抖音匿名分享页 ROUTER_DATA 无法解析：{exc}") from exc
    if not re.match(r"\s*;?\s*</script\s*>", payload[consumed:], flags=re.IGNORECASE):
        raise CaptureError("抖音匿名分享页 ROUTER_DATA 未闭合。")
    loader_data = router_data.get("loaderData") if isinstance(router_data, dict) else None
    if not isinstance(loader_data, dict):
        raise CaptureError("抖音匿名分享页缺少 loaderData。")

    exact_item: dict[str, Any] | None = None
    for key, value in loader_data.items():
        if not str(key).endswith("/page") or not isinstance(value, dict):
            continue
        response = value.get("videoInfoRes")
        items = response.get("item_list") if isinstance(response, dict) else None
        for item in items if isinstance(items, list) else []:
            if (
                isinstance(item, dict)
                and str(item.get("aweme_id") or "") == aweme_id
            ):
                exact_item = item
                break
        if exact_item is not None:
            break
    if exact_item is None:
        raise CaptureError(f"匿名分享页没有返回目标作品 {aweme_id}。")
    if exact_item.get("images"):
        raise CaptureError("当前极速知识入库仅接受普通单视频，图文作品已拒绝。")
    video = exact_item.get("video")
    if not isinstance(video, dict):
        raise CaptureError("匿名分享页返回的目标作品不是普通视频。")
    video_id = select_anonymous_video_id(video)
    play_url = ANONYMOUS_PLAY_URL.format(
        video_id=urllib.parse.quote(video_id, safe="")
    )
    return exact_item, play_url


def fetch_anonymous_share_detail(
    aweme_id: str,
) -> tuple[dict[str, Any], str, str]:
    """Fetch public metadata without cookies, account state, or a browser."""
    share_url = ANONYMOUS_SHARE_URL.format(aweme_id=aweme_id)
    request = urllib.request.Request(
        share_url,
        headers={
            "User-Agent": ANONYMOUS_MOBILE_USER_AGENT,
            "Accept": "text/html,application/xhtml+xml",
        },
        method="GET",
    )
    try:
        with urllib.request.urlopen(request, timeout=10) as response:
            status = int(response.getcode() or 0)
            payload = response.read(MAX_SHARE_PAGE_BYTES + 1)
    except (urllib.error.HTTPError, urllib.error.URLError, TimeoutError, OSError) as exc:
        raise CaptureError(
            "抖音匿名分享页请求失败；本流程不会使用登录态或启动浏览器："
            f"{type(exc).__name__}: {exc}"
        ) from exc
    if status != 200:
        raise CaptureError(f"抖音匿名分享页返回 HTTP {status}。")
    if len(payload) > MAX_SHARE_PAGE_BYTES:
        raise CaptureError("抖音匿名分享页超过安全大小限制。")
    try:
        html_text = payload.decode("utf-8", errors="strict")
    except UnicodeDecodeError as exc:
        raise CaptureError("抖音匿名分享页不是有效 UTF-8。") from exc
    detail, play_url = parse_anonymous_share_page(html_text, aweme_id)
    return detail, play_url, share_url


async def _fetch_and_download_async(
    aweme_id: str,
    backend_root: Path,
    video_path: Path,
    search_keyword: str | None = None,
    browser_source_url: str | None = None,
) -> tuple[dict[str, Any], float, float, bool]:
    from chrome_douyin import external_cookie_path

    modules, config, cookie_manager = _backend_runtime(backend_root)
    video_path.parent.mkdir(parents=True, exist_ok=True)
    config.update(path=str(video_path.parent))

    async with modules["DouyinAPIClient"](
        cookie_manager.get_cookies(), proxy=config.get("proxy")
    ) as api_client:
        metadata_started = time.perf_counter()
        raw_metadata, browser_used = await video_detail_with_browser_fallback(
            api_client,
            aweme_id,
            authenticated=bool(cookie_manager.get_cookies()),
            search_keyword=search_keyword,
            browser_source_url=browser_source_url,
        )
        metadata_elapsed = time.perf_counter() - metadata_started
        if not isinstance(raw_metadata, dict) or not raw_metadata:
            if cookie_manager.get_cookies():
                raise CaptureError(
                    "抖音在已加载登录态后仍未返回作品详情；登录态可能已失效，"
                    "也可能是作品不可用、内容类型不支持或网络请求失败。"
                )
            raise AuthRequiredError(
                "auth_required：抖音没有向匿名请求返回作品（也可能是作品不可用或请求受限）。"
                "流程不会弹出浏览器；"
                f"请通过 DOUYIN_COOKIE 环境变量或外部文件 {external_cookie_path()} 提供登录态。"
            )
        returned_id = str(raw_metadata.get("aweme_id") or "")
        if returned_id != aweme_id:
            raise CaptureError(
                f"元数据作品 ID 不匹配：请求 {aweme_id}，返回 {returned_id or '空'}。"
            )

        file_manager = modules["FileManager"](str(video_path.parent))
        downloader = modules["VideoDownloader"](
            config, api_client, file_manager, cookie_manager, database=None
        )
        if downloader._detect_media_type(raw_metadata) != "video":
            raise CaptureError("当前极速知识入库仅接受普通单视频，图文作品已拒绝。")
        playable = downloader._build_no_watermark_url(raw_metadata)
        if not playable:
            raise CaptureError("后端没有找到可播放的无水印视频地址。")
        video_url, video_headers = playable

        download_started = time.perf_counter()
        session = await api_client.get_session()
        downloaded = await downloader._download_with_retry(
            video_url, video_path, session, headers=video_headers
        )
        download_elapsed = time.perf_counter() - download_started
        if not downloaded or not video_path.is_file() or video_path.stat().st_size <= 0:
            raise CaptureError("视频下载失败或得到空文件。")
    return raw_metadata, metadata_elapsed, download_elapsed, browser_used


def fetch_and_download(
    aweme_id: str,
    backend_root: Path,
    video_path: Path,
    search_keyword: str | None = None,
    browser_source_url: str | None = None,
) -> tuple[dict[str, Any], float, float, bool]:
    from chrome_douyin import external_cookie_path

    try:
        with contextlib.redirect_stdout(sys.stderr):
            return asyncio.run(
                _fetch_and_download_async(
                    aweme_id,
                    backend_root,
                    video_path,
                    search_keyword=search_keyword,
                    browser_source_url=browser_source_url,
                )
            )
    except CaptureError:
        raise
    except Exception as exc:
        message = str(exc)
        if "LoginRequired" in type(exc).__name__ or "登录" in message:
            raise AuthRequiredError(
                "auth_required：抖音要求登录。流程不会弹出浏览器；"
                f"请通过 DOUYIN_COOKIE 环境变量或外部文件 {external_cookie_path()} 提供登录态。"
            ) from exc
        raise CaptureError(
            f"抖音采集后端失败：{type(exc).__name__}: {message}"
        ) from exc


def raw_duration_seconds(raw: dict[str, Any]) -> float:
    video = raw.get("video") or {}
    candidates = ((video.get("duration"), True), (raw.get("duration"), True))
    for candidate, is_milliseconds in candidates:
        try:
            value = float(candidate)
        except (TypeError, ValueError):
            continue
        if math.isfinite(value) and value > 0:
            # Douyin's aweme payload stores duration in milliseconds.
            return value / 1000.0 if is_milliseconds else value
    raise CaptureError("抖音元数据没有有效的视频时长，拒绝进入 ASR。")


def normalized_metadata(
    raw: dict[str, Any], aweme_id: str, source_url: str
) -> dict[str, Any]:
    author = raw.get("author") if isinstance(raw.get("author"), dict) else {}
    video = raw.get("video") if isinstance(raw.get("video"), dict) else {}
    create_time = raw.get("create_time")
    try:
        created_at = datetime.fromtimestamp(float(create_time)).astimezone().isoformat()
    except (TypeError, ValueError, OSError, OverflowError):
        created_at = None
    text_extra = raw.get("text_extra") if isinstance(raw.get("text_extra"), list) else []
    tags = []
    for item in text_extra:
        if isinstance(item, dict):
            name = str(item.get("hashtag_name") or "").strip()
            if name and name not in tags:
                tags.append(name)
    return {
        "schema_version": "1",
        "platform": "douyin",
        "aweme_id": aweme_id,
        "source_key": f"douyin:{aweme_id}",
        "canonical_url": source_url,
        "title": str(raw.get("desc") or "").strip(),
        "author": {
            "nickname": str(author.get("nickname") or "").strip(),
            "uid": str(author.get("uid") or "").strip(),
            "sec_uid": str(author.get("sec_uid") or "").strip(),
        },
        "created_at": created_at,
        "duration_seconds": round(raw_duration_seconds(raw), 3),
        "width": video.get("width"),
        "height": video.get("height"),
        "hashtags": tags,
    }


_DURATION_RE = re.compile(r"Duration:\s*(\d+):(\d+):(\d+(?:\.\d+)?)")


def ffmpeg_executable(backend_root: Path | None = None) -> str:
    """Resolve FFmpeg from the backend venv, independent of caller Python."""
    try:
        import imageio_ffmpeg

        executable = imageio_ffmpeg.get_ffmpeg_exe()
    except ImportError:
        executable = ""
    if not executable and backend_root is not None:
        python = backend_root / ".venv" / (
            "Scripts/python.exe" if os.name == "nt" else "bin/python"
        )
        if not python.is_file():
            raise CaptureError("抖音后端 venv 不存在；请先运行 setup.ps1。")
        process = subprocess.run(
            [
                str(python),
                "-c",
                "import imageio_ffmpeg; print(imageio_ffmpeg.get_ffmpeg_exe())",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            errors="replace",
            check=False,
        )
        if process.returncode != 0:
            raise CaptureError(
                "后端 venv 无法加载 imageio-ffmpeg；请重跑 setup.ps1："
                + process.stderr.strip()[-500:]
            )
        executable = process.stdout.strip().splitlines()[-1] if process.stdout.strip() else ""
    elif not executable:
        raise CaptureError("缺少 imageio-ffmpeg；请先运行 setup.ps1。")
    if not Path(executable).is_file():
        raise CaptureError(f"imageio-ffmpeg 没有提供可执行文件：{executable}")
    return executable


def probe_video_duration(ffmpeg: str, video_path: Path) -> float:
    process = subprocess.run(
        [ffmpeg, "-nostdin", "-hide_banner", "-i", str(video_path)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        encoding="utf-8",
        errors="replace",
        check=False,
    )
    match = _DURATION_RE.search(process.stderr)
    if not match:
        raise CaptureError("FFmpeg 无法读取下载视频的时长或容器无效。")
    hours, minutes, seconds = match.groups()
    duration = int(hours) * 3600 + int(minutes) * 60 + float(seconds)
    if not math.isfinite(duration) or duration <= 0:
        raise CaptureError("FFmpeg 返回了无效视频时长。")
    return duration


def extract_pcm_audio(ffmpeg: str, video_path: Path, audio_path: Path) -> None:
    audio_path.parent.mkdir(parents=True, exist_ok=True)
    process = subprocess.run(
        [
            ffmpeg,
            "-nostdin",
            "-hide_banner",
            "-loglevel",
            "error",
            "-n",
            "-i",
            str(video_path),
            "-map",
            "0:a:0",
            "-vn",
            "-ac",
            "1",
            "-ar",
            "16000",
            "-c:a",
            "pcm_s16le",
            str(audio_path),
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        encoding="utf-8",
        errors="replace",
        check=False,
    )
    if process.returncode != 0 or not audio_path.is_file() or audio_path.stat().st_size <= 44:
        detail = process.stderr.strip()[-800:]
        raise CaptureError(f"FFmpeg 提取音频失败：{detail or '没有有效 WAV 输出'}")


def stream_video_and_extract_pcm(
    ffmpeg: str,
    video_url: str,
    share_url: str,
    video_path: Path,
    audio_path: Path,
) -> None:
    """Consume the public stream once while writing both archive video and PCM."""
    video_path.parent.mkdir(parents=True, exist_ok=True)
    audio_path.parent.mkdir(parents=True, exist_ok=True)
    try:
        process = subprocess.run(
            [
                ffmpeg,
                "-nostdin",
                "-hide_banner",
                "-loglevel",
                "error",
                "-n",
                "-rw_timeout",
                "15000000",
                "-reconnect",
                "1",
                "-reconnect_streamed",
                "1",
                "-reconnect_delay_max",
                "2",
                "-user_agent",
                ANONYMOUS_MOBILE_USER_AGENT,
                "-referer",
                share_url,
                "-i",
                video_url,
                "-map",
                "0:v:0",
                "-map",
                "0:a?",
                "-c",
                "copy",
                str(video_path),
                "-map",
                "0:a:0",
                "-vn",
                "-ac",
                "1",
                "-ar",
                "16000",
                "-c:a",
                "pcm_s16le",
                str(audio_path),
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=600,
            check=False,
        )
    except subprocess.TimeoutExpired as exc:
        raise CaptureError("匿名视频流处理超时；不会降级到登录或浏览器。") from exc
    video_ok = video_path.is_file() and video_path.stat().st_size > 0
    audio_ok = audio_path.is_file() and audio_path.stat().st_size > 44
    if process.returncode != 0 or not video_ok or not audio_ok:
        detail = process.stderr.strip()[-800:]
        raise CaptureError(
            "匿名视频流下载/抽音频失败："
            f"{detail or '没有同时得到有效视频和 PCM'}"
        )


def wav_duration_seconds(audio_path: Path) -> float:
    try:
        with wave.open(str(audio_path), "rb") as handle:
            channels = handle.getnchannels()
            sample_width = handle.getsampwidth()
            sample_rate = handle.getframerate()
            frames = handle.getnframes()
    except (OSError, wave.Error) as exc:
        raise CaptureError(f"WAV 文件不可读：{exc}") from exc
    if channels != 1 or sample_width != 2 or sample_rate != 16000 or frames <= 0:
        raise CaptureError(
            "音频规格不符合 16 kHz / mono / PCM s16le："
            f"rate={sample_rate}, channels={channels}, width={sample_width}, frames={frames}"
        )
    return frames / sample_rate


def enforce_media_duration_gate(
    metadata_seconds: float, video_seconds: float, audio_seconds: float
) -> dict[str, Any]:
    metadata_tolerance = max(2.0, metadata_seconds * 0.02)
    audio_tolerance = max(0.75, video_seconds * 0.005)
    metadata_delta = abs(metadata_seconds - video_seconds)
    audio_delta = abs(video_seconds - audio_seconds)
    if metadata_delta > metadata_tolerance:
        raise CaptureError(
            "元数据与视频容器时长差异过大："
            f"metadata={metadata_seconds:.3f}s, video={video_seconds:.3f}s。"
        )
    if audio_delta > audio_tolerance:
        raise CaptureError(
            "视频与提取音频时长差异过大："
            f"video={video_seconds:.3f}s, audio={audio_seconds:.3f}s。"
        )
    return {
        "status": "passed",
        "metadata_seconds": round(metadata_seconds, 3),
        "video_seconds": round(video_seconds, 3),
        "audio_seconds": round(audio_seconds, 3),
        "metadata_video_delta_seconds": round(metadata_delta, 3),
        "video_audio_delta_seconds": round(audio_delta, 3),
        "metadata_video_tolerance_seconds": round(metadata_tolerance, 3),
        "video_audio_tolerance_seconds": round(audio_tolerance, 3),
    }


def load_bilibili_asr_primitives(project_root: Path) -> Any:
    module_path = (
        project_root
        / ".agents"
        / "skills"
        / "bilibili-content-ingest"
        / "scripts"
        / "transcribe_audio.py"
    )
    if not module_path.is_file():
        raise CaptureError(f"找不到复用的本地 ASR 实现：{module_path}")
    spec = importlib.util.spec_from_file_location("bilibili_asr_primitives", module_path)
    if spec is None or spec.loader is None:
        raise CaptureError("无法加载 Bilibili ASR primitives。")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    for name in ("transcribe", "device_candidates", "sanitize_asr_timeline", "render_srt"):
        if not callable(getattr(module, name, None)):
            raise CaptureError(f"Bilibili ASR primitive 缺失：{name}")
    return module


def _text_timestamp(seconds: float) -> str:
    total = max(0, int(seconds))
    hours, remainder = divmod(total, 3600)
    minutes, secs = divmod(remainder, 60)
    return f"{hours:02d}:{minutes:02d}:{secs:02d}"


def render_transcript_txt(segments: Iterable[dict[str, Any]]) -> str:
    lines = [
        "# 自动语音转写（未经人工校对）",
        "",
        "> 来源为抖音视频本地语音识别；数字、姓名和专有名词请回看原视频核对。",
        "",
    ]
    lines.extend(f"[{_text_timestamp(float(item['start']))}] {item['text']}" for item in segments)
    return "\n".join(lines).rstrip() + "\n"


def run_local_asr(
    project_root: Path,
    audio_path: Path,
    profile: str,
    device: str,
    compute_type: str | None,
) -> tuple[list[dict[str, Any]], dict[str, Any], list[str], dict[str, Any]]:
    primitives = load_bilibili_asr_primitives(project_root)
    beam_size = 5 if profile == "quality" else 1
    batch_size = 1
    candidates = primitives.device_candidates(device, compute_type)
    segments, metadata, failures = primitives.transcribe(
        audio_path=audio_path,
        model_name=DEFAULT_MODEL,
        model_root=project_root / "tools" / "asr-models",
        candidates=candidates,
        language=DEFAULT_LANGUAGE,
        beam_size=beam_size,
        batch_size=batch_size,
        initial_prompt=DEFAULT_PROMPT,
    )
    audio_seconds = wav_duration_seconds(audio_path)
    # transcribe() already sanitizes against faster-whisper's measured duration;
    # sanitize once more against the independently measured PCM duration.
    segments, extra_warnings = primitives.sanitize_asr_timeline(segments, audio_seconds)
    metadata = dict(metadata)
    metadata["timeline_warnings"] = [
        *metadata.get("timeline_warnings", []),
        *extra_warnings,
    ]
    asr_seconds = float(metadata.get("duration_seconds") or 0.0)
    tolerance_fn: Callable[[float], float] | None = getattr(
        primitives, "asr_duration_tolerance", None
    )
    tolerance = tolerance_fn(audio_seconds) if tolerance_fn else max(0.25, audio_seconds * 0.001)
    if not math.isfinite(asr_seconds) or abs(asr_seconds - audio_seconds) > tolerance:
        raise CaptureError(
            "ASR 解码时长与 PCM 音频不一致："
            f"asr={asr_seconds:.3f}s, audio={audio_seconds:.3f}s, tolerance={tolerance:.3f}s。"
        )
    gate = {
        "status": "passed",
        "audio_seconds": round(audio_seconds, 3),
        "asr_seconds": round(asr_seconds, 3),
        "delta_seconds": round(abs(asr_seconds - audio_seconds), 3),
        "tolerance_seconds": round(tolerance, 3),
    }
    return segments, metadata, failures, gate


def asr_runtime_identity(project_root: Path) -> tuple[str, str]:
    lock_path = (
        project_root
        / ".agents"
        / "skills"
        / "douyin-content-ingest"
        / "references"
        / "runtime-requirements.lock"
    )
    model_ref = (
        project_root
        / "tools"
        / "asr-models"
        / "models--mobiuslabsgmbh--faster-whisper-large-v3-turbo"
        / "refs"
        / "main"
    )
    if not lock_path.is_file():
        raise CaptureError(f"ASR 运行时锁文件缺失：{lock_path}")
    if not model_ref.is_file():
        raise CaptureError(f"ASR 模型快照引用缺失：{model_ref}")
    snapshot = model_ref.read_text(encoding="utf-8").strip()
    if not re.fullmatch(r"[0-9a-f]{40,64}", snapshot):
        raise CaptureError("ASR 模型快照引用格式无效。")
    return file_sha256(lock_path), snapshot


def asr_fingerprint(
    project_root: Path,
    audio_path: Path,
    profile: str,
    device: str,
    compute_type: str | None,
    asr_metadata: dict[str, Any],
) -> tuple[str, dict[str, Any]]:
    primitive_path = (
        project_root
        / ".agents"
        / "skills"
        / "bilibili-content-ingest"
        / "scripts"
        / "transcribe_audio.py"
    )
    runtime_lock_sha256, model_snapshot = asr_runtime_identity(project_root)
    config = {
        "fingerprint_schema_version": "1",
        "pipeline_version": PIPELINE_VERSION,
        "audio_sha256": file_sha256(audio_path),
        "primitive_sha256": file_sha256(primitive_path),
        "runtime_lock_sha256": runtime_lock_sha256,
        "model": DEFAULT_MODEL,
        "model_snapshot": model_snapshot,
        "profile": profile,
        "beam_size": 5 if profile == "quality" else 1,
        "batch_size": 1,
        "language": DEFAULT_LANGUAGE,
        "initial_prompt_sha256": hashlib.sha256(DEFAULT_PROMPT.encode("utf-8")).hexdigest(),
        "requested_device": device,
        "requested_compute_type": compute_type,
        "effective_device": asr_metadata.get("device"),
        "effective_compute_type": asr_metadata.get("compute_type"),
        "effective_inference_mode": asr_metadata.get("inference_mode"),
    }
    return hashlib.sha256(canonical_json_bytes(config)).hexdigest(), config


def _validate_segment_timeline(segments: Any, duration_seconds: float) -> bool:
    if not isinstance(segments, list) or not segments or duration_seconds <= 0:
        return False
    previous_end = 0.0
    for item in segments:
        if not isinstance(item, dict) or not str(item.get("text") or "").strip():
            return False
        try:
            start = float(item["start"])
            end = float(item["end"])
        except (KeyError, TypeError, ValueError):
            return False
        if (
            not math.isfinite(start)
            or not math.isfinite(end)
            or start < previous_end
            or end <= start
            or end > duration_seconds + 0.001
        ):
            return False
        previous_end = end
    return True


def validate_capture(
    capture_dir: Path,
    expected_aweme_id: str,
    requested_profile: str | None = None,
    project_root: Path | None = None,
) -> tuple[bool, str]:
    """Strictly validate a completed immutable capture without mutating it."""
    if not capture_dir.is_dir() or ".partial-" in capture_dir.name:
        return False, "not_a_completed_directory"
    artifact_path = capture_dir / "douyin-artifacts.json"
    if not artifact_path.is_file():
        return False, "missing_douyin_artifacts"
    try:
        artifacts = json.loads(artifact_path.read_text(encoding="utf-8"))
        request = json.loads((capture_dir / "request.json").read_text(encoding="utf-8"))
        metadata = json.loads((capture_dir / "metadata.json").read_text(encoding="utf-8"))
        source_response = json.loads(
            (capture_dir / "source-response.json").read_text(encoding="utf-8")
        )
        transcript = json.loads((capture_dir / "transcript.json").read_text(encoding="utf-8"))
        asr = json.loads((capture_dir / "asr-artifacts.json").read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        return False, f"invalid_json:{type(exc).__name__}"

    expected_key = f"douyin:{expected_aweme_id}"
    if artifacts.get("status") != "capture_complete":
        return False, "status_not_complete"
    if artifacts.get("pipeline_version") != PIPELINE_VERSION:
        return False, "pipeline_version_mismatch"
    downloader = artifacts.get("downloader")
    if not isinstance(downloader, dict) or downloader.get("commit") != PINNED_BACKEND_COMMIT:
        return False, "downloader_commit_mismatch"
    if downloader.get("video_quality") not in {"lowest", "540p"}:
        return False, "downloader_video_quality_mismatch"
    acquisition = artifacts.get("acquisition")
    if acquisition is not None:
        if not isinstance(acquisition, dict) or (
            acquisition.get("method") != "anonymous_iesdouyin_ssr_aweme_uri"
            or acquisition.get("cookies_used") is not False
            or acquisition.get("browser_used") is not False
            or acquisition.get("single_pass_media_and_pcm") is not True
        ):
            return False, "invalid_anonymous_acquisition_record"
        if downloader.get("used_for_media_acquisition") is not False:
            return False, "invalid_backend_usage_record"
    if str(source_response.get("aweme_id") or "") != expected_aweme_id:
        return False, "source_response_aweme_id_mismatch"
    for document in (artifacts, request, metadata, transcript, asr):
        if str(document.get("aweme_id") or "") != expected_aweme_id:
            return False, "aweme_id_mismatch"
        if document.get("source_key") != expected_key:
            return False, "source_key_mismatch"
    fingerprint = artifacts.get("asr_fingerprint")
    if not re.fullmatch(r"[0-9a-f]{64}", str(fingerprint or "")):
        return False, "invalid_asr_fingerprint"
    if transcript.get("asr_fingerprint") != fingerprint or asr.get("asr_fingerprint") != fingerprint:
        return False, "asr_fingerprint_mismatch"
    capture_profile = request.get("profile")
    if capture_profile not in {"fast", "quality"}:
        return False, "invalid_capture_profile"
    if requested_profile is not None and capture_profile != requested_profile:
        return False, "capture_profile_mismatch"
    if request.get("video_quality") not in {"lowest", "540p"}:
        return False, "video_quality_mismatch"
    request_method = request.get("acquisition_method")
    if request_method is not None and (
        request_method != "anonymous_iesdouyin_ssr_aweme_uri"
        or request.get("browser_fallback") is not False
        or request.get("login_state_used") is not False
    ):
        return False, "invalid_anonymous_request_record"

    files = artifacts.get("files")
    if not isinstance(files, dict):
        return False, "invalid_file_ledger"
    for relative in REQUIRED_CAPTURE_FILES:
        path = capture_dir / Path(relative)
        record = files.get(relative)
        if not path.is_file() or not isinstance(record, dict):
            return False, f"missing:{relative}"
        try:
            expected_size = int(record["size_bytes"])
            expected_hash = str(record["sha256"])
        except (KeyError, TypeError, ValueError):
            return False, f"invalid_ledger:{relative}"
        if path.stat().st_size != expected_size or file_sha256(path) != expected_hash:
            return False, f"digest_mismatch:{relative}"

    reuse_record = artifacts.get("asr_reuse")
    if reuse_record is not None:
        if not isinstance(reuse_record, dict):
            return False, "invalid_asr_reuse_record"
        reuse_status = reuse_record.get("status")
        if reuse_status not in {"executed", "reused_byte_identical_pcm"}:
            return False, "invalid_asr_reuse_status"
        if reuse_status == "reused_byte_identical_pcm":
            reuse_source = str(reuse_record.get("source_capture") or "")
            expected_prefix = f"raw/douyin/{expected_aweme_id}/"
            if (
                not reuse_source.startswith(expected_prefix)
                or ".partial-" in reuse_source
                or request.get("asr_reuse_allowed") is not True
            ):
                return False, "invalid_asr_reuse_source"
            asr_reuse = asr.get("reuse")
            if (
                not isinstance(asr_reuse, dict)
                or asr_reuse.get("status") != reuse_status
                or asr_reuse.get("source_capture") != reuse_source
                or asr_reuse.get("audio_sha256")
                != files["audio/seg_000.wav"]["sha256"]
            ):
                return False, "asr_reuse_provenance_mismatch"

    fingerprint_input = asr.get("fingerprint_input")
    if not isinstance(fingerprint_input, dict):
        return False, "missing_fingerprint_input"
    canonical_fingerprint = hashlib.sha256(
        canonical_json_bytes(fingerprint_input)
    ).hexdigest()
    if canonical_fingerprint != fingerprint:
        return False, "asr_fingerprint_canonical_mismatch"
    effective_project_root = (project_root or project_root_from_script()).resolve()
    primitive_path = (
        effective_project_root
        / ".agents"
        / "skills"
        / "bilibili-content-ingest"
        / "scripts"
        / "transcribe_audio.py"
    )
    if not primitive_path.is_file():
        return False, "missing_asr_primitive"
    try:
        runtime_lock_sha256, model_snapshot = asr_runtime_identity(
            effective_project_root
        )
    except CaptureError as exc:
        return False, f"asr_runtime_identity_invalid:{exc}"
    asr_result = asr.get("result")
    if not isinstance(asr_result, dict):
        return False, "missing_asr_result"
    expected_fingerprint_fields = {
        "fingerprint_schema_version": "1",
        "pipeline_version": PIPELINE_VERSION,
        "audio_sha256": files["audio/seg_000.wav"]["sha256"],
        "primitive_sha256": file_sha256(primitive_path),
        "runtime_lock_sha256": runtime_lock_sha256,
        "model": DEFAULT_MODEL,
        "model_snapshot": model_snapshot,
        "profile": capture_profile,
        "beam_size": 5 if capture_profile == "quality" else 1,
        # batch_size=1 intentionally keeps both profiles on the sequential
        # faster-whisper path; quality changes beam search, not batching.
        "batch_size": 1,
        "language": DEFAULT_LANGUAGE,
        "initial_prompt_sha256": hashlib.sha256(
            DEFAULT_PROMPT.encode("utf-8")
        ).hexdigest(),
        "requested_device": request.get("requested_device"),
        "requested_compute_type": request.get("requested_compute_type"),
        "effective_device": asr_result.get("device"),
        "effective_compute_type": asr_result.get("compute_type"),
        "effective_inference_mode": asr_result.get("inference_mode"),
    }
    if fingerprint_input != expected_fingerprint_fields:
        return False, "asr_fingerprint_input_mismatch"

    try:
        audio_seconds = wav_duration_seconds(capture_dir / "audio" / "seg_000.wav")
    except CaptureError:
        return False, "invalid_audio"
    if not _validate_segment_timeline(transcript.get("segments"), audio_seconds):
        return False, "invalid_transcript_timeline"
    return True, "complete"


def find_reusable_capture(
    raw_root: Path,
    aweme_id: str,
    requested_profile: str | None = None,
    project_root: Path | None = None,
) -> Path | None:
    item_root = raw_root / aweme_id
    if not item_root.is_dir():
        return None
    candidates = sorted(
        (
            path
            for path in item_root.iterdir()
            if path.is_dir() and ".partial-" not in path.name
        ),
        key=lambda path: path.name,
        reverse=True,
    )
    for candidate in candidates:
        valid, _ = validate_capture(
            candidate,
            aweme_id,
            requested_profile=requested_profile,
            project_root=project_root,
        )
        if valid:
            return candidate
    return None


def find_reusable_asr_capture(
    raw_root: Path,
    aweme_id: str,
    audio_path: Path,
    *,
    profile: str,
    requested_device: str,
    requested_compute_type: str | None,
    project_root: Path,
) -> Path | None:
    """Find a validated capture with byte-identical PCM and ASR configuration."""
    item_root = raw_root / aweme_id
    if not item_root.is_dir():
        return None
    audio_hash = file_sha256(audio_path)
    candidates = sorted(
        (
            path
            for path in item_root.iterdir()
            if path.is_dir() and ".partial-" not in path.name
        ),
        key=lambda path: path.name,
        reverse=True,
    )
    for candidate in candidates:
        try:
            request = json.loads((candidate / "request.json").read_text(encoding="utf-8"))
            artifacts = json.loads(
                (candidate / "douyin-artifacts.json").read_text(encoding="utf-8")
            )
            asr = json.loads(
                (candidate / "asr-artifacts.json").read_text(encoding="utf-8")
            )
        except (OSError, json.JSONDecodeError):
            continue
        files = artifacts.get("files") if isinstance(artifacts, dict) else None
        audio_record = files.get("audio/seg_000.wav") if isinstance(files, dict) else None
        if not isinstance(audio_record, dict) or audio_record.get("sha256") != audio_hash:
            continue
        if (
            request.get("requested_device") != requested_device
            or request.get("requested_compute_type") != requested_compute_type
        ):
            continue
        if (
            not isinstance(asr.get("result"), dict)
            or not isinstance(asr.get("duration_gate"), dict)
            or not isinstance(asr.get("fingerprint_input"), dict)
        ):
            continue
        valid, _ = validate_capture(
            candidate,
            aweme_id,
            requested_profile=profile,
            project_root=project_root,
        )
        if not valid:
            continue
        return candidate
    return None


def reuse_asr_outputs(
    source_capture: Path,
    staging: Path,
    project_root: Path,
) -> tuple[dict[str, Any], dict[str, Any], list[str], dict[str, Any], str, dict[str, Any], str]:
    """Copy deterministic ASR products from a byte-identical validated source."""
    try:
        source_artifacts = json.loads(
            (source_capture / "douyin-artifacts.json").read_text(encoding="utf-8")
        )
    except (OSError, json.JSONDecodeError) as exc:
        raise CaptureError("ASR 复用源的文件账本不可读。") from exc
    ledger = source_artifacts.get("files")
    if not isinstance(ledger, dict):
        raise CaptureError("ASR 复用源缺少文件账本。")
    copied_names = (
        "transcript.txt",
        "transcript.srt",
        "transcript.json",
        "asr-artifacts.json",
    )
    for name in copied_names:
        record = ledger.get(name)
        if not isinstance(record, dict):
            raise CaptureError(f"ASR 复用源账本缺少 {name}。")
        shutil.copyfile(source_capture / name, staging / name)
        copied = staging / name
        if (
            copied.stat().st_size != int(record.get("size_bytes") or -1)
            or file_sha256(copied) != str(record.get("sha256") or "")
        ):
            raise CaptureError(f"ASR 复用复制校验失败：{name}")
    transcript = json.loads((staging / "transcript.json").read_text(encoding="utf-8"))
    asr_artifacts = json.loads(
        (staging / "asr-artifacts.json").read_text(encoding="utf-8")
    )
    source_relative = project_relative(source_capture, project_root)
    asr_artifacts["reuse"] = {
        "status": "reused_byte_identical_pcm",
        "source_capture": source_relative,
        "audio_sha256": file_sha256(staging / "audio" / "seg_000.wav"),
    }
    write_json(staging / "asr-artifacts.json", asr_artifacts)
    return (
        transcript,
        dict(asr_artifacts["result"]),
        list(asr_artifacts.get("fallback_failures") or []),
        dict(asr_artifacts["duration_gate"]),
        str(asr_artifacts["asr_fingerprint"]),
        dict(asr_artifacts["fingerprint_input"]),
        source_relative,
    )


def file_ledger(capture_dir: Path) -> dict[str, dict[str, Any]]:
    ledger: dict[str, dict[str, Any]] = {}
    for relative in REQUIRED_CAPTURE_FILES:
        path = capture_dir / Path(relative)
        if not path.is_file():
            raise CaptureError(f"打包前缺少必需文件：{relative}")
        ledger[relative] = {
            "size_bytes": path.stat().st_size,
            "sha256": file_sha256(path),
        }
    return ledger


def render_manifest(
    aweme_id: str,
    source_url: str,
    captured_at: str,
    metadata: dict[str, Any],
    media_gate: dict[str, Any],
    asr_metadata: dict[str, Any],
    asr_reused_from: str | None = None,
) -> str:
    lines = [
        "# 抖音采集清单",
        "",
        f"- Platform: `douyin`",
        f"- Source key: `douyin:{aweme_id}`",
        f"- Aweme ID: `{aweme_id}`",
        f"- Canonical URL: {source_url}",
        f"- Captured at: `{captured_at}`",
        "- Content status: `asr_complete`",
        "- Acquisition: `anonymous_iesdouyin_ssr_aweme_uri` (no login, no browser)",
        f"- Runtime commit: `{PINNED_BACKEND_COMMIT}`",
        f"- ASR model: `{asr_metadata.get('model', DEFAULT_MODEL)}`",
        f"- Title: {metadata.get('title') or '(无标题)' }",
        "",
        "## 时长完整性",
        "",
        f"- Metadata: `{media_gate['metadata_seconds']:.3f}s`",
        f"- Video container: `{media_gate['video_seconds']:.3f}s`",
        f"- Extracted PCM: `{media_gate['audio_seconds']:.3f}s`",
        "- Gate: `passed`",
        "",
        "## 规范产物",
        "",
    ]
    if asr_reused_from:
        lines[10:10] = [
            "- ASR execution: `reused_byte_identical_pcm`",
            f"- ASR source capture: `{asr_reused_from}`",
        ]
    lines.extend(f"- `{relative}`" for relative in REQUIRED_CAPTURE_FILES if relative != "manifest.md")
    lines.append("- `douyin-artifacts.json`")
    return "\n".join(lines).rstrip() + "\n"


def build_success_result(
    status: str,
    aweme_id: str,
    source_url: str,
    capture_dir: Path,
    project_root: Path,
    stages: dict[str, float],
    total_seconds: float,
) -> dict[str, Any]:
    relative_capture = project_relative(capture_dir, project_root)
    try:
        artifact_document = json.loads(
            (capture_dir / "douyin-artifacts.json").read_text(encoding="utf-8")
        )
    except (OSError, json.JSONDecodeError):
        artifact_document = {}
    asr_reuse = artifact_document.get("asr_reuse")
    if not isinstance(asr_reuse, dict):
        asr_reuse = {"status": "executed_or_legacy"}

    def rel(name: str) -> str:
        return project_relative(capture_dir / Path(name), project_root)

    return {
        "ok": True,
        "status": status,
        "platform": "douyin",
        "aweme_id": aweme_id,
        "source_key": f"douyin:{aweme_id}",
        "canonical_url": source_url,
        "capture_dir": relative_capture,
        "content_status": "asr_complete",
        "asr_reuse": asr_reuse,
        "artifacts": {
            "manifest": rel("manifest.md"),
            "metadata": rel("metadata.json"),
            "source_file": rel("transcript.txt"),
            "srt_file": rel("transcript.srt"),
            "transcript_json": rel("transcript.json"),
            "asr_artifacts": rel("asr-artifacts.json"),
            "douyin_artifacts": rel("douyin-artifacts.json"),
        },
        "timings": {
            "schema_version": TIMING_SCHEMA_VERSION,
            "stages_seconds": {
                name: round_seconds(stages.get(name, 0.0)) for name in STAGE_NAMES
            },
            "total_seconds": round_seconds(total_seconds),
        },
    }


def safe_remove_staging(staging: Path, raw_root: Path) -> None:
    """Remove only a pipeline-owned partial directory below the exact raw root."""
    try:
        resolved = staging.resolve()
        resolved.relative_to(raw_root.resolve())
    except (OSError, ValueError):
        return
    if ".partial-" not in staging.name:
        return
    shutil.rmtree(staging, ignore_errors=True)


def unique_capture_paths(raw_root: Path, aweme_id: str) -> tuple[Path, Path]:
    item_root = raw_root / aweme_id
    item_root.mkdir(parents=True, exist_ok=True)
    timestamp = datetime.now().astimezone().strftime("%Y%m%dT%H%M%S%f%z")
    final = item_root / timestamp
    while final.exists():
        final = item_root / f"{timestamp}-{uuid.uuid4().hex[:8]}"
    staging = item_root / f"{final.name}.partial-{uuid.uuid4().hex}"
    staging.mkdir(parents=False, exist_ok=False)
    return staging, final


def run_capture(args: argparse.Namespace) -> dict[str, Any]:
    project_root = Path(args.project_root).resolve()
    backend_root = Path(args.backend_root).resolve()
    raw_root = project_root / "raw" / "douyin"
    stages = empty_stage_timings()
    total_started = time.perf_counter()

    stage_started = time.perf_counter()
    extracted_url, aweme_id, source_url = resolve_source(
        args.source,
        backend_root,
        project_root / "work" / "douyin" / "url-aliases",
    )
    stages["resolve"] = time.perf_counter() - stage_started

    # Serialize expensive misses across chats. Cache lookup happens after the
    # lock so a waiter reuses the first process's completed snapshot.
    acquire_capture_lock(
        project_root / "work" / "douyin" / f".capture-{aweme_id}.lock"
    )

    cache_started = time.perf_counter()
    reusable = (
        None
        if args.force
        else find_reusable_capture(
            raw_root,
            aweme_id,
            requested_profile=args.profile,
            project_root=project_root,
        )
    )
    stages["cache_lookup"] = time.perf_counter() - cache_started
    if reusable is not None:
        package_started = time.perf_counter()
        stages["packaging"] = time.perf_counter() - package_started
        return build_success_result(
            "reuse_complete",
            aweme_id,
            source_url,
            reusable,
            project_root,
            stages,
            time.perf_counter() - total_started,
        )

    staging, final = unique_capture_paths(raw_root, aweme_id)
    try:
        captured_at = datetime.now().astimezone().isoformat()
        request = {
            "schema_version": "1",
            "platform": "douyin",
            "aweme_id": aweme_id,
            "source_key": f"douyin:{aweme_id}",
            "original_input": args.source,
            "extracted_url": extracted_url,
            "canonical_url": source_url,
            "profile": args.profile,
            "video_quality": "540p",
            "acquisition_method": "anonymous_iesdouyin_ssr_aweme_uri",
            "login_state_used": False,
            "requested_device": args.device,
            "requested_compute_type": args.compute_type,
            "asr_reuse_allowed": not args.rerun_asr,
            "requested_at": captured_at,
            "browser_fallback": False,
        }
        write_json(staging / "request.json", request)

        video_path = staging / "media" / "video.mp4"
        audio_path = staging / "audio" / "seg_000.wav"
        metadata_started = time.perf_counter()
        raw, play_url, share_url = fetch_anonymous_share_detail(aweme_id)
        stages["metadata"] = time.perf_counter() - metadata_started
        write_json(staging / "source-response.json", raw)
        metadata = normalized_metadata(raw, aweme_id, source_url)
        write_json(staging / "metadata.json", metadata)

        ffmpeg = ffmpeg_executable(backend_root)
        download_started = time.perf_counter()
        stream_video_and_extract_pcm(
            ffmpeg,
            play_url,
            share_url,
            video_path,
            audio_path,
        )
        stages["video_download"] = time.perf_counter() - download_started

        media_started = time.perf_counter()
        video_seconds = probe_video_duration(ffmpeg, video_path)
        audio_seconds = wav_duration_seconds(audio_path)
        media_gate = enforce_media_duration_gate(
            float(metadata["duration_seconds"]), video_seconds, audio_seconds
        )
        stages["media_validate_audio_extract"] = time.perf_counter() - media_started

        asr_started = time.perf_counter()
        reusable_asr = (
            None
            if args.rerun_asr
            else find_reusable_asr_capture(
                raw_root,
                aweme_id,
                audio_path,
                profile=args.profile,
                requested_device=args.device,
                requested_compute_type=args.compute_type,
                project_root=project_root,
            )
        )
        asr_reused_from: str | None = None
        reused_values = None
        if reusable_asr is not None:
            try:
                reused_values = reuse_asr_outputs(
                    reusable_asr, staging, project_root
                )
            except (CaptureError, OSError, ValueError, KeyError, json.JSONDecodeError):
                reused_values = None
        if reused_values is not None:
            (
                transcript,
                asr_metadata,
                asr_failures,
                asr_gate,
                fingerprint,
                fingerprint_input,
                asr_reused_from,
            ) = reused_values
        else:
            segments, asr_metadata, asr_failures, asr_gate = run_local_asr(
                project_root,
                audio_path,
                args.profile,
                args.device,
                args.compute_type,
            )
            fingerprint, fingerprint_input = asr_fingerprint(
                project_root,
                audio_path,
                args.profile,
                args.device,
                args.compute_type,
                asr_metadata,
            )
            transcript = {
                "schema_version": "1",
                "platform": "douyin",
                "aweme_id": aweme_id,
                "source_key": f"douyin:{aweme_id}",
                "canonical_url": source_url,
                "asr_fingerprint": fingerprint,
                "duration_seconds": round(audio_seconds, 3),
                "segments": segments,
                "asr": asr_metadata,
            }
            write_json(staging / "transcript.json", transcript)
            (staging / "transcript.txt").write_text(
                render_transcript_txt(segments), encoding="utf-8"
            )
            primitives = load_bilibili_asr_primitives(project_root)
            (staging / "transcript.srt").write_text(
                primitives.render_srt(segments), encoding="utf-8"
            )
            asr_artifacts = {
                "schema_version": "1",
                "platform": "douyin",
                "aweme_id": aweme_id,
                "source_key": f"douyin:{aweme_id}",
                "asr_fingerprint": fingerprint,
                "fingerprint_input": fingerprint_input,
                "result": asr_metadata,
                "duration_gate": asr_gate,
                "fallback_failures": asr_failures,
            }
            write_json(staging / "asr-artifacts.json", asr_artifacts)
        stages["local_asr"] = time.perf_counter() - asr_started

        packaging_started = time.perf_counter()
        (staging / "manifest.md").write_text(
            render_manifest(
                aweme_id,
                source_url,
                captured_at,
                metadata,
                media_gate,
                asr_metadata,
                asr_reused_from,
            ),
            encoding="utf-8",
        )
        ledger = file_ledger(staging)
        stages["packaging"] = time.perf_counter() - packaging_started
        capture_total = time.perf_counter() - total_started
        artifacts = {
            "schema_version": ARTIFACT_SCHEMA_VERSION,
            "status": "capture_complete",
            "content_status": "asr_complete",
            "platform": "douyin",
            "aweme_id": aweme_id,
            "source_key": f"douyin:{aweme_id}",
            "canonical_url": source_url,
            "captured_at": captured_at,
            "pipeline_version": PIPELINE_VERSION,
            "downloader": {
                "repository": "https://github.com/jiji262/douyin-downloader.git",
                "commit": PINNED_BACKEND_COMMIT,
                "used_for_media_acquisition": False,
                "video_quality": "540p",
            },
            "acquisition": {
                "method": "anonymous_iesdouyin_ssr_aweme_uri",
                "cookies_used": False,
                "browser_used": False,
                "single_pass_media_and_pcm": True,
                "video_quality": "540p",
            },
            "asr_fingerprint": fingerprint,
            "asr_reuse": (
                {
                    "status": "reused_byte_identical_pcm",
                    "source_capture": asr_reused_from,
                }
                if asr_reused_from
                else {"status": "executed"}
            ),
            "duration_gate": {"media": media_gate, "asr": asr_gate},
            "files": ledger,
            "capture_timings": {
                "schema_version": TIMING_SCHEMA_VERSION,
                "stages_seconds": {
                    name: round_seconds(stages[name]) for name in STAGE_NAMES
                },
                "total_seconds": round_seconds(capture_total),
            },
        }
        write_json(staging / "douyin-artifacts.json", artifacts)
        # Final status file exists and all referenced digests are durable before
        # the atomic directory rename.  Never overwrite an earlier snapshot.
        if final.exists():
            raise CaptureError(f"目标快照已存在，拒绝覆盖：{final}")
        staging.rename(final)
        valid, reason = validate_capture(
            final,
            aweme_id,
            requested_profile=args.profile,
            project_root=project_root,
        )
        if not valid:
            raise CaptureError(f"新快照落盘后完整性复核失败：{reason}")
        return build_success_result(
            "capture_complete",
            aweme_id,
            source_url,
            final,
            project_root,
            stages,
            time.perf_counter() - total_started,
        )
    except Exception:
        if staging.exists():
            safe_remove_staging(staging, raw_root)
        raise


def build_parser() -> argparse.ArgumentParser:
    project_root = project_root_from_script()
    parser = argparse.ArgumentParser(
        description=(
            "匿名、无登录、无浏览器地采集一个抖音视频，"
            "并生成本地 ASR 规范快照。"
        )
    )
    parser.add_argument("source", help="抖音作品 ID、公开 URL、短链或包含链接的分享文本")
    parser.add_argument(
        "--profile", choices=("fast", "quality"), default="fast", help="ASR 档位"
    )
    parser.add_argument(
        "--device", choices=("auto", "cuda", "cpu"), default="auto", help="ASR 设备"
    )
    parser.add_argument("--compute-type", default=None, help="可选的 CTranslate2 精度")
    parser.add_argument("--force", action="store_true", help="忽略完整缓存并创建新快照")
    parser.add_argument(
        "--rerun-asr",
        action="store_true",
        help="新快照即使 PCM 完全一致也重新执行 ASR",
    )
    parser.add_argument(
        "--fresh",
        action="store_true",
        help="与 Bilibili 工作流一致的 --force 别名",
    )
    parser.add_argument(
        "--quality",
        action="store_true",
        help="与 --profile quality 等价",
    )
    parser.add_argument("--debug", action="store_true", help="失败时把 traceback 写到 stderr")
    parser.add_argument("--project-root", default=str(project_root), help=argparse.SUPPRESS)
    parser.add_argument(
        "--backend-root",
        default=str(project_root / "tools" / "douyin-downloader"),
        help=argparse.SUPPRESS,
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.fresh:
        args.force = True
    if args.quality:
        args.profile = "quality"
    try:
        result = run_capture(args)
    except Exception as exc:
        if args.debug:
            traceback.print_exc(file=sys.stderr)
        message = str(exc)
        if isinstance(exc, AuthRequiredError):
            status = "auth_required"
        elif any(token in message for token in ("没有收到抖音", "没有可识别的抖音 URL", "没有单视频作品 ID")):
            status = "invalid_input"
        elif any(token in message for token in ("仅接受普通单视频", "图文作品已拒绝", "拒绝直播", "拒绝图文", "拒绝合集")):
            status = "unsupported_content"
        elif any(
            token in message
            for token in (
                "链接解析失败",
                "短链解析失败",
                "短链匿名展开失败",
                "采集后端失败",
                "视频下载失败",
                "匿名分享页请求失败",
                "匿名分享页返回 HTTP",
                "匿名视频流下载/抽音频失败",
                "匿名视频流处理超时",
            )
        ):
            status = "network_error"
        else:
            status = "integrity_error" if isinstance(exc, CaptureError) else "failed"
        error = {
            "ok": False,
            "status": status,
            "platform": "douyin",
            "error_type": type(exc).__name__,
            "error": str(exc),
        }
        print(json.dumps(error, ensure_ascii=False))
        return 1
    finally:
        release_capture_locks()
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
