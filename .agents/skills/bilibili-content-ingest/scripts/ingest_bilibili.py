#!/usr/bin/env python3
"""Archive Bilibili metadata and content through the pinned bilibili-cli."""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import re
import subprocess
import sys
import urllib.request
import wave
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any


if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8")


PINNED_COMMIT = "dbe28551930df43b633baa52e9639832aeada967"
BVID_PATTERN = re.compile(r"BV[0-9A-Za-z]{10}", re.IGNORECASE)
PROJECT_ROOT = Path(__file__).resolve().parents[4]
DEFAULT_OUTPUT_ROOT = PROJECT_ROOT / "raw" / "bilibili"


@dataclass
class CommandResult:
    returncode: int
    stdout: str
    stderr: str
    payload: dict[str, Any] | None


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="提取并归档 Bilibili 视频元数据、字幕和备用内容。"
    )
    parser.add_argument("url", help="Bilibili 视频 URL、b23.tv 短链或 BV 号")
    parser.add_argument("--known-bvid", default=None, help=argparse.SUPPRESS)
    parser.add_argument("--resolved-url", default=None, help=argparse.SUPPRESS)
    parser.add_argument(
        "--output-root",
        type=Path,
        default=DEFAULT_OUTPUT_ROOT,
        help="采集根目录；默认 raw/bilibili",
    )
    parser.add_argument(
        "--fallback",
        choices=("none", "ai", "audio", "all"),
        default="ai",
        help="无字幕时的备用路径；默认 ai",
    )
    parser.add_argument(
        "--include-comments",
        action="store_true",
        help="同时抓取热门评论",
    )
    parser.add_argument(
        "--timeout",
        type=int,
        default=180,
        help="普通 CLI 请求超时秒数；默认 180",
    )
    parser.add_argument(
        "--audio-timeout",
        type=int,
        default=1800,
        help="音频下载/切分超时秒数；默认 1800",
    )
    return parser.parse_args()


def bili_executable() -> Path:
    if os.name == "nt":
        candidate = PROJECT_ROOT / "tools" / "bilibili-cli" / ".venv" / "Scripts" / "bili.exe"
    else:
        candidate = PROJECT_ROOT / "tools" / "bilibili-cli" / ".venv" / "bin" / "bili"
    if not candidate.is_file():
        raise FileNotFoundError(
            f"未找到 {candidate}。请先运行 skill scripts/setup.ps1。"
        )
    return candidate


def extract_bvid(value: str) -> tuple[str, str]:
    match = BVID_PATTERN.search(value)
    if match:
        return match.group(0), value

    if not value.lower().startswith(("http://", "https://")):
        raise ValueError("输入中没有合法 BV 号，也不是可解析的 URL。")

    headers = {"User-Agent": "Mozilla/5.0 (Codex Bilibili content ingest)"}
    resolved = value
    for method in ("HEAD", "GET"):
        try:
            request = urllib.request.Request(value, headers=headers, method=method)
            with urllib.request.urlopen(request, timeout=30) as response:
                resolved = response.geturl()
            match = BVID_PATTERN.search(resolved)
            if match:
                return match.group(0), resolved
        except Exception:
            continue

    raise ValueError(
        "短链解析后仍未找到 BV 号。请提供展开后的 bilibili.com/video/BV... 链接。"
    )


def normalized_bvid(value: Any) -> str:
    text = str(value or "")
    return "BV" + text[2:] if BVID_PATTERN.fullmatch(text) else ""


def video_matches_bvid(video: dict[str, Any], expected_bvid: str) -> bool:
    expected = normalized_bvid(expected_bvid)
    return bool(
        expected
        and normalized_bvid(video.get("bvid")) == expected
        and normalized_bvid(video.get("id")) == expected
    )


def parse_json(text: str) -> dict[str, Any] | None:
    stripped = text.lstrip("\ufeff\r\n\t ")
    if not stripped:
        return None
    try:
        parsed = json.loads(stripped)
    except json.JSONDecodeError:
        start = stripped.find("{")
        if start < 0:
            return None
        try:
            parsed = json.loads(stripped[start:])
        except json.JSONDecodeError:
            return None
    return parsed if isinstance(parsed, dict) else None


def run_bili(executable: Path, arguments: list[str], timeout: int) -> CommandResult:
    env = os.environ.copy()
    env.update(
        {
            "PYTHONUTF8": "1",
            "PYTHONIOENCODING": "utf-8",
            "OUTPUT": "json",
        }
    )
    creationflags = subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0
    try:
        completed = subprocess.run(
            [str(executable), *arguments],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            env=env,
            timeout=timeout,
            creationflags=creationflags,
            check=False,
        )
        return CommandResult(
            completed.returncode,
            completed.stdout,
            completed.stderr,
            parse_json(completed.stdout),
        )
    except subprocess.TimeoutExpired as exc:
        stdout = exc.stdout.decode("utf-8", "replace") if isinstance(exc.stdout, bytes) else (exc.stdout or "")
        stderr = exc.stderr.decode("utf-8", "replace") if isinstance(exc.stderr, bytes) else (exc.stderr or "")
        return CommandResult(124, stdout, stderr + f"\n命令在 {timeout} 秒后超时。\n", None)


def write_text(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8", newline="\n")


def write_json(path: Path, value: Any) -> None:
    write_text(path, json.dumps(value, ensure_ascii=False, indent=2) + "\n")


def file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def archive_result(capture_dir: Path, stem: str, result: CommandResult) -> None:
    if result.payload is not None:
        write_json(capture_dir / f"{stem}.json", result.payload)
    elif result.stdout:
        write_text(capture_dir / f"{stem}.stdout.log", result.stdout)
    if result.stderr:
        write_text(capture_dir / f"{stem}.stderr.log", result.stderr)


def next_capture_dir(output_root: Path, bvid: str) -> Path:
    base = output_root.resolve() / bvid / datetime.now().astimezone().strftime("%Y%m%d-%H%M%S")
    candidate = base
    index = 1
    while candidate.exists():
        candidate = base.with_name(f"{base.name}-{index:02d}")
        index += 1
    candidate.mkdir(parents=True)
    return candidate


def srt_time(seconds: Any) -> str:
    try:
        parsed = float(seconds)
        total_ms = max(0, round(parsed * 1000)) if math.isfinite(parsed) else 0
    except (TypeError, ValueError, OverflowError):
        total_ms = 0
    hours, remainder = divmod(total_ms, 3_600_000)
    minutes, remainder = divmod(remainder, 60_000)
    secs, millis = divmod(remainder, 1000)
    return f"{hours:02d}:{minutes:02d}:{secs:02d},{millis:03d}"


def render_srt(items: list[Any]) -> str:
    blocks: list[str] = []
    for index, item in enumerate(items, 1):
        if not isinstance(item, dict):
            continue
        content = str(item.get("content", "")).strip()
        blocks.append(
            f"{index}\n{srt_time(item.get('from'))} --> {srt_time(item.get('to'))}\n{content}"
        )
    return "\n\n".join(blocks) + ("\n" if blocks else "")


def valid_subtitle_items(items: list[Any]) -> bool:
    if not items:
        return False
    previous_end = 0.0
    for item in items:
        if not isinstance(item, dict) or not str(item.get("content") or "").strip():
            return False
        try:
            start = float(item["from"])
            end = float(item["to"])
        except (KeyError, TypeError, ValueError):
            return False
        if (
            not math.isfinite(start)
            or not math.isfinite(end)
            or start < 0
            or end <= start
            or start < previous_end
        ):
            return False
        previous_end = end
    return True


def canonical_subtitle_text(items: list[Any]) -> str:
    if not valid_subtitle_items(items):
        return ""
    return "\n".join(str(item.get("content") or "").strip() for item in items).strip()


_EXPECTED_DURATION_UNSET = object()


def audio_duration(
    audio_dir: Path,
    expected_duration: Any = _EXPECTED_DURATION_UNSET,
    segment_seconds: float = 25.0,
) -> tuple[float, list[Path], list[str]]:
    """Validate the exact WAV contract and return measured payload duration."""
    files = sorted(audio_dir.glob("seg_*.wav"))
    duration = 0.0
    errors: list[str] = []
    indices: list[int] = []
    segment_durations: list[tuple[Path, float]] = []
    required_params = (1, 2, 16_000, "NONE")
    for path in files:
        match = re.fullmatch(r"seg_(\d+)\.wav", path.name)
        if not match:
            errors.append(f"音频分段名称无效：{path.name}")
        else:
            indices.append(int(match.group(1)))
        try:
            with wave.open(str(path), "rb") as handle:
                params = (
                    handle.getnchannels(),
                    handle.getsampwidth(),
                    handle.getframerate(),
                    handle.getcomptype(),
                )
                if params != required_params:
                    errors.append(
                        f"音频分段参数无效：{path.name}={params}，应为 {required_params}"
                    )
                rate = handle.getframerate()
                frame_count = handle.getnframes()
                if frame_count <= 0:
                    errors.append(f"音频分段没有 PCM 帧：{path.name}")
                payload = handle.readframes(frame_count)
                frame_width = handle.getnchannels() * handle.getsampwidth()
                expected_bytes = frame_count * frame_width
                if frame_width <= 0 or len(payload) != expected_bytes:
                    errors.append(
                        f"音频分段 payload 截断：{path.name}，"
                        f"期望 {expected_bytes} bytes，实际 {len(payload)} bytes"
                    )
                actual_frames = len(payload) // frame_width if frame_width > 0 else 0
                part_duration = actual_frames / rate if rate > 0 else 0.0
                segment_durations.append((path, part_duration))
                duration += part_duration
        except (EOFError, OSError, wave.Error) as exc:
            errors.append(f"{path.name}: {exc}")
    if indices and indices != list(range(len(indices))):
        errors.append(f"音频分段编号不连续：{indices}")
    for position, (path, part_duration) in enumerate(segment_durations):
        is_last = position == len(segment_durations) - 1
        if is_last:
            if not (0.0 < part_duration <= segment_seconds + 1.0):
                errors.append(
                    f"末段音频长度无效：{path.name}={part_duration:.3f}s"
                )
        elif not (segment_seconds - 1.0 <= part_duration <= segment_seconds + 1.0):
            errors.append(
                f"非末段音频长度无效：{path.name}={part_duration:.3f}s"
            )
    if expected_duration is not _EXPECTED_DURATION_UNSET:
        try:
            expected = float(expected_duration)
        except (TypeError, ValueError):
            expected = float("nan")
        if not math.isfinite(expected) or expected <= 0:
            errors.append("视频 metadata 缺少有效正时长，拒绝进入 ASR。")
        else:
            tolerance = min(5.0, max(2.0, expected * 0.005))
            if abs(duration - expected) > tolerance:
                errors.append(
                    f"音频总时长校验失败：视频 {expected:.3f}s，"
                    f"PCM {duration:.3f}s，容差 {tolerance:.3f}s"
                )
    return duration, files, errors


def clean_line(value: Any) -> str:
    return str(value or "").replace("\r", " ").replace("\n", " ").strip()


def relative_display(path: Path) -> str:
    try:
        return path.resolve().relative_to(PROJECT_ROOT.resolve()).as_posix()
    except ValueError:
        return str(path.resolve())


def make_manifest(
    *,
    capture_dir: Path,
    original_url: str,
    resolved_url: str,
    bvid: str,
    video: dict[str, Any],
    authenticated: bool | None,
    content_status: str,
    subtitle_available: bool,
    ai_available: bool,
    audio_available: bool,
    audio_seconds: float,
    warnings: list[str],
) -> str:
    owner = video.get("owner") if isinstance(video.get("owner"), dict) else {}
    files = sorted(
        path.relative_to(capture_dir).as_posix()
        for path in capture_dir.rglob("*")
        if path.is_file() and path.name != "manifest.md"
    )
    warning_lines = "\n".join(f"- {clean_line(item)}" for item in warnings) or "- 无"
    file_lines = "\n".join(f"- `{item}`" for item in files) or "- 无"
    auth_label = "unknown" if authenticated is None else str(authenticated).lower()
    return f"""# Bilibili Source Manifest

## Source

- Original URL: {original_url}
- Resolved URL: {resolved_url}
- Canonical URL: https://www.bilibili.com/video/{bvid}
- BVID: {bvid}
- Title: {clean_line(video.get('title'))}
- Author: {clean_line(owner.get('name'))} (UID: {clean_line(owner.get('id'))})
- Duration seconds: {video.get('duration_seconds', '')}
- Captured at: {datetime.now().astimezone().isoformat(timespec='seconds')}
- Capture directory: `{relative_display(capture_dir)}`

## Toolchain

- Upstream: `public-clis/bilibili-cli`
- Pinned commit: `{PINNED_COMMIT}`
- Installed package version: `0.6.2`
- Authenticated during preflight: `{auth_label}`

## Extraction

- Content status: `{content_status}`
- Subtitle available: `{str(subtitle_available).lower()}`
- AI summary available: `{str(ai_available).lower()}`
- Audio material available: `{str(audio_available).lower()}`
- Measured audio seconds: `{audio_seconds:.3f}`
- Scope: first video part only

## Warnings

{warning_lines}

## Files

{file_lines}
"""


def main() -> int:
    args = parse_args()
    try:
        executable = bili_executable()
        if args.known_bvid is not None:
            if not BVID_PATTERN.fullmatch(args.known_bvid):
                raise ValueError("--known-bvid 格式无效。")
            bvid = "BV" + args.known_bvid[2:]
            resolved_url = args.resolved_url or f"https://www.bilibili.com/video/{bvid}"
        else:
            bvid, resolved_url = extract_bvid(args.url)
            bvid = normalized_bvid(bvid)
    except (FileNotFoundError, ValueError) as exc:
        print(json.dumps({"ok": False, "error": str(exc)}, ensure_ascii=False))
        return 2

    capture_dir = next_capture_dir(args.output_root, bvid)
    write_json(
        capture_dir / "request.json",
        {
            "original_url": args.url,
            "resolved_url": resolved_url,
            "bvid": bvid,
            "captured_at": datetime.now().astimezone().isoformat(timespec="seconds"),
            "fallback": args.fallback,
            "include_comments": args.include_comments,
            "pinned_commit": PINNED_COMMIT,
        },
    )

    warnings: list[str] = []
    authenticated: bool | None = None
    status_result = run_bili(executable, ["status", "--json"], min(args.timeout, 60))
    archive_result(capture_dir, "auth-status", status_result)
    if status_result.payload:
        status_data = status_result.payload.get("data")
        if isinstance(status_data, dict):
            authenticated = bool(status_data.get("authenticated"))
        status_error = status_result.payload.get("error")
        if isinstance(status_error, dict) and status_error.get("code") == "not_authenticated":
            authenticated = False
    if status_result.returncode not in (0, 1):
        warnings.append("认证预检失败；已继续尝试公开读取。")

    video_arguments = ["video", bvid, "--subtitle-timeline"]
    if args.include_comments:
        video_arguments.append("--comments")
    video_arguments.append("--json")
    video_result = run_bili(executable, video_arguments, args.timeout)
    archive_result(capture_dir, "video", video_result)

    if (
        video_result.returncode != 0
        or not video_result.payload
        or not video_result.payload.get("ok")
        or not isinstance(video_result.payload.get("data"), dict)
    ):
        warnings.append("视频元数据/字幕请求失败；详情见 video 日志。")
        write_text(
            capture_dir / "manifest.md",
            make_manifest(
                capture_dir=capture_dir,
                original_url=args.url,
                resolved_url=resolved_url,
                bvid=bvid,
                video={},
                authenticated=authenticated,
                content_status="request_failed",
                subtitle_available=False,
                ai_available=False,
                audio_available=False,
                audio_seconds=0.0,
                warnings=warnings,
            ),
        )
        print(
            json.dumps(
                {
                    "ok": False,
                    "bvid": bvid,
                    "capture_dir": str(capture_dir),
                    "content_status": "request_failed",
                },
                ensure_ascii=False,
            )
        )
        return 1

    data = video_result.payload["data"]
    video = data.get("video") if isinstance(data.get("video"), dict) else {}
    if not video_matches_bvid(video, bvid):
        warnings.append("上游返回的视频 BV 与请求不一致；已拒绝字幕、评论和音频处理。")
        write_text(
            capture_dir / "manifest.md",
            make_manifest(
                capture_dir=capture_dir,
                original_url=args.url,
                resolved_url=resolved_url,
                bvid=bvid,
                video={},
                authenticated=authenticated,
                content_status="request_failed",
                subtitle_available=False,
                ai_available=False,
                audio_available=False,
                audio_seconds=0.0,
                warnings=warnings,
            ),
        )
        print(
            json.dumps(
                {
                    "ok": False,
                    "bvid": bvid,
                    "capture_dir": str(capture_dir),
                    "content_status": "request_failed",
                    "error": "upstream_bvid_mismatch",
                },
                ensure_ascii=False,
            )
        )
        return 1
    comments_unavailable = False
    raw_warnings = data.get("warnings")
    if isinstance(raw_warnings, list):
        for warning in raw_warnings:
            if isinstance(warning, dict):
                if warning.get("code") == "comments_unavailable":
                    comments_unavailable = True
                warnings.append(clean_line(warning.get("message") or warning.get("code")))
            elif warning:
                warnings.append(clean_line(warning))

    subtitle = data.get("subtitle") if isinstance(data.get("subtitle"), dict) else {}
    reported_subtitle_available = bool(subtitle.get("available"))
    reported_subtitle_text = str(subtitle.get("text") or "").strip()
    subtitle_items = subtitle.get("items") if isinstance(subtitle.get("items"), list) else []
    subtitle_text = canonical_subtitle_text(subtitle_items)
    subtitle_available = bool(subtitle_text)
    if reported_subtitle_available and not subtitle_available:
        warnings.append("平台声称有字幕，但正文或时间轴不完整；已拒绝完成状态。")
    elif subtitle_available and reported_subtitle_text != subtitle_text:
        warnings.append("平台字幕正文与时间轴不一致；已按时间轴重建规范正文。")

    write_json(capture_dir / "metadata.json", video)
    if subtitle_text:
        write_text(capture_dir / "subtitle.txt", subtitle_text + "\n")
    if subtitle_items:
        write_json(capture_dir / "subtitle-items.json", subtitle_items)
        write_text(capture_dir / "subtitle.srt", render_srt(subtitle_items))
    comments = data.get("comments")
    comments_complete = False
    if args.include_comments:
        if isinstance(comments, list) and not comments_unavailable:
            write_json(capture_dir / "comments.json", comments)
            comments_complete = True
        else:
            warnings.append("评论请求未完成；本次快照不能满足 include-comments 缓存。")

    ai_available = False
    if not subtitle_available and args.fallback in ("ai", "all"):
        ai_result = run_bili(executable, ["video", bvid, "--ai", "--json"], args.timeout)
        archive_result(capture_dir, "ai-summary-source", ai_result)
        if ai_result.payload and ai_result.payload.get("ok"):
            ai_data = ai_result.payload.get("data")
            if isinstance(ai_data, dict):
                ai_summary = str(ai_data.get("ai_summary") or "").strip()
                if ai_summary:
                    ai_available = True
                    write_text(capture_dir / "ai-summary.txt", ai_summary + "\n")
                ai_warnings = ai_data.get("warnings")
                if isinstance(ai_warnings, list):
                    for warning in ai_warnings:
                        if isinstance(warning, dict):
                            warnings.append(clean_line(warning.get("message") or warning.get("code")))
        if not ai_available:
            warnings.append("未取得 B站 AI 摘要。")

    audio_available = False
    measured_audio_seconds = 0.0
    if not subtitle_available and args.fallback in ("audio", "all"):
        audio_dir = capture_dir / "audio"
        audio_dir.mkdir()
        audio_result = run_bili(
            executable,
            ["audio", bvid, "--segment", "25", "--output", str(audio_dir)],
            args.audio_timeout,
        )
        archive_result(capture_dir, "audio-command", audio_result)
        expected_duration = video.get("duration_seconds")
        measured_audio_seconds, audio_files, audio_errors = audio_duration(
            audio_dir, expected_duration=expected_duration
        )
        warnings.extend(audio_errors)
        audio_available = (
            audio_result.returncode == 0
            and bool(audio_files)
            and not audio_errors
        )
        if audio_result.returncode != 0:
            warnings.append("音频下载/切分失败；不要进入 ASR。")
        elif not audio_files:
            warnings.append("音频命令未产生 WAV 片段；不要进入 ASR。")
        elif audio_errors:
            warnings.append("音频完整性校验失败；不要进入 ASR。")

    if subtitle_available:
        content_status = "subtitle_complete"
    elif ai_available and audio_available:
        content_status = "ai_summary_and_audio_pending_asr"
    elif ai_available:
        content_status = "ai_summary_only"
    elif audio_available:
        content_status = "audio_pending_asr"
    else:
        content_status = "metadata_only"
        if authenticated is False:
            warnings.append("当前未认证；请二维码登录后重试字幕提取。")

    write_text(
        capture_dir / "manifest.md",
        make_manifest(
            capture_dir=capture_dir,
            original_url=args.url,
            resolved_url=resolved_url,
            bvid=bvid,
            video=video,
            authenticated=authenticated,
            content_status=content_status,
            subtitle_available=subtitle_available,
            ai_available=ai_available,
            audio_available=audio_available,
            audio_seconds=measured_audio_seconds,
            warnings=warnings,
        ),
    )
    if content_status == "subtitle_complete":
        artifact_names = [
            "subtitle.txt",
            "subtitle.srt",
            "subtitle-items.json",
            "metadata.json",
            "manifest.md",
        ]
        if (capture_dir / "comments.json").is_file():
            artifact_names.extend(["comments.json", "request.json", "video.json"])
        artifact_paths = [capture_dir / name for name in artifact_names]
        if any(not path.is_file() or path.stat().st_size == 0 for path in artifact_paths):
            raise RuntimeError("字幕完成状态缺少必需产物。")
        write_json(
            capture_dir / "subtitle-artifacts.json",
            {
                "schema_version": "1",
                "content_status": "subtitle_complete",
                "cache_eligible": True,
                "comments_complete": comments_complete if args.include_comments else None,
                "files": {
                    path.name: {"size": path.stat().st_size, "sha256": file_sha256(path)}
                    for path in artifact_paths
                },
            },
        )

    print(
        json.dumps(
            {
                "ok": True,
                "bvid": bvid,
                "title": video.get("title", ""),
                "capture_dir": str(capture_dir),
                "content_status": content_status,
                "subtitle_available": subtitle_available,
                "ai_summary_available": ai_available,
                "audio_available": audio_available,
                "comments_complete": comments_complete,
                "authenticated": authenticated,
                "warnings": warnings,
            },
            ensure_ascii=False,
            indent=2,
        )
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
