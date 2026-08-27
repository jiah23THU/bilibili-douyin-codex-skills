#!/usr/bin/env python3
"""One-command Bilibili extraction with subtitle-first local ASR fallback."""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import re
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

try:
    from transcribe_audio import asr_duration_tolerance, comments_capture_complete
except ImportError:
    from .transcribe_audio import asr_duration_tolerance, comments_capture_complete


if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8")


SCRIPT_DIR = Path(__file__).resolve().parent
INGEST_SCRIPT = SCRIPT_DIR / "ingest_bilibili.py"
TRANSCRIBE_SCRIPT = SCRIPT_DIR / "transcribe_audio.py"
PROJECT_ROOT = SCRIPT_DIR.parents[3]
DEFAULT_OUTPUT_ROOT = PROJECT_ROOT / "raw" / "bilibili"
BVID_PATTERN = re.compile(r"BV[0-9A-Za-z]{10}", re.IGNORECASE)
SRT_TIMELINE_PATTERN = re.compile(
    r"^(\d+):(\d{2}):(\d{2}),(\d{3}) --> (\d+):(\d{2}):(\d{2}),(\d{3})$"
)
LEGACY_ASR_HASHES = {
    "BV1DAwpziErB/20260718-033857": {
        "transcript.txt": "def778678f809148b9726d767c67c8fc0a7c1e2b0d12b4f45ed85faa61dc6cd2",
        "transcript.srt": "598d2efd0c69b45e89ee31cfeec3f55d14fea437e134405c37e32958b617ccf3",
        "transcript.json": "da7de37297c99d7febf11b23b8f9fff663b00b216b272b6e7b4a2184faa91b00",
        "metadata.json": "eeba2201a0ecafb41b54010443d1abf447c933f8239f8b6bc07be8a9d5e69c7d",
        "manifest.md": "62840c2a069e4cc0d9c1e72331a92143de65d82b8848ff2f6ef697b241a77e28",
    }
}
ASR_PIPELINE_VERSION = "2"
STANDARD_PROMPT_SHA256 = "248574f0ab8eaf9290784f877b4e1b61d9768ee4bb138b0fa6e34231a929279c"


def normalize_bvid(value: str) -> str:
    return "BV" + value[2:]


def positive_int(value: str) -> int:
    parsed = int(value)
    if parsed < 1:
        raise argparse.ArgumentTypeError("必须大于等于 1")
    return parsed


def nonnegative_int(value: str) -> int:
    parsed = int(value)
    if parsed < 0:
        raise argparse.ArgumentTypeError("必须大于等于 0")
    return parsed


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="一条命令完成 Bilibili 字幕优先提取，并在必要时本地语音转写。"
    )
    parser.add_argument("url", help="Bilibili 视频 URL、b23.tv 短链或 BV 号")
    parser.add_argument("--known-bvid", default=None, help=argparse.SUPPRESS)
    parser.add_argument("--output-root", type=Path, default=None, help="覆盖采集根目录")
    parser.add_argument("--include-comments", action="store_true", help="同时保存热门评论")
    parser.add_argument("--no-asr", action="store_true", help="只准备音频，不执行本地 ASR")
    parser.add_argument(
        "--fresh",
        action="store_true",
        help="强制新建采集快照；默认复用同 BV 已完成的字幕/文稿",
    )
    parser.add_argument(
        "--quality",
        action="store_true",
        help="使用原高质量路径（B站 AI 摘要 + 顺序 beam=5 ASR）",
    )
    parser.add_argument("--model", default="large-v3-turbo", help="本地 ASR 模型")
    parser.add_argument(
        "--device",
        choices=("auto", "cuda", "cpu"),
        default="auto",
        help="本地 ASR 设备；默认自动",
    )
    parser.add_argument("--compute-type", default=None, help="覆盖本地 ASR 计算精度")
    parser.add_argument("--beam-size", type=positive_int, default=None, help="覆盖 ASR beam size；显式覆盖会跳过缓存")
    parser.add_argument("--batch-size", type=nonnegative_int, default=None, help="覆盖 CUDA 批量大小；大于 1 仅作草稿加速")
    parser.add_argument("--timeout", type=int, default=180, help="普通请求超时秒数")
    parser.add_argument("--audio-timeout", type=int, default=1800, help="音频处理超时秒数")
    parser.add_argument("--asr-timeout", type=int, default=7200, help="本地 ASR 超时秒数")
    return parser.parse_args()


def load_json(path: Path) -> dict[str, Any]:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return {}
    return payload if isinstance(payload, dict) else {}


def load_json_list(path: Path) -> list[Any]:
    payload = load_json_array(path)
    return payload if payload is not None else []


def load_json_array(path: Path) -> list[Any] | None:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return None
    return payload if isinstance(payload, list) else None


def nonempty(path: Path) -> bool:
    try:
        return path.is_file() and path.stat().st_size > 0
    except (OSError, UnicodeDecodeError):
        return False


def file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def expected_cache_config(profile: str) -> dict[str, Any]:
    return {
        "pipeline_version": ASR_PIPELINE_VERSION,
        "model": "large-v3-turbo",
        "language": "zh",
        "initial_prompt_sha256": STANDARD_PROMPT_SHA256,
        "beam_size": 5 if profile == "quality" else 1,
        "batch_size": 0,
        "inference_mode": "sequential",
        "device_policy": "auto",
        "compute_type_policy": "default",
    }


def config_sha256(config: dict[str, Any]) -> str:
    canonical = json.dumps(config, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def manifest_matches(capture_dir: Path, bvid: str, status: str) -> bool:
    try:
        lines = (capture_dir / "manifest.md").read_text(encoding="utf-8").splitlines()
    except (OSError, UnicodeDecodeError):
        return False
    bvid_lines = [line for line in lines if line.startswith("- BVID:")]
    status_lines = [line for line in lines if line.startswith("- Content status:")]
    capture_lines = [line for line in lines if line.startswith("- Capture directory:")]
    if (
        bvid_lines != [f"- BVID: {bvid}"]
        or status_lines != [f"- Content status: `{status}`"]
        or len(capture_lines) != 1
    ):
        return False
    match = re.fullmatch(r"- Capture directory: `(.+)`", capture_lines[0])
    if not match:
        return False
    recorded = Path(match.group(1))
    if not recorded.is_absolute():
        recorded = PROJECT_ROOT / recorded
    try:
        return recorded.resolve() == capture_dir.resolve()
    except (OSError, RuntimeError):
        return False


def actual_asr_profile(metadata: dict[str, Any]) -> str:
    mode = metadata.get("inference_mode")
    try:
        beam_size = int(metadata.get("beam_size"))
    except (TypeError, ValueError):
        beam_size = 0
    if mode == "batched":
        return "draft"
    if mode == "sequential" and beam_size > 0:
        return "quality" if beam_size >= 5 else "fast"
    legacy_keys = {"profile", "inference_mode", "beam_size", "batch_size", "cache_eligible"}
    if not legacy_keys.intersection(metadata):
        return "legacy-quality"
    return "unknown"


def srt_seconds(groups: tuple[str, ...]) -> tuple[float, float]:
    values = [int(value) for value in groups]
    start = values[0] * 3600 + values[1] * 60 + values[2] + values[3] / 1000
    end = values[4] * 3600 + values[5] * 60 + values[6] + values[7] / 1000
    return start, end


def parse_srt(path: Path) -> list[tuple[float, float, str]] | None:
    try:
        content = path.read_text(encoding="utf-8").strip()
    except (OSError, UnicodeDecodeError):
        return None
    if not content:
        return None
    parsed: list[tuple[float, float, str]] = []
    previous_end = 0.0
    for expected_index, block in enumerate(re.split(r"\r?\n\s*\r?\n", content), start=1):
        lines = block.splitlines()
        if len(lines) < 3 or lines[0].strip() != str(expected_index):
            return None
        match = SRT_TIMELINE_PATTERN.fullmatch(lines[1].strip())
        text_value = "\n".join(lines[2:]).strip()
        if not match or not text_value:
            return None
        start, end = srt_seconds(match.groups())
        if (
            not math.isfinite(start)
            or not math.isfinite(end)
            or start < 0
            or end <= start
            or start < previous_end
        ):
            return None
        parsed.append((start, end, text_value))
        previous_end = end
    return parsed


def srt_matches_items(
    path: Path,
    items: list[Any],
    start_key: str,
    end_key: str,
    text_key: str,
) -> bool:
    blocks = parse_srt(path)
    if blocks is None or len(blocks) != len(items):
        return False
    previous_end = 0.0
    for block, item in zip(blocks, items):
        if not isinstance(item, dict):
            return False
        try:
            start = float(item[start_key])
            end = float(item[end_key])
        except (KeyError, TypeError, ValueError):
            return False
        if (
            not math.isfinite(start)
            or not math.isfinite(end)
            or start < 0
            or end <= start
            or start < previous_end
            or abs(block[0] - start) > 0.0015
            or abs(block[1] - end) > 0.0015
            or block[2] != str(item.get(text_key) or "").strip()
        ):
            return False
        previous_end = end
    return True


def marker_files_match(capture_dir: Path, marker: dict[str, Any], names: tuple[str, ...]) -> bool:
    files = marker.get("files")
    if not isinstance(files, dict):
        return False
    for name in names:
        path = capture_dir / name
        record = files.get(name)
        try:
            matches = (
                isinstance(record, dict)
                and path.is_file()
                and int(record.get("size")) == path.stat().st_size
                and record.get("sha256") == file_sha256(path)
            )
        except (OSError, TypeError, ValueError):
            matches = False
        if not matches:
            return False
    return True


def valid_subtitle_artifacts(capture_dir: Path, bvid: str, include_comments: bool) -> bool:
    if not manifest_matches(capture_dir, bvid, "subtitle_complete"):
        return False
    items = load_json_list(capture_dir / "subtitle-items.json")
    if not items or not srt_matches_items(
        capture_dir / "subtitle.srt", items, "from", "to", "content"
    ):
        return False
    try:
        subtitle_text = (capture_dir / "subtitle.txt").read_text(encoding="utf-8").strip()
    except (OSError, UnicodeDecodeError):
        return False
    expected_text = "\n".join(
        str(item.get("content") or "").strip() for item in items
    ).strip()
    if subtitle_text != expected_text:
        return False
    marker = load_json(capture_dir / "subtitle-artifacts.json")
    names = ("subtitle.txt", "subtitle.srt", "subtitle-items.json", "metadata.json", "manifest.md")
    if include_comments:
        names += ("comments.json", "request.json", "video.json")
    return (
        marker.get("schema_version") == "1"
        and marker.get("content_status") == "subtitle_complete"
        and marker.get("cache_eligible") is True
        and (not include_comments or marker.get("comments_complete") is True)
        and (not include_comments or comments_capture_complete(capture_dir, bvid))
        and marker_files_match(capture_dir, marker, names)
    )


def valid_asr_artifacts(
    capture_dir: Path,
    transcript: dict[str, Any],
    bvid: str,
    include_comments: bool,
) -> str | None:
    """Return a derived reusable profile, or None when the snapshot is unsafe."""
    asr_metadata = transcript.get("metadata")
    segments = transcript.get("segments")
    if not isinstance(asr_metadata, dict) or not isinstance(segments, list):
        return None
    derived_profile = actual_asr_profile(asr_metadata)
    if derived_profile in {"unknown", "draft"}:
        return None
    if not manifest_matches(capture_dir, bvid, "asr_complete"):
        return None
    try:
        recorded_capture = Path(str(asr_metadata["capture_dir"])).expanduser().resolve()
    except (KeyError, OSError, RuntimeError, ValueError):
        return None
    if recorded_capture != capture_dir.resolve():
        return None
    source_metadata = load_json(capture_dir / "metadata.json")
    try:
        video_duration = float(source_metadata["duration_seconds"])
        source_audio_seconds = float(asr_metadata["source_audio_seconds"])
        decoder_duration = float(asr_metadata["duration_seconds"])
    except (KeyError, TypeError, ValueError):
        return None
    if (
        not math.isfinite(video_duration)
        or video_duration <= 0
        or not math.isfinite(source_audio_seconds)
        or source_audio_seconds <= 0
        or not math.isfinite(decoder_duration)
        or decoder_duration <= 0
    ):
        return None
    duration_tolerance = min(5.0, max(2.0, video_duration * 0.005))
    if abs(source_audio_seconds - video_duration) > duration_tolerance:
        return None
    if abs(decoder_duration - source_audio_seconds) > asr_duration_tolerance(
        source_audio_seconds
    ):
        return None
    if not srt_matches_items(capture_dir / "transcript.srt", segments, "start", "end", "text"):
        return None

    if derived_profile == "legacy-quality":
        if include_comments:
            return None
        expected = LEGACY_ASR_HASHES.get(f"{bvid}/{capture_dir.name}")
        if not expected:
            return None
        try:
            legacy_matches = all(
                (capture_dir / name).is_file() and file_sha256(capture_dir / name) == digest
                for name, digest in expected.items()
            )
        except OSError:
            legacy_matches = False
        return derived_profile if legacy_matches else None

    if asr_metadata.get("profile") != derived_profile or asr_metadata.get("cache_eligible") is not True:
        return None
    marker = load_json(capture_dir / "asr-artifacts.json")
    expected_config = expected_cache_config(derived_profile)
    expected_config_hash = config_sha256(expected_config)
    if not (
        marker.get("schema_version") == "1"
        and marker.get("content_status") == "asr_complete"
        and marker.get("profile") == derived_profile
        and marker.get("cache_eligible") is True
        and marker.get("pipeline_version") == ASR_PIPELINE_VERSION
        and marker.get("cache_config") == expected_config
        and marker.get("cache_config_sha256") == expected_config_hash
        and (not include_comments or marker.get("comments_complete") is True)
        and (not include_comments or comments_capture_complete(capture_dir, bvid))
        and asr_metadata.get("pipeline_version") == ASR_PIPELINE_VERSION
        and asr_metadata.get("cache_config") == expected_config
        and asr_metadata.get("cache_config_sha256") == expected_config_hash
        and isinstance(marker.get("files"), dict)
    ):
        return None
    required = ("transcript.txt", "transcript.srt", "transcript.json", "metadata.json", "manifest.md")
    if include_comments:
        required += ("comments.json", "request.json", "video.json")
    if nonempty(capture_dir / "ai-summary.txt"):
        required += ("ai-summary.txt",)
    return derived_profile if marker_files_match(capture_dir, marker, required) else None


def valid_transcript_payload(payload: dict[str, Any]) -> bool:
    metadata = payload.get("metadata")
    segments = payload.get("segments")
    if not isinstance(metadata, dict) or not isinstance(segments, list) or not segments:
        return False
    try:
        duration = float(metadata["source_audio_seconds"])
        decoder_duration = float(metadata["duration_seconds"])
    except (KeyError, TypeError, ValueError):
        return False
    if (
        not math.isfinite(duration)
        or duration <= 0
        or not math.isfinite(decoder_duration)
        or decoder_duration <= 0
        or abs(decoder_duration - duration) > asr_duration_tolerance(duration)
    ):
        return False
    previous_end = 0.0
    for segment in segments:
        if not isinstance(segment, dict) or not str(segment.get("text") or "").strip():
            return False
        try:
            start = float(segment["start"])
            end = float(segment["end"])
        except (KeyError, TypeError, ValueError):
            return False
        if (
            not math.isfinite(start)
            or not math.isfinite(end)
            or start < 0
            or end <= start
            or start < previous_end
            or end > duration + 0.05
        ):
            return False
        previous_end = end
    return True


def find_reusable_capture(
    value: str,
    output_root: Path,
    profile: str,
    include_comments: bool,
    known_bvid: str | None = None,
) -> dict[str, Any] | None:
    match = BVID_PATTERN.search(value)
    if known_bvid is not None:
        if not BVID_PATTERN.fullmatch(known_bvid):
            return None
        bvid = normalize_bvid(known_bvid)
    elif not match:
        try:
            try:
                from ingest_bilibili import extract_bvid
            except ImportError:
                from .ingest_bilibili import extract_bvid

            resolved_bvid, _ = extract_bvid(value)
            bvid = normalize_bvid(resolved_bvid)
        except (ImportError, ValueError):
            return None
    else:
        bvid = normalize_bvid(match.group(0))
    bvid_root = output_root.expanduser().resolve() / bvid
    if not bvid_root.is_dir():
        return None

    captures = sorted((path for path in bvid_root.iterdir() if path.is_dir()), reverse=True)
    for capture_dir in captures:
        if include_comments and load_json_array(capture_dir / "comments.json") is None:
            continue
        metadata = load_json(capture_dir / "metadata.json")
        stored_bvid = str(metadata.get("bvid") or metadata.get("id") or "")
        if stored_bvid != bvid:
            continue
        common: dict[str, Any] = {
            "ok": True,
            "bvid": bvid,
            "title": metadata.get("title", ""),
            "capture_dir": str(capture_dir),
            "authenticated": None,
            "authentication_checked": False,
            "warnings": [],
            "cache_hit": True,
            "cache_profile": "platform-subtitle",
        }
        if (
            nonempty(capture_dir / "subtitle.txt")
            and nonempty(capture_dir / "subtitle.srt")
            and valid_subtitle_artifacts(capture_dir, bvid, include_comments)
        ):
            common.update(
                {
                    "content_status": "subtitle_complete",
                    "subtitle_available": True,
                    "ai_summary_available": nonempty(capture_dir / "ai-summary.txt"),
                    "audio_available": (capture_dir / "audio").is_dir(),
                    "transcript_available": True,
                    "text_file": str(capture_dir / "subtitle.txt"),
                    "srt_file": str(capture_dir / "subtitle.srt"),
                }
            )
            return common

        transcript_path = capture_dir / "transcript.json"
        if not (
            nonempty(capture_dir / "transcript.txt")
            and nonempty(capture_dir / "transcript.srt")
            and nonempty(transcript_path)
        ):
            continue
        transcript = load_json(transcript_path)
        if not valid_transcript_payload(transcript):
            continue
        transcript_segments = transcript["segments"]
        asr_metadata = transcript.get("metadata")
        if not isinstance(asr_metadata, dict):
            asr_metadata = {}
        cached_profile = valid_asr_artifacts(capture_dir, transcript, bvid, include_comments)
        if cached_profile is None:
            continue
        if profile == "quality" and cached_profile not in {"quality", "legacy-quality"}:
            continue
        common.update(
            {
                "content_status": "asr_complete",
                "subtitle_available": False,
                "ai_summary_available": nonempty(capture_dir / "ai-summary.txt"),
                "audio_available": (capture_dir / "audio").is_dir(),
                "transcript_available": True,
                "text_file": str(capture_dir / "transcript.txt"),
                "srt_file": str(capture_dir / "transcript.srt"),
                "transcript_json": str(transcript_path),
                "cache_profile": cached_profile,
                "asr": {
                    "model": asr_metadata.get("model", "unknown"),
                    "runtime": (
                        f"{asr_metadata.get('device', 'unknown')}/"
                        f"{asr_metadata.get('compute_type', 'unknown')}"
                    ),
                    "inference_mode": asr_metadata.get("inference_mode", "legacy-sequential"),
                    "segments": len(transcript_segments),
                    "elapsed_seconds": asr_metadata.get("elapsed_seconds"),
                },
            }
        )
        timeline_warnings = asr_metadata.get("timeline_warnings")
        if isinstance(timeline_warnings, list):
            common["warnings"] = [str(item) for item in timeline_warnings if str(item).strip()]
        return common
    return None


def run_json(command: list[str], timeout: int) -> dict[str, Any]:
    env = os.environ.copy()
    env["PYTHONUTF8"] = "1"
    env["PYTHONIOENCODING"] = "utf-8"
    completed = subprocess.run(
        command,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=timeout,
        env=env,
        check=False,
    )
    stdout = completed.stdout.strip()
    try:
        payload = json.loads(stdout) if stdout else {}
    except json.JSONDecodeError as exc:
        raise RuntimeError(f"子命令没有返回有效 JSON：{stdout[-1000:]}") from exc
    if completed.returncode != 0 or not payload.get("ok"):
        detail = completed.stderr.strip()[-2000:] or payload.get("error") or "未知错误"
        raise RuntimeError(str(detail))
    return payload


def main() -> int:
    args = parse_args()
    started = time.perf_counter()
    if args.known_bvid is not None and not BVID_PATTERN.fullmatch(args.known_bvid):
        print(json.dumps({"ok": False, "error": "--known-bvid 格式无效。"}, ensure_ascii=False))
        return 2
    beam_size = args.beam_size if args.beam_size is not None else (5 if args.quality else 1)
    batch_size = args.batch_size if args.batch_size is not None else 0
    profile = "draft" if batch_size > 1 else ("quality" if beam_size >= 5 else "fast")
    custom_asr = (
        args.beam_size is not None
        or args.batch_size is not None
        or args.compute_type is not None
        or args.device != "auto"
        or args.model != "large-v3-turbo"
    )
    output_root = args.output_root or DEFAULT_OUTPUT_ROOT
    known_bvid = normalize_bvid(args.known_bvid) if args.known_bvid else None
    resolved_url: str | None = None
    if known_bvid is None:
        literal_match = BVID_PATTERN.search(args.url)
        if literal_match:
            known_bvid = normalize_bvid(literal_match.group(0))
        else:
            try:
                try:
                    from ingest_bilibili import extract_bvid
                except ImportError:
                    from .ingest_bilibili import extract_bvid

                resolved_bvid, resolved_url = extract_bvid(args.url)
                known_bvid = normalize_bvid(resolved_bvid)
            except (ImportError, ValueError):
                known_bvid = None
    if not args.fresh and not custom_asr:
        cached = find_reusable_capture(
            args.url,
            output_root,
            profile,
            args.include_comments,
            known_bvid=known_bvid,
        )
        if cached:
            cached["profile"] = profile
            cached["elapsed_seconds"] = round(time.perf_counter() - started, 4)
            cached["timings"] = {
                "cache_lookup": cached["elapsed_seconds"],
                "source_acquisition_audio_and_io": 0.0,
                "local_asr": 0.0,
                "overhead": 0.0,
                "extraction_total": cached["elapsed_seconds"],
            }
            print(json.dumps(cached, ensure_ascii=False, indent=2))
            return 0

    ingest_command = [
        sys.executable,
        str(INGEST_SCRIPT),
        args.url,
        "--fallback",
        "all" if args.quality else "audio",
        "--timeout",
        str(args.timeout),
        "--audio-timeout",
        str(args.audio_timeout),
    ]
    if known_bvid is not None:
        ingest_command.extend(["--known-bvid", known_bvid])
    if resolved_url is not None:
        ingest_command.extend(["--resolved-url", resolved_url])
    if args.output_root:
        ingest_command.extend(["--output-root", str(args.output_root)])
    if args.include_comments:
        ingest_command.append("--include-comments")

    ingest_started = time.perf_counter()
    try:
        result = run_json(
            ingest_command,
            timeout=args.timeout + args.audio_timeout + 120,
        )
    except Exception as exc:
        print(json.dumps({"ok": False, "stage": "ingest", "error": str(exc)}, ensure_ascii=False, indent=2))
        return 1
    ingest_elapsed = time.perf_counter() - ingest_started

    capture_dir = Path(result["capture_dir"])
    final: dict[str, Any] = dict(result)
    final["cache_hit"] = False
    final["profile"] = profile
    final["transcript_available"] = bool(result.get("subtitle_available"))
    if result.get("subtitle_available"):
        final["text_file"] = str(capture_dir / "subtitle.txt")
        final["srt_file"] = str(capture_dir / "subtitle.srt")
    elif result.get("audio_available") and not args.no_asr:
        transcribe_command = [
            sys.executable,
            str(TRANSCRIBE_SCRIPT),
            str(capture_dir),
            "--model",
            args.model,
            "--device",
            args.device,
            "--beam-size",
            str(beam_size),
            "--batch-size",
            str(batch_size),
        ]
        if args.compute_type:
            transcribe_command.extend(["--compute-type", args.compute_type])
        if not custom_asr and profile in {"fast", "quality"}:
            transcribe_command.append("--cache-eligible")
        try:
            asr_result = run_json(transcribe_command, timeout=args.asr_timeout)
        except Exception as exc:
            final.update(
                {
                    "ok": False,
                    "stage": "asr",
                    "asr_error": str(exc),
                    "transcript_available": False,
                }
            )
            print(json.dumps(final, ensure_ascii=False, indent=2))
            return 2
        final.update(
            {
                "content_status": asr_result["content_status"],
                "transcript_available": True,
                "text_file": str(capture_dir / "transcript.txt"),
                "srt_file": str(capture_dir / "transcript.srt"),
                "transcript_json": str(capture_dir / "transcript.json"),
                "asr": {
                    "model": asr_result["model"],
                    "runtime": asr_result["runtime"],
                    "inference_mode": asr_result["inference_mode"],
                    "beam_size": asr_result["beam_size"],
                    "batch_size": asr_result["batch_size"],
                    "segments": asr_result["segments"],
                    "elapsed_seconds": asr_result["elapsed_seconds"],
                    "timeline_warnings": asr_result.get("timeline_warnings", []),
                },
            }
        )
        if isinstance(asr_result.get("timeline_warnings"), list):
            final.setdefault("warnings", []).extend(
                str(item) for item in asr_result["timeline_warnings"] if str(item).strip()
            )

    asr_elapsed = float(final.get("asr", {}).get("elapsed_seconds") or 0.0)
    total_elapsed = time.perf_counter() - started
    overhead_elapsed = max(0.0, total_elapsed - ingest_elapsed - asr_elapsed)
    final["elapsed_seconds"] = round(total_elapsed, 3)
    final["timings"] = {
        "cache_lookup": 0.0,
        "source_acquisition_audio_and_io": round(max(0.0, ingest_elapsed), 3),
        "local_asr": round(asr_elapsed, 3),
        "overhead": round(overhead_elapsed, 3),
        "extraction_total": round(total_elapsed, 3),
    }

    print(json.dumps(final, ensure_ascii=False, indent=2))
    if final.get("transcript_available") or (args.no_asr and final.get("audio_available")):
        return 0
    return 3


if __name__ == "__main__":
    raise SystemExit(main())
