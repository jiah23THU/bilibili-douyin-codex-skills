#!/usr/bin/env python3
"""Transcribe archived Bilibili WAV segments with local faster-whisper."""

from __future__ import annotations

import argparse
import gc
import hashlib
import json
import math
import os
import re
import sys
import tempfile
import time
import wave
from datetime import datetime
from pathlib import Path
from typing import Any


if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8")


PROJECT_ROOT = Path(__file__).resolve().parents[4]
DEFAULT_MODEL_ROOT = PROJECT_ROOT / "tools" / "asr-models"
DEFAULT_PROMPT = (
    "以下是普通话视频的逐字稿。请使用简体中文，保留股票、做T、分时图、"
    "仓位、均线、成交量等财经术语。"
)
ASR_PIPELINE_VERSION = "2"
BVID_PATTERN = re.compile(r"BV[0-9A-Za-z]{10}", re.IGNORECASE)
_DLL_DIRECTORY_HANDLES: list[Any] = []


class ASRIntegrityError(RuntimeError):
    """Deterministic ASR output failure that must not trigger a device retry."""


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
        description="将采集目录中的 audio/seg_*.wav 转为 TXT、SRT 和 JSON。"
    )
    parser.add_argument("capture_dir", type=Path, help="含 audio/ 目录的采集目录")
    parser.add_argument("--model", default="large-v3-turbo", help="faster-whisper 模型")
    parser.add_argument(
        "--device",
        choices=("auto", "cuda", "cpu"),
        default="auto",
        help="默认自动优先 CUDA，失败后回退 CPU",
    )
    parser.add_argument(
        "--compute-type",
        default=None,
        help="覆盖计算精度；默认 CUDA=float16、CPU=int8",
    )
    parser.add_argument("--language", default="zh", help="语言代码；默认 zh")
    parser.add_argument("--beam-size", type=positive_int, default=1, help="束搜索宽度；快速默认 1")
    parser.add_argument(
        "--batch-size",
        type=nonnegative_int,
        default=0,
        help="CUDA 批量推理大小；默认 0（顺序上下文模式），大于 1 为显式草稿加速",
    )
    parser.add_argument("--force", action="store_true", help="允许覆盖已有转写产物")
    parser.add_argument(
        "--cache-eligible",
        action="store_true",
        help="标记为固定入口标准配置；直接调用默认不进入跨任务缓存",
    )
    parser.add_argument("--initial-prompt", default=DEFAULT_PROMPT, help="ASR 初始提示")
    parser.add_argument(
        "--model-root",
        type=Path,
        default=DEFAULT_MODEL_ROOT,
        help="模型缓存目录；默认 tools/asr-models",
    )
    return parser.parse_args()


def write_text(path: Path, text: str) -> None:
    temporary = path.with_name(f".{path.name}.{os.getpid()}.{time.time_ns()}.tmp")
    temporary.write_text(text, encoding="utf-8", newline="\n")
    os.replace(temporary, path)


def file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def standard_cache_config(beam_size: int) -> dict[str, Any]:
    return {
        "pipeline_version": ASR_PIPELINE_VERSION,
        "model": "large-v3-turbo",
        "language": "zh",
        "initial_prompt_sha256": hashlib.sha256(DEFAULT_PROMPT.encode("utf-8")).hexdigest(),
        "beam_size": beam_size,
        "batch_size": 0,
        "inference_mode": "sequential",
        "device_policy": "auto",
        "compute_type_policy": "default",
    }


def config_sha256(config: dict[str, Any]) -> str:
    canonical = json.dumps(config, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def load_audio_parts(capture_dir: Path) -> list[Path]:
    audio_dir = capture_dir / "audio"
    parts = sorted(audio_dir.glob("seg_*.wav"))
    if not parts:
        raise FileNotFoundError(f"未找到音频分段：{audio_dir / 'seg_*.wav'}")
    return parts


def combine_wav(parts: list[Path], destination: Path) -> float:
    expected_params: tuple[int, int, int, str] | None = None
    total_frames = 0
    frame_rate = 0

    with wave.open(str(destination), "wb") as output:
        for index, part in enumerate(parts):
            with wave.open(str(part), "rb") as source:
                params = (
                    source.getnchannels(),
                    source.getsampwidth(),
                    source.getframerate(),
                    source.getcomptype(),
                )
                if index == 0:
                    expected_params = params
                    frame_rate = source.getframerate()
                    output.setnchannels(source.getnchannels())
                    output.setsampwidth(source.getsampwidth())
                    output.setframerate(source.getframerate())
                    output.setcomptype(source.getcomptype(), source.getcompname())
                elif params != expected_params:
                    raise ValueError(f"WAV 参数不一致：{part.name}")
                frame_count = source.getnframes()
                payload = source.readframes(frame_count)
                frame_width = source.getnchannels() * source.getsampwidth()
                expected_bytes = frame_count * frame_width
                if frame_width <= 0 or len(payload) != expected_bytes:
                    raise ValueError(
                        f"WAV payload 截断：{part.name}，"
                        f"期望 {expected_bytes} bytes，实际 {len(payload)} bytes"
                    )
                output.writeframes(payload)
                total_frames += len(payload) // frame_width

    return total_frames / frame_rate if frame_rate else 0.0


def load_json_object(path: Path) -> dict[str, Any]:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return {}
    return value if isinstance(value, dict) else {}


def comments_capture_complete(capture_dir: Path, expected_bvid: str | None = None) -> bool:
    request = load_json_object(capture_dir / "request.json")
    video_payload = load_json_object(capture_dir / "video.json")
    metadata = load_json_object(capture_dir / "metadata.json")
    try:
        comments = json.loads((capture_dir / "comments.json").read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return False
    if video_payload.get("ok") is not True or not isinstance(video_payload.get("data"), dict):
        return False
    data = video_payload["data"]
    video = data.get("video")
    if not isinstance(video, dict):
        return False

    def normalized_bvid(value: Any) -> str:
        text = str(value or "")
        return "BV" + text[2:] if BVID_PATTERN.fullmatch(text) else ""

    source_bvid = normalized_bvid(metadata.get("bvid") or metadata.get("id"))
    request_bvid = normalized_bvid(request.get("bvid"))
    video_bvid = normalized_bvid(video.get("bvid") or video.get("id"))
    video_ids = [normalized_bvid(video.get(key)) for key in ("bvid", "id") if video.get(key)]
    expected = normalized_bvid(expected_bvid) if expected_bvid is not None else source_bvid
    if (
        not source_bvid
        or not expected
        or source_bvid != expected
        or request_bvid != source_bvid
        or video_bvid != source_bvid
        or any(value != source_bvid for value in video_ids)
    ):
        return False
    warnings = data.get("warnings") if isinstance(data.get("warnings"), list) else []
    upstream_comments = data.get("comments")
    return (
        request.get("include_comments") is True
        and isinstance(comments, list)
        and isinstance(upstream_comments, list)
        and comments == upstream_comments
        and not any(
            isinstance(warning, dict) and warning.get("code") == "comments_unavailable"
            for warning in warnings
        )
    )


def required_source_duration(metadata: dict[str, Any]) -> float:
    try:
        duration = float(metadata["duration_seconds"])
    except (KeyError, TypeError, ValueError) as exc:
        raise ValueError("metadata.json 缺少视频正时长，拒绝进入 ASR。") from exc
    if not math.isfinite(duration) or duration <= 0:
        raise ValueError("metadata.json 视频时长无效，拒绝进入 ASR。")
    return duration


def sanitize_asr_timeline(
    candidate_segments: list[dict[str, Any]], duration_seconds: float
) -> tuple[list[dict[str, Any]], list[str]]:
    """Return a monotonic timeline confined to the measured audio duration."""
    if not math.isfinite(duration_seconds) or duration_seconds <= 0:
        raise ASRIntegrityError(f"ASR 返回无效音频时长：{duration_seconds}")

    warnings: list[str] = []
    segments: list[dict[str, Any]] = []
    previous_end = 0.0
    for index, raw_segment in enumerate(candidate_segments):
        segment = dict(raw_segment)
        start = float(segment["start"])
        end = float(segment["end"])
        if not math.isfinite(start) or not math.isfinite(end) or start < 0 or end <= start:
            raise ASRIntegrityError(f"ASR 时间轴无效：segment {segment['id']} = {start}-{end}")
        if start < previous_end:
            raise ASRIntegrityError(f"ASR 时间轴倒序或重叠：segment {segment['id']}")

        is_isolated_tail = (
            index == len(candidate_segments) - 1
            and duration_seconds - 1.0 <= start <= duration_seconds + 1.0
        )
        if start >= duration_seconds or end > duration_seconds + 1.0:
            if is_isolated_tail:
                warnings.append(
                    f"丢弃越界尾段 {segment['id']}：{start:.3f}-{end:.3f}s，"
                    f"音频 {duration_seconds:.3f}s。"
                )
                continue
            raise ASRIntegrityError(
                f"ASR 片段越出音频：segment {segment['id']} = {start}-{end}s，"
                f"音频 {duration_seconds}s"
            )
        if end > duration_seconds:
            segment["end"] = duration_seconds
        if float(segment["end"]) <= start:
            raise ASRIntegrityError(f"ASR 截断后时间轴无效：segment {segment['id']}")
        previous_end = float(segment["end"])
        segments.append(segment)

    if not segments:
        raise ASRIntegrityError("时间轴 QA 后没有可用 ASR 片段。")
    return segments, warnings


def asr_duration_tolerance(source_audio_seconds: float) -> float:
    """Allow decoder/container rounding, not a materially shorter ASR view."""
    return min(0.25, max(0.05, source_audio_seconds * 0.0001))


def configure_windows_cuda_dlls() -> list[str]:
    """Expose installed CUDA/cuDNN DLL folders without changing the user environment."""
    if os.name != "nt":
        return []

    candidates: list[Path] = []
    cuda_path = os.environ.get("CUDA_PATH")
    if cuda_path:
        candidates.append(Path(cuda_path) / "bin")
    toolkit_root = Path(os.environ.get("ProgramFiles", r"C:\Program Files")) / (
        "NVIDIA GPU Computing Toolkit/CUDA"
    )
    if toolkit_root.is_dir():
        def version_key(path: Path) -> tuple[int, ...]:
            values = re.findall(r"\d+", path.parent.name)
            return tuple(int(value) for value in values)

        candidates.extend(sorted(toolkit_root.glob("v*/bin"), key=version_key, reverse=True))

    added: list[str] = []
    for candidate in candidates:
        resolved = candidate.resolve()
        if not resolved.is_dir() or str(resolved) in added:
            continue
        added.append(str(resolved))
        try:
            _DLL_DIRECTORY_HANDLES.append(os.add_dll_directory(str(resolved)))
        except (AttributeError, FileNotFoundError, OSError):
            pass
    if added:
        os.environ["PATH"] = os.pathsep.join([*added, os.environ.get("PATH", "")])
    return added


def device_candidates(requested: str, compute_type: str | None) -> list[tuple[str, str]]:
    configure_windows_cuda_dlls()
    import ctranslate2

    if requested == "cuda":
        return [("cuda", compute_type or "float16")]
    if requested == "cpu":
        return [("cpu", compute_type or "int8")]
    candidates: list[tuple[str, str]] = []
    if ctranslate2.get_cuda_device_count() > 0:
        candidates.append(("cuda", compute_type or "float16"))
    candidates.append(("cpu", compute_type or "int8"))
    return candidates


def transcribe(
    audio_path: Path,
    model_name: str,
    model_root: Path,
    candidates: list[tuple[str, str]],
    language: str,
    beam_size: int,
    batch_size: int,
    initial_prompt: str,
) -> tuple[list[dict[str, Any]], dict[str, Any], list[str]]:
    from faster_whisper import BatchedInferencePipeline, WhisperModel

    failures: list[str] = []
    model_root.mkdir(parents=True, exist_ok=True)

    for device, compute_type in candidates:
        try:
            model = WhisperModel(
                model_name,
                device=device,
                compute_type=compute_type,
                download_root=str(model_root),
            )
        except Exception as exc:
            failures.append(f"{device}/{compute_type}/model: {type(exc).__name__}: {exc}")
            continue

        inference_attempts: list[tuple[str, int]] = [("sequential", 0)]
        if device == "cuda" and batch_size > 1:
            batch_attempts = [batch_size]
            batch_attempts.extend(size for size in (16, 8) if 1 < size < batch_size)
            inference_attempts = [("batched", size) for size in dict.fromkeys(batch_attempts)] + inference_attempts

        for inference_mode, effective_batch_size in inference_attempts:
            try:
                common_options = {
                    "language": language or None,
                    "task": "transcribe",
                    "beam_size": beam_size,
                    "vad_filter": True,
                    "vad_parameters": {"min_silence_duration_ms": 500},
                    "initial_prompt": initial_prompt or None,
                    "word_timestamps": False,
                }
                if inference_mode == "batched":
                    runner = BatchedInferencePipeline(model=model)
                    raw_segments, info = runner.transcribe(
                        str(audio_path),
                        **common_options,
                        batch_size=effective_batch_size,
                        best_of=1,
                        temperature=0.0,
                        without_timestamps=False,
                        condition_on_previous_text=False,
                    )
                else:
                    raw_segments, info = model.transcribe(
                        str(audio_path),
                        **common_options,
                        best_of=1,
                        condition_on_previous_text=True,
                    )

                # faster-whisper is lazy: materialize inside the try block so CUDA
                # runtime failures can fall back to the next inference mode/device.
                candidate_segments = [
                    {
                        "id": int(segment.id),
                        "start": float(segment.start),
                        "end": float(segment.end),
                        "text": segment.text.strip(),
                        "avg_logprob": float(segment.avg_logprob),
                        "no_speech_prob": float(segment.no_speech_prob),
                    }
                    for segment in raw_segments
                    if segment.text.strip()
                ]
                if not candidate_segments:
                    raise ASRIntegrityError("ASR 未产生任何非空片段。")
                duration_seconds = float(info.duration)
                segments, timeline_warnings = sanitize_asr_timeline(
                    candidate_segments, duration_seconds
                )
                language_source = "forced" if language else "detected"
                metadata = {
                    "model": model_name,
                    "device": device,
                    "compute_type": compute_type,
                    "inference_mode": inference_mode,
                    "beam_size": beam_size,
                    "batch_size": effective_batch_size,
                    "profile": (
                        "draft"
                        if inference_mode == "batched"
                        else ("quality" if beam_size >= 5 else "fast")
                    ),
                    "language": info.language,
                    "language_source": language_source,
                    "language_probability": (
                        None if language_source == "forced" else float(info.language_probability)
                    ),
                    "duration_seconds": duration_seconds,
                    "duration_after_vad_seconds": float(info.duration_after_vad),
                    "timeline_warnings": timeline_warnings,
                }
                return segments, metadata, failures
            except ASRIntegrityError:
                raise
            except Exception as exc:  # GPU runtime failures must fall back cleanly.
                failures.append(
                    f"{device}/{compute_type}/{inference_mode}[{effective_batch_size}]: "
                    f"{type(exc).__name__}: {exc}"
                )
                raw_segments = None
                runner = None
                gc.collect()

    raise RuntimeError("；".join(failures))


def timestamp_hms(seconds: float) -> str:
    total = max(0, int(seconds))
    hours, remainder = divmod(total, 3600)
    minutes, secs = divmod(remainder, 60)
    return f"{hours:02d}:{minutes:02d}:{secs:02d}"


def timestamp_srt(seconds: float) -> str:
    millis = max(0, round(seconds * 1000))
    hours, remainder = divmod(millis, 3_600_000)
    minutes, remainder = divmod(remainder, 60_000)
    secs, millis = divmod(remainder, 1000)
    return f"{hours:02d}:{minutes:02d}:{secs:02d},{millis:03d}"


def render_txt(segments: list[dict[str, Any]]) -> str:
    lines = [
        "# 自动语音转写（未经人工校对）",
        "",
        "> 仅供学习整理，不构成投资建议。请结合原视频核对数字、术语和操作条件。",
        "",
    ]
    lines.extend(f"[{timestamp_hms(item['start'])}] {item['text']}" for item in segments)
    return "\n".join(lines).rstrip() + "\n"


def render_srt(segments: list[dict[str, Any]]) -> str:
    blocks = []
    for index, item in enumerate(segments, start=1):
        blocks.append(
            f"{index}\n{timestamp_srt(item['start'])} --> {timestamp_srt(item['end'])}\n{item['text']}"
        )
    return "\n\n".join(blocks).rstrip() + "\n"


def update_manifest(capture_dir: Path, metadata: dict[str, Any], failures: list[str]) -> None:
    manifest_path = capture_dir / "manifest.md"
    if not manifest_path.is_file():
        return
    manifest = manifest_path.read_text(encoding="utf-8")
    manifest = re.sub(
        r"- Content status: `[^`]+`",
        "- Content status: `asr_complete`",
        manifest,
        count=1,
    )
    marker = "<!-- local-asr -->"
    if marker in manifest:
        manifest = manifest.split(marker, 1)[0].rstrip() + "\n"
    failure_lines = "\n".join(f"- Fallback note: `{item}`" for item in failures)
    timeline_lines = "\n".join(
        f"- Timeline QA: `{item}`" for item in metadata.get("timeline_warnings", [])
    )
    language_line = (
        f"- Language: `{metadata['language']}` (forced)\n"
        if metadata["language_source"] == "forced"
        else f"- Detected language: `{metadata['language']}` "
        f"(probability {metadata['language_probability']:.4f})\n"
    )
    asr_section = (
        f"\n{marker}\n## Local ASR\n\n"
        f"- Engine: `faster-whisper`\n"
        f"- Model: `{metadata['model']}`\n"
        f"- Runtime: `{metadata['device']}/{metadata['compute_type']}`\n"
        f"- Inference: `{metadata['inference_mode']}` "
        f"(beam {metadata['beam_size']}, batch {metadata['batch_size']})\n"
        f"{language_line}"
        f"- Outputs: `transcript.txt`, `transcript.srt`, `transcript.json`\n"
    )
    if failure_lines:
        asr_section += failure_lines + "\n"
    if timeline_lines:
        asr_section += timeline_lines + "\n"
    write_text(manifest_path, manifest.rstrip() + "\n" + asr_section)


def main() -> int:
    args = parse_args()
    capture_dir = args.capture_dir.expanduser().resolve()
    if not capture_dir.is_dir():
        raise FileNotFoundError(f"采集目录不存在：{capture_dir}")

    output_paths = [capture_dir / name for name in ("transcript.txt", "transcript.srt", "transcript.json")]
    marker_path = capture_dir / "asr-artifacts.json"
    if not args.force and any(path.exists() for path in [*output_paths, marker_path]):
        raise FileExistsError("采集目录已有转写产物；为保护成功快照，确认后使用 --force 覆盖。")

    cache_config: dict[str, Any] | None = None
    if args.cache_eligible:
        if not (
            args.model == "large-v3-turbo"
            and args.device == "auto"
            and args.compute_type is None
            and args.language == "zh"
            and args.initial_prompt == DEFAULT_PROMPT
            and args.beam_size in {1, 5}
            and args.batch_size == 0
            and args.model_root.expanduser().resolve() == DEFAULT_MODEL_ROOT.resolve()
        ):
            raise ValueError("--cache-eligible 只能由固定 fast/quality 标准配置使用。")
        cache_config = standard_cache_config(args.beam_size)

    try:
        from ingest_bilibili import audio_duration
    except ImportError:
        from .ingest_bilibili import audio_duration

    source_metadata = load_json_object(capture_dir / "metadata.json")
    expected_duration = required_source_duration(source_metadata)
    validated_audio_seconds, parts, audio_errors = audio_duration(
        capture_dir / "audio",
        expected_duration=expected_duration,
    )
    if not parts or audio_errors:
        raise ValueError("音频分段未通过固定完整性校验：" + "；".join(audio_errors))
    temp_file = tempfile.NamedTemporaryFile(
        prefix="bilibili-asr-",
        suffix=".wav",
        dir=capture_dir,
        delete=False,
    )
    combined_path = Path(temp_file.name)
    temp_file.close()
    started = time.perf_counter()

    try:
        audio_seconds = combine_wav(parts, combined_path)
        if abs(audio_seconds - validated_audio_seconds) > 1.0 / 16_000:
            raise ValueError("合并音频时长与已验证 PCM payload 不一致。")
        segments, metadata, failures = transcribe(
            combined_path,
            args.model,
            args.model_root.expanduser().resolve(),
            device_candidates(args.device, args.compute_type),
            args.language,
            args.beam_size,
            args.batch_size,
            args.initial_prompt,
        )
        decoder_seconds = float(metadata["duration_seconds"])
        if abs(decoder_seconds - audio_seconds) > asr_duration_tolerance(audio_seconds):
            raise ValueError(
                "ASR 解码时长与已验证 PCM 时长不一致："
                f"{decoder_seconds:.3f}s != {audio_seconds:.3f}s。"
            )
    finally:
        combined_path.unlink(missing_ok=True)

    metadata.update(
        {
            "schema_version": "1",
            "engine": "faster-whisper",
            "capture_dir": str(capture_dir),
            "source_audio_parts": len(parts),
            "source_audio_seconds": audio_seconds,
            "transcribed_at": datetime.now().astimezone().isoformat(timespec="seconds"),
            "elapsed_seconds": time.perf_counter() - started,
            "automatic_transcript": True,
            "human_reviewed": False,
            "cache_eligible": bool(args.cache_eligible),
            "fallback_failures": failures,
        }
    )
    if cache_config is not None:
        metadata["pipeline_version"] = ASR_PIPELINE_VERSION
        metadata["cache_config"] = cache_config
        metadata["cache_config_sha256"] = config_sha256(cache_config)
    payload = {"metadata": metadata, "segments": segments}
    tracked_paths = [*output_paths, capture_dir / "manifest.md", marker_path]
    originals = {path: path.read_bytes() if path.exists() else None for path in tracked_paths}
    try:
        write_text(capture_dir / "transcript.txt", render_txt(segments))
        write_text(capture_dir / "transcript.srt", render_srt(segments))
        write_text(
            capture_dir / "transcript.json",
            json.dumps(payload, ensure_ascii=False, indent=2) + "\n",
        )
        update_manifest(capture_dir, metadata, failures)
        comments_complete = comments_capture_complete(capture_dir)
        artifact_paths = [*output_paths, capture_dir / "metadata.json", capture_dir / "manifest.md"]
        if comments_complete:
            artifact_paths.extend(
                [
                    capture_dir / "comments.json",
                    capture_dir / "request.json",
                    capture_dir / "video.json",
                ]
            )
        ai_summary_path = capture_dir / "ai-summary.txt"
        if ai_summary_path.is_file():
            artifact_paths.append(ai_summary_path)
        marker_payload = {
            "schema_version": "1",
            "content_status": "asr_complete",
            "profile": metadata["profile"],
            "cache_eligible": metadata["cache_eligible"],
            "pipeline_version": metadata.get("pipeline_version"),
            "cache_config": metadata.get("cache_config"),
            "cache_config_sha256": metadata.get("cache_config_sha256"),
            "comments_complete": comments_complete,
            "files": {
                path.name: {"size": path.stat().st_size, "sha256": file_sha256(path)}
                for path in artifact_paths
            },
        }
        write_text(marker_path, json.dumps(marker_payload, ensure_ascii=False, indent=2) + "\n")
    except Exception:
        for path, original in originals.items():
            if original is None:
                path.unlink(missing_ok=True)
                continue
            temporary = path.with_name(f".{path.name}.{os.getpid()}.{time.time_ns()}.rollback.tmp")
            temporary.write_bytes(original)
            os.replace(temporary, path)
        raise

    print(
        json.dumps(
            {
                "ok": True,
                "capture_dir": str(capture_dir),
                "content_status": "asr_complete",
                "segments": len(segments),
                "model": metadata["model"],
                "runtime": f"{metadata['device']}/{metadata['compute_type']}",
                "inference_mode": metadata["inference_mode"],
                "beam_size": metadata["beam_size"],
                "batch_size": metadata["batch_size"],
                "profile": metadata["profile"],
                "cache_eligible": metadata["cache_eligible"],
                "timeline_warnings": metadata["timeline_warnings"],
                "elapsed_seconds": round(metadata["elapsed_seconds"], 3),
            },
            ensure_ascii=False,
            indent=2,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
