#!/usr/bin/env python3
"""Regression tests for integrity-checked extraction cache reuse."""

from __future__ import annotations

import argparse
import contextlib
import copy
import io
import json
import os
import subprocess
import sys
import tempfile
import types
import wave
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import extract_bilibili as cache  # noqa: E402
import ingest_bilibili as ingest  # noqa: E402
import knowledge_ingest as knowledge  # noqa: E402
import transcribe_audio as producer  # noqa: E402


def write_json(path: Path, value: object) -> None:
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def write_manifest(capture: Path, bvid: str, *, duplicate_bvid: bool = False) -> None:
    relative_capture = capture.relative_to(cache.PROJECT_ROOT).as_posix()
    duplicate = f"- BVID: {bvid}\n" if duplicate_bvid else ""
    (capture / "manifest.md").write_text(
        "# Capture\n\n"
        f"- BVID: {bvid}\n"
        f"{duplicate}"
        f"- Capture directory: `{relative_capture}`\n"
        "- Content status: `asr_complete`\n",
        encoding="utf-8",
    )


def write_marker(
    capture: Path,
    transcript: dict[str, object],
    *,
    comments: bool = False,
    ai_summary: bool = False,
) -> None:
    metadata = transcript["metadata"]
    assert isinstance(metadata, dict)
    names = ["transcript.txt", "transcript.srt", "transcript.json", "metadata.json", "manifest.md"]
    if comments:
        names.extend(["comments.json", "request.json", "video.json"])
    if ai_summary:
        names.append("ai-summary.txt")
    marker = {
        "schema_version": "1",
        "content_status": "asr_complete",
        "profile": metadata["profile"],
        "cache_eligible": metadata["cache_eligible"],
        "pipeline_version": metadata["pipeline_version"],
        "cache_config": metadata["cache_config"],
        "cache_config_sha256": metadata["cache_config_sha256"],
        "comments_complete": comments,
        "files": {
            name: {
                "size": (capture / name).stat().st_size,
                "sha256": cache.file_sha256(capture / name),
            }
            for name in names
        },
    }
    write_json(capture / "asr-artifacts.json", marker)


def build_asr_capture(root: Path, bvid: str, stamp: str = "20260718-000000") -> tuple[Path, dict[str, object]]:
    capture = root / "raw" / "bilibili" / bvid / stamp
    capture.mkdir(parents=True, exist_ok=True)
    for child in capture.iterdir():
        if not child.is_file():
            raise AssertionError(f"unexpected directory in isolated fixture: {child}")
        child.unlink()
    config = cache.expected_cache_config("fast")
    metadata = {
        "bvid": bvid,
        "title": "cache test",
        "url": f"https://www.bilibili.com/video/{bvid}",
        "duration_seconds": 5.0,
    }
    write_json(capture / "metadata.json", metadata)
    (capture / "transcript.txt").write_text("第一句。\n第二句。\n", encoding="utf-8")
    (capture / "transcript.srt").write_text(
        "1\n00:00:00,000 --> 00:00:02,000\n第一句。\n\n"
        "2\n00:00:02,000 --> 00:00:05,000\n第二句。\n",
        encoding="utf-8",
    )
    transcript: dict[str, object] = {
        "metadata": {
            "capture_dir": str(capture.resolve()),
            "source_audio_seconds": 5.0,
            "duration_seconds": 5.0,
            "model": "large-v3-turbo",
            "language": "zh",
            "inference_mode": "sequential",
            "beam_size": 1,
            "batch_size": 0,
            "profile": "fast",
            "cache_eligible": True,
            "pipeline_version": cache.ASR_PIPELINE_VERSION,
            "cache_config": config,
            "cache_config_sha256": cache.config_sha256(config),
        },
        "segments": [
            {"id": 0, "start": 0.0, "end": 2.0, "text": "第一句。"},
            {"id": 1, "start": 2.0, "end": 5.0, "text": "第二句。"},
        ],
    }
    write_json(capture / "transcript.json", transcript)
    write_manifest(capture, bvid)
    write_marker(capture, transcript)
    return capture, transcript


def assert_rejected(capture: Path, transcript: dict[str, object], bvid: str, comments: bool = False) -> None:
    if cache.valid_asr_artifacts(capture, transcript, bvid, comments) is not None:
        raise AssertionError("unsafe ASR capture was reused")


def test_asr_guards(root: Path) -> None:
    bvid = "BV1Test12345"

    capture, transcript = build_asr_capture(root, bvid)
    if cache.valid_asr_artifacts(capture, transcript, bvid, False) != "fast":
        raise AssertionError("valid fixed ASR capture was not reusable")

    (capture / "transcript.txt").write_text("被篡改。\n", encoding="utf-8")
    assert_rejected(capture, transcript, bvid)

    capture, transcript = build_asr_capture(root, bvid)
    bad_config = copy.deepcopy(transcript)
    bad_metadata = bad_config["metadata"]
    assert isinstance(bad_metadata, dict)
    bad_metadata["cache_config_sha256"] = "0" * 64
    write_json(capture / "transcript.json", bad_config)
    write_marker(capture, bad_config)
    assert_rejected(capture, bad_config, bvid)

    capture, transcript = build_asr_capture(root, bvid)
    custom_config = copy.deepcopy(transcript)
    custom_metadata = custom_config["metadata"]
    assert isinstance(custom_metadata, dict)
    custom_payload = copy.deepcopy(custom_metadata["cache_config"])
    assert isinstance(custom_payload, dict)
    custom_payload["model"] = "tiny"
    custom_metadata["model"] = "tiny"
    custom_metadata["cache_config"] = custom_payload
    custom_metadata["cache_config_sha256"] = cache.config_sha256(custom_payload)
    write_json(capture / "transcript.json", custom_config)
    write_marker(capture, custom_config)
    assert_rejected(capture, custom_config, bvid)

    capture, transcript = build_asr_capture(root, bvid)
    draft = copy.deepcopy(transcript)
    draft_metadata = draft["metadata"]
    assert isinstance(draft_metadata, dict)
    draft_metadata.update({"inference_mode": "batched", "batch_size": 16, "profile": "draft"})
    write_json(capture / "transcript.json", draft)
    write_marker(capture, draft)
    assert_rejected(capture, draft, bvid)

    capture, transcript = build_asr_capture(root, bvid, "20260718-000001")
    legacy = copy.deepcopy(transcript)
    legacy_metadata = legacy["metadata"]
    assert isinstance(legacy_metadata, dict)
    for key in ("profile", "inference_mode", "beam_size", "batch_size", "cache_eligible"):
        legacy_metadata.pop(key, None)
    write_json(capture / "transcript.json", legacy)
    assert_rejected(capture, legacy, bvid)

    capture, transcript = build_asr_capture(root, bvid)
    wrong_capture = copy.deepcopy(transcript)
    wrong_capture_metadata = wrong_capture["metadata"]
    assert isinstance(wrong_capture_metadata, dict)
    wrong_capture_metadata["capture_dir"] = str(capture.parent / "elsewhere")
    write_json(capture / "transcript.json", wrong_capture)
    write_marker(capture, wrong_capture)
    assert_rejected(capture, wrong_capture, bvid)

    capture, transcript = build_asr_capture(root, bvid)
    write_manifest(capture, bvid, duplicate_bvid=True)
    write_marker(capture, transcript)
    assert_rejected(capture, transcript, bvid)

    capture, transcript = build_asr_capture(root, bvid)
    (capture / "transcript.srt").write_text(
        "1\n00:00:00,000 --> 00:00:01,500\n第一句。\n\n"
        "2\n00:00:02,000 --> 00:00:05,000\n被替换。\n",
        encoding="utf-8",
    )
    write_marker(capture, transcript)
    assert_rejected(capture, transcript, bvid)

    capture, transcript = build_asr_capture(root, bvid)
    write_json(capture / "comments.json", [{"message": "original"}])
    write_json(capture / "request.json", {"include_comments": True, "bvid": bvid})
    write_json(
        capture / "video.json",
        {
            "ok": True,
            "data": {
                "video": {"bvid": bvid, "id": bvid},
                "comments": [{"message": "original"}],
                "warnings": [],
            },
        },
    )
    write_marker(capture, transcript, comments=True)
    if cache.valid_asr_artifacts(capture, transcript, bvid, True) != "fast":
        raise AssertionError("valid comments hash was not accepted")
    write_json(capture / "comments.json", [{"message": "tampered"}])
    assert_rejected(capture, transcript, bvid, comments=True)

    capture, transcript = build_asr_capture(root, bvid)
    write_json(capture / "comments.json", [])
    write_json(capture / "request.json", {"include_comments": True, "bvid": bvid})
    write_json(
        capture / "video.json",
        {
            "ok": True,
            "data": {
                "video": {"bvid": bvid, "id": bvid},
                "comments": [],
                "warnings": [],
            },
        },
    )
    if not producer.comments_capture_complete(capture):
        raise AssertionError("successful empty comments response was not distinguished")
    write_marker(capture, transcript, comments=True)
    if cache.valid_asr_artifacts(capture, transcript, bvid, True) != "fast":
        raise AssertionError("valid empty comments array was not accepted")
    empty_comments_hit = cache.find_reusable_capture(
        bvid, root / "raw" / "bilibili", "fast", True
    )
    if not empty_comments_hit or Path(empty_comments_hit["capture_dir"]) != capture:
        raise AssertionError("empty comments array did not pass full cache lookup")

    capture, transcript = build_asr_capture(root, bvid)
    write_json(capture / "comments.json", [])
    write_json(capture / "request.json", {"include_comments": True, "bvid": bvid})
    if producer.comments_capture_complete(capture):
        raise AssertionError("missing video.json was treated as completed comments")
    write_json(
        capture / "video.json",
        {
            "ok": True,
            "data": {
                "video": {"bvid": bvid, "id": bvid},
                "comments": [],
                "warnings": [{"code": "comments_unavailable"}],
            },
        },
    )
    if producer.comments_capture_complete(capture):
        raise AssertionError("comments_unavailable was treated as successful empty comments")
    write_marker(capture, transcript, comments=False)
    if cache.valid_asr_artifacts(capture, transcript, bvid, True) is not None:
        raise AssertionError("failed comments request was confused with a valid empty list")

    capture, transcript = build_asr_capture(root, bvid)
    write_json(capture / "comments.json", [])
    write_json(
        capture / "request.json",
        {"include_comments": True, "bvid": "BV1Wrong12345"},
    )
    write_json(
        capture / "video.json",
        {
            "ok": True,
            "data": {
                "video": {"bvid": bvid, "id": bvid},
                "comments": [],
                "warnings": [],
            },
        },
    )
    if producer.comments_capture_complete(capture):
        raise AssertionError("cross-video request provenance passed comments validation")
    write_json(capture / "request.json", {"include_comments": True, "bvid": bvid})
    write_json(
        capture / "video.json",
        {
            "ok": True,
            "data": {
                "video": {"bvid": "BV1Wrong12345", "id": "BV1Wrong12345"},
                "comments": [],
                "warnings": [],
            },
        },
    )
    if producer.comments_capture_complete(capture):
        raise AssertionError("cross-video response provenance passed comments validation")
    write_marker(capture, transcript, comments=True)
    assert_rejected(capture, transcript, bvid, comments=True)

    capture, transcript = build_asr_capture(root, bvid)
    (capture / "ai-summary.txt").write_text("原始摘要。\n", encoding="utf-8")
    write_marker(capture, transcript, ai_summary=True)
    if cache.valid_asr_artifacts(capture, transcript, bvid, False) != "fast":
        raise AssertionError("valid AI-summary hash was not accepted")
    (capture / "ai-summary.txt").write_text("篡改摘要。\n", encoding="utf-8")
    assert_rejected(capture, transcript, bvid)

    capture, transcript = build_asr_capture(root, bvid)
    metadata_path = capture / "metadata.json"
    same_bvid_tamper = json.loads(metadata_path.read_text(encoding="utf-8"))
    same_bvid_tamper["title"] = "tampered but same BVID"
    write_json(metadata_path, same_bvid_tamper)
    assert_rejected(capture, transcript, bvid)

    nan_payload = copy.deepcopy(transcript)
    nan_metadata = nan_payload["metadata"]
    assert isinstance(nan_metadata, dict)
    nan_metadata["source_audio_seconds"] = float("nan")
    if cache.valid_transcript_payload(nan_payload):
        raise AssertionError("NaN duration bypassed transcript validation")

    capture, transcript = build_asr_capture(root, bvid)
    short_decoder = copy.deepcopy(transcript)
    short_decoder_metadata = short_decoder["metadata"]
    assert isinstance(short_decoder_metadata, dict)
    short_decoder_metadata["duration_seconds"] = 1.0
    write_json(capture / "transcript.json", short_decoder)
    write_marker(capture, short_decoder)
    if cache.valid_transcript_payload(short_decoder):
        raise AssertionError("short ASR decoder duration passed payload validation")
    assert_rejected(capture, short_decoder, bvid)

    capture, transcript = build_asr_capture(root, bvid)
    wrong_metadata = {"bvid": "BV1Wrong12345", "title": "wrong"}
    write_json(capture / "metadata.json", wrong_metadata)
    write_marker(capture, transcript)
    if cache.find_reusable_capture(bvid, root / "raw" / "bilibili", "fast", False) is not None:
        raise AssertionError("metadata BVID mismatch was reused")

    capture, transcript = build_asr_capture(root, bvid)
    source_metadata = json.loads((capture / "metadata.json").read_text(encoding="utf-8"))
    source_metadata.pop("duration_seconds", None)
    write_json(capture / "metadata.json", source_metadata)
    write_marker(capture, transcript)
    assert_rejected(capture, transcript, bvid)
    try:
        producer.required_source_duration(source_metadata)
    except ValueError:
        pass
    else:
        raise AssertionError("direct transcribe accepted missing video duration")

    guard_capture = root / "producer-cache-guard"
    guard_capture.mkdir()
    original_argv = sys.argv
    sys.argv = ["transcribe_audio.py", str(guard_capture), "--cache-eligible", "--model", "tiny"]
    try:
        try:
            producer.main()
        except ValueError:
            pass
        else:
            raise AssertionError("producer accepted custom --cache-eligible configuration")
    finally:
        sys.argv = original_argv

    old_capture, old_transcript = build_asr_capture(root, bvid, "20260718-000010")
    newest_capture, _ = build_asr_capture(root, bvid, "20260718-000011")
    (newest_capture / "metadata.json").write_bytes(b"\xff\xfe\xfa")
    reusable = cache.find_reusable_capture(
        bvid, root / "raw" / "bilibili", "fast", False
    )
    if not reusable or Path(reusable["capture_dir"]) != old_capture:
        raise AssertionError("invalid UTF-8 cache blocked fallback to an older valid capture")
    if cache.valid_asr_artifacts(old_capture, old_transcript, bvid, False) != "fast":
        raise AssertionError("older valid capture was damaged during UTF-8 fallback test")


def test_producer_timeline_guards(root: Path) -> None:
    base = {"id": 0, "start": 0.0, "end": 4.0, "text": "正文。"}
    tail = {"id": 1, "start": 5.1, "end": 5.5, "text": "越界尾声。"}
    segments, warnings = producer.sanitize_asr_timeline([base, tail], 5.0)
    if len(segments) != 1 or not warnings or float(segments[0]["end"]) <= float(segments[0]["start"]):
        raise AssertionError("isolated tail outside duration produced an invalid segment")

    clamped = {"id": 1, "start": 4.8, "end": 5.2, "text": "轻微越界。"}
    segments, _ = producer.sanitize_asr_timeline([base, clamped], 5.0)
    if float(segments[-1]["end"]) != 5.0 or float(segments[-1]["end"]) <= float(segments[-1]["start"]):
        raise AssertionError("slightly overlong tail was not safely clamped")

    far_tail = {"id": 1, "start": 7.0, "end": 8.0, "text": "严重越界。"}
    try:
        producer.sanitize_asr_timeline([base, far_tail], 5.0)
    except RuntimeError:
        pass
    else:
        raise AssertionError("far-out ASR tail was silently accepted")

    minor_overlap = {"id": 1, "start": 3.97, "end": 4.5, "text": "重叠。"}
    try:
        producer.sanitize_asr_timeline([base, minor_overlap], 5.0)
    except RuntimeError:
        pass
    else:
        raise AssertionError("30ms ASR overlap passed producer validation")

    constructed_devices: list[str] = []

    class FakeWhisperModel:
        def __init__(self, _model: str, *, device: str, **_kwargs: object) -> None:
            constructed_devices.append(device)

        def transcribe(self, _audio: str, **_kwargs: object) -> tuple[list[object], object]:
            raw = [
                types.SimpleNamespace(
                    id=0,
                    start=0.0,
                    end=4.0,
                    text="正文。",
                    avg_logprob=-0.1,
                    no_speech_prob=0.0,
                ),
                types.SimpleNamespace(
                    id=1,
                    start=3.97,
                    end=4.5,
                    text="重叠。",
                    avg_logprob=-0.1,
                    no_speech_prob=0.0,
                ),
            ]
            info = types.SimpleNamespace(
                duration=5.0,
                duration_after_vad=5.0,
                language="zh",
                language_probability=1.0,
            )
            return raw, info

    fake_module = types.ModuleType("faster_whisper")
    fake_module.WhisperModel = FakeWhisperModel
    fake_module.BatchedInferencePipeline = object
    real_module = sys.modules.get("faster_whisper")
    sys.modules["faster_whisper"] = fake_module
    try:
        try:
            producer.transcribe(
                root / "unused.wav",
                "fake-model",
                root / "fake-model-root",
                [("cuda", "float16"), ("cpu", "int8")],
                "zh",
                1,
                0,
                "",
            )
        except producer.ASRIntegrityError:
            pass
        else:
            raise AssertionError("deterministic ASR timeline error did not fail closed")
    finally:
        if real_module is None:
            sys.modules.pop("faster_whisper", None)
        else:
            sys.modules["faster_whisper"] = real_module
    if constructed_devices != ["cuda"]:
        raise AssertionError("deterministic ASR QA error triggered a slow CPU retry")


def test_subtitle_guards(root: Path) -> None:
    bvid = "BV1Subt12345"
    capture = root / "raw" / "bilibili" / bvid / "20260718-000000"
    capture.mkdir(parents=True)
    items = [
        {"from": 0.0, "to": 2.0, "content": "字幕一。"},
        {"from": 2.0, "to": 4.0, "content": "字幕二。"},
    ]
    if ingest.canonical_subtitle_text(items) != "字幕一。\n字幕二。":
        raise AssertionError("first-run subtitle text was not canonically derived from items")
    spaced_items = [
        {"from": 0.0, "to": 1.0, "content": "A  "},
        {"from": 1.0, "to": 2.0, "content": "  B"},
    ]
    if ingest.canonical_subtitle_text(spaced_items) != "A\nB":
        raise AssertionError("subtitle items did not share per-item text canonicalization")
    write_json(capture / "metadata.json", {"bvid": bvid, "title": "subtitle test"})
    write_json(capture / "subtitle-items.json", items)
    (capture / "subtitle.txt").write_text("字幕一。\n字幕二。\n", encoding="utf-8")
    (capture / "subtitle.srt").write_text(
        "1\n00:00:00,000 --> 00:00:02,000\n字幕一。\n\n"
        "2\n00:00:02,000 --> 00:00:04,000\n字幕二。\n",
        encoding="utf-8",
    )
    relative_capture = capture.relative_to(root).as_posix()
    (capture / "manifest.md").write_text(
        "# Capture\n\n"
        f"- BVID: {bvid}\n"
        f"- Capture directory: `{relative_capture}`\n"
        "- Content status: `subtitle_complete`\n",
        encoding="utf-8",
    )
    names = ("subtitle.txt", "subtitle.srt", "subtitle-items.json", "metadata.json", "manifest.md")
    marker = {
        "schema_version": "1",
        "content_status": "subtitle_complete",
        "cache_eligible": True,
        "files": {
            name: {"size": (capture / name).stat().st_size, "sha256": cache.file_sha256(capture / name)}
            for name in names
        },
    }
    write_json(capture / "subtitle-artifacts.json", marker)
    if not cache.valid_subtitle_artifacts(capture, bvid, False):
        raise AssertionError("valid subtitle capture was not reusable")

    (capture / "subtitle.txt").write_text("与 items 不一致。\n", encoding="utf-8")
    marker["files"]["subtitle.txt"] = {
        "size": (capture / "subtitle.txt").stat().st_size,
        "sha256": cache.file_sha256(capture / "subtitle.txt"),
    }
    write_json(capture / "subtitle-artifacts.json", marker)
    if cache.valid_subtitle_artifacts(capture, bvid, False):
        raise AssertionError("subtitle TXT/items mismatch was reused")

    (capture / "subtitle.txt").write_text("字幕一。\n字幕二。\n", encoding="utf-8")
    marker["files"]["subtitle.txt"] = {
        "size": (capture / "subtitle.txt").stat().st_size,
        "sha256": cache.file_sha256(capture / "subtitle.txt"),
    }

    (capture / "subtitle.srt").write_text(
        "1\n00:00:00,000 --> 00:00:02,000\n字幕一。\n\n"
        "2\n00:00:02,000 --> 00:00:04,000\n同段数但文本错误。\n",
        encoding="utf-8",
    )
    marker["files"]["subtitle.srt"] = {
        "size": (capture / "subtitle.srt").stat().st_size,
        "sha256": cache.file_sha256(capture / "subtitle.srt"),
    }
    write_json(capture / "subtitle-artifacts.json", marker)
    if cache.valid_subtitle_artifacts(capture, bvid, False):
        raise AssertionError("subtitle SRT/items mismatch was reused")

    overlap_items = [
        {"from": 0.0, "to": 3.0, "content": "字幕一。"},
        {"from": 2.0, "to": 4.0, "content": "字幕二。"},
    ]
    write_json(capture / "subtitle-items.json", overlap_items)
    (capture / "subtitle.srt").write_text(
        "1\n00:00:00,000 --> 00:00:03,000\n字幕一。\n\n"
        "2\n00:00:02,000 --> 00:00:04,000\n字幕二。\n",
        encoding="utf-8",
    )
    if cache.srt_matches_items(
        capture / "subtitle.srt", overlap_items, "from", "to", "content"
    ):
        raise AssertionError("overlapping subtitle timeline passed cache validation")

    minor_overlap_items = [
        {"from": 0.0, "to": 2.0, "content": "字幕一。"},
        {"from": 1.97, "to": 4.0, "content": "字幕二。"},
    ]
    if ingest.valid_subtitle_items(minor_overlap_items):
        raise AssertionError("30ms subtitle overlap passed first-run validation")

    write_json(capture / "subtitle-items.json", items)
    (capture / "subtitle.srt").write_text(
        "1\n00:00:00,000 --> 00:00:02,000\n字幕一。\n\n"
        "2\n00:00:02,000 --> 00:00:04,000\n字幕二。\n",
        encoding="utf-8",
    )
    (capture / "subtitle.txt").write_bytes(b"\xff\xfe")
    if cache.valid_subtitle_artifacts(capture, bvid, False):
        raise AssertionError("invalid UTF-8 subtitle snapshot was accepted")


def test_ingest_cross_video_rejected(root: Path) -> None:
    bvid = "BV1Test12345"
    wrong_bvid = "BV1Wrong2345"
    args = argparse.Namespace(
        url=f"https://www.bilibili.com/video/{bvid}",
        known_bvid=bvid,
        resolved_url=f"https://www.bilibili.com/video/{bvid}",
        output_root=root / "ingest-provenance",
        fallback="none",
        include_comments=True,
        timeout=10,
        audio_timeout=10,
    )
    real_parse_args = ingest.parse_args
    real_bili_executable = ingest.bili_executable
    real_run_bili = ingest.run_bili

    def fake_run_bili(
        _executable: Path, arguments: list[str], _timeout: int
    ) -> ingest.CommandResult:
        if arguments[0] == "status":
            payload = {"ok": True, "data": {"authenticated": True}}
        else:
            payload = {
                "ok": True,
                "data": {
                    "video": {
                        "bvid": wrong_bvid,
                        "id": wrong_bvid,
                        "title": "wrong video",
                        "duration_seconds": 4.0,
                    },
                    "subtitle": {
                        "available": True,
                        "text": "错误来源字幕。",
                        "items": [
                            {"from": 0.0, "to": 4.0, "content": "错误来源字幕。"}
                        ],
                    },
                    "comments": [],
                    "warnings": [],
                },
            }
        return ingest.CommandResult(0, "", "", payload)

    ingest.parse_args = lambda: args
    ingest.bili_executable = lambda: root / "fake-bili.exe"
    ingest.run_bili = fake_run_bili
    output = io.StringIO()
    try:
        with contextlib.redirect_stdout(output):
            result = ingest.main()
    finally:
        ingest.parse_args = real_parse_args
        ingest.bili_executable = real_bili_executable
        ingest.run_bili = real_run_bili
    payload = json.loads(output.getvalue())
    capture = Path(payload["capture_dir"])
    if (
        result == 0
        or payload.get("error") != "upstream_bvid_mismatch"
        or (capture / "subtitle-artifacts.json").exists()
        or (capture / "comments.json").exists()
        or (capture / "metadata.json").exists()
    ):
        raise AssertionError("fresh ingest accepted content from a different upstream BV")


def test_audio_segment_guards(root: Path) -> None:
    def write_wav(
        path: Path,
        seconds: float,
        *,
        channels: int = 1,
        sample_width: int = 2,
        rate: int = 16_000,
    ) -> None:
        frames = round(seconds * rate)
        with wave.open(str(path), "wb") as output:
            output.setnchannels(channels)
            output.setsampwidth(sample_width)
            output.setframerate(rate)
            output.writeframes(b"\x00" * frames * channels * sample_width)

    audio_dir = root / "audio-fixture"
    audio_dir.mkdir()
    for name in ("seg_000.wav", "seg_002.wav"):
        write_wav(audio_dir / name, 0.01)
    _, files, errors = ingest.audio_duration(audio_dir)
    if len(files) != 2 or not any("不连续" in error for error in errors):
        raise AssertionError("missing WAV segment was not rejected")

    valid_dir = root / "audio-valid"
    valid_dir.mkdir()
    write_wav(valid_dir / "seg_000.wav", 25.0)
    write_wav(valid_dir / "seg_001.wav", 14.0)
    measured, _, errors = ingest.audio_duration(valid_dir, expected_duration=39.0)
    if errors or abs(measured - 39.0) > 0.001:
        raise AssertionError(f"valid fixed WAV segments were rejected: {errors}")
    _, _, errors = ingest.audio_duration(valid_dir, expected_duration=None)
    if not any("metadata" in error for error in errors):
        raise AssertionError("production audio validation skipped missing video duration")

    short_dir = root / "audio-short"
    short_dir.mkdir()
    write_wav(short_dir / "seg_000.wav", 10.0)
    _, _, errors = ingest.audio_duration(short_dir, expected_duration=20.0)
    if not any("总时长" in error for error in errors):
        raise AssertionError("20s video with only 10s PCM was accepted")

    bad_middle = root / "audio-bad-middle"
    bad_middle.mkdir()
    write_wav(bad_middle / "seg_000.wav", 23.9)
    write_wav(bad_middle / "seg_001.wav", 5.0)
    _, _, errors = ingest.audio_duration(bad_middle, expected_duration=28.9)
    if not any("非末段" in error for error in errors):
        raise AssertionError("short non-final segment was accepted")

    wrong_params = root / "audio-wrong-params"
    wrong_params.mkdir()
    write_wav(wrong_params / "seg_000.wav", 5.0, channels=2)
    _, _, errors = ingest.audio_duration(wrong_params, expected_duration=5.0)
    if not any("参数无效" in error for error in errors):
        raise AssertionError("stereo WAV was accepted")

    truncated_dir = root / "audio-truncated"
    truncated_dir.mkdir()
    truncated = truncated_dir / "seg_000.wav"
    write_wav(truncated, 1.0)
    payload = truncated.read_bytes()
    truncated.write_bytes(payload[: len(payload) // 2])
    _, _, errors = ingest.audio_duration(truncated_dir, expected_duration=1.0)
    if not any("payload 截断" in error for error in errors):
        raise AssertionError("truncated WAV payload was accepted from its header")

    broken_header_dir = root / "audio-broken-header"
    broken_header_dir.mkdir()
    (broken_header_dir / "seg_000.wav").write_bytes(b"RIFF")
    _, _, errors = ingest.audio_duration(broken_header_dir, expected_duration=1.0)
    if not errors:
        raise AssertionError("severely truncated WAV header did not fail closed")


def test_no_asr_exit_code(root: Path) -> None:
    capture = root / "no-asr-capture"
    capture.mkdir()
    args = argparse.Namespace(
        url="BV1NoAsr1234",
        known_bvid=None,
        output_root=None,
        include_comments=False,
        no_asr=True,
        fresh=True,
        quality=False,
        model="large-v3-turbo",
        device="auto",
        compute_type=None,
        beam_size=None,
        batch_size=None,
        timeout=180,
        audio_timeout=1800,
        asr_timeout=7200,
    )
    original_parse_args = cache.parse_args
    original_run_json = cache.run_json
    cache.parse_args = lambda: args
    cache.run_json = lambda _command, timeout: {
        "ok": True,
        "bvid": "BV1NoAsr1234",
        "title": "no ASR",
        "capture_dir": str(capture),
        "content_status": "audio_pending_asr",
        "subtitle_available": False,
        "audio_available": True,
        "warnings": [],
    }
    try:
        with contextlib.redirect_stdout(io.StringIO()):
            result = cache.main()
    finally:
        cache.parse_args = original_parse_args
        cache.run_json = original_run_json
    if result != 0:
        raise AssertionError("successful --no-asr audio preparation returned nonzero")


def test_short_link_single_resolution(root: Path) -> None:
    capture = root / "short-link-capture"
    capture.mkdir()
    args = argparse.Namespace(
        url="https://b23.tv/one-hop",
        known_bvid=None,
        output_root=root / "short-output",
        include_comments=False,
        no_asr=False,
        fresh=True,
        quality=False,
        model="large-v3-turbo",
        device="auto",
        compute_type=None,
        beam_size=None,
        batch_size=None,
        timeout=180,
        audio_timeout=1800,
        asr_timeout=7200,
    )
    resolve_calls = 0
    commands: list[list[str]] = []
    real_parse_args = cache.parse_args
    real_run_json = cache.run_json
    real_extract_bvid = ingest.extract_bvid

    def fake_resolve(value: str) -> tuple[str, str]:
        nonlocal resolve_calls
        resolve_calls += 1
        return "BV1Short2345", "https://www.bilibili.com/video/BV1Short2345"

    def fake_run(command: list[str], timeout: int) -> dict[str, object]:
        commands.append(command)
        return {
            "ok": True,
            "bvid": "BV1Short2345",
            "capture_dir": str(capture),
            "content_status": "metadata_only",
            "subtitle_available": False,
            "audio_available": False,
            "warnings": [],
        }

    cache.parse_args = lambda: args
    cache.run_json = fake_run
    ingest.extract_bvid = fake_resolve
    try:
        with contextlib.redirect_stdout(io.StringIO()):
            result = cache.main()
    finally:
        cache.parse_args = real_parse_args
        cache.run_json = real_run_json
        ingest.extract_bvid = real_extract_bvid
    if result != 3 or resolve_calls != 1 or len(commands) != 1:
        raise AssertionError("短链没有只解析一次")
    if "--known-bvid" not in commands[0] or "--resolved-url" not in commands[0]:
        raise AssertionError("短链解析结果没有传给低层 ingest")


def test_utf8_cli_help() -> None:
    scripts = Path(__file__).resolve().parents[1] / "scripts"
    for name, expected in (
        ("knowledge_ingest.py", "知识"),
        ("extract_bilibili.py", "字幕"),
        ("transcribe_audio.py", "转"),
    ):
        completed = subprocess.run(
            [sys.executable, str(scripts / name), "--help"],
            capture_output=True,
            check=False,
        )
        decoded = completed.stdout.decode("utf-8")
        if completed.returncode != 0 or expected not in decoded:
            raise AssertionError(f"{name} 未固定输出 UTF-8")
def test_cuda_version_order(root: Path) -> None:
    if os.name != "nt":
        return
    program_files = root / "Program Files"
    cuda_root = program_files / "NVIDIA GPU Computing Toolkit" / "CUDA"
    for version in ("v9.2", "v12.9", "v12.10"):
        (cuda_root / version / "bin").mkdir(parents=True)
    original_program_files = os.environ.get("ProgramFiles")
    original_cuda_path = os.environ.get("CUDA_PATH")
    original_path = os.environ.get("PATH", "")
    handle_count = len(producer._DLL_DIRECTORY_HANDLES)
    os.environ["ProgramFiles"] = str(program_files)
    os.environ.pop("CUDA_PATH", None)
    try:
        added = producer.configure_windows_cuda_dlls()
        versions = [Path(path).parent.name for path in added]
        if versions != ["v12.10", "v12.9", "v9.2"]:
            raise AssertionError(f"CUDA versions are not numerically ordered: {versions}")
    finally:
        os.environ["PATH"] = original_path
        if original_program_files is None:
            os.environ.pop("ProgramFiles", None)
        else:
            os.environ["ProgramFiles"] = original_program_files
        if original_cuda_path is None:
            os.environ.pop("CUDA_PATH", None)
        else:
            os.environ["CUDA_PATH"] = original_cuda_path
        for handle in producer._DLL_DIRECTORY_HANDLES[handle_count:]:
            handle.close()
        del producer._DLL_DIRECTORY_HANDLES[handle_count:]


def main() -> int:
    if producer.ASR_PIPELINE_VERSION != cache.ASR_PIPELINE_VERSION:
        raise AssertionError("producer/consumer pipeline versions drifted")
    for profile, beam_size in (("fast", 1), ("quality", 5)):
        producer_config = producer.standard_cache_config(beam_size)
        if producer_config != cache.expected_cache_config(profile):
            raise AssertionError(f"producer/consumer {profile} cache configurations drifted")
        if producer_config != knowledge.expected_cache_config(profile):
            raise AssertionError(f"producer/knowledge {profile} cache configurations drifted")
    with tempfile.TemporaryDirectory(prefix="bilibili-cache-test-") as temporary:
        root = Path(temporary).resolve()
        original_root = cache.PROJECT_ROOT
        cache.PROJECT_ROOT = root
        try:
            test_asr_guards(root)
            test_producer_timeline_guards(root)
            test_subtitle_guards(root)
            test_ingest_cross_video_rejected(root)
            test_audio_segment_guards(root)
            test_no_asr_exit_code(root)
            test_short_link_single_resolution(root)
            test_utf8_cli_help()
            test_cuda_version_order(root)
        finally:
            cache.PROJECT_ROOT = original_root
    print("extract cache regression test: ok")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
