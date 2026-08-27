#!/usr/bin/env python3
"""Fast, idempotent Bilibili-to-knowledge-base workflow coordinator."""

from __future__ import annotations

import argparse
import base64
import copy
import hashlib
import importlib.util
import json
import math
import os
import re
import subprocess
import sys
import time
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from typing import Any
from urllib.parse import quote


if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8")


SCRIPT_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = SCRIPT_DIR.parents[3]
EXTRACT_SCRIPT = SCRIPT_DIR / "extract_bilibili.py"
INDEX_PATH = PROJECT_ROOT / "知识库索引.md"
REGISTRY_PATH = PROJECT_ROOT / "knowledge-registry.json"
WORK_ROOT = PROJECT_ROOT / "work" / "bilibili"
BVID_PATTERN = re.compile(r"BV[0-9A-Za-z]{10}", re.IGNORECASE)
CAPTURE_PATTERN = re.compile(r"raw[/\\]bilibili[/\\](BV[0-9A-Za-z]{10})[/\\]([^/\\`\s]+)")
RAW_SOURCE_PATTERN = re.compile(r"`(raw[/\\][^`]+)`")
INDEX_START = "<!-- BILIBILI-AUTO-INDEX:START -->"
INDEX_END = "<!-- BILIBILI-AUTO-INDEX:END -->"
FINANCE_KEYWORDS = (
    "股票", "交易", "做t", "做 T", "macd", "均线", "仓位", "证券", "基金", "期货", "投资"
)
FINANCE_DISCLAIMER = (
    "本笔记仅用于学习和信息整理，不构成投资建议、个股推荐、收益承诺或交易指令；"
    "视频主张与演示案例未经独立回测，实际交易可能因制度、费用、滑点、流动性和判断错误而亏损。"
)
LEGACY_APPROVED_BVIDS = {"BV1vPEj6JEwG", "BV1DAwpziErB"}
ASR_PIPELINE_VERSION = "2"
STANDARD_PROMPT_SHA256 = "248574f0ab8eaf9290784f877b4e1b61d9768ee4bb138b0fa6e34231a929279c"
TIMING_STAGE_KEYS = (
    "cache_lookup",
    "source_acquisition_audio_and_io",
    "local_asr",
    "note_analysis_and_writing",
    "index_finalize",
    "qa",
    "overhead",
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Bilibili 提取、知识笔记准备、幂等索引与计时的固定快速入口。"
    )
    parser.add_argument("url", nargs="?", help="Bilibili URL 或 BV 号")
    parser.add_argument("--fresh", action="store_true", help="忽略已有笔记和采集，强制新跑")
    parser.add_argument("--quality", action="store_true", help="使用高质量慢路径")
    parser.add_argument("--include-comments", action="store_true", help="同时保存热门评论")
    parser.add_argument("--note-title", help="覆盖自动生成的稳定笔记标题")
    parser.add_argument("--finalize", type=Path, help="完成指定 knowledge-job.json")
    parser.add_argument("--topic", help="索引中的主题摘要")
    parser.add_argument("--category", help="索引分类；默认自动判断")
    parser.add_argument("--status", default=None, help="索引状态")
    return parser.parse_args()


def now_iso() -> str:
    return datetime.now().astimezone().isoformat(timespec="seconds")


def normalize_bvid(value: str) -> str:
    return "BV" + value[2:]


def relative(path: Path) -> str:
    try:
        return path.resolve().relative_to(PROJECT_ROOT.resolve()).as_posix()
    except ValueError:
        return str(path.resolve())


def load_json(path: Path) -> dict[str, Any]:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {}
    return value if isinstance(value, dict) else {}


def atomic_write_bytes(path: Path, value: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{os.getpid()}.{time.time_ns()}.tmp")
    with temporary.open("wb") as handle:
        handle.write(value)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(temporary, path)


def atomic_write_text(path: Path, value: str) -> None:
    atomic_write_bytes(path, value.encode("utf-8"))


def atomic_write_json(path: Path, value: Any) -> None:
    atomic_write_text(path, json.dumps(value, ensure_ascii=False, indent=2) + "\n")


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


@contextmanager
def exclusive_lock(
    lock_path: Path,
    label: str,
    *,
    timeout_seconds: float = 30.0,
):
    """Acquire a crash-safe OS advisory lock.

    The lock file is intentionally persistent.  The kernel lock, rather than the
    file's existence, is the ownership record, so process termination or power
    loss releases it immediately without a stale-file timeout or unlink race.
    """
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    deadline = time.monotonic() + timeout_seconds
    descriptor = os.open(lock_path, os.O_CREAT | os.O_RDWR)
    if os.fstat(descriptor).st_size == 0:
        os.write(descriptor, b"\0")
        os.fsync(descriptor)

    locked = False
    while not locked:
        try:
            os.lseek(descriptor, 0, os.SEEK_SET)
            if os.name == "nt":
                import msvcrt

                msvcrt.locking(descriptor, msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
            locked = True
        except OSError:
            if time.monotonic() >= deadline:
                os.close(descriptor)
                raise TimeoutError(f"等待{label}锁超时。")
            time.sleep(0.1)
    try:
        yield
    finally:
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


@contextmanager
def finalize_lock(timeout_seconds: float = 30.0):
    with exclusive_lock(
        WORK_ROOT / ".knowledge-finalize.lock",
        "知识库 finalize",
        timeout_seconds=timeout_seconds,
    ):
        yield


@contextmanager
def job_lock(bvid: str, timeout_seconds: float = 10_000.0):
    safe_bvid = bvid if BVID_PATTERN.fullmatch(bvid) else hashlib.sha256(bvid.encode("utf-8")).hexdigest()[:16]
    with exclusive_lock(
        WORK_ROOT / f".knowledge-job-{safe_bvid}.lock",
        f"{bvid} job",
        timeout_seconds=timeout_seconds,
    ):
        yield


def load_registry() -> dict[str, Any]:
    if not REGISTRY_PATH.exists():
        return {"schema_version": "1", "items": {}}
    try:
        registry = json.loads(REGISTRY_PATH.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise RuntimeError(f"知识库注册表损坏，拒绝覆盖：{REGISTRY_PATH}") from exc
    if not isinstance(registry, dict) or not isinstance(registry.get("items"), dict):
        raise RuntimeError(f"知识库注册表结构无效，拒绝覆盖：{REGISTRY_PATH}")
    return registry


def save_registry(registry: dict[str, Any]) -> None:
    registry["schema_version"] = "1"
    registry["updated_at"] = now_iso()
    atomic_write_json(REGISTRY_PATH, registry)


def has_live_raw_source(content: str) -> bool:
    raw_root = (PROJECT_ROOT / "raw").resolve()
    for value in RAW_SOURCE_PATTERN.findall(content):
        path = (PROJECT_ROOT / value).resolve()
        try:
            confined = path.is_relative_to(raw_root)
        except AttributeError:
            confined = str(path).lower().startswith(str(raw_root).lower() + os.sep)
        if confined and path.is_file() and path.stat().st_size > 0:
            return True
    return False


def finite_nonnegative_float(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return None
    return parsed if math.isfinite(parsed) and parsed >= 0 else None


def required_nonnegative_float(value: Any, field: str) -> float:
    parsed = finite_nonnegative_float(value)
    if parsed is None:
        raise RuntimeError(f"{field} 必须是有限非负数。")
    return parsed


def valid_timing_payload(
    timing: dict[str, Any], bvid: str, capture_dir: str, note: str
) -> bool:
    if not (
        timing.get("schema_version") == "2"
        and timing.get("bvid") == bvid
        and timing.get("capture_dir") == capture_dir
        and timing.get("knowledge_note") == note
        and isinstance(timing.get("qa"), dict)
        and timing["qa"].get("passed") is True
        and isinstance(timing.get("stages_seconds"), dict)
        and set(timing["stages_seconds"]) == set(TIMING_STAGE_KEYS)
    ):
        return False
    stage_values = [finite_nonnegative_float(timing["stages_seconds"][key]) for key in TIMING_STAGE_KEYS]
    total = finite_nonnegative_float(timing.get("total_seconds"))
    if total is None or any(value is None for value in stage_values):
        return False
    stage_sum = sum(value for value in stage_values if value is not None)
    derived = timing.get("derived_seconds")
    if not isinstance(derived, dict):
        return False
    extraction_total = finite_nonnegative_float(derived.get("extraction_total"))
    expected_extraction = sum(
        float(timing["stages_seconds"][key])
        for key in TIMING_STAGE_KEYS[:3]
    )
    return bool(
        extraction_total is not None
        and abs(stage_sum - total) <= 0.01
        and abs(extraction_total - expected_extraction) <= 0.01
    )


def find_existing_note(bvid: str, registry: dict[str, Any]) -> dict[str, Any] | None:
    item = registry["items"].get(bvid)
    if not isinstance(item, dict):
        return None
    qa = item.get("qa")
    if not isinstance(qa, dict) or qa.get("passed") is not True:
        return None
    qa_version = qa.get("version")
    if qa_version == "legacy-manual-v1":
        if bvid not in LEGACY_APPROVED_BVIDS:
            return None
    elif qa_version != "2":
        return None
    note_path = (PROJECT_ROOT / str(item.get("note", ""))).resolve()
    if note_path.parent != PROJECT_ROOT.resolve() or not note_path.is_file() or note_path.stat().st_size == 0:
        return None
    content = note_path.read_text(encoding="utf-8", errors="replace")
    if bvid not in content or not has_live_raw_source(content):
        return None
    for key in ("source_file", "srt_file"):
        value = str(item.get(key) or "")
        path = (PROJECT_ROOT / value).resolve()
        if not value or value not in content or not path.is_file() or path.stat().st_size == 0:
            return None
    if not INDEX_PATH.is_file():
        return None
    index = INDEX_PATH.read_text(encoding="utf-8", errors="replace")
    if index.count(f"`{bvid}`") != 1:
        return None
    if qa_version == "2":
        manifest_value = str(item.get("manifest") or "")
        manifest_path = (PROJECT_ROOT / manifest_value).resolve()
        if (
            not manifest_value
            or manifest_value not in content
            or not manifest_path.is_file()
            or manifest_path.stat().st_size == 0
        ):
            return None
        source_hashes = item.get("source_hashes")
        hash_paths = {
            "manifest": manifest_path,
            "source_file": (PROJECT_ROOT / str(item.get("source_file") or "")).resolve(),
            "srt_file": (PROJECT_ROOT / str(item.get("srt_file") or "")).resolve(),
            "metadata": (PROJECT_ROOT / str(item.get("capture_dir") or "") / "metadata.json").resolve(),
        }
        if item.get("source_type") == "Bilibili 本地 ASR":
            hash_paths["transcript_json"] = (
                PROJECT_ROOT / str(item.get("capture_dir") or "") / "transcript.json"
            ).resolve()
            hash_paths["asr_artifacts"] = (
                PROJECT_ROOT / str(item.get("capture_dir") or "") / "asr-artifacts.json"
            ).resolve()
        else:
            hash_paths["subtitle_items"] = (
                PROJECT_ROOT / str(item.get("capture_dir") or "") / "subtitle-items.json"
            ).resolve()
            hash_paths["subtitle_artifacts"] = (
                PROJECT_ROOT / str(item.get("capture_dir") or "") / "subtitle-artifacts.json"
            ).resolve()
        if not isinstance(source_hashes, dict) or any(
            not path.is_file() or source_hashes.get(key) != file_sha256(path)
            for key, path in hash_paths.items()
        ):
            return None
        job_view = {
            "bvid": bvid,
            "capture_dir": item.get("capture_dir"),
            "manifest": item.get("manifest"),
            "source_file": item.get("source_file"),
            "srt_file": item.get("srt_file"),
            "source_type": item.get("source_type"),
            "content_type": item.get("content_type"),
        }
        if validate_note(
            content,
            job_view,
            finance_required=(
                item.get("content_type") == "金融/交易"
                or is_finance(str(item.get("category") or ""))
            ),
        ):
            return None
        if item.get("note_sha256") != file_sha256(note_path):
            return None
        timing = load_json((PROJECT_ROOT / str(item.get("timing_file") or "")).resolve())
        if not valid_timing_payload(
            timing, bvid, str(item.get("capture_dir") or ""), str(item.get("note") or "")
        ):
            return None
        if markdown_target(str(item.get("note") or "")) not in index:
            return None
    return item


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
    try:
        payload = json.loads(completed.stdout.strip())
    except json.JSONDecodeError as exc:
        raise RuntimeError(f"固定提取入口未返回有效 JSON：{completed.stdout[-1000:]}") from exc
    if completed.returncode != 0 or not payload.get("ok"):
        detail = completed.stderr.strip()[-2000:] or payload.get("error") or payload
        raise RuntimeError(str(detail))
    return payload


def clean_title(value: str, bvid: str) -> str:
    title = re.sub(r"[<>:\"/\\|?*#\[\]()]", " ", value).strip(" .")
    title = re.sub(r"\s+", " ", title).removesuffix("知识点整理").strip()
    return (title[:56].rstrip() or bvid) + "知识点整理"


def is_finance(value: str) -> bool:
    lowered = value.lower()
    return any(keyword.lower() in lowered for keyword in FINANCE_KEYWORDS)


def note_skeleton(
    title: str,
    bvid: str,
    metadata: dict[str, Any],
    capture_dir: Path,
    source_file: Path,
    srt_file: Path,
    source_type: str,
    finance: bool,
) -> str:
    owner = metadata.get("owner") if isinstance(metadata.get("owner"), dict) else {}
    author = str(owner.get("name") or "未知")
    canonical_url = str(metadata.get("url") or f"https://www.bilibili.com/video/{bvid}")
    transcript_label = (
        "本地自动语音转写（未经逐句人工听校）"
        if source_type == "Bilibili 本地 ASR"
        else "Bilibili 官方/平台字幕"
    )
    content_type = "金融/交易" if finance else "一般知识"
    disclaimer_fields = ""
    if finance:
        disclaimer_fields = (
            "免责声明版本：`finance-v1`\n\n"
            f"说明：{FINANCE_DISCLAIMER}\n\n"
        )
    asr_section = ""
    if source_type == "Bilibili 本地 ASR":
        asr_section = (
            "\n## ASR 校正与歧义\n\n"
            "<!-- TODO：列出无法由上下文确认的数字、术语或时间点；没有则写“未发现影响结论的歧义”。 -->\n"
        )
    return f"""# {title}

视频标题：{metadata.get('title') or title}

BV 号：`{bvid}`

视频链接：{canonical_url}

UP 主：{author}

来源清单：

- Manifest：`{relative(capture_dir / 'manifest.md')}`
- 文稿：`{relative(source_file)}`
- 时间轴：`{relative(srt_file)}`

文稿类型：{transcript_label}

内容类型：{content_type}

整理日期：{datetime.now().astimezone().date().isoformat()}

核验状态：默认仅整理视频主张，未作外部事实核验；如有核验，须在正文标明一手来源。

{disclaimer_fields}## 速读结论

<!-- TODO：用 5–8 条写出真正可复用的结论。 -->

## 时间线索引

<!-- TODO：用 Markdown 表格列出关键时间段、主题和关键词。 -->

## 核心概念与适用前提

<!-- TODO -->

## 方法或论证流程

<!-- TODO -->

## 风险、误区与失效条件

<!-- TODO -->

## 检查清单

<!-- TODO：改写成可执行清单。 -->

## 视频主张、事实与待验证项

<!-- TODO：明确区分作者主张、可计算事实、已核验事实和待验证项。 -->
{asr_section}
## 最值得记住的结论

<!-- TODO：用一小段收束。 -->
"""


def _start_locked(args: argparse.Namespace, requested_bvid: str = "") -> int:
    started_epoch = time.time()
    started_perf = time.perf_counter()
    registry = load_registry()
    if not requested_bvid:
        match = BVID_PATTERN.search(args.url or "")
        requested_bvid = normalize_bvid(match.group(0)) if match else ""
    if requested_bvid and not args.fresh:
        existing = find_existing_note(requested_bvid, registry)
        if existing:
            elapsed = time.perf_counter() - started_perf
            print(
                json.dumps(
                    {
                        "ok": True,
                        "action": "reuse_complete",
                        "cache_hit": True,
                        "bvid": requested_bvid,
                        "knowledge_note": str(PROJECT_ROOT / existing["note"]),
                        "capture_dir": existing.get("capture_dir", ""),
                        "timings": {"knowledge_cache_lookup": round(elapsed, 4), "total": round(elapsed, 4)},
                    },
                    ensure_ascii=False,
                    indent=2,
                )
            )
            return 0

    if requested_bvid and not args.fresh:
        active_job_path = WORK_ROOT / requested_bvid / "knowledge-job.json"
        if active_job_path.is_file():
            active_job = load_json(active_job_path)
            if not active_job:
                raise RuntimeError(f"现有 knowledge job 损坏，拒绝覆盖：{active_job_path}")
            if not active_job.get("completed_at"):
                active_paths, active_errors = validate_job_paths(active_job, active_job_path)
                if active_errors:
                    raise RuntimeError(
                        "现有未完成 knowledge job 未通过固定校验，拒绝续用："
                        + "；".join(active_errors)
                    )
                draft_path = active_paths["draft_path"]
                print(
                    json.dumps(
                        {
                            "ok": True,
                            "action": "complete_note_then_finalize",
                            "resumed": True,
                            "cache_hit": True,
                            "bvid": requested_bvid,
                            "capture_dir": str(PROJECT_ROOT / str(active_job.get("capture_dir") or "")),
                            "source_file": str(PROJECT_ROOT / str(active_job.get("source_file") or "")),
                            "draft_path": str(draft_path),
                            "job_file": str(active_job_path),
                            "final_note": str(PROJECT_ROOT / str(active_job.get("final_note") or "")),
                            "next_command": (
                                f'& "{Path(sys.executable).resolve()}" "{Path(__file__).resolve()}" '
                                f'--finalize "{active_job_path}"'
                            ),
                            "timings": active_job.get("timings", {}),
                        },
                        ensure_ascii=False,
                        indent=2,
                    )
                )
                return 0

    command = [sys.executable, str(EXTRACT_SCRIPT), str(args.url)]
    if requested_bvid:
        command.extend(["--known-bvid", requested_bvid])
    if args.fresh:
        command.append("--fresh")
    if args.quality:
        command.append("--quality")
    if args.include_comments:
        command.append("--include-comments")
    extraction = run_json(command, timeout=10_000)
    bvid = normalize_bvid(str(extraction["bvid"]))
    if requested_bvid and bvid != requested_bvid:
        raise RuntimeError(
            f"预解析并加锁的 BV 为 {requested_bvid}，提取却返回 {bvid}；拒绝跨锁写入。"
        )

    if not args.fresh:
        registry = load_registry()
        existing = find_existing_note(bvid, registry)
        if existing:
            elapsed = time.perf_counter() - started_perf
            print(json.dumps({"ok": True, "action": "reuse_complete", "cache_hit": True, "bvid": bvid, "knowledge_note": str(PROJECT_ROOT / existing["note"]), "capture_dir": existing.get("capture_dir", ""), "timings": {"total": round(elapsed, 4)}}, ensure_ascii=False, indent=2))
            return 0

    capture_dir = Path(extraction["capture_dir"]).resolve()
    metadata = load_json(capture_dir / "metadata.json")
    if not metadata:
        raise RuntimeError("metadata.json 缺失、为空或无效，不能准备知识笔记。")
    status = str(extraction.get("content_status") or "")
    if status not in {"subtitle_complete", "asr_complete"}:
        raise RuntimeError(f"正文尚未完成，不能准备知识笔记：{status}")
    source_file = capture_dir / ("subtitle.txt" if status == "subtitle_complete" else "transcript.txt")
    srt_file = capture_dir / ("subtitle.srt" if status == "subtitle_complete" else "transcript.srt")
    if not source_file.is_file() or not srt_file.is_file():
        raise RuntimeError("完成状态与正文/SRT 文件不一致。")

    source_type = "Bilibili 字幕" if status == "subtitle_complete" else "Bilibili 本地 ASR"
    source_sample = source_file.read_text(encoding="utf-8")
    source_sample = re.sub(r"^# 自动语音转写（未经人工校对）\s*$", "", source_sample, flags=re.MULTILINE)
    source_sample = re.sub(r"^> 仅供学习整理，不构成投资建议。[^\n]*$", "", source_sample, flags=re.MULTILINE)
    sample = str(metadata.get("title") or "") + " " + source_sample
    finance = is_finance(sample)
    stable_title = clean_title(args.note_title or str(metadata.get("title") or bvid), bvid)
    final_note = PROJECT_ROOT / f"{stable_title}.md"
    if final_note.exists() and bvid not in final_note.read_text(encoding="utf-8", errors="replace"):
        final_note = PROJECT_ROOT / f"{stable_title}（{bvid}）.md"

    work_dir = WORK_ROOT / bvid
    work_dir.mkdir(parents=True, exist_ok=True)
    draft_path = work_dir / "note-draft.md"
    job_path = work_dir / "knowledge-job.json"
    source_paths = {
        "manifest": capture_dir / "manifest.md",
        "source_file": source_file,
        "srt_file": srt_file,
        "metadata": capture_dir / "metadata.json",
    }
    if source_type == "Bilibili 本地 ASR":
        source_paths["transcript_json"] = capture_dir / "transcript.json"
        source_paths["asr_artifacts"] = capture_dir / "asr-artifacts.json"
    else:
        source_paths["subtitle_items"] = capture_dir / "subtitle-items.json"
        source_paths["subtitle_artifacts"] = capture_dir / "subtitle-artifacts.json"
    if any(not path.is_file() or path.stat().st_size == 0 for path in source_paths.values()):
        raise RuntimeError("知识来源文件缺失或为空。")
    source_hashes = {key: file_sha256(path) for key, path in source_paths.items()}
    previous_job = load_json(job_path) if job_path.is_file() else {}
    same_source = (
        previous_job.get("capture_dir") == relative(capture_dir)
        and previous_job.get("source_hashes") == source_hashes
    )
    if args.fresh or not draft_path.exists() or not same_source:
        atomic_write_text(
            draft_path,
            note_skeleton(stable_title, bvid, metadata, capture_dir, source_file, srt_file, source_type, finance),
        )
    extraction_timings = extraction.get("timings") if isinstance(extraction.get("timings"), dict) else {}
    extraction_stage_values = {
        key: required_nonnegative_float(extraction_timings.get(key) or 0.0, f"提取计时 {key}")
        for key in (
            "cache_lookup",
            "source_acquisition_audio_and_io",
            "local_asr",
        )
    }
    job = {
        "schema_version": "1",
        "bvid": bvid,
        "started_at_epoch": started_epoch,
        "started_at": datetime.fromtimestamp(started_epoch).astimezone().isoformat(timespec="seconds"),
        "ready_for_note_at_epoch": time.time(),
        "capture_dir": relative(capture_dir),
        "manifest": relative(capture_dir / "manifest.md"),
        "source_file": relative(source_file),
        "srt_file": relative(srt_file),
        "source_type": source_type,
        "content_type": "金融/交易" if finance else "一般知识",
        "title": stable_title,
        "draft_path": relative(draft_path),
        "final_note": relative(final_note),
        "final_note_expected_sha256": file_sha256(final_note) if final_note.is_file() else None,
        "source_hashes": source_hashes,
        "defaults": {
            "topic": args.topic,
            "category": args.category,
            "status": args.status,
        },
        "extraction": extraction,
        "timings": {
            **extraction_stage_values,
            "start_wrapper_total": time.perf_counter() - started_perf,
        },
    }
    atomic_write_json(job_path, job)
    print(
        json.dumps(
            {
                "ok": True,
                "action": "complete_note_then_finalize",
                "cache_hit": bool(extraction.get("cache_hit")),
                "bvid": bvid,
                "capture_dir": str(capture_dir),
                "source_file": str(source_file),
                "draft_path": str(draft_path),
                "job_file": str(job_path),
                "final_note": str(final_note),
                "next_command": (
                    f'& "{Path(sys.executable).resolve()}" "{Path(__file__).resolve()}" '
                    f'--finalize "{job_path}"'
                ),
                "timings": job["timings"],
            },
            ensure_ascii=False,
            indent=2,
        )
    )
    return 0


def start(args: argparse.Namespace) -> int:
    value = str(args.url or "")
    match = BVID_PATTERN.search(value)
    if match:
        lock_key = normalize_bvid(match.group(0))
    else:
        try:
            try:
                from ingest_bilibili import extract_bvid
            except ImportError:
                from .ingest_bilibili import extract_bvid

            resolved_bvid, _ = extract_bvid(value)
            lock_key = normalize_bvid(resolved_bvid)
        except (ImportError, ValueError) as exc:
            raise RuntimeError(
                "短链预解析失败，拒绝使用非规范锁继续；请重试或提供展开后的 BV 链接。"
            ) from exc
    with job_lock(lock_key):
        if BVID_PATTERN.fullmatch(lock_key):
            journal_path = transaction_journal_path(
                WORK_ROOT / lock_key / "knowledge-job.json"
            )
            if journal_path.is_file():
                with finalize_lock():
                    recover_all_finalize_transactions()
        return _start_locked(
            args,
            requested_bvid=lock_key if BVID_PATTERN.fullmatch(lock_key) else "",
        )


def is_confined(path: Path, root: Path) -> bool:
    try:
        return path.resolve().is_relative_to(root.resolve())
    except AttributeError:
        return str(path.resolve()).lower().startswith(str(root.resolve()).lower() + os.sep)


def validate_job_paths(job: dict[str, Any], job_path: Path) -> tuple[dict[str, Path], list[str]]:
    errors: list[str] = []
    bvid = str(job.get("bvid") or "")
    if not BVID_PATTERN.fullmatch(bvid) or normalize_bvid(bvid) != bvid:
        errors.append("job BVID 格式无效或未规范化。")
    capture_dir = (PROJECT_ROOT / str(job.get("capture_dir") or "")).resolve()
    expected_bvid_root = (PROJECT_ROOT / "raw" / "bilibili" / bvid).resolve()
    work_dir = (WORK_ROOT / bvid).resolve()
    if expected_bvid_root.parent != (PROJECT_ROOT / "raw" / "bilibili").resolve():
        errors.append("raw/bilibili/<BV> 不能是逃出来源区的链接或 junction。")
    if work_dir.parent != WORK_ROOT.resolve():
        errors.append("work/bilibili/<BV> 不能是逃出工作区的链接或 junction。")
    paths = {
        "capture_dir": capture_dir,
        "manifest": (PROJECT_ROOT / str(job.get("manifest") or "")).resolve(),
        "source_file": (PROJECT_ROOT / str(job.get("source_file") or "")).resolve(),
        "srt_file": (PROJECT_ROOT / str(job.get("srt_file") or "")).resolve(),
        "draft_path": (PROJECT_ROOT / str(job.get("draft_path") or "")).resolve(),
        "final_note": (PROJECT_ROOT / str(job.get("final_note") or "")).resolve(),
    }
    if (
        capture_dir.parent != expected_bvid_root
        or not re.fullmatch(r"\d{8}-\d{6}(?:-\d{2})?", capture_dir.name)
        or not capture_dir.is_dir()
    ):
        errors.append("capture_dir 必须是 raw/bilibili/<同一BV>/<时间戳> 的直接子目录。")
    if job.get("source_type") not in {"Bilibili 字幕", "Bilibili 本地 ASR"}:
        errors.append("source_type 不是受支持的固定值。")
    expected_names = (
        ("subtitle.txt", "subtitle.srt")
        if job.get("source_type") == "Bilibili 字幕"
        else ("transcript.txt", "transcript.srt")
    )
    expected_paths = {
        "manifest": capture_dir / "manifest.md",
        "source_file": capture_dir / expected_names[0],
        "srt_file": capture_dir / expected_names[1],
        "draft_path": work_dir / "note-draft.md",
    }
    for key, expected in expected_paths.items():
        if paths[key] != expected.resolve():
            errors.append(f"job {key} 不符合固定位置：{expected}")
    if job_path.resolve() != (work_dir / "knowledge-job.json").resolve():
        errors.append("--finalize 必须指向 work/bilibili/<BV>/knowledge-job.json。")
    final_note = paths["final_note"]
    title = str(job.get("title") or "")
    allowed_note_names = {f"{title}.md", f"{title}（{bvid}）.md"} if title else set()
    final_note_value = str(job.get("final_note") or "")
    if (
        Path(final_note_value).name != final_note_value
        or final_note.parent != PROJECT_ROOT.resolve()
        or final_note.suffix.lower() != ".md"
        or final_note.name in {"AGENTS.md", INDEX_PATH.name}
        or final_note.name not in allowed_note_names
    ):
        errors.append("final_note 必须是由 job 稳定标题派生的项目根目录 Markdown 笔记。")
    if not job.get("completed_at"):
        expected_note_hash = job.get("final_note_expected_sha256")
        if final_note.exists():
            if expected_note_hash is None or file_sha256(final_note) != expected_note_hash:
                errors.append("final_note 在 start 后被创建或修改，拒绝覆盖。")
            elif bvid not in final_note.read_text(encoding="utf-8", errors="replace"):
                errors.append("现有 final_note 不属于同一 BV。")
        elif expected_note_hash is not None:
            errors.append("start 时存在的 final_note 已被删除。")

    hash_paths = {
        "manifest": paths["manifest"],
        "source_file": paths["source_file"],
        "srt_file": paths["srt_file"],
        "metadata": capture_dir / "metadata.json",
    }
    if job.get("source_type") == "Bilibili 本地 ASR":
        hash_paths["transcript_json"] = capture_dir / "transcript.json"
        hash_paths["asr_artifacts"] = capture_dir / "asr-artifacts.json"
    else:
        hash_paths["subtitle_items"] = capture_dir / "subtitle-items.json"
        hash_paths["subtitle_artifacts"] = capture_dir / "subtitle-artifacts.json"
    expected_hashes = job.get("source_hashes")
    if not isinstance(expected_hashes, dict):
        errors.append("job 缺少 source_hashes。")
    else:
        for key, path in hash_paths.items():
            if (
                not path.is_file()
                or path.stat().st_size == 0
                or expected_hashes.get(key) != file_sha256(path)
            ):
                errors.append(f"来源文件在 start 后变化或无效：{key}")
    if job.get("source_type") == "Bilibili 本地 ASR":
        transcript = load_json(hash_paths["transcript_json"])
        asr_metadata = transcript.get("metadata") if isinstance(transcript.get("metadata"), dict) else {}
        try:
            beam_size = int(asr_metadata.get("beam_size"))
        except (TypeError, ValueError):
            beam_size = 0
        if asr_metadata.get("inference_mode") == "batched":
            actual_profile = "draft"
        elif asr_metadata.get("inference_mode") == "sequential" and beam_size > 0:
            actual_profile = "quality" if beam_size >= 5 else "fast"
        else:
            actual_profile = "unknown"
        if actual_profile == "draft" or asr_metadata.get("profile") == "draft":
            errors.append("当前 transcript.json 是 draft/batched，不能进入知识库。")
        if actual_profile == "unknown":
            errors.append("transcript.json 缺少可验证的实际 ASR profile。")
        elif asr_metadata.get("profile") != actual_profile:
            errors.append("transcript.json 声明的 profile 与实际推理参数不一致。")
        if asr_metadata.get("cache_eligible") is not True:
            errors.append("transcript.json 不是固定入口生成的可入库快照。")
        try:
            recorded_capture = Path(str(asr_metadata["capture_dir"])).expanduser().resolve()
        except (KeyError, OSError, RuntimeError, ValueError):
            recorded_capture = Path()
        if recorded_capture != capture_dir:
            errors.append("transcript.json 的 capture_dir 与 job 不一致。")
        marker = load_json(hash_paths["asr_artifacts"])
        expected_config = expected_cache_config(actual_profile) if actual_profile in {"fast", "quality"} else {}
        expected_config_hash = config_sha256(expected_config) if expected_config else ""
        if not (
            marker.get("schema_version") == "1"
            and marker.get("content_status") == "asr_complete"
            and marker.get("profile") == actual_profile
            and marker.get("cache_eligible") is True
            and marker.get("pipeline_version") == ASR_PIPELINE_VERSION
            and marker.get("cache_config") == expected_config
            and marker.get("cache_config_sha256") == expected_config_hash
            and asr_metadata.get("pipeline_version") == ASR_PIPELINE_VERSION
            and asr_metadata.get("cache_config") == expected_config
            and asr_metadata.get("cache_config_sha256") == expected_config_hash
            and isinstance(marker.get("files"), dict)
        ):
            errors.append("asr-artifacts.json 缺失、无效或与实际 ASR profile 不一致。")
        else:
            for name in ("transcript.txt", "transcript.srt", "transcript.json", "metadata.json", "manifest.md"):
                path = capture_dir / name
                record = marker["files"].get(name)
                try:
                    marker_ok = (
                        isinstance(record, dict)
                        and path.is_file()
                        and int(record.get("size")) == path.stat().st_size
                        and record.get("sha256") == file_sha256(path)
                    )
                except (OSError, TypeError, ValueError):
                    marker_ok = False
                if not marker_ok:
                    errors.append(f"ASR 完整性标记与文件不一致：{name}")
    else:
        marker = load_json(hash_paths["subtitle_artifacts"])
        if not (
            marker.get("schema_version") == "1"
            and marker.get("content_status") == "subtitle_complete"
            and marker.get("cache_eligible") is True
            and isinstance(marker.get("files"), dict)
        ):
            errors.append("subtitle-artifacts.json 缺失或无效。")
        else:
            for name in ("subtitle.txt", "subtitle.srt", "subtitle-items.json", "metadata.json", "manifest.md"):
                path = capture_dir / name
                record = marker["files"].get(name)
                try:
                    marker_ok = (
                        isinstance(record, dict)
                        and path.is_file()
                        and int(record.get("size")) == path.stat().st_size
                        and record.get("sha256") == file_sha256(path)
                    )
                except (OSError, TypeError, ValueError):
                    marker_ok = False
                if not marker_ok:
                    errors.append(f"字幕完整性标记与文件不一致：{name}")
    return paths, errors


def validate_note(content: str, job: dict[str, Any], finance_required: bool | None = None) -> list[str]:
    errors: list[str] = []
    required_literals = [
        str(job["bvid"]),
        str(job["manifest"]),
        str(job["source_file"]),
        str(job["srt_file"]),
        "## 速读结论",
        "## 时间线索引",
        "## 视频主张、事实与待验证项",
        "## 最值得记住的结论",
    ]
    for literal in required_literals:
        if literal not in content:
            errors.append(f"缺少必需内容：{literal}")
    if len(content.strip()) < 700:
        errors.append("笔记正文过短（少于 700 字符）。")
    if "TODO" in content or "待填写" in content:
        errors.append("笔记仍含 TODO/待填写标记。")
    if job.get("source_type") == "Bilibili 本地 ASR":
        if "未经逐句人工听校" not in content:
            errors.append("ASR 笔记缺少未经逐句人工听校声明。")
        if "## ASR 校正与歧义" not in content:
            errors.append("ASR 笔记缺少歧义章节。")
    if finance_required is None:
        finance_required = job.get("content_type") == "金融/交易"
    if finance_required:
        for literal in ("内容类型：金融/交易", "免责声明版本：`finance-v1`", FINANCE_DISCLAIMER):
            if literal not in content:
                errors.append(f"金融笔记缺少固定安全字段：{literal}")
    capture_dir = (PROJECT_ROOT / str(job["capture_dir"])).resolve()
    for key in ("manifest", "source_file", "srt_file"):
        path = (PROJECT_ROOT / str(job[key])).resolve()
        try:
            in_capture = path.is_relative_to(capture_dir)
        except AttributeError:
            in_capture = str(path).lower().startswith(str(capture_dir).lower() + os.sep)
        if not in_capture or not path.is_file() or path.stat().st_size == 0:
            errors.append(f"来源文件无效或越出 capture：{job[key]}")
    manifest_path = capture_dir / "manifest.md"
    manifest = (
        manifest_path.read_text(encoding="utf-8", errors="replace")
        if manifest_path.is_file()
        else ""
    )
    expected_status = "subtitle_complete" if job.get("source_type") == "Bilibili 字幕" else "asr_complete"
    manifest_lines = set(manifest.splitlines())
    if (
        f"- BVID: {job['bvid']}" not in manifest_lines
        or f"- Content status: `{expected_status}`" not in manifest_lines
    ):
        errors.append("manifest 的 BVID 或 content_status 与 job 不一致。")
    metadata = load_json(capture_dir / "metadata.json")
    if not metadata:
        errors.append("metadata.json 缺失、为空或无效。")
    owner = metadata.get("owner") if isinstance(metadata.get("owner"), dict) else {}
    content_lines = set(content.splitlines())
    for label, literal in (
        ("视频标题", metadata.get("title")),
        ("视频链接", metadata.get("url")),
        ("UP 主", owner.get("name")),
    ):
        if literal and f"{label}：{literal}" not in content_lines:
            errors.append(f"笔记中的{label}与 metadata 不一致或缺失：{literal}")
    if job.get("source_type") == "Bilibili 本地 ASR":
        transcript = load_json(capture_dir / "transcript.json")
        transcript_metadata = transcript.get("metadata") if isinstance(transcript.get("metadata"), dict) else {}
        transcript_segments = transcript.get("segments")
        try:
            duration = float(
                transcript_metadata.get("source_audio_seconds")
                or transcript_metadata.get("duration_seconds")
            )
        except (TypeError, ValueError):
            duration = -1.0
        previous_end = 0.0
        if (
            not math.isfinite(duration)
            or duration <= 0
            or not isinstance(transcript_segments, list)
            or not transcript_segments
        ):
            errors.append("transcript.json 缺少有效时长或片段。")
        else:
            for segment in transcript_segments:
                try:
                    start = float(segment["start"])
                    end = float(segment["end"])
                    text_value = str(segment["text"]).strip()
                except (KeyError, TypeError, ValueError):
                    errors.append("transcript.json 含无效片段字段。")
                    break
                if (
                    not text_value
                    or not math.isfinite(start)
                    or not math.isfinite(end)
                    or start < 0
                    or end <= start
                    or start < previous_end
                    or end > duration + 0.05
                ):
                    errors.append("transcript.json 时间轴越界、倒序、重叠或为空。")
                    break
                previous_end = end
    return errors


def escape_cell(value: Any) -> str:
    return (
        str(value)
        .replace("\\", "\\\\")
        .replace("[", "\\[")
        .replace("]", "\\]")
        .replace("|", "\\|")
        .replace("\n", " ")
        .strip()
    )


def markdown_target(value: str) -> str:
    unicode_safe = "".join(character for character in value if ord(character) > 127)
    return quote(value, safe="/._-" + unicode_safe)


def render_index_block(registry: dict[str, Any]) -> str:
    rows = [
        "| 笔记 | BV | 主题 | 分类 | 来源类型 | 整理日期 | 状态 |",
        "| --- | --- | --- | --- | --- | --- | --- |",
    ]
    items = [
        item
        for item in registry["items"].values()
        if isinstance(item, dict)
        and isinstance(item.get("qa"), dict)
        and item["qa"].get("passed") is True
    ]
    for item in sorted(items, key=lambda value: (str(value.get("category", "")), str(value.get("title", "")))):
        note_value = str(item.get("note", ""))
        note = markdown_target(note_value)
        label = escape_cell(item.get("title", Path(note_value).stem))
        date = str(item.get("indexed_at", ""))[:10]
        rows.append(
            "| "
            + " | ".join(
                [
                    f"[{label}]({note})",
                    f"`{escape_cell(item.get('bvid', ''))}`",
                    escape_cell(item.get("topic", label)),
                    escape_cell(item.get("category", "视频学习")),
                    escape_cell(item.get("source_type", "Bilibili")),
                    date,
                    escape_cell(item.get("status", "已入库")),
                ]
            )
            + " |"
        )
    return INDEX_START + "\n" + "\n".join(rows) + "\n" + INDEX_END


def build_index_content(registry: dict[str, Any]) -> str:
    content = INDEX_PATH.read_text(encoding="utf-8")
    if content.count(INDEX_START) != 1 or content.count(INDEX_END) != 1:
        raise RuntimeError("知识库索引缺少唯一的自动索引标记。")
    before, remainder = content.split(INDEX_START, 1)
    _, after = remainder.split(INDEX_END, 1)
    return before.rstrip() + "\n\n" + render_index_block(registry) + after


def update_index(registry: dict[str, Any]) -> None:
    atomic_write_text(INDEX_PATH, build_index_content(registry))


def rollback_files(originals: dict[Path, bytes | None]) -> None:
    for path, original in originals.items():
        if original is None:
            path.unlink(missing_ok=True)
            continue
        atomic_write_bytes(path, original)


def write_transaction(files: dict[Path, str]) -> dict[Path, bytes | None]:
    originals = {path: path.read_bytes() if path.exists() else None for path in files}
    for path, value in files.items():
        atomic_write_text(path, value)
    return originals


TRANSACTION_ROLES = ("final_note", "index", "registry", "timing", "job")


def current_file_hash(path: Path) -> str | None:
    return file_sha256(path) if path.is_file() else None


def assert_transaction_hashes(
    paths: dict[str, Path], expected: dict[str, str | None], stage: str
) -> None:
    conflicts = [
        role
        for role in TRANSACTION_ROLES
        if current_file_hash(paths[role]) != expected.get(role)
    ]
    if conflicts:
        raise RuntimeError(
            f"{stage} 前检测到事务外文件变化，拒绝覆盖：{', '.join(conflicts)}"
        )


def transaction_legal_hashes(payload: dict[str, Any]) -> dict[str, set[str | None]]:
    legal: dict[str, set[str | None]] = {
        role: {payload["targets"][role].get("original_sha256")}
        for role in TRANSACTION_ROLES
    }
    for field in ("phase1_expected_sha256", "expected_sha256"):
        values = payload.get(field)
        if isinstance(values, dict):
            for role in TRANSACTION_ROLES:
                legal[role].add(values.get(role))
    return legal


def abort_finalize_transaction(
    journal_path: Path,
    journal: dict[str, Any],
    paths: dict[str, Path],
    originals: dict[Path, bytes | None],
) -> None:
    legal = transaction_legal_hashes(journal)
    conflicts = [
        role
        for role in TRANSACTION_ROLES
        if current_file_hash(paths[role]) not in legal[role]
    ]
    if conflicts:
        raise RuntimeError(
            "事务外修改与失败事务交错；为避免覆盖，已保留 journal 并拒绝自动回滚："
            + ", ".join(conflicts)
        )
    rollback_files(originals)
    journal_path.unlink(missing_ok=True)


def finalize_transaction_paths(job_path: Path, job: dict[str, Any]) -> dict[str, Path]:
    bvid = str(job.get("bvid") or "")
    if not BVID_PATTERN.fullmatch(bvid) or normalize_bvid(bvid) != bvid:
        raise RuntimeError("事务 job 的 BVID 无效。")
    work_dir = (WORK_ROOT / bvid).resolve()
    if work_dir.parent != WORK_ROOT.resolve():
        raise RuntimeError("事务 work 目录逃出固定工作区。")
    expected_job_literal = WORK_ROOT / bvid / "knowledge-job.json"
    final_note_literal = PROJECT_ROOT / str(job.get("final_note") or "")
    timing_literal = expected_job_literal.parent / "knowledge-ingest-timings.json"
    fixed_literals = {
        "index": INDEX_PATH,
        "registry": REGISTRY_PATH,
        "final_note": final_note_literal,
        "timing": timing_literal,
        "job": expected_job_literal,
    }
    symlink_roles = [role for role, path in fixed_literals.items() if path.is_symlink()]
    if symlink_roles:
        raise RuntimeError(
            "事务固定 target 不能是符号链接：" + ", ".join(symlink_roles)
        )
    expected_job = expected_job_literal.resolve()
    if job_path.resolve() != expected_job:
        raise RuntimeError("事务 job 路径不符合固定位置。")
    title = str(job.get("title") or "")
    final_note_value = str(job.get("final_note") or "")
    allowed_names = {f"{title}.md", f"{title}（{bvid}）.md"} if title else set()
    final_note = final_note_literal.resolve()
    if (
        Path(final_note_value).name != final_note_value
        or final_note.parent != PROJECT_ROOT.resolve()
        or final_note.suffix.lower() != ".md"
        or final_note.name in {"AGENTS.md", INDEX_PATH.name}
        or final_note.name not in allowed_names
    ):
        raise RuntimeError("事务 final_note 不是由稳定标题派生的根目录笔记。")
    paths = {
        "final_note": final_note,
        "index": INDEX_PATH.resolve(),
        "registry": REGISTRY_PATH.resolve(),
        "timing": (job_path.parent / "knowledge-ingest-timings.json").resolve(),
        "job": job_path.resolve(),
    }
    if len(set(paths.values())) != len(TRANSACTION_ROLES):
        raise RuntimeError("事务 target 路径必须互不重复。")
    if paths["timing"].parent != work_dir:
        raise RuntimeError("事务 timing 路径逃出固定工作区。")
    return paths


def transaction_journal_path(job_path: Path) -> Path:
    return job_path.parent / "finalize-transaction.json"


def prepare_finalize_journal(
    job_path: Path, job: dict[str, Any], phase_one_files: dict[Path, str]
) -> tuple[Path, dict[str, Any], dict[Path, bytes | None]]:
    paths = finalize_transaction_paths(job_path, job)
    normalized_phase_one = {path.resolve(): value for path, value in phase_one_files.items()}
    originals = {path: path.read_bytes() if path.exists() else None for path in paths.values()}
    payload = {
        "schema_version": "2",
        "bvid": job["bvid"],
        "state": "prepared",
        "created_at": now_iso(),
        "targets": {
            role: {
                "path": relative(paths[role]),
                "original_base64": (
                    base64.b64encode(originals[paths[role]]).decode("ascii")
                    if originals[paths[role]] is not None
                    else None
                ),
                "original_sha256": (
                    hashlib.sha256(originals[paths[role]]).hexdigest()
                    if originals[paths[role]] is not None
                    else None
                ),
            }
            for role in TRANSACTION_ROLES
        },
        "phase1_expected_sha256": {
            role: (
                hashlib.sha256(normalized_phase_one[paths[role]].encode("utf-8")).hexdigest()
                if paths[role] in normalized_phase_one
                else (
                    hashlib.sha256(originals[paths[role]]).hexdigest()
                    if originals[paths[role]] is not None
                    else None
                )
            )
            for role in TRANSACTION_ROLES
        },
    }
    journal_path = transaction_journal_path(job_path)
    atomic_write_json(journal_path, payload)
    return journal_path, payload, originals


def update_finalize_journal(
    journal_path: Path,
    payload: dict[str, Any],
    state: str,
    expected_files: dict[str, tuple[Path, str]] | None = None,
) -> dict[str, Any]:
    updated = copy.deepcopy(payload)
    updated["state"] = state
    updated["updated_at"] = now_iso()
    if expected_files is not None:
        if set(expected_files) != set(TRANSACTION_ROLES):
            raise RuntimeError("事务 expected_files 角色不完整。")
        updated["expected_sha256"] = {
            role: hashlib.sha256(value.encode("utf-8")).hexdigest()
            for role, (_, value) in expected_files.items()
        }
    atomic_write_json(journal_path, updated)
    return updated


def committed_transaction_is_valid(
    bvid: str, expected_paths: dict[str, Path]
) -> bool:
    completed_job = load_json(expected_paths["job"])
    if (
        completed_job.get("bvid") != bvid
        or not completed_job.get("completed_at")
        or (PROJECT_ROOT / str(completed_job.get("timing_file") or "")).resolve()
        != expected_paths["timing"]
    ):
        return False
    registry = load_registry()
    item = find_existing_note(bvid, registry)
    timing = load_json(expected_paths["timing"])
    try:
        index = INDEX_PATH.read_text(encoding="utf-8")
    except OSError:
        return False
    return bool(
        isinstance(item, dict)
        and item.get("qa", {}).get("version") == "2"
        and item.get("note") == str(completed_job.get("final_note"))
        and item.get("capture_dir") == str(completed_job.get("capture_dir"))
        and item.get("timing_file") == str(completed_job.get("timing_file"))
        and item.get("source_hashes") == completed_job.get("source_hashes")
        and valid_timing_payload(
            timing,
            bvid,
            str(completed_job.get("capture_dir")),
            str(completed_job.get("final_note")),
        )
        and index.count(f"`{bvid}`") == 1
        and markdown_target(str(completed_job.get("final_note"))) in index
    )


def recover_finalize_transaction(job_path: Path) -> str | None:
    journal_path = transaction_journal_path(job_path)
    if not journal_path.is_file():
        return None
    payload = load_json(journal_path)
    if not payload or payload.get("schema_version") != "2":
        raise RuntimeError(f"finalize 恢复日志损坏，拒绝继续：{journal_path}")
    bvid = str(payload.get("bvid") or "")
    if (
        not BVID_PATTERN.fullmatch(bvid)
        or normalize_bvid(bvid) != bvid
        or job_path.resolve() != (WORK_ROOT / bvid / "knowledge-job.json").resolve()
        or job_path.parent.resolve().parent != WORK_ROOT.resolve()
    ):
        raise RuntimeError("finalize 恢复日志不属于固定 BV 工作目录。")
    state = payload.get("state")
    if state not in {"prepared", "phase1_committed", "phase2_committed"}:
        raise RuntimeError("finalize 恢复日志 state 无效。")
    targets = payload.get("targets")
    if not isinstance(targets, dict) or set(targets) != set(TRANSACTION_ROLES):
        raise RuntimeError("finalize 恢复日志 targets 无效。")
    job_record = targets.get("job")
    if not isinstance(job_record, dict) or not isinstance(job_record.get("original_base64"), str):
        raise RuntimeError("finalize 恢复日志缺少原始 job。")
    try:
        original_job_bytes = base64.b64decode(job_record["original_base64"], validate=True)
        original_job = json.loads(original_job_bytes.decode("utf-8"))
    except (ValueError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise RuntimeError("finalize 恢复日志中的原始 job 无效。") from exc
    if not isinstance(original_job, dict) or original_job.get("bvid") != bvid:
        raise RuntimeError("finalize 恢复日志的 BVID 与原始 job 不一致。")
    expected_paths = finalize_transaction_paths(job_path, original_job)
    originals: dict[Path, bytes | None] = {}
    original_hashes: dict[str, str | None] = {}
    for role in TRANSACTION_ROLES:
        record = targets.get(role)
        if not isinstance(record, dict):
            raise RuntimeError(f"finalize 恢复日志角色无效：{role}")
        recorded_value = str(record.get("path") or "")
        recorded_path = (PROJECT_ROOT / recorded_value).resolve()
        if recorded_value != relative(expected_paths[role]) or recorded_path != expected_paths[role]:
            raise RuntimeError(f"finalize 恢复日志路径不一致：{role}")
        encoded = record.get("original_base64")
        if encoded is None:
            originals[recorded_path] = None
        elif isinstance(encoded, str):
            try:
                originals[recorded_path] = base64.b64decode(encoded, validate=True)
            except ValueError as exc:
                raise RuntimeError(f"finalize 恢复日志原件无效：{role}") from exc
        else:
            raise RuntimeError(f"finalize 恢复日志原件类型无效：{role}")
        actual_original_hash = (
            hashlib.sha256(originals[recorded_path]).hexdigest()
            if originals[recorded_path] is not None
            else None
        )
        if record.get("original_sha256") != actual_original_hash:
            raise RuntimeError(f"finalize 恢复日志原件哈希不一致：{role}")
        original_hashes[role] = actual_original_hash

    def valid_hash_map(value: Any, *, required: bool) -> dict[str, str | None] | None:
        if value is None and not required:
            return None
        if not isinstance(value, dict) or set(value) != set(TRANSACTION_ROLES):
            raise RuntimeError("finalize 恢复日志哈希角色不完整。")
        for digest in value.values():
            if digest is not None and not re.fullmatch(r"[0-9a-f]{64}", str(digest)):
                raise RuntimeError("finalize 恢复日志含无效哈希。")
        return {role: value[role] for role in TRANSACTION_ROLES}

    phase1_hashes = valid_hash_map(payload.get("phase1_expected_sha256"), required=True)
    expected_hashes = valid_hash_map(payload.get("expected_sha256"), required=False)

    current_job_hash = file_sha256(job_path) if job_path.is_file() else None
    legal_job_hashes = {original_hashes["job"], phase1_hashes["job"]}
    if expected_hashes is not None:
        legal_job_hashes.add(expected_hashes["job"])
    if current_job_hash not in legal_job_hashes:
        raise RuntimeError("当前 job 不是该恢复日志的原件或事务版本，拒绝回滚。")

    if state == "phase2_committed":
        if expected_hashes is None:
            raise RuntimeError("phase2_committed 恢复日志缺少最终哈希。")
        complete = all(
            path.is_file() and expected_hashes[role] == file_sha256(path)
            for role, path in expected_paths.items()
        )
        if complete and committed_transaction_is_valid(bvid, expected_paths):
            journal_path.unlink(missing_ok=True)
            return "committed"

    for role, path in expected_paths.items():
        current_hash = file_sha256(path) if path.is_file() else None
        legal_hashes = {original_hashes[role], phase1_hashes[role]}
        if expected_hashes is not None:
            legal_hashes.add(expected_hashes[role])
        if current_hash not in legal_hashes:
            raise RuntimeError(
                f"事务外修改了 {role}；为避免覆盖后续提交，拒绝整文件回滚。"
            )

    rollback_files(originals)
    journal_path.unlink(missing_ok=True)
    return "rolled_back"


def recover_all_finalize_transactions() -> dict[str, str]:
    """Recover both platforms while the caller holds the shared global lock."""
    actions: dict[str, str] = {}
    journals = sorted(WORK_ROOT.glob("*/finalize-transaction.json")) if WORK_ROOT.is_dir() else []
    for journal_path in journals:
        work_dir = journal_path.parent.resolve()
        bvid = journal_path.parent.name
        if (
            work_dir.parent != WORK_ROOT.resolve()
            or not BVID_PATTERN.fullmatch(bvid)
            or normalize_bvid(bvid) != bvid
        ):
            raise RuntimeError(f"发现位置无效的 finalize 恢复日志：{journal_path}")
        action = recover_finalize_transaction(work_dir / "knowledge-job.json")
        if action:
            actions[bvid] = action
    douyin_script = (
        SCRIPT_DIR.parents[3]
        / ".agents"
        / "skills"
        / "douyin-content-ingest"
        / "scripts"
        / "knowledge_ingest.py"
    )
    douyin_work = PROJECT_ROOT / "work" / "douyin"
    has_douyin_orphan = douyin_work.is_dir() and next(
        douyin_work.glob("*/douyin-finalize-transaction.json"), None
    ) is not None
    if has_douyin_orphan and douyin_script.is_file():
        spec = importlib.util.spec_from_file_location(
            "douyin_knowledge_recovery_for_bilibili", douyin_script
        )
        if spec is None or spec.loader is None:
            raise RuntimeError("无法加载 Douyin 共享事务恢复器。")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        module.PROJECT_ROOT = PROJECT_ROOT
        module.INDEX_PATH = INDEX_PATH
        module.REGISTRY_PATH = PROJECT_ROOT / "douyin-knowledge-registry.json"
        module.WORK_ROOT = douyin_work
        module.SHARED_FINALIZE_LOCK = WORK_ROOT / ".knowledge-finalize.lock"
        for key, value in module.recover_all_journals().items():
            actions[f"douyin:{key}"] = value
    return actions


def completed_result(
    job: dict[str, Any], paths: dict[str, Path], recovery_action: str | None = None
) -> int | None:
    if not job.get("completed_at"):
        return None
    timing_path = (PROJECT_ROOT / str(job.get("timing_file") or "")).resolve()
    registry = load_registry()
    item = find_existing_note(str(job["bvid"]), registry)
    index = INDEX_PATH.read_text(encoding="utf-8", errors="replace") if INDEX_PATH.is_file() else ""
    timing = load_json(timing_path)
    if not (
        isinstance(item, dict)
        and item.get("qa", {}).get("version") == "2"
        and item.get("note") == str(job.get("final_note"))
        and item.get("capture_dir") == str(job.get("capture_dir"))
        and item.get("timing_file") == str(job.get("timing_file"))
        and item.get("source_hashes") == job.get("source_hashes")
        and paths["final_note"].is_file()
        and paths["final_note"].stat().st_size > 0
        and valid_timing_payload(
            timing,
            str(job["bvid"]),
            str(job["capture_dir"]),
            str(job["final_note"]),
        )
        and index.count(f"`{job['bvid']}`") == 1
        and markdown_target(str(job["final_note"])) in index
    ):
        raise RuntimeError("job 标记已完成，但笔记/注册表/索引/timing 不一致；拒绝静默覆盖。")
    print(
        json.dumps(
            {
                "ok": True,
                "action": "already_complete",
                "bvid": job["bvid"],
                "knowledge_note": str(paths["final_note"]),
                "knowledge_index": str(INDEX_PATH),
                "timing_file": str(timing_path),
                "timings": timing,
                "recovery_action": recovery_action,
            },
            ensure_ascii=False,
            indent=2,
        )
    )
    return 0


def _finalize_locked(
    args: argparse.Namespace, recovery_action: str | None = None
) -> int:
    finalize_started = time.perf_counter()
    finalize_epoch = time.time()
    job_path = args.finalize.expanduser().resolve()
    job = load_json(job_path)
    if not job:
        raise RuntimeError(f"无法读取 job：{job_path}")
    paths, path_errors = validate_job_paths(job, job_path)
    if path_errors:
        print(json.dumps({"ok": False, "stage": "job_validation", "errors": path_errors}, ensure_ascii=False, indent=2))
        return 2
    completed = completed_result(job, paths, recovery_action)
    if completed is not None:
        return completed

    started_epoch_value = required_nonnegative_float(
        job.get("started_at_epoch"), "started_at_epoch"
    )
    ready_epoch_value = required_nonnegative_float(
        job.get("ready_for_note_at_epoch"), "ready_for_note_at_epoch"
    )
    if ready_epoch_value < started_epoch_value or finalize_epoch < ready_epoch_value:
        raise RuntimeError("知识入库 epoch 顺序无效。")

    draft_path = paths["draft_path"]
    final_note = paths["final_note"]
    draft_bytes = draft_path.read_bytes()
    content = draft_bytes.decode("utf-8")
    draft_sha256 = hashlib.sha256(draft_bytes).hexdigest()
    defaults = job.get("defaults") if isinstance(job.get("defaults"), dict) else {}
    topic = args.topic or defaults.get("topic")
    category = args.category or defaults.get("category") or (
        "交易与技术分析" if job.get("content_type") == "金融/交易" else "视频学习"
    )
    status = args.status or defaults.get("status") or "已入库；视频主张未独立核验"
    finance_required = job.get("content_type") == "金融/交易" or is_finance(category)
    base = job.get("timings") if isinstance(job.get("timings"), dict) else {}
    base_stage_values = {
        key: required_nonnegative_float(base.get(key) or 0.0, f"job 计时 {key}")
        for key in TIMING_STAGE_KEYS[:3]
    }

    qa_started = time.perf_counter()
    errors = validate_note(content, job, finance_required=finance_required)
    if job.get("extraction", {}).get("profile") == "draft":
        errors.append("批量 draft ASR 不能直接进入知识库；请重新运行默认 fast 或 --quality。")
    registry = load_registry()
    build_index_content(registry)  # Validate the marker block before writing anything.
    qa_seconds = time.perf_counter() - qa_started
    if errors:
        print(json.dumps({"ok": False, "stage": "qa", "errors": errors}, ensure_ascii=False, indent=2))
        return 2

    # Recheck immutable inputs immediately before the first commit boundary.
    _, last_path_errors = validate_job_paths(job, job_path)
    if last_path_errors:
        print(json.dumps({"ok": False, "stage": "precommit_validation", "errors": last_path_errors}, ensure_ascii=False, indent=2))
        return 2

    index_started = time.perf_counter()
    title = next((line[2:].strip() for line in content.splitlines() if line.startswith("# ")), final_note.stem)
    indexed_at = now_iso()
    item = {
        "bvid": job["bvid"],
        "note": relative(final_note),
        "note_sha256": hashlib.sha256((content.rstrip() + "\n").encode("utf-8")).hexdigest(),
        "title": title,
        "topic": topic or title.removesuffix("知识点整理").strip(),
        "category": category,
        "source_type": job["source_type"],
        "content_type": job["content_type"],
        "capture_dir": job["capture_dir"],
        "manifest": job["manifest"],
        "source_file": job["source_file"],
        "srt_file": job["srt_file"],
        "source_hashes": job["source_hashes"],
        "indexed_at": indexed_at,
        "status": status,
        "qa": {"passed": False, "version": "2", "state": "pending_finalize"},
    }
    pending_registry = copy.deepcopy(registry)
    pending_registry["items"][str(job["bvid"])] = item
    pending_registry["updated_at"] = indexed_at
    index_content = build_index_content(pending_registry)
    if index_content.count(f"`{job['bvid']}`") != 0:
        raise RuntimeError("pending 条目不应出现在正式自动索引中。")
    transaction_paths = finalize_transaction_paths(job_path, job)
    timing_path = transaction_paths["timing"]
    phase_one_files = {
        transaction_paths["final_note"]: content.rstrip() + "\n",
        transaction_paths["index"]: index_content,
        transaction_paths["registry"]: json.dumps(pending_registry, ensure_ascii=False, indent=2) + "\n",
    }
    journal_path = transaction_journal_path(job_path)
    try:
        journal_path, journal, transaction_originals = prepare_finalize_journal(
            job_path, job, phase_one_files
        )
    except Exception:
        journal_path.unlink(missing_ok=True)
        raise
    transaction_write_started = False
    try:
        original_hashes = {
            role: journal["targets"][role].get("original_sha256")
            for role in TRANSACTION_ROLES
        }
        if current_file_hash(draft_path) != draft_sha256:
            raise RuntimeError("提交前草稿被外部修改，拒绝写入旧版本。")
        assert_transaction_hashes(transaction_paths, original_hashes, "phase1")
        transaction_write_started = True
        write_transaction(phase_one_files)
        journal = update_finalize_journal(journal_path, journal, "phase1_committed")
        index_seconds = time.perf_counter() - index_started

        qa_started = time.perf_counter()
        index_content = INDEX_PATH.read_text(encoding="utf-8")
        post_errors = validate_note(
            final_note.read_text(encoding="utf-8"),
            job,
            finance_required=finance_required,
        )
        if index_content.count(f"`{job['bvid']}`") != 0:
            post_errors.append("pending BV 不应出现在正式自动索引中。")
        qa_seconds += time.perf_counter() - qa_started
        if post_errors:
            print(
                json.dumps(
                    {"ok": False, "stage": "post_finalize_qa", "errors": post_errors},
                    ensure_ascii=False,
                    indent=2,
                )
            )
            abort_finalize_transaction(
                journal_path,
                journal,
                transaction_paths,
                transaction_originals,
            )
            return 3

        ended_epoch = time.time()
        total = ended_epoch - started_epoch_value
        note_seconds = finalize_epoch - ready_epoch_value
        if not math.isfinite(total) or total < 0 or not math.isfinite(note_seconds) or note_seconds < 0:
            raise RuntimeError("知识入库总耗时或笔记阶段耗时无效。")
        stages = {
            "cache_lookup": round(base_stage_values["cache_lookup"], 3),
            "source_acquisition_audio_and_io": round(
                base_stage_values["source_acquisition_audio_and_io"], 3
            ),
            "local_asr": round(base_stage_values["local_asr"], 3),
            "note_analysis_and_writing": round(note_seconds, 3),
            "index_finalize": round(index_seconds, 3),
            "qa": round(qa_seconds, 3),
        }
        total_rounded = round(total, 3)
        overhead = round(total_rounded - sum(stages.values()), 3)
        if overhead < -0.01:
            print(
                json.dumps(
                    {"ok": False, "stage": "timing", "errors": ["原子阶段之和超过总耗时。"]},
                    ensure_ascii=False,
                    indent=2,
                )
            )
            abort_finalize_transaction(
                journal_path,
                journal,
                transaction_paths,
                transaction_originals,
            )
            return 4
        stages["overhead"] = max(0.0, overhead)
        if abs(sum(stages.values()) - total_rounded) > 0.01:
            print(
                json.dumps(
                    {"ok": False, "stage": "timing", "errors": ["原子阶段与总耗时不一致。"]},
                    ensure_ascii=False,
                    indent=2,
                )
            )
            abort_finalize_transaction(
                journal_path,
                journal,
                transaction_paths,
                transaction_originals,
            )
            return 4

        completed_at = now_iso()
        timing_payload = {
            "schema_version": "2",
            "bvid": job["bvid"],
            "capture_dir": job["capture_dir"],
            "knowledge_note": relative(final_note),
            "knowledge_index": relative(INDEX_PATH),
            "profile": job.get("extraction", {}).get("profile", "unknown"),
            "cache_hit": bool(job.get("extraction", {}).get("cache_hit")),
            "stages_seconds": stages,
            "derived_seconds": {
                "extraction_total": round(
                    stages["cache_lookup"]
                    + stages["source_acquisition_audio_and_io"]
                    + stages["local_asr"],
                    3,
                )
            },
            "total_seconds": total_rounded,
            "qa": {"passed": True, "errors": [], "warnings": []},
            "completed_at": completed_at,
        }
        if not valid_timing_payload(
            timing_payload,
            str(job["bvid"]),
            str(job["capture_dir"]),
            relative(final_note),
        ):
            raise RuntimeError("最终 timing payload 未通过有限、非负和加总校验。")
        final_registry = copy.deepcopy(pending_registry)
        final_registry["items"][str(job["bvid"])]["qa"] = {
            "passed": True,
            "version": "2",
            "completed_at": completed_at,
        }
        final_registry["items"][str(job["bvid"])]["timing_file"] = relative(
            timing_path
        )
        final_registry["updated_at"] = completed_at
        final_index_content = build_index_content(final_registry)
        completed_job = copy.deepcopy(job)
        completed_job["completed_at"] = completed_at
        completed_job["timing_file"] = relative(timing_path)
        final_note_content = content.rstrip() + "\n"
        timing_content = json.dumps(timing_payload, ensure_ascii=False, indent=2) + "\n"
        registry_content = json.dumps(final_registry, ensure_ascii=False, indent=2) + "\n"
        job_content = json.dumps(completed_job, ensure_ascii=False, indent=2) + "\n"
        phase_two_expected = {
            "final_note": (transaction_paths["final_note"], final_note_content),
            "index": (transaction_paths["index"], final_index_content),
            "registry": (transaction_paths["registry"], registry_content),
            "timing": (timing_path, timing_content),
            "job": (transaction_paths["job"], job_content),
        }
        journal = update_finalize_journal(
            journal_path,
            journal,
            "phase1_committed",
            expected_files=phase_two_expected,
        )
        assert_transaction_hashes(
            transaction_paths,
            journal["phase1_expected_sha256"],
            "phase2",
        )
        write_transaction(
            {
                timing_path: timing_content,
                transaction_paths["registry"]: registry_content,
                transaction_paths["index"]: final_index_content,
                transaction_paths["job"]: job_content,
            }
        )
        journal = update_finalize_journal(
            journal_path,
            journal,
            "phase2_committed",
            expected_files=phase_two_expected,
        )
        assert_transaction_hashes(
            transaction_paths,
            journal["expected_sha256"],
            "最终提交 QA",
        )
        if not committed_transaction_is_valid(str(job["bvid"]), transaction_paths):
            raise RuntimeError("最终提交后的索引/注册表/timing QA 失败。")
        journal_path.unlink(missing_ok=True)
        print(
            json.dumps(
                {
                    "ok": True,
                    "action": "knowledge_base_complete",
                    "bvid": job["bvid"],
                    "knowledge_note": str(final_note),
                    "knowledge_index": str(INDEX_PATH),
                    "timing_file": str(timing_path),
                    "timings": timing_payload,
                    "recovery_action": recovery_action,
                    "finalize_runtime_seconds": round(
                        time.perf_counter() - finalize_started, 3
                    ),
                },
                ensure_ascii=False,
                indent=2,
            )
        )
        return 0
    except Exception:
        if journal_path.exists():
            if transaction_write_started:
                abort_finalize_transaction(
                    journal_path,
                    journal,
                    transaction_paths,
                    transaction_originals,
                )
            else:
                journal_path.unlink(missing_ok=True)
        raise


def finalize(args: argparse.Namespace) -> int:
    job_path = args.finalize.expanduser().resolve()
    lock_key = job_path.parent.name
    with job_lock(lock_key):
        with finalize_lock():
            recovery_actions = recover_all_finalize_transactions()
            return _finalize_locked(args, recovery_actions.get(lock_key))


def main() -> int:
    args = parse_args()
    try:
        if args.finalize:
            return finalize(args)
        if not args.url:
            raise ValueError("必须提供 URL/BV，或使用 --finalize <knowledge-job.json>。")
        return start(args)
    except Exception as exc:
        print(json.dumps({"ok": False, "error": f"{type(exc).__name__}: {exc}"}, ensure_ascii=False, indent=2))
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
