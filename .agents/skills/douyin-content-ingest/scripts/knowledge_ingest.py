#!/usr/bin/env python3
"""Fast, idempotent Douyin-to-knowledge-base workflow coordinator.

The extractor owns network/media work.  This coordinator owns the durable
knowledge-base contract: immutable-source validation, a human/agent-editable
draft, strict QA, an independent registry/index block, and crash-safe commits.
"""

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
from contextlib import contextmanager, nullcontext
from datetime import datetime
from pathlib import Path
from typing import Any, Iterator
from urllib.parse import quote


if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8")


SCRIPT_DIR = Path(__file__).resolve().parent
_DEFAULT_PROJECT_ROOT = SCRIPT_DIR.parents[3]
PROJECT_ROOT = Path(
    os.environ.get("DOUYIN_INGEST_PROJECT_ROOT", str(_DEFAULT_PROJECT_ROOT))
).expanduser().resolve()
RUNTIME_PYTHON = _DEFAULT_PROJECT_ROOT / "tools" / "douyin-downloader" / ".venv" / (
    "Scripts/python.exe" if os.name == "nt" else "bin/python"
)
EXTRACT_SCRIPT = SCRIPT_DIR / "extract_douyin.py"
INDEX_PATH = PROJECT_ROOT / "知识库索引.md"
REGISTRY_PATH = PROJECT_ROOT / "douyin-knowledge-registry.json"
WORK_ROOT = PROJECT_ROOT / "work" / "douyin"
# Deliberately share the Bilibili lock: both finalizers mutate the same index.
SHARED_FINALIZE_LOCK = PROJECT_ROOT / "work" / "bilibili" / ".knowledge-finalize.lock"

AWEME_PATTERN = re.compile(r"(?<!\d)(\d{15,20})(?!\d)")
VIDEO_URL_PATTERN = re.compile(r"douyin\.com/video/(\d{15,20})", re.IGNORECASE)
INDEX_START = "<!-- DOUYIN-AUTO-INDEX:START -->"
INDEX_END = "<!-- DOUYIN-AUTO-INDEX:END -->"
JOURNAL_NAME = "douyin-finalize-transaction.json"
TRANSACTION_ROLES = ("note", "index", "registry", "timing", "job")
SOURCE_TYPE = "抖音本地 ASR"
TRANSCRIPT_NOTICE = "本地自动语音转写（未经逐句人工听校）"
FINANCE_KEYWORDS = (
    "股票", "交易", "做t", "做 T", "macd", "均线", "仓位", "证券", "基金",
    "期货", "投资", "理财", "币圈", "收益率", "止损", "止盈",
)
FINANCE_DISCLAIMER = (
    "本笔记仅用于学习和信息整理，不构成投资建议、个股推荐、收益承诺或交易指令；"
    "视频主张与演示案例未经独立回测，实际交易可能因制度、费用、滑点、流动性和判断错误而亏损。"
)
REQUIRED_ARTIFACTS = (
    "manifest",
    "metadata",
    "source_file",
    "srt_file",
    "transcript_json",
    "asr_artifacts",
    "douyin_artifacts",
)
ARTIFACT_LABELS = {
    "manifest": "Manifest",
    "metadata": "元数据",
    "source_file": "文稿",
    "srt_file": "时间轴",
    "transcript_json": "结构化文稿",
    "asr_artifacts": "ASR 制品清单",
    "douyin_artifacts": "抖音制品清单",
}
TIMING_STAGE_KEYS = (
    "cache_lookup",
    "source_acquisition",
    "local_asr",
    "note_analysis_and_writing",
    "index_finalize",
    "qa",
    "overhead",
)
REQUIRED_HEADINGS = (
    "## 速读结论",
    "## 时间线索引",
    "## 核心概念与适用前提",
    "## 方法或论证流程",
    "## 风险、误区与失效条件",
    "## 检查清单",
    "## 视频主张、事实与待验证项",
    "## ASR 校正与歧义",
    "## 最值得记住的结论",
)
_STRICT_EXTRACT_MODULE: Any | None = None


class ExtractionFailure(RuntimeError):
    def __init__(self, status: str, message: str) -> None:
        super().__init__(message)
        self.status = status


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="抖音视频提取、知识笔记准备、幂等索引与分阶段计时入口。"
    )
    parser.add_argument(
        "source", nargs="?", help="抖音作品 ID、视频 URL 或包含链接的分享文本"
    )
    parser.add_argument(
        "--fresh",
        action="store_true",
        help="强制新建采集；文稿字节一致时自动刷新并复用既有知识正文",
    )
    parser.add_argument(
        "--rewrite-note",
        action="store_true",
        help="与 --fresh 合用；即使文稿一致也重新生成待整理草稿",
    )
    parser.add_argument(
        "--rerun-asr",
        action="store_true",
        help="与 --fresh 合用；禁用字节一致 PCM 的 ASR 复用",
    )
    parser.add_argument("--quality", action="store_true", help="使用高质量慢路径")
    parser.add_argument("--note-title", help="覆盖稳定笔记标题")
    parser.add_argument("--finalize", type=Path, help="完成 knowledge-job.json")
    parser.add_argument("--topic", help="索引主题")
    parser.add_argument("--category", help="索引分类")
    parser.add_argument("--status", help="索引状态")
    return parser.parse_args(argv)


def now_iso() -> str:
    return datetime.now().astimezone().isoformat(timespec="seconds")


def emit(payload: dict[str, Any]) -> None:
    print(json.dumps(payload, ensure_ascii=False, indent=2))


def load_json(path: Path, *, strict: bool = False) -> dict[str, Any]:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        if strict:
            raise RuntimeError(f"JSON 无法读取或损坏，拒绝覆盖：{path}") from exc
        return {}
    if not isinstance(value, dict):
        if strict:
            raise RuntimeError(f"JSON 顶层不是对象，拒绝覆盖：{path}")
        return {}
    return value


def atomic_write_bytes(path: Path, value: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{os.getpid()}.{time.time_ns()}.tmp")
    try:
        with temporary.open("wb") as handle:
            handle.write(value)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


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


def relative(path: Path) -> str:
    try:
        return path.resolve().relative_to(PROJECT_ROOT).as_posix()
    except ValueError as exc:
        raise ValueError(f"路径不在项目内：{path}") from exc


def confined(path: Path, root: Path) -> bool:
    try:
        path.resolve().relative_to(root.resolve())
        return True
    except ValueError:
        return False


def resolve_project_path(value: Any) -> Path:
    text = str(value or "").strip()
    if not text or Path(text).is_absolute():
        raise ValueError(f"必须是非空项目相对路径：{text!r}")
    path = (PROJECT_ROOT / text).resolve()
    if not confined(path, PROJECT_ROOT):
        raise ValueError(f"路径越出项目：{text}")
    return path


def strict_capture_valid(capture_dir: Path, aweme_id: str) -> tuple[bool, str]:
    global _STRICT_EXTRACT_MODULE
    if _STRICT_EXTRACT_MODULE is None:
        spec = importlib.util.spec_from_file_location(
            "douyin_extract_integrity_gate", EXTRACT_SCRIPT
        )
        if spec is None or spec.loader is None:
            return False, "cannot_load_extract_integrity_gate"
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        _STRICT_EXTRACT_MODULE = module
    return _STRICT_EXTRACT_MODULE.validate_capture(
        capture_dir,
        aweme_id,
        project_root=_DEFAULT_PROJECT_ROOT,
    )


@contextmanager
def exclusive_lock(lock_path: Path, label: str, timeout_seconds: float = 30.0) -> Iterator[None]:
    """Cross-platform advisory lock; file persistence is intentional."""
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    descriptor = os.open(lock_path, os.O_CREAT | os.O_RDWR)
    if os.fstat(descriptor).st_size == 0:
        os.write(descriptor, b"\0")
        os.fsync(descriptor)
    deadline = time.monotonic() + timeout_seconds
    locked = False
    try:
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
                    raise TimeoutError(f"等待{label}锁超时。")
                time.sleep(0.05)
        yield
    finally:
        if locked:
            os.lseek(descriptor, 0, os.SEEK_SET)
            if os.name == "nt":
                import msvcrt

                msvcrt.locking(descriptor, msvcrt.LK_UNLCK, 1)
            else:
                import fcntl

                fcntl.flock(descriptor, fcntl.LOCK_UN)
        os.close(descriptor)


@contextmanager
def finalize_lock(timeout_seconds: float = 30.0) -> Iterator[None]:
    with exclusive_lock(SHARED_FINALIZE_LOCK, "共享知识库 finalize", timeout_seconds):
        yield


@contextmanager
def job_lock(aweme_id: str, timeout_seconds: float = 10_000.0) -> Iterator[None]:
    safe = aweme_id if re.fullmatch(r"\d{15,20}", aweme_id) else hashlib.sha256(
        aweme_id.encode("utf-8")
    ).hexdigest()[:20]
    with exclusive_lock(WORK_ROOT / f".knowledge-job-{safe}.lock", f"抖音 {safe} job", timeout_seconds):
        yield


def load_registry() -> dict[str, Any]:
    if not REGISTRY_PATH.exists():
        return {"schema_version": "1", "platform": "douyin", "items": {}}
    registry = load_json(REGISTRY_PATH, strict=True)
    if registry.get("platform") not in (None, "douyin") or not isinstance(registry.get("items"), dict):
        raise RuntimeError(f"抖音知识库注册表结构无效，拒绝覆盖：{REGISTRY_PATH}")
    for key, item in registry["items"].items():
        if not isinstance(item, dict) or item.get("source_key") != key or not str(key).startswith("douyin:"):
            raise RuntimeError(f"抖音知识库注册表条目键无效，拒绝覆盖：{key}")
    registry["platform"] = "douyin"
    return registry


def registry_text(registry: dict[str, Any]) -> str:
    registry = copy.deepcopy(registry)
    registry["schema_version"] = "1"
    registry["platform"] = "douyin"
    return json.dumps(registry, ensure_ascii=False, indent=2) + "\n"


def parse_known_aweme(source: str) -> str:
    stripped = source.strip()
    if re.fullmatch(r"\d{15,20}", stripped):
        return stripped
    match = VIDEO_URL_PATTERN.search(source)
    if match:
        return match.group(1)
    query_match = re.search(
        r"[?&](?:modal_id|aweme_id)=(\d{15,20})(?:[&#]|$)",
        source,
        re.IGNORECASE,
    )
    return query_match.group(1) if query_match else ""


def source_key(aweme_id: str) -> str:
    return f"douyin:{aweme_id}"


def markdown_target(value: str) -> str:
    unicode_safe = "".join(character for character in value if ord(character) > 127)
    return quote(value, safe="/._-" + unicode_safe)


def escape_cell(value: Any) -> str:
    return (
        str(value).replace("\\", "\\\\").replace("[", "\\[")
        .replace("]", "\\]").replace("|", "\\|").replace("\n", " ").strip()
    )


def is_finance(value: str) -> bool:
    lowered = value.lower()
    return any(keyword.lower() in lowered for keyword in FINANCE_KEYWORDS)


def clean_title(value: str, aweme_id: str) -> str:
    title = re.sub(r"[<>:\"/\\|?*#\[\]()]", " ", value).strip(" .")
    title = re.sub(r"\s+", " ", title)
    for suffix in ("知识点整理", "知识整理"):
        title = title.removesuffix(suffix).strip()
    return (title[:54].rstrip() or f"抖音视频 {aweme_id}") + "知识点整理"


def run_extractor(
    source: str,
    *,
    fresh: bool,
    quality: bool,
    rerun_asr: bool = False,
) -> dict[str, Any]:
    if not RUNTIME_PYTHON.is_file():
        raise RuntimeError(
            f"抖音固定运行时不存在：{RUNTIME_PYTHON}；请先运行本 skill 的 setup.cmd。"
        )
    command = [str(RUNTIME_PYTHON), str(EXTRACT_SCRIPT), source]
    if fresh:
        command.append("--force")
    if quality:
        command.extend(["--profile", "quality"])
    if rerun_asr:
        command.append("--rerun-asr")
    env = os.environ.copy()
    env["PYTHONUTF8"] = "1"
    env["PYTHONIOENCODING"] = "utf-8"
    completed = subprocess.run(
        command,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=10_000,
        env=env,
        check=False,
    )
    try:
        payload = json.loads(completed.stdout.strip())
    except json.JSONDecodeError as exc:
        raise RuntimeError(f"extract_douyin.py 未返回有效 JSON：{completed.stdout[-1200:]}") from exc
    if completed.returncode != 0 or not isinstance(payload, dict) or payload.get("ok") is not True:
        payload_dict = payload if isinstance(payload, dict) else {}
        status = str(payload_dict.get("status") or "integrity_error")
        detail = payload_dict.get("error") or completed.stderr.strip()[-2000:] or payload
        raise ExtractionFailure(status, f"抖音提取失败：{detail}")
    return payload


def reject_unsupported(source: str, extraction: dict[str, Any], metadata: dict[str, Any]) -> None:
    source_lower = source.lower()
    if any(token in source_lower for token in ("live.douyin.com", "/live/", "/collection/", "/mix/")):
        raise ValueError("只接受单个抖音视频；拒绝直播、图文和合集。")
    kind_values = [
        extraction.get("content_kind"), extraction.get("media_type"),
        metadata.get("content_kind"), metadata.get("media_type"), metadata.get("type"),
    ]
    kinds = " ".join(str(value).lower() for value in kind_values if value is not None)
    if any(token in kinds for token in ("image", "photo", "gallery", "live", "collection", "mix", "图文", "直播", "合集")):
        raise ValueError("只接受单个抖音视频；拒绝直播、图文和合集。")
    if metadata.get("is_live") is True or metadata.get("is_image") is True:
        raise ValueError("只接受单个抖音视频；拒绝直播、图文和合集。")
    if metadata.get("aweme_type") in (68, "68"):
        raise ValueError("只接受单个抖音视频；拒绝图文。")
    images = metadata.get("images") or metadata.get("image_post_info")
    video = metadata.get("video") or metadata.get("video_url") or metadata.get("play_url")
    if images and not video:
        raise ValueError("只接受单个抖音视频；拒绝图文。")


def validate_extraction(extraction: dict[str, Any], source: str) -> tuple[str, Path, dict[str, Path], dict[str, Any]]:
    if extraction.get("platform") != "douyin":
        raise ValueError("提取结果 platform 必须为 douyin。")
    if extraction.get("status") not in ("capture_complete", "reuse_complete"):
        raise ValueError("提取结果不是完整采集。")
    if extraction.get("content_status") != "asr_complete":
        raise ValueError("抖音视频必须完成本地 ASR 后才能进入知识库。")
    aweme_id = str(extraction.get("aweme_id") or "")
    if not re.fullmatch(r"\d{15,20}", aweme_id):
        raise ValueError("提取结果缺少有效 aweme_id。")
    if extraction.get("source_key") != source_key(aweme_id):
        raise ValueError("提取结果 source_key 与 aweme_id 不一致。")
    capture_dir = resolve_project_path(extraction.get("capture_dir"))
    expected_parent = (PROJECT_ROOT / "raw" / "douyin" / aweme_id).resolve()
    if capture_dir.parent != expected_parent or not capture_dir.is_dir():
        raise ValueError("capture_dir 必须是 raw/douyin/<aweme_id>/<capture-time>。")

    artifact_values = extraction.get("artifacts")
    if not isinstance(artifact_values, dict):
        artifact_values = {}
    fallback_names = {
        "manifest": "manifest.md",
        "metadata": "metadata.json",
        "source_file": "transcript.txt",
        "srt_file": "transcript.srt",
        "transcript_json": "transcript.json",
        "asr_artifacts": "asr-artifacts.json",
        "douyin_artifacts": "douyin-artifacts.json",
    }
    paths: dict[str, Path] = {}
    for name in REQUIRED_ARTIFACTS:
        value = artifact_values.get(name)
        path = resolve_project_path(value) if value else capture_dir / fallback_names[name]
        if path.parent != capture_dir or not path.is_file() or path.stat().st_size == 0:
            raise ValueError(f"采集制品缺失、为空或越出 capture_dir：{name}")
        paths[name] = path
    metadata = load_json(paths["metadata"], strict=True)
    metadata_id = str(
        metadata.get("aweme_id") or metadata.get("id") or metadata.get("item_id") or aweme_id
    )
    if metadata_id != aweme_id:
        raise ValueError("metadata 中的作品 ID 与 aweme_id 不一致。")
    capture_ok, capture_reason = strict_capture_valid(capture_dir, aweme_id)
    if not capture_ok:
        raise ValueError(f"采集快照未通过统一严格门禁：{capture_reason}")
    reject_unsupported(source, extraction, metadata)
    return aweme_id, capture_dir, paths, metadata


def extract_stage_values(extraction: dict[str, Any]) -> dict[str, float]:
    timing = extraction.get("timings")
    stages = timing.get("stages_seconds") if isinstance(timing, dict) else None
    if not isinstance(stages, dict):
        raise ValueError("提取结果缺少 timings.stages_seconds。")

    def number(name: str) -> float:
        value = stages.get(name, 0.0)
        if isinstance(value, bool):
            raise ValueError(f"提取计时 {name} 无效。")
        try:
            result = float(value)
        except (TypeError, ValueError) as exc:
            raise ValueError(f"提取计时 {name} 无效。") from exc
        if not math.isfinite(result) or result < 0:
            raise ValueError(f"提取计时 {name} 必须有限且非负。")
        return result

    source_seconds = sum(
        number(name)
        for name in (
            "resolve", "metadata", "video_download", "media_validate_audio_extract", "packaging"
        )
    )
    return {
        "cache_lookup": number("cache_lookup"),
        "source_acquisition": source_seconds,
        "local_asr": number("local_asr"),
    }


def note_skeleton(
    title: str,
    aweme_id: str,
    canonical_url: str,
    metadata: dict[str, Any],
    paths: dict[str, Path],
    hashes: dict[str, str],
    finance: bool,
) -> str:
    author_value = metadata.get("author") or metadata.get("owner") or metadata.get("nickname")
    if isinstance(author_value, dict):
        author = str(author_value.get("nickname") or author_value.get("name") or "未知")
    else:
        author = str(author_value or "未知")
    source_lines = []
    for key in REQUIRED_ARTIFACTS:
        source_lines.append(
            f"- {ARTIFACT_LABELS[key]}：`{relative(paths[key])}`；SHA-256：`{hashes[key]}`"
        )
    disclaimer = ""
    if finance:
        disclaimer = f"免责声明版本：`finance-v1`\n\n说明：{FINANCE_DISCLAIMER}\n\n"
    description = metadata.get("desc") or metadata.get("description") or metadata.get("title") or title
    return f"""# {title}

视频标题：{description}

平台：抖音

作品 ID：`{aweme_id}`

来源键：`{source_key(aweme_id)}`

视频链接：{canonical_url or f'https://www.douyin.com/video/{aweme_id}'}

作者：{author}

来源清单（路径与哈希均来自不可变采集快照）：

{chr(10).join(source_lines)}

文稿类型：{TRANSCRIPT_NOTICE}

内容类型：{'金融/交易' if finance else '一般知识'}

整理日期：{datetime.now().astimezone().date().isoformat()}

核验状态：默认仅整理视频主张，未作外部事实核验；如有核验，须在正文标明一手来源。

{disclaimer}## 速读结论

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

<!-- TODO：区分作者主张、可计算事实、已核验事实和待验证项。 -->

## ASR 校正与歧义

<!-- TODO：列出无法由上下文确认的数字、术语或时间点；没有则明确说明。 -->

## 最值得记住的结论

<!-- TODO：用一小段收束。 -->
"""


def render_index_block(registry: dict[str, Any]) -> str:
    rows = [
        "| 笔记 | 平台 | 作品ID | 主题 | 分类 | 来源类型 | 整理日期 | 状态 |",
        "| --- | --- | --- | --- | --- | --- | --- | --- |",
    ]
    items = [
        item for item in registry.get("items", {}).values()
        if isinstance(item, dict)
        and isinstance(item.get("qa"), dict)
        and item["qa"].get("passed") is True
    ]
    for item in sorted(items, key=lambda value: (str(value.get("category", "")), str(value.get("title", "")))):
        note_value = str(item.get("note") or "")
        label = escape_cell(item.get("title") or Path(note_value).stem)
        cells = [
            f"[{label}]({markdown_target(note_value)})",
            "抖音",
            f"`{escape_cell(item.get('source_key', ''))}`",
            escape_cell(item.get("topic") or label),
            escape_cell(item.get("category") or "视频学习"),
            escape_cell(item.get("source_type") or SOURCE_TYPE),
            str(item.get("indexed_at") or "")[:10],
            escape_cell(item.get("status") or "已入库"),
        ]
        rows.append("| " + " | ".join(cells) + " |")
    return INDEX_START + "\n" + "\n".join(rows) + "\n" + INDEX_END


def build_index_content(registry: dict[str, Any]) -> str:
    content = INDEX_PATH.read_text(encoding="utf-8") if INDEX_PATH.exists() else "# 个人知识库索引\n"
    start_count, end_count = content.count(INDEX_START), content.count(INDEX_END)
    if start_count == 0 and end_count == 0:
        return content.rstrip() + "\n\n" + render_index_block(registry) + "\n"
    if start_count != 1 or end_count != 1:
        raise RuntimeError("抖音自动索引标记必须成对且唯一。")
    before, remainder = content.split(INDEX_START, 1)
    _, after = remainder.split(INDEX_END, 1)
    return before.rstrip() + "\n\n" + render_index_block(registry) + after


def timing_is_valid(
    timing: dict[str, Any], aweme_id: str, note: str, capture_dir: str
) -> bool:
    if timing.get("schema_version") != "1" or timing.get("platform") != "douyin":
        return False
    if timing.get("aweme_id") != aweme_id or timing.get("source_key") != source_key(aweme_id):
        return False
    if (
        timing.get("knowledge_note") != note
        or timing.get("capture_dir") != capture_dir
        or timing.get("knowledge_index") != relative(INDEX_PATH)
        or not isinstance(timing.get("cache_hit"), bool)
        or not isinstance(timing.get("completed_at"), str)
        or not timing.get("completed_at")
    ):
        return False
    try:
        datetime.fromisoformat(str(timing["completed_at"]))
    except ValueError:
        return False
    qa = timing.get("qa")
    if (
        not isinstance(qa, dict)
        or qa.get("passed") is not True
        or qa.get("errors") != []
        or not isinstance(qa.get("warnings"), list)
        or TRANSCRIPT_NOTICE not in qa.get("warnings", [])
    ):
        return False
    stages = timing.get("stages_seconds")
    if not isinstance(stages, dict) or tuple(stages.keys()) != TIMING_STAGE_KEYS:
        return False
    values: list[float] = []
    for key in TIMING_STAGE_KEYS:
        value = stages.get(key)
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            return False
        value = float(value)
        if not math.isfinite(value) or value < 0:
            return False
        values.append(value)
    total = timing.get("total_seconds")
    return (
        isinstance(total, (int, float))
        and not isinstance(total, bool)
        and math.isfinite(float(total))
        and float(total) >= 0
        and abs(sum(values) - float(total)) <= 0.002
    )


def validate_note(content: str, job: dict[str, Any], *, finance_required: bool) -> list[str]:
    errors: list[str] = []
    placeholder_patterns = (
        r"<!--\s*TODO", r"\bTODO\b", r"\[待补充\]", r"待填写", r"在此填写",
    )
    if any(re.search(pattern, content, re.IGNORECASE) for pattern in placeholder_patterns):
        errors.append("笔记仍含 TODO/待补充占位符。")
    if not content.startswith("# "):
        errors.append("笔记缺少一级标题。")
    if len(content.strip()) < 700:
        errors.append("笔记正文过短（少于 700 字符）。")
    for heading in REQUIRED_HEADINGS:
        if content.count(heading) != 1:
            errors.append(f"必需标题缺失或重复：{heading}")
    aweme_id = str(job.get("aweme_id") or "")
    if content.count(f"`{source_key(aweme_id)}`") != 1:
        errors.append("来源键缺失或重复。")
    if TRANSCRIPT_NOTICE not in content:
        errors.append("缺少本地自动转写未听校提示。")
    artifacts = job.get("artifacts") if isinstance(job.get("artifacts"), dict) else {}
    hashes = job.get("source_hashes") if isinstance(job.get("source_hashes"), dict) else {}
    for name in REQUIRED_ARTIFACTS:
        path_value = str(artifacts.get(name) or "")
        hash_value = str(hashes.get(name) or "")
        trace_line = (
            f"- {ARTIFACT_LABELS[name]}：`{path_value}`；SHA-256：`{hash_value}`"
        )
        if (
            not path_value
            or not re.fullmatch(r"[0-9a-f]{64}", hash_value)
            or content.count(trace_line) != 1
        ):
            errors.append(f"来源路径/哈希追溯行缺失、无效或重复：{name}")
    if finance_required:
        if (
            "内容类型：金融/交易" not in content
            or "免责声明版本：`finance-v1`" not in content
            or FINANCE_DISCLAIMER not in content
        ):
            errors.append("金融/交易内容缺少固定学习用途免责声明。")
    try:
        metadata_path = resolve_project_path(artifacts.get("metadata"))
    except ValueError:
        metadata_path = Path()
    metadata = load_json(metadata_path) if metadata_path.is_file() else {}
    title = str(metadata.get("title") or "")
    if title and f"视频标题：{title}" not in content.splitlines():
        errors.append("笔记视频标题与 metadata 不一致。")
    canonical = str(job.get("canonical_url") or metadata.get("canonical_url") or "")
    if canonical and f"视频链接：{canonical}" not in content.splitlines():
        errors.append("笔记视频链接与采集结果不一致。")
    return errors


def validate_job_paths(job: dict[str, Any], job_path: Path) -> tuple[dict[str, Path], list[str]]:
    errors: list[str] = []
    paths: dict[str, Path] = {}
    aweme_id = str(job.get("aweme_id") or "")
    if not re.fullmatch(r"\d{15,20}", aweme_id):
        errors.append("job aweme_id 无效。")
        return paths, errors
    if job.get("source_key") != source_key(aweme_id):
        errors.append("job source_key 无效。")
    expected_work = (WORK_ROOT / aweme_id).resolve()
    if job_path.resolve() != expected_work / "knowledge-job.json":
        errors.append("job 必须位于 work/douyin/<aweme_id>/knowledge-job.json。")
    field_roots = {
        "draft_path": expected_work,
        "final_note": PROJECT_ROOT,
        "timing_file": expected_work,
        "capture_dir": PROJECT_ROOT / "raw" / "douyin" / aweme_id,
    }
    for field, root in field_roots.items():
        value = job.get(field)
        if field == "timing_file" and not value:
            value = relative(expected_work / "knowledge-ingest-timing.json")
        try:
            path = resolve_project_path(value)
        except ValueError as exc:
            errors.append(f"{field}: {exc}")
            continue
        if field == "final_note":
            if (
                path.parent != PROJECT_ROOT
                or path.suffix.lower() != ".md"
                or not path.name.startswith("抖音-")
            ):
                errors.append("final_note 必须是项目根目录中以‘抖音-’开头的 Markdown 文件。")
        elif field == "capture_dir":
            if path.parent != root.resolve():
                errors.append("capture_dir 层级无效。")
        elif path.parent != root.resolve():
            errors.append(f"{field} 不在固定工作目录。")
        paths[field] = path
    artifacts = job.get("artifacts") if isinstance(job.get("artifacts"), dict) else {}
    capture_dir = paths.get("capture_dir")
    for name in REQUIRED_ARTIFACTS:
        try:
            path = resolve_project_path(artifacts.get(name))
        except ValueError as exc:
            errors.append(f"artifact {name}: {exc}")
            continue
        if capture_dir is None or path.parent != capture_dir:
            errors.append(f"artifact {name} 越出 capture_dir。")
        elif not path.is_file() or path.stat().st_size == 0:
            errors.append(f"artifact {name} 缺失或为空。")
        paths[name] = path
    hashes = job.get("source_hashes")
    if not isinstance(hashes, dict):
        errors.append("job 缺少 source_hashes。")
    else:
        for name in REQUIRED_ARTIFACTS:
            path = paths.get(name)
            expected = hashes.get(name)
            if path and path.is_file() and (
                not isinstance(expected, str) or expected != file_sha256(path)
            ):
                errors.append(f"不可变来源哈希不一致：{name}")
    if all(paths.get(name, Path()).is_file() for name in ("metadata", "transcript_json", "asr_artifacts", "douyin_artifacts")):
        metadata = load_json(paths["metadata"])
        transcript = load_json(paths["transcript_json"])
        asr = load_json(paths["asr_artifacts"])
        artifact_ledger = load_json(paths["douyin_artifacts"])
        for label, document in (
            ("metadata", metadata),
            ("transcript_json", transcript),
            ("asr_artifacts", asr),
            ("douyin_artifacts", artifact_ledger),
        ):
            if (
                str(document.get("aweme_id") or "") != aweme_id
                or document.get("source_key") != source_key(aweme_id)
            ):
                errors.append(f"{label} 的作品 ID/source_key 与 job 不一致。")
        if (
            artifact_ledger.get("status") != "capture_complete"
            or artifact_ledger.get("content_status") != "asr_complete"
        ):
            errors.append("douyin-artifacts.json 未标记完整 ASR 采集。")
        try:
            duration = float(transcript.get("duration_seconds"))
        except (TypeError, ValueError):
            duration = -1.0
        segments = transcript.get("segments")
        previous_end = 0.0
        if not math.isfinite(duration) or duration <= 0 or not isinstance(segments, list) or not segments:
            errors.append("transcript.json 缺少有效时长或片段。")
        else:
            for segment in segments:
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
                    or end > duration + 0.01
                ):
                    errors.append("transcript.json 时间轴越界、倒序、重叠或为空。")
                    break
                previous_end = end
    if capture_dir is not None and capture_dir.is_dir():
        capture_ok, capture_reason = strict_capture_valid(capture_dir, aweme_id)
        if not capture_ok:
            errors.append(f"采集快照未通过统一严格门禁：{capture_reason}")
    return paths, errors


def existing_item(
    aweme_id: str,
    registry: dict[str, Any],
    *,
    allowed_capture_failure: str | None = None,
) -> dict[str, Any] | None:
    key = source_key(aweme_id)
    item = registry.get("items", {}).get(key)
    if not isinstance(item, dict) or item.get("qa", {}).get("passed") is not True:
        return None
    try:
        note = resolve_project_path(item.get("note"))
        timing_path = resolve_project_path(item.get("timing_file"))
    except ValueError:
        return None
    if note.parent != PROJECT_ROOT or not note.is_file() or not timing_path.is_file():
        return None
    content = note.read_text(encoding="utf-8", errors="replace")
    if item.get("note_sha256") != file_sha256(note):
        return None
    hashes = item.get("source_hashes")
    artifacts = item.get("artifacts")
    if not isinstance(hashes, dict) or not isinstance(artifacts, dict):
        return None
    try:
        capture_dir = resolve_project_path(item.get("capture_dir"))
    except ValueError:
        return None
    capture_ok, capture_reason = strict_capture_valid(capture_dir, aweme_id)
    if not capture_ok and capture_reason != allowed_capture_failure:
        return None
    for name in REQUIRED_ARTIFACTS:
        try:
            path = resolve_project_path(artifacts.get(name))
        except ValueError:
            return None
        if not path.is_file() or hashes.get(name) != file_sha256(path):
            return None
    if validate_note(content, item, finance_required=item.get("content_type") == "金融/交易"):
        return None
    timing = load_json(timing_path)
    if not timing_is_valid(
        timing,
        aweme_id,
        str(item.get("note") or ""),
        str(item.get("capture_dir") or ""),
    ):
        return None
    if item.get("timing_sha256") != file_sha256(timing_path):
        return None
    if not INDEX_PATH.is_file():
        return None
    index = INDEX_PATH.read_text(encoding="utf-8", errors="replace")
    if (
        index.count(INDEX_START) != 1
        or index.count(INDEX_END) != 1
        or render_index_block(registry) not in index
    ):
        return None
    return item


def transaction_paths(job_path: Path, job: dict[str, Any]) -> dict[str, Path]:
    paths = {
        "note": resolve_project_path(job["final_note"]),
        "index": INDEX_PATH,
        "registry": REGISTRY_PATH,
        "timing": resolve_project_path(job.get("timing_file") or relative(job_path.parent / "knowledge-ingest-timing.json")),
        "job": job_path,
    }
    for role, path in paths.items():
        if path.is_symlink():
            raise RuntimeError(f"抖音 finalize {role} 不允许使用符号链接。")
    return paths


def make_journal(job_path: Path, writes: dict[Path, bytes]) -> Path:
    journal_path = job_path.parent / JOURNAL_NAME
    if journal_path.exists():
        raise RuntimeError(f"存在未恢复的抖音 finalize journal：{journal_path}")
    job = load_json(job_path, strict=True)
    paths = transaction_paths(job_path, job)
    if tuple(paths) != TRANSACTION_ROLES or set(writes) != set(paths.values()):
        raise RuntimeError("抖音 finalize 写入目标与固定事务角色不一致。")
    targets: dict[str, Any] = {}
    for role, path in paths.items():
        expected = writes[path]
        original = path.read_bytes() if path.exists() else None
        targets[role] = {
            "path": relative(path),
            "original_b64": base64.b64encode(original).decode("ascii") if original is not None else None,
            "original_sha256": hashlib.sha256(original).hexdigest() if original is not None else None,
            "expected_sha256": hashlib.sha256(expected).hexdigest(),
        }
    atomic_write_json(
        journal_path,
        {
            "schema_version": "2",
            "platform": "douyin",
            "aweme_id": job.get("aweme_id"),
            "job_path": relative(job_path),
            "created_at": now_iso(),
            "targets": targets,
        },
    )
    return journal_path


def validated_journal_targets(
    journal_path: Path,
) -> tuple[dict[str, Any], list[tuple[str, Path, dict[str, Any], bytes | None]]]:
    if journal_path.name != JOURNAL_NAME or not confined(journal_path, WORK_ROOT):
        raise RuntimeError(f"journal 路径无效：{journal_path}")
    payload = load_json(journal_path, strict=True)
    aweme_id = str(payload.get("aweme_id") or "")
    if (
        payload.get("schema_version") != "2"
        or payload.get("platform") != "douyin"
        or not re.fullmatch(r"\d{15,20}", aweme_id)
        or journal_path.parent.name != aweme_id
        or not isinstance(payload.get("targets"), dict)
        or tuple(payload["targets"]) != TRANSACTION_ROLES
    ):
        raise RuntimeError(f"抖音 journal 结构无效：{journal_path}")
    job_record = payload["targets"]["job"]
    if not isinstance(job_record, dict) or not isinstance(job_record.get("original_b64"), str):
        raise RuntimeError("抖音 journal 缺少原始 knowledge job。")
    try:
        original_job_bytes = base64.b64decode(job_record["original_b64"], validate=True)
        original_job = json.loads(original_job_bytes.decode("utf-8"))
    except (ValueError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise RuntimeError("抖音 journal 原始 job 无法验证。") from exc
    if not isinstance(original_job, dict) or str(original_job.get("aweme_id") or "") != aweme_id:
        raise RuntimeError("抖音 journal 原始 job 与作品 ID 不一致。")
    expected_job_path = (WORK_ROOT / aweme_id / "knowledge-job.json").resolve()
    if payload.get("job_path") != relative(expected_job_path):
        raise RuntimeError("抖音 journal job_path 不一致。")
    expected_paths = transaction_paths(expected_job_path, original_job)
    targets: list[tuple[str, Path, dict[str, Any], bytes | None]] = []
    for role in TRANSACTION_ROLES:
        record = payload["targets"].get(role)
        if not isinstance(record, dict):
            raise RuntimeError("抖音 journal target 无效。")
        path = expected_paths[role]
        if record.get("path") != relative(path):
            raise RuntimeError(f"抖音 journal {role} 路径与原始 job 不一致。")
        encoded = record.get("original_b64")
        original: bytes | None
        if encoded is None:
            original = None
            if record.get("original_sha256") is not None:
                raise RuntimeError(f"抖音 journal {role} 空原件哈希无效。")
        elif isinstance(encoded, str):
            try:
                original = base64.b64decode(encoded, validate=True)
            except ValueError as exc:
                raise RuntimeError(f"抖音 journal {role} 原件 Base64 无效。") from exc
            if hashlib.sha256(original).hexdigest() != record.get("original_sha256"):
                raise RuntimeError(f"抖音 journal {role} 原件哈希无效。")
        else:
            raise RuntimeError(f"抖音 journal {role} 原件结构无效。")
        if not re.fullmatch(r"[0-9a-f]{64}", str(record.get("expected_sha256") or "")):
            raise RuntimeError(f"抖音 journal {role} 期望哈希无效。")
        targets.append((role, path, record, original))
    return payload, targets


def assert_journal_originals(journal_path: Path) -> None:
    _, targets = validated_journal_targets(journal_path)
    for role, path, record, _ in targets:
        current = file_sha256(path) if path.is_file() else None
        if current != record.get("original_sha256"):
            raise RuntimeError(f"抖音 finalize 准备后 {role} 被事务外修改，拒绝覆盖。")


def recover_journal(journal_path: Path) -> str:
    _, targets = validated_journal_targets(journal_path)
    all_expected = True
    for _, path, record, _ in targets:
        current = file_sha256(path) if path.is_file() else None
        if current != record.get("expected_sha256"):
            all_expected = False
    if all_expected:
        journal_path.unlink()
        return "accepted_committed_transaction"
    for _, path, record, _ in targets:
        current = file_sha256(path) if path.is_file() else None
        legal = {record.get("original_sha256"), record.get("expected_sha256")}
        if current not in legal:
            raise RuntimeError(f"journal 恢复遇到事务外修改，拒绝覆盖：{path}")
    for _, path, _, original in targets:
        if original is None:
            path.unlink(missing_ok=True)
        else:
            atomic_write_bytes(path, original)
    journal_path.unlink()
    return "rolled_back_incomplete_transaction"


def recover_all_journals() -> dict[str, str]:
    actions: dict[str, str] = {}
    if not WORK_ROOT.exists():
        return actions
    for journal in WORK_ROOT.glob(f"*/{JOURNAL_NAME}"):
        aweme_id = journal.parent.name
        if not re.fullmatch(r"\d{15,20}", aweme_id):
            raise RuntimeError(f"journal 不在有效作品目录：{journal}")
        actions[aweme_id] = recover_journal(journal)
    return actions


def recover_all_shared_journals() -> dict[str, str]:
    """Recover both platforms before either one mutates the shared index."""
    bili_script = (
        _DEFAULT_PROJECT_ROOT
        / ".agents"
        / "skills"
        / "bilibili-content-ingest"
        / "scripts"
        / "knowledge_ingest.py"
    )
    actions: dict[str, str] = {}
    bili_work = PROJECT_ROOT / "work" / "bilibili"
    has_bili_orphan = bili_work.is_dir() and next(
        bili_work.glob("*/finalize-transaction.json"), None
    ) is not None
    if has_bili_orphan and bili_script.is_file():
        spec = importlib.util.spec_from_file_location(
            "bilibili_knowledge_recovery_for_douyin", bili_script
        )
        if spec is None or spec.loader is None:
            raise RuntimeError("无法加载 Bilibili 共享事务恢复器。")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        module.PROJECT_ROOT = PROJECT_ROOT
        module.INDEX_PATH = INDEX_PATH
        module.REGISTRY_PATH = PROJECT_ROOT / "knowledge-registry.json"
        module.WORK_ROOT = bili_work
        for key, value in module.recover_all_finalize_transactions().items():
            actions[f"bilibili:{key}"] = value
    for key, value in recover_all_journals().items():
        actions[source_key(key)] = value
    return actions


def rollback_from_journal(journal_path: Path) -> None:
    if journal_path.exists():
        recover_journal(journal_path)


def active_job_result(job_path: Path, job: dict[str, Any], *, resumed: bool) -> int:
    paths, errors = validate_job_paths(job, job_path)
    if errors:
        raise RuntimeError("现有 knowledge job 校验失败，拒绝续用：" + "；".join(errors))
    emit(
        {
            "ok": True,
            "action": "complete_note_then_finalize",
            "resumed": resumed,
            "cache_hit": resumed,
            "aweme_id": job["aweme_id"],
            "source_key": job["source_key"],
            "capture_dir": str(paths["capture_dir"]),
            "source_file": str(paths["source_file"]),
            "draft_path": str(paths["draft_path"]),
            "job_file": str(job_path),
            "final_note": str(paths["final_note"]),
            "next_command": (
                f'& "{RUNTIME_PYTHON.resolve()}" "{Path(__file__).resolve()}" '
                f'--finalize "{job_path}"'
            ),
            "timings": job.get("timings", {}),
        }
    )
    return 0


def reuse_result(aweme_id: str, item: dict[str, Any], elapsed: float) -> int:
    emit(
        {
            "ok": True,
            "action": "reuse_complete",
            "cache_hit": True,
            "aweme_id": aweme_id,
            "source_key": source_key(aweme_id),
            "knowledge_note": str(resolve_project_path(item["note"])),
            "capture_dir": str(resolve_project_path(item["capture_dir"])),
            "timings": {"knowledge_cache_lookup": round(elapsed, 4), "total": round(elapsed, 4)},
        }
    )
    return 0


def reusable_note_tail(
    item: dict[str, Any] | None,
    new_hashes: dict[str, str],
) -> tuple[str, str] | None:
    """Return an existing knowledge body only for byte-identical transcripts."""
    if not isinstance(item, dict):
        return None
    old_hashes = item.get("source_hashes")
    if not isinstance(old_hashes, dict):
        return None
    for name in ("source_file", "srt_file", "transcript_json"):
        if old_hashes.get(name) != new_hashes.get(name):
            return None
    try:
        note_path = resolve_project_path(item.get("note"))
        content = note_path.read_text(encoding="utf-8")
    except (OSError, ValueError):
        return None
    marker = "## 速读结论"
    marker_at = content.find(marker)
    if marker_at < 0:
        return None
    return content[marker_at:].rstrip() + "\n", str(item.get("note_sha256") or "")


def _start_after_extraction(
    args: argparse.Namespace,
    extraction: dict[str, Any],
    source: str,
    started_epoch: float,
    started_perf: float,
) -> int:
    aweme_id, capture_dir, paths, metadata = validate_extraction(extraction, source)
    key = source_key(aweme_id)
    with job_lock(aweme_id):
        with finalize_lock():
            recover_all_shared_journals()
            registry = load_registry()
            work_dir = WORK_ROOT / aweme_id
            job_path = work_dir / "knowledge-job.json"
            if not args.fresh:
                if job_path.is_file():
                    active = load_json(job_path, strict=True)
                    if not active.get("completed_at"):
                        return active_job_result(job_path, active, resumed=True)
            registered_item = existing_item(aweme_id, registry)
            refresh_item = registered_item
            if args.fresh and not args.rewrite_note and refresh_item is None:
                # A snapshot written immediately before the ASR-reuse request flag
                # was introduced can fail only this newer provenance check.  Keep
                # the ordinary cache fail-closed, but allow a fresh, strictly
                # validated capture to reuse the prior note after every registered
                # artifact, note, timing and index hash has still been verified.
                refresh_item = existing_item(
                    aweme_id,
                    registry,
                    allowed_capture_failure="invalid_asr_reuse_source",
                )
            if not args.fresh and registered_item:
                return reuse_result(
                    aweme_id, registered_item, time.perf_counter() - started_perf
                )

        canonical = str(extraction.get("canonical_url") or f"https://www.douyin.com/video/{aweme_id}")
        metadata_text = " ".join(
            str(metadata.get(field) or "") for field in ("title", "desc", "description", "text")
        )
        finance = is_finance(metadata_text)
        requested_title = args.note_title or metadata.get("title") or metadata.get("desc") or f"抖音视频 {aweme_id}"
        title = clean_title(str(requested_title), aweme_id)
        path_item = registered_item or refresh_item
        if path_item and not args.note_title:
            final_note = resolve_project_path(path_item["note"])
        else:
            final_note = PROJECT_ROOT / f"抖音-{title}.md"
        if final_note.exists() and not registered_item:
            known = registry.get("items", {}).get(key, {})
            if not isinstance(known, dict) or known.get("note") != relative(final_note):
                final_note = PROJECT_ROOT / f"抖音-{title.removesuffix('知识点整理')}-{aweme_id}知识点整理.md"
        hashes = {name: file_sha256(path) for name, path in paths.items()}
        draft_path = work_dir / "knowledge-note.draft.md"
        timing_path = work_dir / "knowledge-ingest-timing.json"
        stage_values = extract_stage_values(extraction)
        draft = note_skeleton(title, aweme_id, canonical, metadata, paths, hashes, finance)
        note_reuse: dict[str, Any] | None = None
        if args.fresh and not args.rewrite_note:
            reusable = reusable_note_tail(refresh_item, hashes)
            if reusable is not None:
                tail, source_note_hash = reusable
                marker = "## 速读结论"
                draft = draft[: draft.index(marker)] + tail
                note_reuse = {
                    "status": "reused_identical_transcript",
                    "source_note_sha256": source_note_hash,
                    "matched_artifacts": [
                        "source_file",
                        "srt_file",
                        "transcript_json",
                    ],
                }
        job = {
            "schema_version": "1",
            "platform": "douyin",
            "aweme_id": aweme_id,
            "source_key": key,
            "input": source,
            "canonical_url": canonical,
            "capture_dir": relative(capture_dir),
            "artifacts": {name: relative(path) for name, path in paths.items()},
            "source_hashes": hashes,
            "source_type": SOURCE_TYPE,
            "content_type": "金融/交易" if finance else "一般知识",
            "draft_path": relative(draft_path),
            "final_note": relative(final_note),
            "timing_file": relative(timing_path),
            "started_at_epoch": started_epoch,
            "ready_for_note_at_epoch": time.time(),
            "created_at": now_iso(),
            "refresh": bool(args.fresh),
            "note_reuse": note_reuse,
            "extraction": extraction,
            "timings": stage_values,
            "defaults": {
                "topic": title.removesuffix("知识点整理"),
                "category": "交易与技术分析" if finance else "视频学习",
                "status": "已入库；视频主张未独立核验",
            },
        }
        atomic_write_text(draft_path, draft)
        atomic_write_json(job_path, job)
        if note_reuse is not None:
            finalize_args = argparse.Namespace(**vars(args))
            finalize_args.finalize = job_path
            return finalize(finalize_args, job_lock_held=True)
        return active_job_result(job_path, job, resumed=False)


def start(args: argparse.Namespace) -> int:
    source = str(args.source or "").strip()
    if not source:
        raise ValueError("必须提供抖音视频 URL/分享文本，或使用 --finalize。")
    if args.rewrite_note and not args.fresh:
        raise ValueError("--rewrite-note 必须与 --fresh 合用。")
    if args.rerun_asr and not args.fresh:
        raise ValueError("--rerun-asr 必须与 --fresh 合用。")
    if any(
        token in source.lower()
        for token in (
            "live.douyin.com",
            "/live/",
            "/collection/",
            "/mix/",
            "/note/",
            "/gallery/",
            "/slides/",
        )
    ):
        raise ValueError("只接受单个抖音视频；拒绝直播、图文和合集。")
    started_epoch = time.time()
    started_perf = time.perf_counter()
    known_id = parse_known_aweme(source)
    if known_id and not args.fresh:
        with finalize_lock():
            recover_all_shared_journals()
            active_path = WORK_ROOT / known_id / "knowledge-job.json"
            if active_path.is_file():
                active = load_json(active_path, strict=True)
                if not active.get("completed_at"):
                    return active_job_result(active_path, active, resumed=True)
            item = existing_item(known_id, load_registry())
            if item:
                return reuse_result(known_id, item, time.perf_counter() - started_perf)
    extraction = run_extractor(
        source,
        fresh=args.fresh,
        quality=args.quality,
        rerun_asr=args.rerun_asr,
    )
    return _start_after_extraction(args, extraction, source, started_epoch, started_perf)


def completed_result(job: dict[str, Any], paths: dict[str, Path], recovery: str | None) -> int | None:
    if not job.get("completed_at"):
        return None
    item = existing_item(str(job["aweme_id"]), load_registry())
    if item is None:
        raise RuntimeError("job 已标记完成，但笔记/注册表/索引/timing 不一致。")
    timing = load_json(paths["timing_file"], strict=True)
    emit(
        {
            "ok": True,
            "action": "already_complete",
            "aweme_id": job["aweme_id"],
            "source_key": job["source_key"],
            "knowledge_note": str(paths["final_note"]),
            "knowledge_index": str(INDEX_PATH),
            "timing_file": str(paths["timing_file"]),
            "timings": timing,
            "recovery_action": recovery,
        }
    )
    return 0


def finalize(args: argparse.Namespace, *, job_lock_held: bool = False) -> int:
    job_path = args.finalize.expanduser().resolve()
    lock_key = job_path.parent.name
    lock_scope = nullcontext() if job_lock_held else job_lock(lock_key)
    with lock_scope:
        with finalize_lock():
            recoveries = recover_all_shared_journals()
            finalize_started = time.perf_counter()
            finalize_epoch = time.time()
            job = load_json(job_path, strict=True)
            paths, path_errors = validate_job_paths(job, job_path)
            if path_errors:
                emit({"ok": False, "stage": "job_validation", "errors": path_errors})
                return 2
            completed = completed_result(
                job, paths, recoveries.get(source_key(lock_key))
            )
            if completed is not None:
                return completed

            content = paths["draft_path"].read_text(encoding="utf-8")
            defaults = job.get("defaults") if isinstance(job.get("defaults"), dict) else {}
            category = args.category or defaults.get("category") or "视频学习"
            finance_required = job.get("content_type") == "金融/交易" or is_finance(str(category))
            qa_started = time.perf_counter()
            errors = validate_note(content, job, finance_required=finance_required)
            _, source_errors = validate_job_paths(job, job_path)
            errors.extend(source_errors)
            registry = load_registry()
            build_index_content(registry)
            qa_seconds = time.perf_counter() - qa_started
            if errors:
                emit({"ok": False, "stage": "qa", "errors": errors})
                return 2

            final_note_rel = relative(paths["final_note"])
            owners = [
                key
                for key, value in registry.get("items", {}).items()
                if isinstance(value, dict)
                and value.get("note") == final_note_rel
                and key != job["source_key"]
            ]
            registered = registry.get("items", {}).get(job["source_key"])
            registered_note = registered.get("note") if isinstance(registered, dict) else None
            if owners or (
                paths["final_note"].exists()
                and registered_note != final_note_rel
            ):
                emit(
                    {
                        "ok": False,
                        "stage": "destination_conflict",
                        "errors": ["目标笔记路径已由其他来源占用；拒绝覆盖。"],
                    }
                )
                return 2

            title = next((line[2:].strip() for line in content.splitlines() if line.startswith("# ")), paths["final_note"].stem)
            indexed_at = now_iso()
            item = {
                "platform": "douyin",
                "aweme_id": job["aweme_id"],
                "source_key": job["source_key"],
                "note": final_note_rel,
                "note_sha256": hashlib.sha256((content.rstrip() + "\n").encode("utf-8")).hexdigest(),
                "title": title,
                "topic": args.topic or defaults.get("topic") or title.removesuffix("知识点整理"),
                "category": category,
                "source_type": SOURCE_TYPE,
                "content_type": "金融/交易" if finance_required else "一般知识",
                "capture_dir": job["capture_dir"],
                "artifacts": job["artifacts"],
                "source_hashes": job["source_hashes"],
                "timing_file": job["timing_file"],
                "indexed_at": indexed_at,
                "status": args.status or defaults.get("status") or "已入库；视频主张未独立核验",
                "qa": {"passed": True, "version": "1", "completed_at": indexed_at},
            }
            final_registry = copy.deepcopy(registry)
            final_registry.setdefault("items", {})[job["source_key"]] = item
            final_registry["updated_at"] = indexed_at

            index_started = time.perf_counter()
            index_content = build_index_content(final_registry)
            index_seconds = time.perf_counter() - index_started
            base = job.get("timings") if isinstance(job.get("timings"), dict) else {}
            first = {}
            for key in TIMING_STAGE_KEYS[:3]:
                value = float(base.get(key, 0.0))
                if not math.isfinite(value) or value < 0:
                    raise ValueError(f"job 计时无效：{key}")
                first[key] = value
            started_epoch = float(job.get("started_at_epoch"))
            ready_epoch = float(job.get("ready_for_note_at_epoch"))
            if (
                not (math.isfinite(started_epoch) and math.isfinite(ready_epoch))
                or started_epoch < 0
                or ready_epoch < started_epoch
                or finalize_epoch < ready_epoch
            ):
                raise ValueError("job epoch 顺序无效。")
            note_seconds = finalize_epoch - ready_epoch
            total = time.time() - started_epoch
            if not math.isfinite(total) or total < 0:
                raise ValueError("job 端到端 epoch 无效。")
            stage_values = {
                "cache_lookup": round(first["cache_lookup"], 3),
                "source_acquisition": round(first["source_acquisition"], 3),
                "local_asr": round(first["local_asr"], 3),
                "note_analysis_and_writing": round(note_seconds, 3),
                "index_finalize": round(index_seconds, 3),
                "qa": round(qa_seconds, 3),
            }
            total_rounded = round(total, 3)
            overhead = round(total_rounded - sum(stage_values.values()), 3)
            if overhead < -0.01:
                raise RuntimeError("各阶段耗时之和超过端到端总耗时。")
            if overhead < 0:
                # Millisecond rounding only; move the tiny residue into total.
                total_rounded = round(sum(stage_values.values()), 3)
                overhead = 0.0
            stage_values["overhead"] = overhead
            total_rounded = round(sum(stage_values.values()), 3)
            completed_at = now_iso()
            timing = {
                "schema_version": "1",
                "platform": "douyin",
                "aweme_id": job["aweme_id"],
                "source_key": job["source_key"],
                "capture_dir": job["capture_dir"],
                "knowledge_note": relative(paths["final_note"]),
                "knowledge_index": relative(INDEX_PATH),
                "cache_hit": job.get("extraction", {}).get("status") == "reuse_complete",
                "asr_reused": (
                    job.get("extraction", {}).get("asr_reuse", {}).get("status")
                    == "reused_byte_identical_pcm"
                ),
                "note_reused": bool(job.get("note_reuse")),
                "stages_seconds": stage_values,
                "total_seconds": total_rounded,
                "qa": {"passed": True, "errors": [], "warnings": [TRANSCRIPT_NOTICE]},
                "completed_at": completed_at,
            }
            if not timing_is_valid(
                timing,
                str(job["aweme_id"]),
                relative(paths["final_note"]),
                str(job["capture_dir"]),
            ):
                raise RuntimeError("最终 timing 未通过非负、有限和加总校验。")
            timing_text = json.dumps(timing, ensure_ascii=False, indent=2) + "\n"
            item["timing_sha256"] = hashlib.sha256(
                timing_text.encode("utf-8")
            ).hexdigest()
            final_registry["items"][job["source_key"]] = item
            index_content = build_index_content(final_registry)
            completed_job = copy.deepcopy(job)
            completed_job["completed_at"] = completed_at
            final_content = content.rstrip() + "\n"
            writes_text = {
                paths["final_note"]: final_content,
                INDEX_PATH: index_content,
                REGISTRY_PATH: registry_text(final_registry),
                paths["timing_file"]: timing_text,
                job_path: json.dumps(completed_job, ensure_ascii=False, indent=2) + "\n",
            }
            writes = {path: value.encode("utf-8") for path, value in writes_text.items()}
            journal_path = make_journal(job_path, writes)
            try:
                assert_journal_originals(journal_path)
                for path, value in writes.items():
                    atomic_write_bytes(path, value)
                for path, value in writes.items():
                    if not path.is_file() or file_sha256(path) != hashlib.sha256(value).hexdigest():
                        raise RuntimeError(f"提交后哈希校验失败：{path}")
                # Validate the committed public view, not only byte hashes.
                committed = existing_item(str(job["aweme_id"]), load_registry())
                if committed is None:
                    raise RuntimeError("提交后的笔记/注册表/索引/timing QA 失败。")
                journal_path.unlink()
            except Exception:
                rollback_from_journal(journal_path)
                raise
            emit(
                {
                    "ok": True,
                    "action": "knowledge_base_complete",
                    "aweme_id": job["aweme_id"],
                    "source_key": job["source_key"],
                    "knowledge_note": str(paths["final_note"]),
                    "knowledge_index": str(INDEX_PATH),
                    "timing_file": str(paths["timing_file"]),
                    "timings": timing,
                    "note_reused": bool(job.get("note_reuse")),
                    "recovery_action": recoveries.get(source_key(lock_key)),
                    "finalize_runtime_seconds": round(time.perf_counter() - finalize_started, 3),
                }
            )
            return 0


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    try:
        if args.finalize:
            return finalize(args)
        return start(args)
    except ExtractionFailure as exc:
        emit(
            {
                "ok": False,
                "status": exc.status,
                "error": f"{type(exc).__name__}: {exc}",
            }
        )
        return 1
    except ValueError as exc:
        status = (
            "unsupported_content"
            if "只接受单个抖音视频" in str(exc)
            else "invalid_input"
        )
        emit({"ok": False, "status": status, "error": f"ValueError: {exc}"})
        return 1
    except subprocess.TimeoutExpired as exc:
        emit(
            {
                "ok": False,
                "status": "network_error",
                "error": f"TimeoutExpired: {exc}",
            }
        )
        return 1
    except Exception as exc:
        emit(
            {
                "ok": False,
                "status": "integrity_error",
                "error": f"{type(exc).__name__}: {exc}",
            }
        )
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
