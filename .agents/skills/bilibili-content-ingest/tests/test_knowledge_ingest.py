#!/usr/bin/env python3
"""Isolated smoke test for idempotent knowledge-note finalization."""

from __future__ import annotations

import argparse
import base64
import contextlib
import copy
import hashlib
import io
import json
import os
import re
import subprocess
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts import knowledge_ingest as workflow  # noqa: E402


def main() -> int:
    with tempfile.TemporaryDirectory(prefix="bilibili-kb-test-") as temporary:
        root = Path(temporary)
        workflow.PROJECT_ROOT = root
        workflow.INDEX_PATH = root / "知识库索引.md"
        workflow.REGISTRY_PATH = root / "knowledge-registry.json"
        workflow.WORK_ROOT = root / "work" / "bilibili"

        lock_path = workflow.WORK_ROOT / ".hard-exit-test.lock"
        ready_path = root / "hard-exit-ready.txt"
        child_code = (
            "import os,sys\n"
            f"sys.path.insert(0, {str(Path(__file__).resolve().parents[1] / 'scripts')!r})\n"
            "import knowledge_ingest as workflow\n"
            "from pathlib import Path\n"
            "with workflow.exclusive_lock(Path(sys.argv[1]), 'hard-exit', timeout_seconds=1):\n"
            "    Path(sys.argv[2]).write_text('ready', encoding='utf-8')\n"
            "    os._exit(0)\n"
        )
        child = subprocess.run(
            [sys.executable, "-c", child_code, str(lock_path), str(ready_path)],
            check=False,
            timeout=10,
        )
        if child.returncode != 0 or not ready_path.is_file():
            raise AssertionError("真实 os._exit 锁测试子进程失败")
        with workflow.exclusive_lock(lock_path, "hard-exit-recovery", timeout_seconds=1):
            pass

        holder_ready = root / "holder-ready.txt"
        holder_code = (
            "import sys,time\n"
            f"sys.path.insert(0, {str(Path(__file__).resolve().parents[1] / 'scripts')!r})\n"
            "import knowledge_ingest as workflow\n"
            "from pathlib import Path\n"
            "with workflow.exclusive_lock(Path(sys.argv[1]), 'holder', timeout_seconds=1):\n"
            "    Path(sys.argv[2]).write_text('ready', encoding='utf-8')\n"
            "    time.sleep(1.0)\n"
        )
        holder = subprocess.Popen(
            [sys.executable, "-c", holder_code, str(lock_path), str(holder_ready)]
        )
        deadline = time.monotonic() + 3.0
        while not holder_ready.is_file() and time.monotonic() < deadline:
            time.sleep(0.02)
        if not holder_ready.is_file():
            holder.kill()
            raise AssertionError("锁互斥测试 holder 未就绪")
        try:
            with workflow.exclusive_lock(
                lock_path, "live-contention", timeout_seconds=0.2
            ):
                pass
        except TimeoutError:
            pass
        else:
            holder.kill()
            raise AssertionError("两个存活进程同时取得同一 OS lock")
        if holder.wait(timeout=5) != 0:
            raise AssertionError("锁互斥测试 holder 失败")

        bvid = "BV1Test12345"
        capture = root / "raw" / "bilibili" / bvid / "20260718-000000"
        capture.mkdir(parents=True)
        for name, value in (
            ("manifest.md", f"# Capture\n\n- BVID: {bvid}\n- Content status: `asr_complete`\n"),
            ("transcript.txt", "[00:00:00] 股票交易方法示例。\n"),
            ("transcript.srt", "1\n00:00:00,000 --> 00:00:05,000\n股票交易方法示例。\n"),
        ):
            (capture / name).write_text(value, encoding="utf-8")
        metadata = {
            "title": "测试股票交易方法",
            "url": f"https://www.bilibili.com/video/{bvid}",
            "owner": {"name": "测试作者"},
        }
        (capture / "metadata.json").write_text(
            json.dumps(metadata, ensure_ascii=False), encoding="utf-8"
        )
        cache_config = workflow.expected_cache_config("fast")
        cache_config_hash = workflow.config_sha256(cache_config)
        transcript = {
            "metadata": {
                "schema_version": "1",
                "engine": "faster-whisper",
                "capture_dir": str(capture.resolve()),
                "source_audio_seconds": 5.0,
                "duration_seconds": 5.0,
                "inference_mode": "sequential",
                "beam_size": 1,
                "batch_size": 0,
                "profile": "fast",
                "cache_eligible": True,
                "pipeline_version": workflow.ASR_PIPELINE_VERSION,
                "cache_config": cache_config,
                "cache_config_sha256": cache_config_hash,
            },
            "segments": [
                {"id": 0, "start": 0.0, "end": 5.0, "text": "股票交易方法示例。"}
            ],
        }
        (capture / "transcript.json").write_text(
            json.dumps(transcript, ensure_ascii=False), encoding="utf-8"
        )
        artifact_names = (
            "transcript.txt",
            "transcript.srt",
            "transcript.json",
            "metadata.json",
            "manifest.md",
        )
        marker = {
            "schema_version": "1",
            "content_status": "asr_complete",
            "profile": "fast",
            "cache_eligible": True,
            "pipeline_version": workflow.ASR_PIPELINE_VERSION,
            "cache_config": cache_config,
            "cache_config_sha256": cache_config_hash,
            "files": {
                name: {
                    "size": (capture / name).stat().st_size,
                    "sha256": workflow.file_sha256(capture / name),
                }
                for name in artifact_names
            },
        }
        (capture / "asr-artifacts.json").write_text(
            json.dumps(marker, ensure_ascii=False), encoding="utf-8"
        )

        workflow.INDEX_PATH.write_text(
            "# 个人知识库索引\n\n"
            + workflow.INDEX_START
            + "\n| 笔记 | BV | 主题 | 分类 | 来源类型 | 整理日期 | 状态 |\n"
            + "| --- | --- | --- | --- | --- | --- | --- |\n"
            + workflow.INDEX_END
            + "\n",
            encoding="utf-8",
        )
        workflow.REGISTRY_PATH.write_text(
            json.dumps({"schema_version": "1", "items": {}}, ensure_ascii=False),
            encoding="utf-8",
        )

        extraction_calls = 0
        returned_bvid = bvid

        def fake_run_json(_command: list[str], timeout: int) -> dict[str, object]:
            nonlocal extraction_calls, returned_bvid
            extraction_calls += 1
            return {
                "ok": True,
                "bvid": returned_bvid,
                "title": metadata["title"],
                "capture_dir": str(capture),
                "content_status": "asr_complete",
                "cache_hit": False,
                "profile": "fast",
                "timings": {
                    "cache_lookup": 0.0,
                    "source_acquisition_audio_and_io": 0.1,
                    "local_asr": 0.2,
                },
            }

        workflow.run_json = fake_run_json
        start_args = argparse.Namespace(
            url=f"https://www.bilibili.com/video/{bvid}",
            fresh=False,
            quality=False,
            include_comments=False,
            note_title="测试股票交易方法",
            topic=None,
            category=None,
            status=None,
        )
        with contextlib.redirect_stdout(io.StringIO()):
            start_result = workflow.start(start_args)
        if start_result != 0:
            raise AssertionError("start 失败")
        resumed_output = io.StringIO()
        with contextlib.redirect_stdout(resumed_output):
            resumed_result = workflow.start(start_args)
        resumed_payload = json.loads(resumed_output.getvalue())
        if (
            resumed_result != 0
            or resumed_payload.get("resumed") is not True
            or extraction_calls != 1
        ):
            raise AssertionError("同 BV 未完成 job 没有无覆盖续用")

        source_path = capture / "transcript.txt"
        source_bytes = source_path.read_bytes()
        source_path.write_text("tampered\n", encoding="utf-8")
        try:
            with contextlib.redirect_stdout(io.StringIO()):
                workflow.start(start_args)
        except RuntimeError:
            pass
        else:
            raise AssertionError("来源哈希损坏的未完成 job 仍被续用")
        finally:
            source_path.write_bytes(source_bytes)

        from scripts import ingest_bilibili

        real_extract_bvid = ingest_bilibili.extract_bvid
        ingest_bilibili.extract_bvid = lambda value: (bvid, value)
        short_args = copy.copy(start_args)
        short_args.url = "https://b23.tv/test-short-link"
        try:
            short_output = io.StringIO()
            with contextlib.redirect_stdout(short_output):
                short_result = workflow.start(short_args)
        finally:
            ingest_bilibili.extract_bvid = real_extract_bvid
        if (
            short_result != 0
            or json.loads(short_output.getvalue()).get("resumed") is not True
            or extraction_calls != 1
        ):
            raise AssertionError("短链没有命中同 BV 未完成 job")

        ingest_bilibili.extract_bvid = lambda _value: (_ for _ in ()).throw(
            ValueError("simulated short-link failure")
        )
        try:
            with contextlib.redirect_stdout(io.StringIO()):
                workflow.start(short_args)
        except RuntimeError:
            pass
        else:
            raise AssertionError("短链预解析失败后仍退化到非规范 URL 锁")
        finally:
            ingest_bilibili.extract_bvid = real_extract_bvid

        fresh_args = copy.copy(start_args)
        fresh_args.fresh = True
        fresh_output = io.StringIO()
        with contextlib.redirect_stdout(fresh_output):
            fresh_result = workflow.start(fresh_args)
        fresh_payload = json.loads(fresh_output.getvalue())
        if (
            fresh_result != 0
            or fresh_payload.get("resumed") is True
            or extraction_calls != 2
        ):
            raise AssertionError("--fresh 被未完成 job 续用分支吞掉")
        returned_bvid = "BV1Wrong2345"
        try:
            with contextlib.redirect_stdout(io.StringIO()):
                workflow.start(fresh_args)
        except RuntimeError:
            pass
        else:
            raise AssertionError("加锁 BV 与提取 BV 不一致时仍写入 job")
        finally:
            returned_bvid = bvid

        work_dir = workflow.WORK_ROOT / bvid
        draft = work_dir / "note-draft.md"
        job_path = work_dir / "knowledge-job.json"
        transaction_crash_code = (
            "import os,sys\n"
            f"sys.path.insert(0, {str(Path(__file__).resolve().parents[1] / 'scripts')!r})\n"
            "import knowledge_ingest as workflow\n"
            "from pathlib import Path\n"
            "root=Path(sys.argv[1]); bvid=sys.argv[2]\n"
            "workflow.PROJECT_ROOT=root\n"
            "workflow.INDEX_PATH=root/'知识库索引.md'\n"
            "workflow.REGISTRY_PATH=root/'knowledge-registry.json'\n"
            "workflow.WORK_ROOT=root/'work'/'bilibili'\n"
            "job_path=workflow.WORK_ROOT/bvid/'knowledge-job.json'\n"
            "job=workflow.load_json(job_path)\n"
            "paths=workflow.finalize_transaction_paths(job_path,job)\n"
            "phase={paths['final_note']:'partial hard-exit note\\n', workflow.INDEX_PATH:workflow.INDEX_PATH.read_text(encoding='utf-8'), workflow.REGISTRY_PATH:workflow.REGISTRY_PATH.read_text(encoding='utf-8')}\n"
            "with workflow.job_lock(bvid, timeout_seconds=1):\n"
            "  with workflow.finalize_lock(timeout_seconds=1):\n"
            "    journal,payload,_=workflow.prepare_finalize_journal(job_path,job,phase)\n"
            "    workflow.write_transaction(phase)\n"
            "    workflow.update_finalize_journal(journal,payload,'phase1_committed')\n"
            "    os._exit(0)\n"
        )
        crashed = subprocess.run(
            [sys.executable, "-c", transaction_crash_code, str(root), bvid],
            check=False,
            timeout=10,
        )
        if crashed.returncode != 0 or not (work_dir / "finalize-transaction.json").is_file():
            raise AssertionError("真实 os._exit 没有留下可恢复事务")
        with workflow.job_lock(bvid, timeout_seconds=1):
            with workflow.finalize_lock(timeout_seconds=1):
                hard_actions = workflow.recover_all_finalize_transactions()
        if hard_actions.get(bvid) != "rolled_back":
            raise AssertionError("真实 os._exit 事务未被全局恢复")
        crashed_note = root / "测试股票交易方法知识点整理.md"
        if crashed_note.exists() or (work_dir / "finalize-transaction.json").exists():
            raise AssertionError("真实 os._exit 恢复后残留半提交文件")

        content = draft.read_text(encoding="utf-8")
        content = re.sub(
            r"<!-- TODO[^\n]*-->",
            "已根据文稿完成整理，并区分视频主张、风险和待验证项。",
            content,
        )
        draft.write_text(content, encoding="utf-8")
        job = json.loads(job_path.read_text(encoding="utf-8"))
        job["started_at_epoch"] = time.time() - 1.0
        job["ready_for_note_at_epoch"] = time.time() - 0.5
        job_path.write_text(json.dumps(job, ensure_ascii=False), encoding="utf-8")
        args = argparse.Namespace(
            finalize=job_path,
            topic="测试主题",
            category="交易与技术分析",
            status="已入库；测试",
        )
        original_index = workflow.INDEX_PATH.read_bytes()
        original_registry = workflow.REGISTRY_PATH.read_bytes()
        real_atomic_write = workflow.atomic_write_text
        real_prepare_journal = workflow.prepare_finalize_journal

        def prepare_then_external_edit(
            path: Path, value: dict[str, object], phase: dict[Path, str]
        ) -> tuple[Path, dict[str, object], dict[Path, bytes | None]]:
            prepared = real_prepare_journal(path, value, phase)
            workflow.INDEX_PATH.write_bytes(original_index + b"\nLIVE_EXTERNAL_EDIT\n")
            return prepared

        workflow.prepare_finalize_journal = prepare_then_external_edit
        try:
            with contextlib.redirect_stdout(io.StringIO()):
                workflow.finalize(args)
        except RuntimeError:
            pass
        else:
            raise AssertionError("活事务 CAS 未拒绝外部索引编辑")
        finally:
            workflow.prepare_finalize_journal = real_prepare_journal
        if b"LIVE_EXTERNAL_EDIT" not in workflow.INDEX_PATH.read_bytes():
            raise AssertionError("活事务 CAS 覆盖了外部索引编辑")
        if (work_dir / "finalize-transaction.json").exists():
            raise AssertionError("phase1 前 CAS 拒绝后残留 journal")
        workflow.INDEX_PATH.write_bytes(original_index)

        def fail_on_index(path: Path, value: str) -> None:
            if path.resolve() == workflow.INDEX_PATH.resolve():
                raise OSError("injected index write failure")
            real_atomic_write(path, value)

        workflow.atomic_write_text = fail_on_index
        try:
            with contextlib.redirect_stdout(io.StringIO()):
                workflow.finalize(args)
        except OSError:
            pass
        else:
            raise AssertionError("故障注入没有触发")
        finally:
            workflow.atomic_write_text = real_atomic_write
        if workflow.INDEX_PATH.read_bytes() != original_index:
            raise AssertionError("索引写入失败后未回滚")
        if workflow.REGISTRY_PATH.read_bytes() != original_registry:
            raise AssertionError("注册表写入失败后未回滚")
        if (root / "测试股票交易方法知识点整理.md").exists():
            raise AssertionError("索引写入失败后残留最终笔记")

        original_job = job_path.read_bytes()

        def fail_on_job(path: Path, value: str) -> None:
            if path.resolve() == job_path.resolve():
                raise OSError("injected phase-two job write failure")
            real_atomic_write(path, value)

        workflow.atomic_write_text = fail_on_job
        try:
            with contextlib.redirect_stdout(io.StringIO()):
                workflow.finalize(args)
        except OSError:
            pass
        else:
            raise AssertionError("第二阶段故障注入没有触发")
        finally:
            workflow.atomic_write_text = real_atomic_write
        if workflow.INDEX_PATH.read_bytes() != original_index:
            raise AssertionError("第二阶段失败后索引未回滚")
        if workflow.REGISTRY_PATH.read_bytes() != original_registry:
            raise AssertionError("第二阶段失败后注册表未回滚")
        if job_path.read_bytes() != original_job:
            raise AssertionError("第二阶段失败后 job 未回滚")
        if (work_dir / "knowledge-ingest-timings.json").exists():
            raise AssertionError("第二阶段失败后残留 timing")
        if (root / "测试股票交易方法知识点整理.md").exists():
            raise AssertionError("第二阶段失败后残留最终笔记")

        bad_timing_job = json.loads(job_path.read_text(encoding="utf-8"))
        bad_timing_job["started_at_epoch"] = "not-a-number"
        bad_timing_bytes = json.dumps(bad_timing_job, ensure_ascii=False).encode("utf-8")
        job_path.write_bytes(bad_timing_bytes)
        try:
            with contextlib.redirect_stdout(io.StringIO()):
                workflow.finalize(args)
        except (ValueError, RuntimeError):
            pass
        else:
            raise AssertionError("phase1 后普通异常故障注入没有触发")
        if workflow.INDEX_PATH.read_bytes() != original_index:
            raise AssertionError("phase1 后普通异常未回滚索引")
        if workflow.REGISTRY_PATH.read_bytes() != original_registry:
            raise AssertionError("phase1 后普通异常未回滚注册表")
        if (work_dir / "finalize-transaction.json").exists():
            raise AssertionError("phase1 后普通异常残留 journal")
        if (root / "测试股票交易方法知识点整理.md").exists():
            raise AssertionError("phase1 后普通异常残留最终笔记")
        job_path.write_bytes(original_job)

        agents_path = root / "AGENTS.md"
        agents_path.write_text("DO NOT TOUCH\n", encoding="utf-8")
        legitimate_job = json.loads(job_path.read_text(encoding="utf-8"))
        transaction_paths = workflow.finalize_transaction_paths(job_path, legitimate_job)
        legitimate_phase_one = {
            transaction_paths["final_note"]: "temporary\n",
            workflow.INDEX_PATH: workflow.INDEX_PATH.read_text(encoding="utf-8"),
            workflow.REGISTRY_PATH: workflow.REGISTRY_PATH.read_text(encoding="utf-8"),
        }
        forged_journal_path, forged_payload, _ = workflow.prepare_finalize_journal(
            job_path, legitimate_job, legitimate_phase_one
        )
        forged_job = copy.deepcopy(legitimate_job)
        forged_job["title"] = "AGENTS"
        forged_job["final_note"] = "AGENTS.md"
        forged_job_bytes = json.dumps(forged_job, ensure_ascii=False).encode("utf-8")
        forged_payload["targets"]["job"]["original_base64"] = base64.b64encode(
            forged_job_bytes
        ).decode("ascii")
        forged_payload["targets"]["job"]["original_sha256"] = hashlib.sha256(
            forged_job_bytes
        ).hexdigest()
        forged_payload["targets"]["final_note"]["path"] = "AGENTS.md"
        workflow.atomic_write_json(forged_journal_path, forged_payload)
        try:
            workflow.recover_finalize_transaction(job_path)
        except RuntimeError:
            pass
        else:
            raise AssertionError("伪造 journal/original_job 未被拒绝")
        if agents_path.read_text(encoding="utf-8") != "DO NOT TOUCH\n":
            raise AssertionError("伪造 journal 改写了 AGENTS.md")
        forged_journal_path.unlink(missing_ok=True)

        cas_journal_path, _, _ = workflow.prepare_finalize_journal(
            job_path, legitimate_job, legitimate_phase_one
        )
        external_index = original_index + b"\nEXTERNAL_COMMIT\n"
        workflow.INDEX_PATH.write_bytes(external_index)
        try:
            workflow.recover_finalize_transaction(job_path)
        except RuntimeError:
            pass
        else:
            raise AssertionError("journal CAS 未拒绝事务外索引版本")
        if workflow.INDEX_PATH.read_bytes() != external_index:
            raise AssertionError("journal CAS 覆盖了事务外索引版本")
        workflow.INDEX_PATH.write_bytes(original_index)
        if workflow.recover_finalize_transaction(job_path) != "rolled_back":
            raise AssertionError("恢复合法原始版本时 CAS journal 未回滚")
        if cas_journal_path.exists():
            raise AssertionError("CAS journal 成功回滚后仍残留")

        timing_path = work_dir / "knowledge-ingest-timings.json"
        real_update_journal = workflow.update_finalize_journal

        def interrupt_after_phase_two(
            journal_path: Path,
            payload: dict[str, object],
            state: str,
            expected_files: dict[str, tuple[Path, str]] | None = None,
        ) -> dict[str, object]:
            if state == "phase2_committed":
                raise KeyboardInterrupt("simulated hard interruption after phase two")
            return real_update_journal(journal_path, payload, state, expected_files)

        workflow.update_finalize_journal = interrupt_after_phase_two
        try:
            with contextlib.redirect_stdout(io.StringIO()):
                workflow.finalize(args)
        except KeyboardInterrupt:
            pass
        else:
            raise AssertionError("硬中断故障注入没有触发")
        finally:
            workflow.update_finalize_journal = real_update_journal
        journal_path = work_dir / "finalize-transaction.json"
        if not journal_path.is_file():
            raise AssertionError("硬中断后缺少可恢复事务日志")
        if not (root / "测试股票交易方法知识点整理.md").is_file():
            raise AssertionError("硬中断场景未进入 phase1，测试无效")
        interrupted_job = json.loads(job_path.read_text(encoding="utf-8"))
        if not interrupted_job.get("completed_at") or not timing_path.is_file():
            raise AssertionError("硬中断场景未完成 phase2 文件写入，测试无效")

        other_bvid = "BV1Other2345"
        other_job = workflow.WORK_ROOT / other_bvid / "knowledge-job.json"
        real_finalize_locked = workflow._finalize_locked
        sentinel_index = original_index + b"\nB_COMMIT_SENTINEL\n"
        sentinel_registry = original_registry + b"\n"

        def fake_other_finalize(
            _args: argparse.Namespace, recovery_action: str | None = None
        ) -> int:
            if journal_path.exists():
                raise AssertionError("B finalize 越过了 A 的 orphan journal")
            if workflow.INDEX_PATH.read_bytes() != original_index:
                raise AssertionError("B finalize 前没有恢复 A 的索引")
            workflow.INDEX_PATH.write_bytes(sentinel_index)
            workflow.REGISTRY_PATH.write_bytes(sentinel_registry)
            return 0

        workflow._finalize_locked = fake_other_finalize
        try:
            with contextlib.redirect_stdout(io.StringIO()):
                other_result = workflow.finalize(
                    argparse.Namespace(finalize=other_job)
                )
        finally:
            workflow._finalize_locked = real_finalize_locked
        if other_result != 0 or journal_path.exists():
            raise AssertionError("跨 BV finalize 没有先恢复 orphan journal")
        with workflow.finalize_lock():
            if workflow.recover_all_finalize_transactions():
                raise AssertionError("已恢复 journal 被重复处理")
        if workflow.INDEX_PATH.read_bytes() != sentinel_index:
            raise AssertionError("A 的后续恢复抹掉了 B 的索引提交")
        workflow.INDEX_PATH.write_bytes(original_index)
        workflow.REGISTRY_PATH.write_bytes(original_registry)

        restored_job = json.loads(job_path.read_text(encoding="utf-8"))
        if restored_job.get("completed_at") or timing_path.exists():
            raise AssertionError("phase1 journal 没有恢复原始 job/timing")
        if (root / "测试股票交易方法知识点整理.md").exists():
            raise AssertionError("phase1 journal 没有移除半提交笔记")

        def interrupt_after_committed_journal(
            journal_path_value: Path,
            payload: dict[str, object],
            state: str,
            expected_files: dict[str, tuple[Path, str]] | None = None,
        ) -> dict[str, object]:
            updated = real_update_journal(
                journal_path_value, payload, state, expected_files
            )
            if state == "phase2_committed":
                raise KeyboardInterrupt("simulated interruption after committed journal")
            return updated

        workflow.update_finalize_journal = interrupt_after_committed_journal
        try:
            with contextlib.redirect_stdout(io.StringIO()):
                workflow.finalize(args)
        except KeyboardInterrupt:
            pass
        else:
            raise AssertionError("committed journal 硬中断没有触发")
        finally:
            workflow.update_finalize_journal = real_update_journal
        committed_journal = json.loads(journal_path.read_text(encoding="utf-8"))
        if committed_journal.get("state") != "phase2_committed":
            raise AssertionError("未留下可确认的 phase2_committed journal")

        with contextlib.redirect_stdout(io.StringIO()):
            first_finalize = workflow.finalize(args)
        if first_finalize != 0:
            raise AssertionError("committed journal 的自动确认失败")
        if journal_path.exists():
            raise AssertionError("成功恢复后仍残留事务日志")
        with contextlib.redirect_stdout(io.StringIO()):
            second_finalize = workflow.finalize(args)
        if second_finalize != 0:
            raise AssertionError("第二次 finalize 失败")

        index = workflow.INDEX_PATH.read_text(encoding="utf-8")
        if index.count(f"`{bvid}`") != 1:
            raise AssertionError("同一 BV 未保持唯一索引行")
        timing = json.loads(timing_path.read_text(encoding="utf-8"))
        stage_sum = round(sum(timing["stages_seconds"].values()), 3)
        if abs(stage_sum - timing["total_seconds"]) > 0.01:
            raise AssertionError("原子阶段与总耗时不一致")
        if not (root / "测试股票交易方法知识点整理.md").is_file():
            raise AssertionError("最终笔记未生成")
        negative_timing = copy.deepcopy(timing)
        negative_timing["stages_seconds"]["qa"] = -0.1
        if workflow.valid_timing_payload(
            negative_timing, bvid, str(job["capture_dir"]), str(job["final_note"])
        ):
            raise AssertionError("负数阶段计时通过最终 timing 校验")
        nan_timing = copy.deepcopy(timing)
        nan_timing["total_seconds"] = float("nan")
        if workflow.valid_timing_payload(
            nan_timing, bvid, str(job["capture_dir"]), str(job["final_note"])
        ):
            raise AssertionError("NaN 总耗时通过最终 timing 校验")
        before = {
            path: path.read_bytes()
            for path in (
                workflow.INDEX_PATH,
                workflow.REGISTRY_PATH,
                job_path,
                timing_path,
                root / "测试股票交易方法知识点整理.md",
            )
        }
        with contextlib.redirect_stdout(io.StringIO()):
            third_finalize = workflow.finalize(args)
        if third_finalize != 0:
            raise AssertionError("已完成 job 的幂等短路失败")
        after = {path: path.read_bytes() for path in before}
        if before != after:
            raise AssertionError("已完成 job 再次 finalize 仍改写了产物")
        completed_job_bytes = job_path.read_bytes()
        tampered_job = json.loads(completed_job_bytes.decode("utf-8"))
        tampered_job.pop("completed_at", None)
        tampered_job.pop("timing_file", None)
        tampered_job["final_note"] = "../escape.md"
        job_path.write_text(json.dumps(tampered_job, ensure_ascii=False), encoding="utf-8")
        with contextlib.redirect_stdout(io.StringIO()):
            traversal_result = workflow.finalize(args)
        job_path.write_bytes(completed_job_bytes)
        if traversal_result == 0 or (root.parent / "escape.md").exists():
            raise AssertionError("越界 final_note 未被拒绝")
        if "%20" not in workflow.markdown_target("带 空格#标题.md") or "%23" not in workflow.markdown_target("带 空格#标题.md"):
            raise AssertionError("Markdown 特殊路径未编码")

        saved_index = workflow.INDEX_PATH.read_bytes()
        symlink_target = root / "index-symlink-target.md"
        symlink_target.write_bytes(saved_index)
        workflow.INDEX_PATH.unlink()
        try:
            try:
                workflow.INDEX_PATH.symlink_to(symlink_target)
            except OSError:
                pass
            else:
                try:
                    workflow.finalize_transaction_paths(job_path, workflow.load_json(job_path))
                except RuntimeError:
                    pass
                else:
                    raise AssertionError("符号链接 index target 未被事务路径校验拒绝")
        finally:
            workflow.INDEX_PATH.unlink(missing_ok=True)
            workflow.INDEX_PATH.write_bytes(saved_index)

    print("knowledge_ingest smoke test: ok")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
