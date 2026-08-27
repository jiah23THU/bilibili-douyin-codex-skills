from __future__ import annotations

import argparse
import importlib.util
import io
import json
import re
import tempfile
import time
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from types import SimpleNamespace
from unittest import mock


SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "knowledge_ingest.py"
SPEC = importlib.util.spec_from_file_location("douyin_knowledge_ingest", SCRIPT)
assert SPEC and SPEC.loader
ki = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(ki)

EXTRACT_TEST = Path(__file__).resolve().parent / "test_extract_cache.py"
EXTRACT_TEST_SPEC = importlib.util.spec_from_file_location(
    "douyin_extract_fixture", EXTRACT_TEST
)
assert EXTRACT_TEST_SPEC and EXTRACT_TEST_SPEC.loader
extract_fixture = importlib.util.module_from_spec(EXTRACT_TEST_SPEC)
EXTRACT_TEST_SPEC.loader.exec_module(extract_fixture)


class KnowledgeIngestTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary.name).resolve()
        ki.PROJECT_ROOT = self.root
        ki.INDEX_PATH = self.root / "知识库索引.md"
        ki.REGISTRY_PATH = self.root / "douyin-knowledge-registry.json"
        ki.WORK_ROOT = self.root / "work" / "douyin"
        ki.SHARED_FINALIZE_LOCK = self.root / "work" / "bilibili" / ".knowledge-finalize.lock"
        self.bili_block = (
            "<!-- BILIBILI-AUTO-INDEX:START -->\n"
            "| 笔记 | BV |\n| --- | --- |\n"
            "| [旧笔记](old.md) | `BV1DAwpziErB` |\n"
            "<!-- BILIBILI-AUTO-INDEX:END -->"
        )
        ki.INDEX_PATH.write_text("# 索引\n\n" + self.bili_block + "\n", encoding="utf-8")

    def tearDown(self) -> None:
        self.temporary.cleanup()

    @staticmethod
    def args(**overrides):
        values = {
            "source": None,
            "fresh": False,
            "rewrite_note": False,
            "rerun_asr": False,
            "quality": False,
            "note_title": None,
            "finalize": None,
            "topic": None,
            "category": None,
            "status": None,
        }
        values.update(overrides)
        return argparse.Namespace(**values)

    def make_capture(
        self,
        aweme_id: str,
        *,
        title: str = "怎样高效学习",
        capture_name: str = "20260718-120000",
    ) -> dict:
        capture = self.root / "raw" / "douyin" / aweme_id / capture_name
        capture.parent.mkdir(parents=True, exist_ok=True)
        extract_fixture.make_capture(capture, aweme_id)
        names = {
            "manifest": "manifest.md",
            "metadata": "metadata.json",
            "source_file": "transcript.txt",
            "srt_file": "transcript.srt",
            "transcript_json": "transcript.json",
            "asr_artifacts": "asr-artifacts.json",
            "douyin_artifacts": "douyin-artifacts.json",
        }
        return {
            "ok": True,
            "status": "capture_complete",
            "platform": "douyin",
            "aweme_id": aweme_id,
            "source_key": f"douyin:{aweme_id}",
            "canonical_url": f"https://www.douyin.com/video/{aweme_id}",
            "capture_dir": capture.relative_to(self.root).as_posix(),
            "content_status": "asr_complete",
            "artifacts": {
                key: (capture / filename).relative_to(self.root).as_posix()
                for key, filename in names.items()
            },
            "timings": {
                "schema_version": "1",
                "stages_seconds": {
                    "resolve": 0.0,
                    "cache_lookup": 0.0,
                    "metadata": 0.0,
                    "video_download": 0.0,
                    "media_validate_audio_extract": 0.0,
                    "local_asr": 0.0,
                    "packaging": 0.0,
                },
                "total_seconds": 0.0,
            },
        }

    def complete_draft(self, job_path: Path) -> dict:
        job = json.loads(job_path.read_text(encoding="utf-8"))
        draft = self.root / job["draft_path"]
        content = draft.read_text(encoding="utf-8")
        content = re.sub(
            r"<!--\s*TODO.*?-->",
            "已根据文稿整理：核心方法是先确定目标，再拆分步骤，并在执行后复盘。",
            content,
            flags=re.DOTALL,
        )
        draft.write_text(content, encoding="utf-8")
        return job

    def transaction_fixture(
        self, aweme_id: str
    ) -> tuple[Path, dict[str, Path], dict[Path, bytes], bytes, bytes]:
        work = self.root / "work" / "douyin" / aweme_id
        work.mkdir(parents=True)
        job_path = work / "knowledge-job.json"
        job = {
            "schema_version": "1",
            "platform": "douyin",
            "aweme_id": aweme_id,
            "source_key": f"douyin:{aweme_id}",
            "final_note": f"抖音-事务-{aweme_id}.md",
            "timing_file": f"work/douyin/{aweme_id}/knowledge-ingest-timing.json",
        }
        ki.atomic_write_json(job_path, job)
        original_job = job_path.read_bytes()
        original_index = ki.INDEX_PATH.read_bytes()
        paths = ki.transaction_paths(job_path, job)
        completed_job = {**job, "completed_at": "2026-07-18T12:00:00+08:00"}
        writes = {
            paths["note"]: b"# committed note\n",
            paths["index"]: (
                "# index\n\n" + self.bili_block + "\n\nfully committed\n"
            ).encode("utf-8"),
            paths["registry"]: b'{"schema_version":"1","platform":"douyin","items":{}}\n',
            paths["timing"]: b'{"schema_version":"1"}\n',
            paths["job"]: (json.dumps(completed_job) + "\n").encode("utf-8"),
        }
        return job_path, paths, writes, original_job, original_index

    def test_end_to_end_is_idempotent_and_preserves_bilibili_block(self) -> None:
        aweme_id = "7604129988555574538"
        extraction = self.make_capture(aweme_id)
        original_runner = ki.run_extractor
        ki.run_extractor = lambda *_args, **_kwargs: extraction
        try:
            with redirect_stdout(io.StringIO()):
                self.assertEqual(
                    ki.start(self.args(source=f"https://www.douyin.com/video/{aweme_id}")),
                    0,
                )
            job_path = self.root / "work" / "douyin" / aweme_id / "knowledge-job.json"
            self.complete_draft(job_path)
            with redirect_stdout(io.StringIO()):
                self.assertEqual(ki.finalize(self.args(finalize=job_path)), 0)

            index_first = ki.INDEX_PATH.read_text(encoding="utf-8")
            self.assertIn(self.bili_block, index_first)
            self.assertEqual(index_first.count(f"`douyin:{aweme_id}`"), 1)
            self.assertEqual(index_first.count(ki.INDEX_START), 1)
            registry = json.loads(ki.REGISTRY_PATH.read_text(encoding="utf-8"))
            self.assertEqual(list(registry["items"]), [f"douyin:{aweme_id}"])

            before = time.perf_counter()
            output = io.StringIO()
            with redirect_stdout(output):
                self.assertEqual(
                    ki.start(self.args(source=f"https://www.douyin.com/video/{aweme_id}")),
                    0,
                )
            self.assertLess(time.perf_counter() - before, 0.25)
            self.assertEqual(json.loads(output.getvalue())["action"], "reuse_complete")
            self.assertEqual(ki.INDEX_PATH.read_text(encoding="utf-8"), index_first)

            output = io.StringIO()
            with redirect_stdout(output):
                self.assertEqual(ki.finalize(self.args(finalize=job_path)), 0)
            self.assertEqual(json.loads(output.getvalue())["action"], "already_complete")
            timing = json.loads(
                (job_path.parent / "knowledge-ingest-timing.json").read_text(encoding="utf-8")
            )
            self.assertEqual(tuple(timing["stages_seconds"]), ki.TIMING_STAGE_KEYS)
            self.assertAlmostEqual(
                sum(timing["stages_seconds"].values()), timing["total_seconds"], places=3
            )
        finally:
            ki.run_extractor = original_runner

    def test_fresh_identical_transcript_auto_refreshes_one_registry_item(self) -> None:
        aweme_id = "7604129988555574550"
        first = self.make_capture(aweme_id, capture_name="20260718-120000")
        second = self.make_capture(aweme_id, capture_name="20260718-130000")
        with mock.patch.object(ki, "run_extractor", return_value=first):
            with redirect_stdout(io.StringIO()):
                self.assertEqual(
                    ki.start(self.args(source=f"https://www.douyin.com/video/{aweme_id}")),
                    0,
                )
        job_path = self.root / "work" / "douyin" / aweme_id / "knowledge-job.json"
        self.complete_draft(job_path)
        with redirect_stdout(io.StringIO()):
            self.assertEqual(ki.finalize(self.args(finalize=job_path)), 0)
        first_registry = json.loads(ki.REGISTRY_PATH.read_text(encoding="utf-8"))
        original_note = first_registry["items"][f"douyin:{aweme_id}"]["note"]

        output = io.StringIO()
        with mock.patch.object(ki, "run_extractor", return_value=second):
            with redirect_stdout(output):
                self.assertEqual(
                    ki.start(
                        self.args(
                            source=f"https://www.douyin.com/video/{aweme_id}",
                            fresh=True,
                        )
                    ),
                    0,
                )
        payload = json.loads(output.getvalue())
        self.assertEqual(payload["action"], "knowledge_base_complete")
        self.assertTrue(payload["note_reused"])
        registry = json.loads(ki.REGISTRY_PATH.read_text(encoding="utf-8"))
        self.assertEqual(list(registry["items"]), [f"douyin:{aweme_id}"])
        item = registry["items"][f"douyin:{aweme_id}"]
        self.assertEqual(item["capture_dir"], second["capture_dir"])
        self.assertEqual(item["note"], original_note)
        self.assertEqual(
            ki.INDEX_PATH.read_text(encoding="utf-8").count(f"`douyin:{aweme_id}`"),
            1,
        )
        self.assertTrue((self.root / first["capture_dir"]).is_dir())
        self.assertTrue((self.root / second["capture_dir"]).is_dir())

        hot = io.StringIO()
        with redirect_stdout(hot):
            self.assertEqual(
                ki.start(self.args(source=f"https://www.douyin.com/video/{aweme_id}")),
                0,
            )
        hot_payload = json.loads(hot.getvalue())
        self.assertEqual(hot_payload["action"], "reuse_complete")
        self.assertEqual(Path(hot_payload["capture_dir"]), self.root / second["capture_dir"])

    def test_fresh_can_migrate_one_known_asr_reuse_provenance_failure(self) -> None:
        aweme_id = "7604129988555574552"
        first = self.make_capture(aweme_id, capture_name="20260718-120000")
        second = self.make_capture(aweme_id, capture_name="20260718-130000")
        with mock.patch.object(ki, "run_extractor", return_value=first):
            with redirect_stdout(io.StringIO()):
                self.assertEqual(
                    ki.start(self.args(source=f"https://www.douyin.com/video/{aweme_id}")),
                    0,
                )
        job_path = self.root / "work" / "douyin" / aweme_id / "knowledge-job.json"
        self.complete_draft(job_path)
        with redirect_stdout(io.StringIO()):
            self.assertEqual(ki.finalize(self.args(finalize=job_path)), 0)

        original_validator = ki.strict_capture_valid

        def migration_validator(capture_dir: Path, requested_id: str):
            if Path(capture_dir) == self.root / first["capture_dir"]:
                return False, "invalid_asr_reuse_source"
            return original_validator(capture_dir, requested_id)

        output = io.StringIO()
        with (
            mock.patch.object(ki, "strict_capture_valid", side_effect=migration_validator),
            mock.patch.object(ki, "run_extractor", return_value=second),
            redirect_stdout(output),
        ):
            self.assertEqual(
                ki.start(
                    self.args(
                        source=f"https://www.douyin.com/video/{aweme_id}",
                        fresh=True,
                    )
                ),
                0,
            )
        payload = json.loads(output.getvalue())
        self.assertEqual(payload["action"], "knowledge_base_complete")
        self.assertTrue(payload["note_reused"])
        registry = json.loads(ki.REGISTRY_PATH.read_text(encoding="utf-8"))
        self.assertEqual(
            registry["items"][f"douyin:{aweme_id}"]["capture_dir"],
            second["capture_dir"],
        )

        hot = io.StringIO()
        with redirect_stdout(hot):
            self.assertEqual(
                ki.start(self.args(source=f"https://www.douyin.com/video/{aweme_id}")),
                0,
            )
        self.assertEqual(json.loads(hot.getvalue())["action"], "reuse_complete")

    def test_unfinished_fresh_rewrite_job_wins_over_old_registry_cache(self) -> None:
        aweme_id = "7604129988555574551"
        first = self.make_capture(aweme_id, capture_name="20260718-120000")
        second = self.make_capture(aweme_id, capture_name="20260718-130000")
        with mock.patch.object(ki, "run_extractor", return_value=first):
            with redirect_stdout(io.StringIO()):
                self.assertEqual(
                    ki.start(self.args(source=f"https://www.douyin.com/video/{aweme_id}")),
                    0,
                )
        job_path = self.root / "work" / "douyin" / aweme_id / "knowledge-job.json"
        self.complete_draft(job_path)
        with redirect_stdout(io.StringIO()):
            self.assertEqual(ki.finalize(self.args(finalize=job_path)), 0)

        with mock.patch.object(ki, "run_extractor", return_value=second):
            with redirect_stdout(io.StringIO()):
                self.assertEqual(
                    ki.start(
                        self.args(
                            source=f"https://www.douyin.com/video/{aweme_id}",
                            fresh=True,
                            rewrite_note=True,
                        )
                    ),
                    0,
                )
        output = io.StringIO()
        with redirect_stdout(output):
            self.assertEqual(
                ki.start(self.args(source=f"https://www.douyin.com/video/{aweme_id}")),
                0,
            )
        payload = json.loads(output.getvalue())
        self.assertEqual(payload["action"], "complete_note_then_finalize")
        self.assertTrue(payload["resumed"])
        self.assertEqual(Path(payload["capture_dir"]), self.root / second["capture_dir"])

    def test_source_hash_tampering_is_rejected(self) -> None:
        aweme_id = "7604129988555574539"
        extraction = self.make_capture(aweme_id)
        original_runner = ki.run_extractor
        ki.run_extractor = lambda *_args, **_kwargs: extraction
        try:
            with redirect_stdout(io.StringIO()):
                self.assertEqual(ki.start(self.args(source="3.21 复制打开抖音 https://v.douyin.com/mock/")), 0)
            job_path = self.root / "work" / "douyin" / aweme_id / "knowledge-job.json"
            job = self.complete_draft(job_path)
            (self.root / job["artifacts"]["source_file"]).write_text("已被篡改", encoding="utf-8")
            output = io.StringIO()
            with redirect_stdout(output):
                self.assertEqual(ki.finalize(self.args(finalize=job_path)), 2)
            self.assertIn("不可变来源哈希不一致", output.getvalue())
            self.assertFalse((self.root / job["final_note"]).exists())
        finally:
            ki.run_extractor = original_runner

    def test_path_confinement_and_finance_disclaimer_are_strict(self) -> None:
        aweme_id = "7604129988555574540"
        extraction = self.make_capture(aweme_id)
        aweme_id, capture, paths, metadata = ki.validate_extraction(extraction, "https://v.douyin.com/mock")
        hashes = {name: ki.file_sha256(path) for name, path in paths.items()}
        note = ki.note_skeleton("普通主题知识点整理", aweme_id, extraction["canonical_url"], metadata, paths, hashes, False)
        note = re.sub(r"<!--\s*TODO.*?-->", "已完成的正文。", note, flags=re.DOTALL)
        job = {
            "aweme_id": aweme_id,
            "source_key": f"douyin:{aweme_id}",
            "artifacts": {name: ki.relative(path) for name, path in paths.items()},
            "source_hashes": hashes,
        }
        self.assertTrue(any("免责声明" in error for error in ki.validate_note(note, job, finance_required=True)))

        work = self.root / "work" / "douyin" / aweme_id
        work.mkdir(parents=True)
        job.update(
            {
                "draft_path": ki.relative(work / "knowledge-note.draft.md"),
                "final_note": "safe.md",
                "timing_file": ki.relative(work / "knowledge-ingest-timing.json"),
                "capture_dir": ki.relative(capture),
            }
        )
        outside = self.root / "raw" / "douyin" / aweme_id / "outside.txt"
        outside.write_text("outside", encoding="utf-8")
        job["artifacts"]["source_file"] = ki.relative(outside)
        _, errors = ki.validate_job_paths(job, work / "knowledge-job.json")
        self.assertTrue(any("越出 capture_dir" in error for error in errors))

    def test_incomplete_douyin_transaction_rolls_back_without_touching_bili_data(self) -> None:
        aweme_id = "7604129988555574541"
        job_path, paths, writes, original_job, original_index = self.transaction_fixture(
            aweme_id
        )
        journal = ki.make_journal(job_path, writes)
        ki.atomic_write_bytes(paths["job"], writes[paths["job"]])
        ki.atomic_write_bytes(paths["index"], writes[paths["index"]])
        action = ki.recover_journal(journal)
        self.assertEqual(action, "rolled_back_incomplete_transaction")
        self.assertEqual(job_path.read_bytes(), original_job)
        self.assertEqual(ki.INDEX_PATH.read_bytes(), original_index)
        self.assertIn(self.bili_block, ki.INDEX_PATH.read_text(encoding="utf-8"))

    def test_extractor_flags_match_the_fixed_extract_cli(self) -> None:
        payload = {"ok": True}
        completed = SimpleNamespace(
            returncode=0,
            stdout=json.dumps(payload),
            stderr="",
        )
        with mock.patch.object(ki.subprocess, "run", return_value=completed) as runner:
            self.assertEqual(
                ki.run_extractor(
                    "https://v.douyin.com/mock",
                    fresh=True,
                    quality=True,
                    rerun_asr=True,
                ),
                payload,
            )
        command = runner.call_args.args[0]
        self.assertIn("--force", command)
        self.assertNotIn("--fresh", command)
        self.assertIn("--rerun-asr", command)
        self.assertEqual(command[command.index("--profile") : command.index("--profile") + 2], ["--profile", "quality"])

    def test_modal_id_uses_knowledge_cache_key_before_extraction(self) -> None:
        self.assertEqual(
            ki.parse_known_aweme(
                "https://www.douyin.com/?modal_id=7604129988555574538&foo=bar"
            ),
            "7604129988555574538",
        )

    def test_structured_extractor_failure_status_is_preserved(self) -> None:
        completed = SimpleNamespace(
            returncode=1,
            stdout=json.dumps(
                {"ok": False, "status": "auth_required", "error": "login needed"}
            ),
            stderr="",
        )
        with mock.patch.object(ki.subprocess, "run", return_value=completed):
            with self.assertRaises(ki.ExtractionFailure) as caught:
                ki.run_extractor("https://v.douyin.com/mock", fresh=False, quality=False)
        self.assertEqual(caught.exception.status, "auth_required")

    def test_fully_written_crash_transaction_is_accepted_on_next_run(self) -> None:
        aweme_id = "7604129988555574542"
        job_path, paths, writes, _, _ = self.transaction_fixture(aweme_id)
        journal = ki.make_journal(job_path, writes)
        for path, value in writes.items():
            ki.atomic_write_bytes(path, value)
        self.assertEqual(ki.recover_journal(journal), "accepted_committed_transaction")
        self.assertFalse(journal.exists())
        self.assertEqual(job_path.read_bytes(), writes[paths["job"]])
        self.assertIn(self.bili_block, ki.INDEX_PATH.read_text(encoding="utf-8"))

    def test_forged_journal_target_is_rejected_without_touching_agents(self) -> None:
        aweme_id = "7604129988555574543"
        job_path, _, writes, _, _ = self.transaction_fixture(aweme_id)
        journal = ki.make_journal(job_path, writes)
        payload = json.loads(journal.read_text(encoding="utf-8"))
        payload["targets"]["note"]["path"] = "AGENTS.md"
        ki.atomic_write_json(journal, payload)
        agents = self.root / "AGENTS.md"
        agents.write_text("sentinel\n", encoding="utf-8")
        with self.assertRaises(RuntimeError):
            ki.recover_journal(journal)
        self.assertEqual(agents.read_text(encoding="utf-8"), "sentinel\n")

    def test_bilibili_entry_recovers_orphan_douyin_transaction(self) -> None:
        aweme_id = "7604129988555574547"
        job_path, paths, writes, original_job, original_index = self.transaction_fixture(
            aweme_id
        )
        ki.make_journal(job_path, writes)
        ki.atomic_write_bytes(paths["job"], writes[paths["job"]])
        ki.atomic_write_bytes(paths["index"], writes[paths["index"]])
        bili_script = (
            SCRIPT.parents[2]
            / "bilibili-content-ingest"
            / "scripts"
            / "knowledge_ingest.py"
        )
        spec = importlib.util.spec_from_file_location(
            "bilibili_cross_recovery_test", bili_script
        )
        assert spec and spec.loader
        bili = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(bili)
        bili.PROJECT_ROOT = self.root
        bili.INDEX_PATH = self.root / "知识库索引.md"
        bili.REGISTRY_PATH = self.root / "knowledge-registry.json"
        bili.WORK_ROOT = self.root / "work" / "bilibili"
        actions = bili.recover_all_finalize_transactions()
        self.assertEqual(
            actions[f"douyin:{aweme_id}"], "rolled_back_incomplete_transaction"
        )
        self.assertEqual(job_path.read_bytes(), original_job)
        self.assertEqual(ki.INDEX_PATH.read_bytes(), original_index)

    def test_finalize_rejects_destination_tamper(self) -> None:
        aweme_id = "7604129988555574544"
        extraction = self.make_capture(aweme_id)
        with mock.patch.object(ki, "run_extractor", return_value=extraction):
            with redirect_stdout(io.StringIO()):
                self.assertEqual(
                    ki.start(self.args(source=f"https://www.douyin.com/video/{aweme_id}")),
                    0,
                )
        job_path = self.root / "work" / "douyin" / aweme_id / "knowledge-job.json"
        job = self.complete_draft(job_path)
        job["final_note"] = "AGENTS.md"
        ki.atomic_write_json(job_path, job)
        agents = self.root / "AGENTS.md"
        agents.write_text("sentinel\n", encoding="utf-8")
        with redirect_stdout(io.StringIO()):
            self.assertEqual(ki.finalize(self.args(finalize=job_path)), 2)
        self.assertEqual(agents.read_text(encoding="utf-8"), "sentinel\n")

    def test_media_deletion_invalidates_knowledge_cache(self) -> None:
        aweme_id = "7604129988555574545"
        extraction = self.make_capture(aweme_id)
        with mock.patch.object(ki, "run_extractor", return_value=extraction):
            with redirect_stdout(io.StringIO()):
                self.assertEqual(
                    ki.start(self.args(source=f"https://www.douyin.com/video/{aweme_id}")),
                    0,
                )
        job_path = self.root / "work" / "douyin" / aweme_id / "knowledge-job.json"
        job = self.complete_draft(job_path)
        with redirect_stdout(io.StringIO()):
            self.assertEqual(ki.finalize(self.args(finalize=job_path)), 0)
        registry = ki.load_registry()
        capture = self.root / job["capture_dir"]
        (capture / "media" / "video.mp4").unlink()
        self.assertIsNone(ki.existing_item(aweme_id, registry))

    def test_manual_index_strings_and_timing_rewrite_do_not_hit_cache(self) -> None:
        aweme_id = "7604129988555574546"
        extraction = self.make_capture(aweme_id)
        with mock.patch.object(ki, "run_extractor", return_value=extraction):
            with redirect_stdout(io.StringIO()):
                self.assertEqual(
                    ki.start(self.args(source=f"https://www.douyin.com/video/{aweme_id}")),
                    0,
                )
        job_path = self.root / "work" / "douyin" / aweme_id / "knowledge-job.json"
        job = self.complete_draft(job_path)
        with redirect_stdout(io.StringIO()):
            self.assertEqual(ki.finalize(self.args(finalize=job_path)), 0)
        registry = ki.load_registry()
        item = registry["items"][f"douyin:{aweme_id}"]
        ki.INDEX_PATH.write_text(
            f"# hand text\n`douyin:{aweme_id}` {item['note']}\n" + self.bili_block,
            encoding="utf-8",
        )
        self.assertIsNone(ki.existing_item(aweme_id, registry))
        ki.INDEX_PATH.write_text(ki.build_index_content(registry), encoding="utf-8")
        timing_path = self.root / item["timing_file"]
        timing = json.loads(timing_path.read_text(encoding="utf-8"))
        timing["qa"] = {"passed": False, "errors": [], "warnings": []}
        ki.atomic_write_json(timing_path, timing)
        self.assertIsNone(ki.existing_item(aweme_id, registry))


if __name__ == "__main__":
    unittest.main()
