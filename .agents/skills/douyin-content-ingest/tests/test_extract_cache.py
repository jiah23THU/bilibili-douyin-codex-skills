#!/usr/bin/env python3
"""Offline regression tests for Douyin URL parsing and strict capture reuse."""

from __future__ import annotations

import importlib.util
import asyncio
import inspect
import json
import tempfile
import unittest
import wave
from pathlib import Path
from unittest import mock


SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "extract_douyin.py"
SPEC = importlib.util.spec_from_file_location("extract_douyin_under_test", SCRIPT)
assert SPEC and SPEC.loader
extract = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(extract)


def write_json(path: Path, value: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, ensure_ascii=False), encoding="utf-8")


def make_capture(capture: Path, aweme_id: str) -> None:
    source_key = f"douyin:{aweme_id}"
    capture.mkdir(parents=True)
    (capture / "media").mkdir()
    (capture / "media" / "video.mp4").write_bytes(b"offline-mp4-fixture")
    (capture / "audio").mkdir()
    with wave.open(str(capture / "audio" / "seg_000.wav"), "wb") as handle:
        handle.setnchannels(1)
        handle.setsampwidth(2)
        handle.setframerate(16000)
        handle.writeframes(b"\0\0" * 16000)

    primitive = (
        extract.project_root_from_script()
        / ".agents"
        / "skills"
        / "bilibili-content-ingest"
        / "scripts"
        / "transcribe_audio.py"
    )
    runtime_lock_sha256, model_snapshot = extract.asr_runtime_identity(
        extract.project_root_from_script()
    )
    asr_result = {
        "model": extract.DEFAULT_MODEL,
        "device": "cpu",
        "compute_type": "int8",
        "inference_mode": "sequential",
    }
    fingerprint_input = {
        "fingerprint_schema_version": "1",
        "pipeline_version": extract.PIPELINE_VERSION,
        "audio_sha256": extract.file_sha256(capture / "audio" / "seg_000.wav"),
        "primitive_sha256": extract.file_sha256(primitive),
        "runtime_lock_sha256": runtime_lock_sha256,
        "model": extract.DEFAULT_MODEL,
        "model_snapshot": model_snapshot,
        "profile": "fast",
        "beam_size": 1,
        "batch_size": 1,
        "language": extract.DEFAULT_LANGUAGE,
        "initial_prompt_sha256": extract.hashlib.sha256(
            extract.DEFAULT_PROMPT.encode("utf-8")
        ).hexdigest(),
        "requested_device": "auto",
        "requested_compute_type": None,
        "effective_device": "cpu",
        "effective_compute_type": "int8",
        "effective_inference_mode": "sequential",
    }
    fingerprint = extract.hashlib.sha256(
        extract.canonical_json_bytes(fingerprint_input)
    ).hexdigest()
    base = {"aweme_id": aweme_id, "source_key": source_key}
    write_json(
        capture / "request.json",
        {
            **base,
            "schema_version": "1",
            "profile": "fast",
            "video_quality": "lowest",
            "requested_device": "auto",
            "requested_compute_type": None,
        },
    )
    write_json(capture / "source-response.json", {"aweme_id": aweme_id})
    write_json(
        capture / "metadata.json",
        {
            **base,
            "schema_version": "1",
            "duration_seconds": 1.0,
            "canonical_url": extract.canonical_url(aweme_id),
        },
    )
    (capture / "manifest.md").write_text("# fixture\n", encoding="utf-8")
    segments = [{"id": 0, "start": 0.0, "end": 0.8, "text": "测试"}]
    write_json(
        capture / "transcript.json",
        {
            **base,
            "asr_fingerprint": fingerprint,
            "duration_seconds": 1.0,
            "segments": segments,
        },
    )
    (capture / "transcript.txt").write_text("[00:00:00] 测试\n", encoding="utf-8")
    (capture / "transcript.srt").write_text(
        "1\n00:00:00,000 --> 00:00:00,800\n测试\n", encoding="utf-8"
    )
    write_json(
        capture / "asr-artifacts.json",
        {
            **base,
            "asr_fingerprint": fingerprint,
            "fingerprint_input": fingerprint_input,
            "result": asr_result,
            "duration_gate": {
                "status": "passed",
                "audio_seconds": 1.0,
                "asr_seconds": 1.0,
                "delta_seconds": 0.0,
                "tolerance_seconds": 0.05,
            },
            "fallback_failures": [],
        },
    )
    ledger = extract.file_ledger(capture)
    write_json(
        capture / "douyin-artifacts.json",
        {
            **base,
            "status": "capture_complete",
            "content_status": "asr_complete",
            "pipeline_version": extract.PIPELINE_VERSION,
            "downloader": {
                "commit": extract.PINNED_BACKEND_COMMIT,
                "video_quality": "lowest",
            },
            "asr_fingerprint": fingerprint,
            "files": ledger,
        },
    )


class DouyinExtractCacheTests(unittest.TestCase):
    def test_byte_identical_pcm_reuses_only_a_valid_matching_asr(self) -> None:
        aweme_id = "7604129988555574538"
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            raw_root = root / "raw" / "douyin"
            source = raw_root / aweme_id / "20260718-120000"
            make_capture(source, aweme_id)
            staging = raw_root / aweme_id / "new.partial-fixture"
            (staging / "audio").mkdir(parents=True)
            audio = staging / "audio" / "seg_000.wav"
            audio.write_bytes((source / "audio" / "seg_000.wav").read_bytes())

            reusable = extract.find_reusable_asr_capture(
                raw_root,
                aweme_id,
                audio,
                profile="fast",
                requested_device="auto",
                requested_compute_type=None,
                project_root=extract.project_root_from_script(),
            )
            self.assertEqual(reusable, source)
            values = extract.reuse_asr_outputs(
                source, staging, root
            )
            self.assertEqual(values[-1], extract.project_relative(source, root))
            reused = json.loads(
                (staging / "asr-artifacts.json").read_text(encoding="utf-8")
            )
            self.assertEqual(reused["reuse"]["status"], "reused_byte_identical_pcm")
            self.assertEqual(
                extract.file_sha256(staging / "transcript.txt"),
                extract.file_sha256(source / "transcript.txt"),
            )

            audio.write_bytes(audio.read_bytes() + b"changed")
            self.assertIsNone(
                extract.find_reusable_asr_capture(
                    raw_root,
                    aweme_id,
                    audio,
                    profile="fast",
                    requested_device="auto",
                    requested_compute_type=None,
                    project_root=extract.project_root_from_script(),
                )
            )

    def test_empty_detail_only_requests_login_for_anonymous_session(self) -> None:
        class FakeClient:
            def __init__(self, *_args, **_kwargs):
                pass

            async def __aenter__(self):
                return self

            async def __aexit__(self, *_args):
                return None

        class FakeConfig:
            @staticmethod
            def get(_key):
                return None

            @staticmethod
            def update(**_kwargs):
                return None

        class FakeCookies:
            def __init__(self, values):
                self.values = values

            def get_cookies(self):
                return self.values

        modules = {"DouyinAPIClient": FakeClient}
        with tempfile.TemporaryDirectory() as temporary, mock.patch.object(
            extract, "fast_video_detail", new=mock.AsyncMock(return_value=None)
        ):
            target = Path(temporary) / "video.mp4"
            with mock.patch.object(
                extract,
                "_backend_runtime",
                return_value=(modules, FakeConfig(), FakeCookies({})),
            ):
                with self.assertRaises(extract.AuthRequiredError):
                    asyncio.run(
                        extract._fetch_and_download_async(
                            "7604129988555574538", Path(temporary), target
                        )
                    )
            with mock.patch.object(
                extract,
                "_backend_runtime",
                return_value=(
                    modules,
                    FakeConfig(),
                    FakeCookies({"sessionid": "not-logged"}),
                ),
            ):
                with self.assertRaises(extract.CaptureError) as caught:
                    asyncio.run(
                        extract._fetch_and_download_async(
                            "7604129988555574538", Path(temporary), target
                        )
                    )
                self.assertNotIsInstance(caught.exception, extract.AuthRequiredError)

    def test_pinned_backend_private_contract_is_available_offline(self) -> None:
        backend = extract.project_root_from_script() / "tools" / "douyin-downloader"
        modules = extract._load_backend_modules(backend)
        self.assertIn(
            "max_retries",
            inspect.signature(modules["DouyinAPIClient"]._request_json).parameters,
        )
        for name in (
            "_detect_media_type",
            "_build_no_watermark_url",
            "_download_with_retry",
        ):
            self.assertTrue(callable(getattr(modules["VideoDownloader"], name, None)))

    def test_fast_detail_uses_single_video_aid_and_bounded_retries(self) -> None:
        class FakeClient:
            def __init__(self) -> None:
                self.calls = []

            async def _default_query(self):
                return {"aid": "6383"}

            async def _request_json(self, path, params, **kwargs):
                self.calls.append((path, dict(params), dict(kwargs)))
                return {"aweme_detail": {"aweme_id": "7604129988555574538"}}

        anonymous = FakeClient()
        result = asyncio.run(
            extract.fast_video_detail(
                anonymous, "7604129988555574538", authenticated=False
            )
        )
        self.assertEqual(result["aweme_id"], "7604129988555574538")
        path, params, options = anonymous.calls[0]
        self.assertEqual(path, "/aweme/v1/web/aweme/detail/")
        self.assertEqual(params["aid"], "1128")
        self.assertEqual(options["max_retries"], 1)

        class FallbackClient(FakeClient):
            async def _request_json(self, path, params, **kwargs):
                self.calls.append((path, dict(params), dict(kwargs)))
                if params["aid"] == "1128":
                    return {}
                return {"aweme_detail": {"aweme_id": "7604129988555574538"}}

        authenticated = FallbackClient()
        asyncio.run(
            extract.fast_video_detail(
                authenticated, "7604129988555574538", authenticated=True
            )
        )
        self.assertEqual(
            [call[1]["aid"] for call in authenticated.calls], ["1128", "6383"]
        )
        self.assertTrue(
            all(call[2]["max_retries"] == 1 for call in authenticated.calls)
        )

    def test_share_text_and_modal_url_are_normalized(self) -> None:
        source = (
            "2.31 复制打开抖音，看看作品 "
            "https://www.douyin.com/video/7604129988555574538/?foo=bar ！"
        )
        url = extract.extract_douyin_url(source)
        self.assertEqual(
            extract.aweme_id_from_url(url), "7604129988555574538"
        )
        self.assertEqual(
            extract.aweme_id_from_url(
                "https://www.douyin.com/?modal_id=7604129988555574538"
            ),
            "7604129988555574538",
        )
        self.assertEqual(
            extract.search_keyword_from_url(
                "https://www.douyin.com/root/search/%E4%BA%A4%E6%98%93%E7%AD%96%E7%95%A5?modal_id=7604129988555574538"
            ),
            "交易策略",
        )

    def test_anonymous_share_page_accepts_only_exact_video_and_builds_540p_url(self) -> None:
        aweme_id = "7604129988555574538"
        item = {
            "aweme_id": aweme_id,
            "desc": "fixture",
            "video": {
                "duration": 1000,
                "play_addr": {"uri": "v1e00fgi0000fixturevideoid"},
            },
        }
        router_data = {
            "loaderData": {
                "video_(id)/page": {
                    "videoInfoRes": {
                        "item_list": [
                            {"aweme_id": "7604129988555574999", "video": {}},
                            item,
                        ]
                    }
                }
            }
        }
        html = (
            '<html><script type="application/json">\n window._ROUTER_DATA='
            + json.dumps(router_data)
            + " ; </script ></html>"
        )
        detail, play_url = extract.parse_anonymous_share_page(html, aweme_id)
        self.assertEqual(detail, item)
        self.assertIn("ratio=540p", play_url)
        self.assertIn("video_id=v1e00fgi0000fixturevideoid", play_url)
        self.assertNotIn("playwm", play_url)

    def test_anonymous_share_page_fails_closed_without_exact_video(self) -> None:
        aweme_id = "7604129988555574538"
        wrong = {
            "loaderData": {
                "video_(id)/page": {
                    "videoInfoRes": {
                        "item_list": [
                            {
                                "aweme_id": "7604129988555574999",
                                "video": {
                                    "play_addr": {
                                        "uri": "v1e00fgi0000fixturevideoid"
                                    }
                                },
                            }
                        ]
                    }
                }
            }
        }
        html = (
            "<script>window._ROUTER_DATA = "
            + json.dumps(wrong)
            + "</script>"
        )
        with self.assertRaises(extract.CaptureError):
            extract.parse_anonymous_share_page(html, aweme_id)

    def test_anonymous_video_id_prefers_lowest_bitrate_then_h264(self) -> None:
        video = {
            "bit_rate": [
                {
                    "bit_rate": 900000,
                    "play_addr": {"uri": "v1e00fgi0000highbitratevideo"},
                },
                {
                    "bit_rate": 300000,
                    "play_addr": {"uri": "v1e00fgi0000lowbitratevideo"},
                },
            ],
            "play_addr_h264": {"uri": "v1e00fgi0000h264fallbackvid"},
            "play_addr": {"uri": "v1e00fgi0000genericfallback"},
        }
        self.assertEqual(
            extract.select_anonymous_video_id(video),
            "v1e00fgi0000lowbitratevideo",
        )
        video["bit_rate"] = []
        self.assertEqual(
            extract.select_anonymous_video_id(video),
            "v1e00fgi0000h264fallbackvid",
        )

    def test_default_capture_has_no_login_or_browser_callsite(self) -> None:
        source = inspect.getsource(extract.run_capture)
        self.assertIn("fetch_anonymous_share_detail", source)
        self.assertIn("stream_video_and_extract_pcm", source)
        self.assertNotIn("fetch_and_download(", source)
        self.assertNotIn("capture_aweme_detail", source)
        self.assertNotIn("external_cookie_path", source)

    def test_anonymous_share_fetch_sends_no_cookie(self) -> None:
        aweme_id = "7604129988555574538"
        router_data = {
            "loaderData": {
                "video_(id)/page": {
                    "videoInfoRes": {
                        "item_list": [
                            {
                                "aweme_id": aweme_id,
                                "video": {
                                    "duration": 1000,
                                    "play_addr": {
                                        "uri": "v1e00fgi0000fixturevideoid"
                                    },
                                },
                            }
                        ]
                    }
                }
            }
        }
        payload = (
            "<script>window._ROUTER_DATA = "
            + json.dumps(router_data)
            + "</script>"
        ).encode("utf-8")

        class Response:
            def __enter__(self):
                return self

            def __exit__(self, *_args):
                return None

            @staticmethod
            def getcode():
                return 200

            @staticmethod
            def read(_size):
                return payload

        with mock.patch.object(
            extract.urllib.request, "urlopen", return_value=Response()
        ) as urlopen:
            detail, play_url, _share_url = extract.fetch_anonymous_share_detail(
                aweme_id
            )
        request = urlopen.call_args.args[0]
        self.assertEqual(detail["aweme_id"], aweme_id)
        self.assertIn("ratio=540p", play_url)
        self.assertIsNone(request.get_header("Cookie"))

    def test_streaming_media_uses_one_ffmpeg_input_for_video_and_pcm(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            video = root / "media" / "video.mp4"
            audio = root / "audio" / "seg_000.wav"

            def fake_run(command, **_kwargs):
                video.parent.mkdir(parents=True, exist_ok=True)
                audio.parent.mkdir(parents=True, exist_ok=True)
                video.write_bytes(b"video")
                audio.write_bytes(b"x" * 45)
                self.assertEqual(command.count("-i"), 1)
                self.assertIn(str(video), command)
                self.assertIn(str(audio), command)
                return mock.Mock(returncode=0, stderr="")

            with mock.patch.object(
                extract.subprocess, "run", side_effect=fake_run
            ) as run:
                extract.stream_video_and_extract_pcm(
                    "ffmpeg",
                    "https://aweme.snssdk.com/play",
                    "https://www.iesdouyin.com/share/video/7604129988555574538/",
                    video,
                    audio,
                )
            run.assert_called_once()

    def test_authenticated_search_fallback_accepts_only_exact_aweme_id(self) -> None:
        class SearchClient:
            def __init__(self) -> None:
                self.searches = []

            async def _default_query(self):
                return {}

            async def _request_json(self, *_args, **_kwargs):
                return {}

            async def search_aweme(self, keyword, *, count):
                self.searches.append((keyword, count))
                return {
                    "items": [
                        {"aweme_id": "7604129988555574999", "desc": "wrong"},
                        {"aweme_id": "7604129988555574538", "desc": "exact"},
                    ]
                }

        client = SearchClient()
        result = asyncio.run(
            extract.fast_video_detail(
                client,
                "7604129988555574538",
                authenticated=True,
                search_keyword="交易策略",
            )
        )
        self.assertEqual(result["desc"], "exact")
        self.assertEqual(client.searches, [("交易策略", 20)])

    def test_bare_short_link_is_accepted_without_network(self) -> None:
        self.assertEqual(
            extract.extract_douyin_url("打开 v.douyin.com/AbCdEf1/ 看视频"),
            "https://v.douyin.com/AbCdEf1/",
        )

    def test_bare_aweme_id_is_normalized_without_network(self) -> None:
        aweme_id = "7604129988555574538"
        self.assertEqual(
            extract.extract_douyin_url(aweme_id),
            extract.canonical_url(aweme_id),
        )

    def test_direct_gallery_and_slides_urls_are_rejected_without_network(self) -> None:
        for kind in ("gallery", "slides", "note"):
            with self.subTest(kind=kind), self.assertRaises(extract.CaptureError):
                extract.resolve_source(
                    f"https://www.douyin.com/{kind}/7604129988555574538",
                    Path("unused"),
                )

    def test_short_alias_avoids_second_network_resolution(self) -> None:
        short_url = "https://v.douyin.com/AbCdEf1/"
        aweme_id = "7604129988555574538"
        with tempfile.TemporaryDirectory() as temporary:
            aliases = Path(temporary) / "aliases"
            extract.save_short_alias(aliases, short_url, aweme_id)
            with mock.patch.object(
                extract.asyncio,
                "run",
                side_effect=AssertionError("network resolution must not run"),
            ):
                self.assertEqual(
                    extract.resolve_source(short_url, Path(temporary), aliases),
                    (short_url, aweme_id, extract.canonical_url(aweme_id)),
                )

    def test_strict_capture_accepts_complete_fixture(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            capture = Path(temporary) / "capture"
            make_capture(capture, "7604129988555574538")
            valid, reason = extract.validate_capture(
                capture, "7604129988555574538", requested_profile="fast"
            )
            self.assertTrue(valid, reason)

    def test_quality_request_never_reuses_fast_snapshot(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            capture = Path(temporary) / "capture"
            make_capture(capture, "7604129988555574538")
            valid, reason = extract.validate_capture(
                capture, "7604129988555574538", requested_profile="quality"
            )
            self.assertFalse(valid)
            self.assertEqual(reason, "capture_profile_mismatch")

    def test_tampered_fingerprint_input_is_rejected_even_with_updated_file_ledger(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            capture = Path(temporary) / "capture"
            make_capture(capture, "7604129988555574538")
            asr_path = capture / "asr-artifacts.json"
            asr = json.loads(asr_path.read_text(encoding="utf-8"))
            asr["fingerprint_input"]["beam_size"] = 5
            write_json(asr_path, asr)
            artifacts_path = capture / "douyin-artifacts.json"
            artifacts = json.loads(artifacts_path.read_text(encoding="utf-8"))
            artifacts["files"]["asr-artifacts.json"] = {
                "size_bytes": asr_path.stat().st_size,
                "sha256": extract.file_sha256(asr_path),
            }
            write_json(artifacts_path, artifacts)
            valid, reason = extract.validate_capture(
                capture, "7604129988555574538", requested_profile="fast"
            )
            self.assertFalse(valid)
            self.assertEqual(reason, "asr_fingerprint_canonical_mismatch")

    def test_corruption_and_id_mismatch_are_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            capture = Path(temporary) / "capture"
            make_capture(capture, "7604129988555574538")
            (capture / "media" / "video.mp4").write_bytes(b"tampered")
            valid, reason = extract.validate_capture(
                capture, "7604129988555574538"
            )
            self.assertFalse(valid)
            self.assertIn("digest_mismatch", reason)
            valid, reason = extract.validate_capture(
                capture, "7604129988555574539"
            )
            self.assertFalse(valid)
            self.assertEqual(reason, "source_response_aweme_id_mismatch")

    def test_source_response_wrong_id_is_rejected_even_with_updated_ledger(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            capture = Path(temporary) / "capture"
            make_capture(capture, "7604129988555574538")
            response = capture / "source-response.json"
            write_json(response, {"aweme_id": "7604129988555574999"})
            marker_path = capture / "douyin-artifacts.json"
            marker = json.loads(marker_path.read_text(encoding="utf-8"))
            marker["files"]["source-response.json"] = {
                "size_bytes": response.stat().st_size,
                "sha256": extract.file_sha256(response),
            }
            write_json(marker_path, marker)
            valid, reason = extract.validate_capture(
                capture, "7604129988555574538", requested_profile="fast"
            )
            self.assertFalse(valid)
            self.assertEqual(reason, "source_response_aweme_id_mismatch")

    def test_cache_skips_newer_invalid_snapshot(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            raw_root = Path(temporary) / "raw" / "douyin"
            item_root = raw_root / "7604129988555574538"
            older = item_root / "20260718T010000000000+0800"
            newer = item_root / "20260718T020000000000+0800"
            make_capture(older, "7604129988555574538")
            make_capture(newer, "7604129988555574538")
            (newer / "transcript.txt").write_text("broken", encoding="utf-8")
            self.assertEqual(
                extract.find_reusable_capture(
                    raw_root,
                    "7604129988555574538",
                    requested_profile="fast",
                ),
                older,
            )

    def test_success_stdout_contract_uses_project_relative_paths(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            capture = root / "raw" / "douyin" / "7604129988555574538" / "stamp"
            make_capture(capture, "7604129988555574538")
            result = extract.build_success_result(
                "reuse_complete",
                "7604129988555574538",
                extract.canonical_url("7604129988555574538"),
                capture,
                root,
                extract.empty_stage_timings(),
                0.02,
            )
            self.assertTrue(result["ok"])
            self.assertEqual(result["platform"], "douyin")
            self.assertEqual(result["source_key"], "douyin:7604129988555574538")
            self.assertFalse(Path(result["capture_dir"]).is_absolute())
            self.assertEqual(
                set(result["timings"]["stages_seconds"]), set(extract.STAGE_NAMES)
            )

    def test_bilibili_compatible_cli_aliases_parse(self) -> None:
        args = extract.build_parser().parse_args(
            ["https://www.douyin.com/video/7604129988555574538", "--fresh", "--quality"]
        )
        self.assertTrue(args.fresh)
        self.assertTrue(args.quality)


if __name__ == "__main__":
    unittest.main(verbosity=2)
