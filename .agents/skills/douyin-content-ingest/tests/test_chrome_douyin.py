from __future__ import annotations

import importlib.util
import json
import sys
import unittest
import urllib.parse
from pathlib import Path


SCRIPT_DIR = Path(__file__).resolve().parents[1] / "scripts"
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))
SPEC = importlib.util.spec_from_file_location(
    "chrome_douyin_under_test", SCRIPT_DIR / "chrome_douyin.py"
)
assert SPEC and SPEC.loader
chrome = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(chrome)


class ChromeDouyinTests(unittest.TestCase):
    def test_recursive_match_requires_exact_id_and_video_payload(self) -> None:
        value = {
            "items": [
                {"aweme_id": "7604129988555574999", "video": {"duration": 1}},
                {"aweme_id": "7604129988555574538", "desc": "no video"},
                {
                    "aweme_info": {
                        "aweme_id": "7604129988555574538",
                        "video": {"duration": 1000},
                    }
                },
            ]
        }
        result = chrome.find_target_aweme(value, "7604129988555574538")
        self.assertEqual(result["video"]["duration"], 1000)

    def test_url_encoded_hydration_json_is_supported(self) -> None:
        value = {
            "aweme_detail": {
                "aweme_id": "7604129988555574538",
                "video": {"duration": 1000},
            }
        }
        encoded = urllib.parse.quote(json.dumps(value, ensure_ascii=False))
        result = chrome.find_target_in_script(encoded, "7604129988555574538")
        self.assertEqual(result["aweme_id"], "7604129988555574538")

    def test_sanitized_url_never_retains_query_values(self) -> None:
        result = chrome.sanitized_url(
            "https://example.test/video.mp4?token=secret&expires=123"
        )
        self.assertIn("keys=expires,token", result)
        self.assertNotIn("secret", result)
        self.assertNotIn("123", result)


if __name__ == "__main__":
    unittest.main(verbosity=2)
