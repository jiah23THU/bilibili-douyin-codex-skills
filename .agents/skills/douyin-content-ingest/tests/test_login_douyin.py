from __future__ import annotations

import importlib.util
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock


SCRIPT_DIR = Path(__file__).resolve().parents[1] / "scripts"
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))
EXTRACT_SPEC = importlib.util.spec_from_file_location(
    "extract_douyin", SCRIPT_DIR / "extract_douyin.py"
)
assert EXTRACT_SPEC and EXTRACT_SPEC.loader
extract_module = importlib.util.module_from_spec(EXTRACT_SPEC)
EXTRACT_SPEC.loader.exec_module(extract_module)

SPEC = importlib.util.spec_from_file_location(
    "login_douyin_under_test", SCRIPT_DIR / "login_douyin.py"
)
assert SPEC and SPEC.loader
login = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(login)


class DouyinLoginTests(unittest.TestCase):
    def test_cookie_filter_never_accepts_other_domains(self) -> None:
        values = login.cookie_map(
            [
                {"domain": ".douyin.com", "name": "sessionid", "value": "secret"},
                {"domain": "evil.example", "name": "ttwid", "value": "bad"},
                {"domain": "www.douyin.com", "name": "ttwid", "value": "good"},
            ]
        )
        self.assertEqual(values, {"sessionid": "secret", "ttwid": "good"})
        self.assertTrue(login.login_complete(values))

    def test_incomplete_anonymous_cookie_set_is_rejected(self) -> None:
        self.assertFalse(login.login_complete({"ttwid": "anonymous"}))
        self.assertFalse(login.login_complete({"sessionid": "session-only"}))

    def test_private_writer_is_atomic_and_valid_json(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            destination = Path(temporary) / "secrets" / "cookies.json"
            login.atomic_write_private_json(destination, {"sessionid": "value"})
            self.assertEqual(
                destination.read_text(encoding="utf-8"),
                '{\n  "sessionid": "value"\n}\n',
            )
            self.assertEqual(list(destination.parent.glob("*.tmp")), [])

    def test_browser_candidates_are_chrome_only_on_windows(self) -> None:
        with mock.patch.object(login.os, "name", "nt"), mock.patch.dict(
            os.environ,
            {
                "PROGRAMFILES(X86)": r"C:\Program Files (x86)",
                "PROGRAMFILES": r"C:\Program Files",
                "LOCALAPPDATA": r"C:\Users\tester\AppData\Local",
            },
            clear=False,
        ):
            values = {str(path) for path in login.browser_candidates()}
        self.assertIn(
            r"C:\Program Files (x86)\Google\Chrome\Application\chrome.exe",
            values,
        )
        self.assertFalse(any("edge" in value.lower() for value in values))

    def test_persistent_chrome_profile_stays_outside_project(self) -> None:
        with mock.patch.dict(
            os.environ,
            {"LOCALAPPDATA": r"C:\Users\tester\AppData\Local"},
            clear=False,
        ):
            profile = login.chrome_profile_path()
        self.assertEqual(profile.name, "chrome-profile")
        self.assertIn("douyin-content-ingest", str(profile))


if __name__ == "__main__":
    unittest.main(verbosity=2)
