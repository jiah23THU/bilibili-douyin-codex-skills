#!/usr/bin/env python3
"""Create a temporary PNG QR code, poll Bilibili login, and save the credential."""

from __future__ import annotations

import asyncio
import os
import sys
import tempfile
from pathlib import Path

import qrcode
from bilibili_api.login_v2 import QrCodeLogin, QrCodeLoginEvents
from bili_cli.auth import save_credential


if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8")


async def login_with_png() -> int:
    login = QrCodeLogin()
    await login.generate_qrcode()
    qr_link = getattr(login, "_QrCodeLogin__qr_link", None)
    if not qr_link:
        print("LOGIN_ERROR=QR link unavailable", flush=True)
        return 1

    qr_path = Path(tempfile.gettempdir()) / f"bilibili-login-{os.getpid()}.png"
    qr = qrcode.QRCode(
        version=None,
        error_correction=qrcode.constants.ERROR_CORRECT_M,
        box_size=10,
        border=4,
    )
    qr.add_data(qr_link)
    qr.make(fit=True)
    qr.make_image(fill_color="black", back_color="white").save(qr_path)
    print(f"QR_IMAGE={qr_path}", flush=True)
    print("LOGIN_STATE=waiting_for_scan", flush=True)

    confirmation_reported = False
    try:
        while True:
            state = await login.check_state()
            if state == QrCodeLoginEvents.DONE:
                save_credential(login.get_credential())
                print("LOGIN_STATE=success", flush=True)
                return 0
            if state == QrCodeLoginEvents.TIMEOUT:
                print("LOGIN_STATE=expired", flush=True)
                return 2
            if state == QrCodeLoginEvents.CONF and not confirmation_reported:
                print("LOGIN_STATE=scanned_waiting_for_phone_confirmation", flush=True)
                confirmation_reported = True
            await asyncio.sleep(2)
    finally:
        qr_path.unlink(missing_ok=True)


if __name__ == "__main__":
    try:
        raise SystemExit(asyncio.run(login_with_png()))
    except KeyboardInterrupt:
        raise SystemExit(130) from None
