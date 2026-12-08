"""
Upstox लॉगिन — हर सुबह एक बार चलाएँ (Upstox का टोकन रात 3:30 बजे खत्म हो जाता है)।

  python login.py

1. यह एक लिंक दिखाएगा और ब्राउज़र में खोल देगा।
2. Upstox में लॉगिन करें। लॉगिन के बाद ब्राउज़र आपके redirect URL पर जाएगा
   (पेज "नहीं खुला" दिखे तो भी कोई बात नहीं)।
3. ऊपर एड्रेस बार से पूरा URL कॉपी करके यहाँ पेस्ट करें। टोकन upstox_token.json में सेव हो जाएगा।
"""
import json
import os
import sys
import webbrowser
from datetime import datetime
from urllib.parse import parse_qs, urlencode, urlparse
from zoneinfo import ZoneInfo

import requests

from scanner import TOKEN_FILE, load_env


def main() -> int:
    load_env()
    key = os.environ.get("UPSTOX_API_KEY")
    secret = os.environ.get("UPSTOX_API_SECRET")
    redirect = os.environ.get("UPSTOX_REDIRECT_URI")
    if not (key and secret and redirect):
        print(".env में UPSTOX_API_KEY, UPSTOX_API_SECRET, UPSTOX_REDIRECT_URI भरें।")
        return 1

    url = "https://api.upstox.com/v2/login/authorization/dialog?" + urlencode(
        {"response_type": "code", "client_id": key, "redirect_uri": redirect})
    print("यह लिंक खोलकर Upstox में लॉगिन करें:\n\n" + url + "\n")
    try:
        webbrowser.open(url)
    except Exception:
        pass

    pasted = input("लॉगिन के बाद वाला पूरा URL (या सिर्फ़ code) यहाँ पेस्ट करें: ").strip()
    code = parse_qs(urlparse(pasted).query).get("code", [pasted])[0]

    r = requests.post("https://api.upstox.com/v2/login/authorization/token",
                      headers={"Accept": "application/json",
                               "Content-Type": "application/x-www-form-urlencoded"},
                      data={"code": code, "client_id": key, "client_secret": secret,
                            "redirect_uri": redirect, "grant_type": "authorization_code"},
                      timeout=30)
    if r.status_code != 200 or "access_token" not in r.json():
        print("टोकन नहीं मिला:", r.status_code, r.text)
        print("(code सिर्फ़ एक बार चलता है — दोबारा login.py चलाकर नया लें)")
        return 1

    TOKEN_FILE.write_text(json.dumps({
        "access_token": r.json()["access_token"],
        "created": datetime.now(ZoneInfo("Asia/Kolkata")).isoformat(),
    }), encoding="utf-8")
    print("✅ टोकन सेव हो गया। अब `python scanner.py` चलाएँ।")
    return 0


if __name__ == "__main__":
    sys.exit(main())
