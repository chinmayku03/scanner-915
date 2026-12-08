"""
First 5-Minute Candle Scanner (Upstox data) -> Telegram alerts
==============================================================

Conditions (per stock, all must be true):
  1. HIGH of today's first 5-min candle (9:15-9:20)  >
     HIGH of the previous trading day's last 5-min candle (3:25-3:30)
  2. RSI on today's 9:15 candle > 50 (yesterday's RSI does not matter)
  3. Today's 9:15 candle touches or is above both the 9 EMA and the 20 EMA
  4. Today's 9:15 candle went below its open (Low < Open) and then closed above its open
     (e.g. opened at 100, fell to 90, closed above 100)
  (RSI = 14-period Wilder; EMAs on close; all on 5-min candles, continuous across days)

How it runs:
  - Start it in the morning (around 8:00). It first downloads the last few days of
    5-min candles for every stock.
  - Stocks with very low turnover yesterday are dropped up front (MIN_TURNOVER_CR).
  - At 9:20:45 it fetches today's 9:15 candle, checks the conditions and sends a Telegram alert.

Usage:
  (put UPSTOX_ANALYTICS_TOKEN in .env - valid for 1 year, no daily login needed)
  python scanner.py                  # full scan, alert after 9:20
  python scanner.py --now            # scan immediately (for testing during market hours)
  python scanner.py --test-telegram  # only send a test message
"""

from __future__ import annotations

import argparse
import gzip
import json
import os
import sys
import threading
import time
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, time as dtime, timedelta
from pathlib import Path
from urllib.parse import quote
from zoneinfo import ZoneInfo

import pandas as pd
import requests

# ----------------------------- Settings -----------------------------
IST = ZoneInfo("Asia/Kolkata")
RSI_PERIOD = 14
RSI_LEVEL = 50.0
FIRST_CANDLE = dtime(9, 15)
LAST_CANDLE = dtime(15, 25)
SCAN_AFTER = dtime(9, 20, 45)   # wait a little after the first candle closes
HISTORY_DAYS = 10               # calendar days of history for RSI/EMA warm-up
HERE = Path(__file__).resolve().parent
WATCHLIST_FILE = HERE / "watchlist.txt"
TOKEN_FILE = HERE / "upstox_token.json"
CACHE_DIR = HERE / "cache"

UPSTOX = "https://api.upstox.com"
INSTRUMENTS_URL = "https://assets.upstox.com/market-quote/instruments/exchange/NSE.json.gz"


# ----------------------------- .env -----------------------------
def load_env(path: Path = HERE / ".env") -> None:
    if not path.exists():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))


def env_float(name: str, default: float) -> float:
    try:
        return float(os.environ.get(name, default))
    except ValueError:
        return default


# ----------------------------- Telegram -----------------------------
def send_telegram(text: str) -> bool:
    token = os.environ.get("TELEGRAM_BOT_TOKEN")
    chat_id = os.environ.get("TELEGRAM_CHAT_ID")
    if not token or not chat_id:
        print("!! TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID not set. Message:\n" + text)
        return False
    url = f"https://api.telegram.org/bot{token}/sendMessage"
    # Telegram allows 4096 chars per message - split on line breaks so HTML tags stay intact
    chunks, cur = [], ""
    for line in text.split("\n"):
        if len(cur) + len(line) + 1 > 3800 and cur:
            chunks.append(cur)
            cur = ""
        cur += line + "\n"
    if cur.strip():
        chunks.append(cur)
    ok = True
    for chunk in chunks:
        try:
            r = requests.post(url, data={"chat_id": chat_id, "text": chunk, "parse_mode": "HTML",
                                         "disable_web_page_preview": True}, timeout=20)
            if r.status_code != 200:
                print("Telegram error:", r.status_code, r.text)
                ok = False
        except requests.RequestException as e:
            print("Telegram error:", e)
            ok = False
    return ok


# ----------------------------- Indicators -----------------------------
def rsi_wilder(close: pd.Series, period: int = RSI_PERIOD) -> pd.Series:
    delta = close.diff()
    gain = delta.clip(lower=0)
    loss = -delta.clip(upper=0)
    avg_gain = gain.ewm(alpha=1 / period, min_periods=period, adjust=False).mean()
    avg_loss = loss.ewm(alpha=1 / period, min_periods=period, adjust=False).mean()
    rs = avg_gain / avg_loss
    rsi = 100 - 100 / (1 + rs)
    rsi[(avg_loss == 0) & (avg_gain > 0)] = 100.0
    return rsi


def add_indicators(df: pd.DataFrame) -> pd.DataFrame:
    df = df.sort_index()
    df = df[~df.index.duplicated(keep="last")]
    df = df[(df.index.time >= FIRST_CANDLE) & (df.index.time <= LAST_CANDLE)]  # market hours only
    return df.assign(RSI=rsi_wilder(df["Close"]),
                     EMA9=df["Close"].ewm(span=9, adjust=False).mean(),
                     EMA20=df["Close"].ewm(span=20, adjust=False).mean())


# ----------------------------- Upstox -----------------------------
class RateLimiter:
    """Upstox limits: 50/sec, 500/min, 2000/30 min. Kept slightly below."""

    def __init__(self, limits=((1, 40), (60, 450), (1800, 1900))):
        self.limits = limits
        self.calls: deque[float] = deque()
        self.lock = threading.Lock()

    def wait(self) -> None:
        while True:
            with self.lock:
                now = time.time()
                while self.calls and now - self.calls[0] > 1800:
                    self.calls.popleft()
                sleep_for = 0.0
                for window, limit in self.limits:
                    in_window = [t for t in self.calls if now - t < window]
                    if len(in_window) >= limit:
                        sleep_for = max(sleep_for, window - (now - in_window[0]) + 0.05)
                if sleep_for == 0:
                    self.calls.append(now)
                    return
            if sleep_for > 5:
                print(f"   Upstox rate limit: waiting {int(sleep_for)} seconds...")
            time.sleep(sleep_for)


LIMITER = RateLimiter()
_session = requests.Session()


def access_token() -> str:
    # Analytics Token (valid 1 year, no daily login) - UPSTOX_ANALYTICS_TOKEN in .env
    for name in ("UPSTOX_ANALYTICS_TOKEN", "UPSTOX_ACCESS_TOKEN"):
        tok = os.environ.get(name, "").strip()
        if tok and not tok.startswith("paste-"):
            return tok
    if TOKEN_FILE.exists():  # optional: daily token saved by login.py
        data = json.loads(TOKEN_FILE.read_text(encoding="utf-8"))
        made = datetime.fromisoformat(data["created"])  # daily tokens expire at 3:30 AM
        expiry = datetime.combine(made.date() + (timedelta(days=1) if made.time() >= dtime(3, 30)
                                                 else timedelta()), dtime(3, 30), IST)
        if datetime.now(IST) < expiry:
            return data["access_token"]
        raise SystemExit("Upstox token has expired. Put UPSTOX_ANALYTICS_TOKEN in .env.")
    raise SystemExit("Upstox token not found. Add UPSTOX_ANALYTICS_TOKEN=<your token> to .env.")


def upstox_get(path: str) -> dict | None:
    headers = {"Accept": "application/json", "Authorization": f"Bearer {access_token()}"}
    for attempt in range(4):
        LIMITER.wait()
        try:
            r = _session.get(UPSTOX + path, headers=headers, timeout=20)
        except requests.RequestException as e:
            print("   Network error:", e)
            time.sleep(2)
            continue
        if r.status_code == 200:
            return r.json()
        if r.status_code == 401:
            raise SystemExit("Upstox rejected the token (401). Check the Analytics Token in .env "
                             "(no spaces before/after it), or generate a new one on Upstox.")
        if r.status_code == 429:
            time.sleep(5 * (attempt + 1))
            continue
        if r.status_code >= 500:
            time.sleep(2)
            continue
        return None  # 400 etc. - skip this stock
    return None


def candles_to_df(payload: dict | None) -> pd.DataFrame:
    rows = (payload or {}).get("data", {}).get("candles", []) or []
    if not rows:
        return pd.DataFrame(columns=["Open", "High", "Low", "Close", "Volume"])
    df = pd.DataFrame([r[:6] for r in rows], columns=["ts", "Open", "High", "Low", "Close", "Volume"])
    df.index = pd.DatetimeIndex(pd.to_datetime(df.pop("ts"), utc=True)).tz_convert(IST)
    return df.astype(float).sort_index()


def load_instruments() -> dict[str, str]:
    """NSE EQ stocks: {symbol: instrument_key}. Downloaded once a day, cached in cache/."""
    CACHE_DIR.mkdir(exist_ok=True)
    cache = CACHE_DIR / f"instruments_{date.today():%Y%m%d}.json"
    if cache.exists():
        return json.loads(cache.read_text(encoding="utf-8"))
    r = requests.get(INSTRUMENTS_URL, timeout=60)
    r.raise_for_status()
    items = json.loads(gzip.decompress(r.content))
    m = {it["trading_symbol"].upper(): it["instrument_key"] for it in items
         if it.get("segment") == "NSE_EQ" and it.get("instrument_type") == "EQ"}
    cache.write_text(json.dumps(m), encoding="utf-8")
    for old in CACHE_DIR.glob("instruments_*.json"):
        if old != cache:
            old.unlink(missing_ok=True)
    return m


def load_watchlist(instruments: dict[str, str]) -> dict[str, str]:
    """'ALL' in watchlist.txt = every NSE EQ stock; otherwise the symbols listed."""
    syms = []
    for line in WATCHLIST_FILE.read_text(encoding="utf-8").splitlines():
        s = line.split("#", 1)[0].strip().upper()
        if s:
            syms.append(s)
    if "ALL" in syms:
        return dict(instruments)
    missing = [s for s in syms if s not in instruments]
    if missing:
        print("Symbols not found in Upstox list:", ", ".join(missing))
    return {s: instruments[s] for s in syms if s in instruments}


def fetch_history(universe: dict[str, str], today: date) -> dict[str, pd.DataFrame]:
    """5-min candles for the previous days (up to yesterday). Cached for today so a
    re-run does not download everything again."""
    CACHE_DIR.mkdir(exist_ok=True)
    cache = CACHE_DIR / f"history_{today:%Y%m%d}.pkl"
    data: dict[str, pd.DataFrame] = pd.read_pickle(cache) if cache.exists() else {}
    todo = [s for s in universe if s not in data]
    if todo:
        to_d = (today - timedelta(days=1)).isoformat()
        from_d = (today - timedelta(days=HISTORY_DAYS)).isoformat()
        print(f"Downloading history: {len(todo)} stocks (over 2000 will pause because of "
              f"the Upstox rate limit)")

        def one(sym):
            key = quote(universe[sym], safe="")
            return sym, candles_to_df(upstox_get(f"/v3/historical-candle/{key}/minutes/5/{to_d}/{from_d}"))

        done = 0
        with ThreadPoolExecutor(max_workers=8) as ex:
            for sym, df in ex.map(one, todo):
                data[sym] = df
                done += 1
                if done % 200 == 0:
                    print(f"   {done}/{len(todo)}")
                    pd.to_pickle(data, cache)
        pd.to_pickle(data, cache)
        for old in CACHE_DIR.glob("history_*.pkl"):
            if old != cache:
                old.unlink(missing_ok=True)
    return {s: df for s, df in data.items() if s in universe and not df.empty}


def prefilter(history: dict[str, pd.DataFrame], min_turnover_cr: float) -> list[str]:
    """Before market open: yesterday's 3:25 candle exists and yesterday's turnover is high enough."""
    keep = []
    for sym, df in history.items():
        df = add_indicators(df)
        if df.empty:
            continue
        last_day = df.index.date[-1]
        day = df[df.index.date == last_day]
        if not (day.index.time == LAST_CANDLE).any():
            continue
        turnover_cr = float((day["Close"] * day["Volume"]).sum()) / 1e7  # in crore rupees
        if turnover_cr < min_turnover_cr:
            continue
        keep.append(sym)
    return keep


def fetch_today(symbols: list[str], universe: dict[str, str]) -> dict[str, pd.DataFrame]:
    def one(sym):
        key = quote(universe[sym], safe="")
        return sym, candles_to_df(upstox_get(f"/v3/historical-candle/intraday/{key}/minutes/5"))

    out = {}
    with ThreadPoolExecutor(max_workers=8) as ex:
        for sym, df in ex.map(one, symbols):
            out[sym] = df
    return out


# ----------------------------- Scan logic -----------------------------
def check_symbol(df: pd.DataFrame, today) -> dict | None:
    """df = previous days + today's 5-min candles. Returns details if all conditions pass, else None."""
    df = add_indicators(df)

    dates = df.index.date
    today_rows = df[(dates == today) & (df.index.time == FIRST_CANDLE)]
    prev_days = sorted({d for d in dates if d < today})
    if today_rows.empty or not prev_days:
        return None
    prev_day = prev_days[-1]
    prev_rows = df[(dates == prev_day) & (df.index.time == LAST_CANDLE)]
    if prev_rows.empty:
        return None

    t = today_rows.iloc[0]   # today's 9:15 candle
    p = prev_rows.iloc[0]    # yesterday's 3:25 candle
    if pd.isna(t["RSI"]):
        return None

    # 1. today's 9:15 high above yesterday's last-candle high
    high_ok = t["High"] > p["High"]
    # 2. RSI only on today's 9:15 candle (yesterday's RSI does not matter)
    rsi_ok = t["RSI"] > RSI_LEVEL
    # 3. 9:15 candle touches or is above the 9 and 20 EMA (its high is not below either EMA)
    ema_ok = t["High"] >= t["EMA9"] and t["High"] >= t["EMA20"]
    # 4. 9:15 candle dipped below its open (Low < Open) and closed above its open (Close > Open)
    dip_recover = t["Low"] < t["Open"] and t["Close"] > t["Open"]

    if high_ok and rsi_ok and ema_ok and dip_recover:
        above = t["Low"] > max(t["EMA9"], t["EMA20"])
        return {
            "ema9": float(t["EMA9"]), "ema20": float(t["EMA20"]),
            "ema_state": "above" if above else "touch",
            "prev_day": prev_day,
            "prev_high": float(p["High"]),
            "today_high": float(t["High"]), "today_rsi": float(t["RSI"]),
            "today_open": float(t["Open"]), "today_low": float(t["Low"]),
            "today_close": float(t["Close"]),
        }
    return None


def run_scan(data: dict[str, pd.DataFrame], today) -> list[tuple[str, dict]]:
    hits = []
    for sym, df in data.items():
        try:
            res = check_symbol(df, today)
        except Exception as e:  # one bad stock should not stop the whole scan
            print(f"{sym}: error {e}")
            continue
        if res:
            hits.append((sym, res))
    hits.sort(key=lambda h: h[1]["today_high"] / h[1]["prev_high"], reverse=True)
    return hits


def format_message(hits: list[tuple[str, dict]], today, scanned: int) -> str:
    head = f"<b>📈 9:15 Candle Scanner — {today:%d %b %Y}</b>\n"
    head += ("Rules: 9:15 high &gt; prev day 3:25 high, RSI(14) &gt; 50 on 9:15, "
             "9:15 candle touching/above 9 &amp; 20 EMA, dipped below open and closed above open\n")
    head += f"Scanned: {scanned} | Matches: {len(hits)}\n\n"
    if not hits:
        return head + "No stock met all the conditions today."
    lines = []
    for sym, r in hits:
        pct = (r["today_high"] / r["prev_high"] - 1) * 100
        lines.append(
            f"<b>{sym}</b>  9:15 high {r['today_high']:.2f} (+{pct:.2f}%) | "
            f"prev 3:25 high {r['prev_high']:.2f}\n"
            f"   RSI(9:15): {r['today_rsi']:.1f} | "
            f"EMA9 {r['ema9']:.2f}, EMA20 {r['ema20']:.2f} ({r['ema_state']})\n"
            f"   9:15 candle: open {r['today_open']:.2f} → low {r['today_low']:.2f} → "
            f"close {r['today_close']:.2f}"
        )
    return head + "\n".join(lines)


# ----------------------------- main -----------------------------
def wait_until_scan_time() -> None:
    now = datetime.now(IST)
    target = datetime.combine(now.date(), SCAN_AFTER, IST)
    if now < target:
        secs = (target - now).total_seconds()
        print(f"Waiting until {target:%H:%M:%S} ({int(secs)} seconds)...")
        time.sleep(secs)


def has_first_candle(df: pd.DataFrame, today) -> bool:
    return bool(((df.index.date == today) & (df.index.time == FIRST_CANDLE)).any())


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--now", action="store_true", help="scan immediately without waiting")
    ap.add_argument("--test-telegram", action="store_true", help="only send a test message")
    args = ap.parse_args()
    load_env()

    if args.test_telegram:
        ok = send_telegram("✅ Scanner bot is connected.")
        print("Sent" if ok else "Could not send")
        return 0 if ok else 1

    today = datetime.now(IST).date()
    if today.weekday() >= 5 and not args.now:
        print("Today is Saturday/Sunday, no scan.")
        return 0

    access_token()  # fail early if the token is missing
    instruments = load_instruments()
    universe = load_watchlist(instruments)
    print(f"Total stocks: {len(universe)}")

    history = fetch_history(universe, today)
    min_turnover = env_float("MIN_TURNOVER_CR", 1.0)
    candidates = prefilter(history, min_turnover)
    print(f"Stocks with yesterday's turnover >= Rs {min_turnover:g} crore (checked at 9:20): {len(candidates)}")
    if not candidates:
        send_telegram(format_message([], today, 0))
        return 0

    if not args.now:
        wait_until_scan_time()

    todays = fetch_today(candidates, universe)
    got = sum(has_first_candle(df, today) for df in todays.values())
    print(f"Today's 9:15 candle received: {got}/{len(candidates)}")
    if got < 0.5 * len(candidates):
        print("Too few candles received, retrying in 30 seconds...")
        time.sleep(30)
        retry = [s for s, df in todays.items() if not has_first_candle(df, today)]
        todays.update(fetch_today(retry, universe))
        got = sum(has_first_candle(df, today) for df in todays.values())
        print(f"Retry: {got}/{len(candidates)}")
    if got == 0:
        print("Today's 9:15 candle not found (market holiday?). No alert sent.")
        return 0

    combined = {s: pd.concat([history[s], todays[s]]) for s in candidates
                if s in todays and has_first_candle(todays[s], today)}
    hits = run_scan(combined, today)
    msg = format_message(hits, today, len(combined))
    print(msg)
    send_telegram(msg)
    return 0


if __name__ == "__main__":
    sys.exit(main())
