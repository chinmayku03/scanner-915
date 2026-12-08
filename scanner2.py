"""
Rising Highs Scanner (F&O stocks, 5-min candles, Upstox data) -> Telegram alerts
=================================================================================

Runs through the day. After every new 5-minute candle closes (from 10:00 until 15:30)
it looks at the LAST THREE closed candles of every F&O stock (c1 = oldest, c3 = newest).

Conditions (all must be true):
  1. Rising highs:  High(c1) < High(c2) < High(c3)
  2. RSI(14) > 50 on all three candles
  3. Close above both the 9 EMA and the 20 EMA on all three candles

An alert is sent every time a new candle meets the conditions (the same stock can
appear several times in a day). All matches from one candle go in one Telegram message.

Usage:
  python scanner2.py         # runs until the market closes
  python scanner2.py --once  # check the latest closed candles once and exit (for testing)

Uses the same .env / GitHub secrets as scanner.py:
  TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID, UPSTOX_ANALYTICS_TOKEN
"""

from __future__ import annotations

import argparse
import gzip
import json
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, time as dtime, timedelta
from urllib.parse import quote

import pandas as pd
import requests

import scanner as base   # shared helpers: Upstox access, rate limiter, Telegram, indicators

# ----------------------------- Settings -----------------------------
IST = base.IST
CANDLE_MIN = 5
FIRST_CHECK = dtime(10, 0)      # first check uses the 3 candles that closed by 10:00
LAST_CHECK = dtime(15, 30)      # last check after the 15:25 candle closes
CHECK_DELAY_SEC = 25            # wait this long after a candle closes before fetching
HISTORY_DAYS = 7                # calendar days of history for RSI/EMA warm-up
SCANNER_NAME = "Rising Highs (F&O)"


# ----------------------------- Stock list -----------------------------
def load_fno_stocks() -> dict[str, str]:
    """All stocks that have futures on NSE: {symbol: NSE_EQ instrument_key}. Cached daily."""
    base.CACHE_DIR.mkdir(exist_ok=True)
    cache = base.CACHE_DIR / f"fno_{date.today():%Y%m%d}.json"
    if cache.exists():
        return json.loads(cache.read_text(encoding="utf-8"))
    r = requests.get(base.INSTRUMENTS_URL, timeout=60)
    r.raise_for_status()
    items = json.loads(gzip.decompress(r.content))
    eq = {it["instrument_key"]: it["trading_symbol"].upper() for it in items
          if it.get("segment") == "NSE_EQ" and it.get("instrument_type") == "EQ"}
    fno = {}
    for it in items:
        if (it.get("segment") == "NSE_FO" and it.get("instrument_type") == "FUT"
                and it.get("underlying_type") == "EQUITY" and it.get("underlying_key") in eq):
            fno[eq[it["underlying_key"]]] = it["underlying_key"]
    cache.write_text(json.dumps(fno), encoding="utf-8")
    for old in base.CACHE_DIR.glob("fno_*.json"):
        if old != cache:
            old.unlink(missing_ok=True)
    return fno


# ----------------------------- Data -----------------------------
def fetch_all(stocks: dict[str, str], path_fn) -> dict[str, pd.DataFrame]:
    def one(sym):
        return sym, base.candles_to_df(base.upstox_get(path_fn(quote(stocks[sym], safe=""))))

    out = {}
    with ThreadPoolExecutor(max_workers=8) as ex:
        for sym, df in ex.map(one, stocks):
            out[sym] = df
    return out


def fetch_history(stocks: dict[str, str], today: date) -> dict[str, pd.DataFrame]:
    to_d = (today - timedelta(days=1)).isoformat()
    from_d = (today - timedelta(days=HISTORY_DAYS)).isoformat()
    print(f"Downloading history for {len(stocks)} stocks...")
    return fetch_all(stocks, lambda k: f"/v3/historical-candle/{k}/minutes/5/{to_d}/{from_d}")


def fetch_today(stocks: dict[str, str]) -> dict[str, pd.DataFrame]:
    return fetch_all(stocks, lambda k: f"/v3/historical-candle/intraday/{k}/minutes/5")


def closed_only(df: pd.DataFrame, now: datetime) -> pd.DataFrame:
    """Drop the candle that is still forming (start + 5 min is later than now)."""
    if df.empty:
        return df
    return df[df.index + pd.Timedelta(minutes=CANDLE_MIN) <= now]


# ----------------------------- Scan logic -----------------------------
def check_symbol(df: pd.DataFrame) -> dict | None:
    """df = closed 5-min candles (history + today). Checks the last three candles."""
    df = base.add_indicators(df)
    if len(df) < 3:
        return None
    c = df.iloc[-3:]
    if c[["RSI", "EMA9", "EMA20"]].isna().any().any():
        return None
    if c.index[0].date() != c.index[-1].date():   # all three candles must be from today
        return None

    h1, h2, h3 = c["High"].tolist()
    rising = h1 < h2 < h3
    rsi_ok = bool((c["RSI"] > base.RSI_LEVEL).all())
    ema_ok = bool(((c["Close"] > c["EMA9"]) & (c["Close"] > c["EMA20"])).all())

    if rising and rsi_ok and ema_ok:
        last = c.iloc[-1]
        return {
            "time": c.index[-1],
            "highs": (h1, h2, h3),
            "rsi": c["RSI"].tolist(),
            "close": float(last["Close"]),
            "ema9": float(last["EMA9"]), "ema20": float(last["EMA20"]),
        }
    return None


def run_scan(data: dict[str, pd.DataFrame]) -> list[tuple[str, dict]]:
    hits = []
    for sym, df in data.items():
        try:
            res = check_symbol(df)
        except Exception as e:  # one bad stock should not stop the scan
            print(f"{sym}: error {e}")
            continue
        if res:
            hits.append((sym, res))
    hits.sort(key=lambda h: h[1]["highs"][2] / h[1]["highs"][0], reverse=True)
    return hits


def format_message(hits: list[tuple[str, dict]], candle_end: datetime) -> str:
    head = (f"<b>🔼 {SCANNER_NAME} — {candle_end:%d %b %H:%M}</b>\n"
            "Last 3 × 5-min candles: rising highs, RSI(14) &gt; 50 and close above 9 &amp; 20 EMA "
            "on all three\n\n")
    lines = []
    for sym, r in hits:
        h1, h2, h3 = r["highs"]
        lines.append(
            f"<b>{sym}</b>  close {r['close']:.2f}\n"
            f"   highs {h1:.2f} → {h2:.2f} → {h3:.2f} | RSI {' / '.join(f'{x:.0f}' for x in r['rsi'])}\n"
            f"   EMA9 {r['ema9']:.2f}, EMA20 {r['ema20']:.2f}"
        )
    return head + "\n".join(lines)


# ----------------------------- main loop -----------------------------
def next_check_time(now: datetime) -> datetime:
    """Next moment just after a 5-min candle closes (e.g. 10:05:25)."""
    floor = now.replace(minute=now.minute - now.minute % CANDLE_MIN, second=0, microsecond=0)
    t = floor + timedelta(seconds=CHECK_DELAY_SEC)
    return t if t > now else t + timedelta(minutes=CANDLE_MIN)


def scan_once(stocks, history, now: datetime, sent_for: set) -> int:
    todays = fetch_today(stocks)
    data = {}
    for sym in stocks:
        df = pd.concat([history.get(sym, pd.DataFrame()), todays.get(sym, pd.DataFrame())])
        if df.empty:
            continue
        data[sym] = closed_only(df.sort_index(), now)
    hits = run_scan(data)
    # keep only matches on the newest closed candle that we have not alerted yet
    new = [(s, r) for s, r in hits if (s, r["time"]) not in sent_for]
    if new:
        candle_end = max(r["time"] for _, r in new) + timedelta(minutes=CANDLE_MIN)
        msg = format_message(new, candle_end)
        print(msg)
        base.send_telegram(msg)
        sent_for.update((s, r["time"]) for s, r in new)
    else:
        print(f"{now:%H:%M:%S}  no new matches")
    return len(new)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--once", action="store_true", help="check once now and exit")
    args = ap.parse_args()
    base.load_env()

    now = datetime.now(IST)
    today = now.date()
    if today.weekday() >= 5 and not args.once:
        print("Today is Saturday/Sunday, no scan.")
        return 0

    base.access_token()  # fail early if the token is missing
    stocks = load_fno_stocks()
    print(f"F&O stocks: {len(stocks)}")
    history = {s: df for s, df in fetch_history(stocks, today).items() if not df.empty}
    sent_for: set = set()

    if args.once:
        scan_once(stocks, history, datetime.now(IST), sent_for)
        return 0

    first = datetime.combine(today, FIRST_CHECK, IST) + timedelta(seconds=CHECK_DELAY_SEC)
    last = datetime.combine(today, LAST_CHECK, IST) + timedelta(seconds=CHECK_DELAY_SEC)
    checks_done = 0
    while True:
        now = datetime.now(IST)
        target = first if now < first else next_check_time(now)
        if target > last:
            break
        wait = (target - now).total_seconds()
        if wait > 0:
            print(f"Next check at {target:%H:%M:%S}")
            time.sleep(wait)
        try:
            scan_once(stocks, history, datetime.now(IST), sent_for)
            checks_done += 1
        except SystemExit:
            raise
        except Exception as e:  # keep running through temporary errors
            print("Scan error:", e)
    if checks_done == 0:
        print("Market hours are over for today.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
