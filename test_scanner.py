"""नकली डेटा पर स्कैनर की जाँच (इंटरनेट/Upstox की ज़रूरत नहीं)।"""
from datetime import date, datetime, time
import numpy as np
import pandas as pd
import scanner
from scanner import IST, candles_to_df, check_symbol, format_message, prefilter, run_scan


def make_day(d, start, step, last_high_bump=0.0):
    idx = pd.date_range(datetime.combine(d, time(9, 15)), datetime.combine(d, time(15, 25)),
                        freq="5min", tz=IST)
    close = start + step * np.arange(len(idx)) + np.sin(np.arange(len(idx))) * 0.3
    df = pd.DataFrame({"Open": close - 0.1, "High": close + 0.5, "Low": close - 0.5,
                       "Close": close, "Volume": 20000.0}, index=idx)
    df.iloc[-1, df.columns.get_loc("High")] += last_high_bump
    return df


today, prev, d0 = date(2026, 12, 7), date(2026, 12, 4), date(2026, 12, 3)

up = pd.concat([make_day(d0, 100, 0.05), make_day(prev, 104, 0.05), make_day(today, 108, 0.05).iloc[:1]])
blocked = pd.concat([make_day(d0, 100, 0.05), make_day(prev, 104, 0.05, last_high_bump=10),
                     make_day(today, 108, 0.05).iloc[:1]])
down = pd.concat([make_day(d0, 120, -0.05), make_day(prev, 116, -0.05), make_day(today, 125, 0).iloc[:1]])
i = up.index[-1]
red = up.copy(); red.loc[i, "Open"], red.loc[i, "Close"] = 108.3, 108.2
nodip = up.copy(); nodip.loc[i, "Low"] = nodip.loc[i, "Open"]

# 1) शर्तें
assert check_symbol(up, today) is not None, "up: अलर्ट चाहिए"
assert check_symbol(blocked, today) is None, "blocked: कल का हाई ऊँचा"
assert check_symbol(down, today) is None, "down: RSI < 50"
assert check_symbol(red, today) is None, "red: ओपन के ऊपर क्लोज़ नहीं"
assert check_symbol(nodip, today) is None, "nodip: ओपन से नीचे गई ही नहीं"
hits = run_scan({"UP": up, "BLOCKED": blocked, "DOWN": down, "RED": red, "NODIP": nodip}, today)
assert [h[0] for h in hits] == ["UP"]
print("शर्तें ✅")

# 2) प्री-फ़िल्टर (कल 3:25 पर RSI > 50 + टर्नओवर)
hist = {"UP": up[up.index.date < today], "DOWN": down[down.index.date < today]}
assert prefilter(hist, 1.0) == ["UP"], prefilter(hist, 1.0)
assert prefilter(hist, 1000.0) == []   # टर्नओवर फ़िल्टर काम कर रहा है
print("प्री-फ़िल्टर ✅")

# 3) Upstox जवाब -> DataFrame (Upstox नई कैंडल पहले भेजता है)
payload = {"status": "success", "data": {"candles": [
    ["2026-12-07T09:20:00+05:30", 11, 12, 10, 11.5, 1000, 0],
    ["2026-12-07T09:15:00+05:30", 10, 11, 9, 10.5, 2000, 0]]}}
cdf = candles_to_df(payload)
assert cdf.index[0].time() == time(9, 15) and str(cdf.index.tz) == "Asia/Kolkata"
assert cdf.iloc[0]["High"] == 11
print("Upstox पार्सिंग ✅")

# 4) पूरा main() नकली Upstox + टेलीग्राम के साथ
universe = {"UP": "NSE_EQ|INE000000001", "DOWN": "NSE_EQ|INE000000002", "RED": "NSE_EQ|INE000000003"}
frames = {"UP": up, "DOWN": down, "RED": red}
by_key = {k.replace("|", "%7C"): frames[s] for s, k in universe.items()}


def to_payload(df):
    return {"data": {"candles": [[ts.isoformat(), r.Open, r.High, r.Low, r.Close, r.Volume, 0]
                                 for ts, r in df.iloc[::-1].iterrows()]}}


calls = []
def fake_get(path):
    calls.append(path)
    key = path.split("/")[3] if "/intraday/" not in path else path.split("/")[4]
    df = by_key[key]
    return to_payload(df[df.index.date == today] if "/intraday/" in path else df[df.index.date < today])


sent = []
scanner.upstox_get = fake_get
scanner.access_token = lambda: "x"
scanner.load_instruments = lambda: universe
scanner.load_watchlist = lambda inst: dict(inst)
scanner.send_telegram = lambda t: sent.append(t) or True
scanner.CACHE_DIR = scanner.HERE / "_testcache"
class FakeDT(datetime):
    @classmethod
    def now(cls, tz=None):
        return datetime(2026, 12, 7, 9, 21, tzinfo=tz)
scanner.datetime = FakeDT
import sys; sys.argv = ["scanner.py"]
assert scanner.main() == 0
import shutil; shutil.rmtree(scanner.CACHE_DIR, ignore_errors=True)
intraday_calls = [c for c in calls if "/intraday/" in c]
assert len(intraday_calls) == 2, intraday_calls   # DOWN प्री-फ़िल्टर में हट गया
assert len(sent) == 1 and "<b>UP</b>" in sent[0] and "RED" not in sent[0]
print("पूरा फ़्लो ✅\n")
print(sent[0])
print("\nसारे टेस्ट पास ✅")
