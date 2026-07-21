"""Persistence between sessions.

1) DailyOHLCStore — records the spot session OHLC at close; next morning CPR
   is computed from the *recorded* previous session. Until one full session
   has been recorded, CPR is honestly UNKNOWN (no synthetic/manual values).
2) CandleStore — persists closed spot candles per session so indicators
   (ADX/RSI/EMA) are warm at 09:15 from day 2 onward. Values are always real
   recorded market data, never generated.
"""
from __future__ import annotations

import csv
import datetime as dt
import json
import os
from typing import Dict, List, Optional

from .config import IST
from .models import Candle


class DailyOHLCStore:
    def __init__(self, path: str):
        self.path = path
        os.makedirs(os.path.dirname(path), exist_ok=True)
        self._data: Dict[str, dict] = {}
        if os.path.exists(path):
            with open(path, "r", encoding="utf-8") as fh:
                self._data = json.load(fh)

    def record(self, date: dt.date, o: float, h: float, low: float, c: float) -> None:
        self._data[date.isoformat()] = {"o": o, "h": h, "l": low, "c": c}
        with open(self.path, "w", encoding="utf-8") as fh:
            json.dump(self._data, fh, indent=1, sort_keys=True)

    def previous_session(self, before: dt.date) -> Optional[dict]:
        prior = [d for d in self._data if d < before.isoformat()]
        if not prior:
            return None
        return self._data[max(prior)]


class CandleStore:
    """CSV-per-session-per-timeframe store of closed candles for one key."""

    def __init__(self, base_dir: str):
        self.base_dir = base_dir
        os.makedirs(base_dir, exist_ok=True)

    def _fname(self, key: str, tf_s: int, date: dt.date) -> str:
        safe = key.replace("|", "_").replace(" ", "")
        return os.path.join(self.base_dir, f"{safe}_{tf_s}s_{date.isoformat()}.csv")

    def append(self, candle: Candle) -> None:
        date = dt.datetime.fromtimestamp(candle.start, tz=IST).date()
        path = self._fname(candle.key, candle.tf_s, date)
        new = not os.path.exists(path)
        with open(path, "a", newline="", encoding="utf-8") as fh:
            w = csv.writer(fh)
            if new:
                w.writerow(["start", "open", "high", "low", "close", "volume", "ticks"])
            w.writerow([candle.start, candle.open, candle.high, candle.low,
                        candle.close, candle.volume, candle.ticks])

    def load_recent_sessions(self, key: str, tf_s: int, n_sessions: int,
                             before: dt.date) -> List[Candle]:
        safe = key.replace("|", "_").replace(" ", "")
        prefix = f"{safe}_{tf_s}s_"
        files = sorted(f for f in os.listdir(self.base_dir)
                       if f.startswith(prefix) and f.endswith(".csv")
                       and f[len(prefix):-4] < before.isoformat())
        out: List[Candle] = []
        for fname in files[-n_sessions:]:
            with open(os.path.join(self.base_dir, fname), encoding="utf-8") as fh:
                for row in csv.DictReader(fh):
                    out.append(Candle(key, tf_s, float(row["start"]),
                                      float(row["open"]), float(row["high"]),
                                      float(row["low"]), float(row["close"]),
                                      int(row["volume"]), int(row["ticks"])))
        return out
