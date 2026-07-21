"""Configuration loader.

Single source of truth: bot/config.yaml (+ .env for credentials only).
No trading constant may live in code — everything is read from here.
"""
from __future__ import annotations

import datetime as dt
import os
from typing import Any, List, Tuple

import yaml

IST = dt.timezone(dt.timedelta(hours=5, minutes=30), name="IST")

_HERE = os.path.dirname(os.path.abspath(__file__))
DEFAULT_CONFIG_PATH = os.path.join(_HERE, "config.yaml")
PROJECT_ROOT = os.path.dirname(_HERE)


class Config:
    """Dot-access wrapper over the YAML config with path helpers."""

    def __init__(self, data: dict, root: str):
        self._data = data
        self.root = root

    @classmethod
    def load(cls, path: str = DEFAULT_CONFIG_PATH) -> "Config":
        with open(path, "r", encoding="utf-8") as fh:
            data = yaml.safe_load(fh)
        if not isinstance(data, dict):
            raise ValueError(f"Config at {path} is not a mapping")
        return cls(data, root=os.path.dirname(os.path.dirname(os.path.abspath(path))))

    # -- access ---------------------------------------------------------------
    def get(self, dotted: str, default: Any = None) -> Any:
        node: Any = self._data
        for part in dotted.split("."):
            if not isinstance(node, dict) or part not in node:
                return default
            node = node[part]
        return node

    def require(self, dotted: str) -> Any:
        val = self.get(dotted, default=None)
        if val is None:
            raise KeyError(f"Missing required config key: {dotted}")
        return val

    def path(self, dotted: str) -> str:
        """Resolve a config-relative directory/file path under project root."""
        rel = str(self.require(dotted))
        p = rel if os.path.isabs(rel) else os.path.join(self.root, rel)
        os.makedirs(p if not os.path.splitext(p)[1] else os.path.dirname(p),
                    exist_ok=True)
        return p

    # -- session-time helpers -------------------------------------------------
    @staticmethod
    def _hhmm(s: str) -> dt.time:
        h, m = s.split(":")
        return dt.time(int(h), int(m))

    def t(self, dotted: str) -> dt.time:
        return self._hhmm(str(self.require(dotted)))

    def trade_windows(self) -> List[Tuple[dt.time, dt.time]]:
        raw = self.require("session.trade_windows")
        return [(self._hhmm(a), self._hhmm(b)) for a, b in raw]


def now_ist() -> dt.datetime:
    return dt.datetime.now(tz=IST)


def ist_from_epoch(epoch_s: float) -> dt.datetime:
    return dt.datetime.fromtimestamp(epoch_s, tz=IST)
