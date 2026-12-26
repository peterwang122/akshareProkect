"""One-run exchange collection settings and bounded HTTP diagnostics."""
import json
import logging
import math
import re
from collections import deque
from datetime import date, datetime, time
from zoneinfo import ZoneInfo

from akshare_project.core.paths import get_state_path

LOG = logging.getLogger(__name__)
MARKETS = ("SH", "SZ")
MAX_RPS = 20
# Thread scheduling and network jitter can compress arrivals relative to permits.
# Spread each second of the scheduled budget over 1040 ms, never catch up.
PACING_WINDOW_SECONDS = 1.04
MAX_WORKERS = 6  # Leave connections for the advisory lock and coverage queries.
QUOTA_HEADERS = frozenset({
    "retry-after", "ratelimit", "ratelimit-policy", "ratelimit-limit",
    "ratelimit-remaining", "ratelimit-reset", "x-ratelimit-limit",
    "x-ratelimit-remaining", "x-ratelimit-reset",
})


def _marker(day):
    return get_state_path(f"stock_official_rate_{day}", suffix="used")


def profile_status():
    """The rate comes from local configuration only. Never accept it in an HTTP payload."""
    path = get_state_path("stock_official_rate", suffix="json")
    try:
        profile = json.loads(path.read_text(encoding="utf-8"))
        day = date.fromisoformat(profile["trade_date"]).isoformat()
        markets = {}
        for key in MARKETS:
            plan = profile[key]
            values = {field: plan[field] for field in ("rps", "workers")}
            if any(type(value) is not int or value < 1 for value in values.values()):
                raise ValueError("expected positive integer limits")
            markets[key] = values
        if (sum(m["rps"] for m in markets.values()) > MAX_RPS
                or sum(m["workers"] for m in markets.values()) > MAX_WORKERS):
            raise ValueError("combined limit exceeded")
        return {"trade_date": day, **markets, "used": _marker(day).exists()}
    except FileNotFoundError:
        return {}
    except (OSError, TypeError, KeyError, ValueError):
        LOG.warning("Invalid official rate configuration, using normal pacing")
        return {}


def claim_profile(day, now=None):
    """Called under the named database lock for a full scheduled run only."""
    profile = profile_status()
    now = now or datetime.now(ZoneInfo("Asia/Shanghai"))
    if (not profile or profile["used"] or profile["trade_date"] != day
            or now.date().isoformat() != day or now.time() < time(18, 30)):
        return None
    try:
        with _marker(day).open("x", encoding="utf-8") as marker:
            marker.write(now.isoformat())
    except OSError:
        LOG.warning("Cannot claim one-run rate profile, using normal pacing")
        return None
    return {key: profile[key] for key in MARKETS}


def quota_headers(headers):
    return {k.lower(): str(v)[:160] for k, v in headers.items() if k.lower() in QUOTA_HEADERS}


def exhausted(headers):
    for key in ("ratelimit-remaining", "x-ratelimit-remaining"):
        if headers.get(key, "").strip() == "0":
            return True
    return bool(re.search(r"(?:^|[;,])\s*r\s*=\s*0(?:[;,]|\s|$)", headers.get("ratelimit", "")))


class StartWindow:
    """Count starts in the trailing second, including retries and both SZ phases."""
    def __init__(self):
        self.recent = deque()
        self.peak = 0

    def add(self, now):
        while self.recent and self.recent[0] <= now - 1:
            self.recent.popleft()
        self.recent.append(now)
        self.peak = max(self.peak, len(self.recent))


class RequestStats:
    """Only the event loop updates statistics. Never keep bodies, cookies or query strings."""
    def __init__(self):
        self.entries = {}
        self.window = StartWindow()

    def begin(self, url, start, wait, retry):
        self.window.add(start)
        key = url.rsplit("/", 1)[-1].split("?")[0]
        stats = self.entries.setdefault(key, {
            "attempts": 0, "retries": 0, "errors": 0, "wait_ms": 0, "request_ms": 0,
            "http": {}, "quota": {}, "first": start, "latencies": [],
        })
        stats["attempts"] += 1
        stats["retries"] += int(retry)
        stats["wait_ms"] += round(wait * 1000)
        return stats

    @staticmethod
    def finish(stats, start, end, status, headers):
        ms = (end - start) * 1000
        stats["latencies"].append(ms)
        stats["request_ms"] += round(ms)
        stats["last"] = end
        code = str(status or "transport_error")
        stats["http"][code] = stats["http"].get(code, 0) + 1
        stats["quota"].update(headers)

    def summary(self):
        result = {}
        for key, stats in self.entries.items():
            entry = {k: v for k, v in stats.items() if k not in ("latencies", "first", "last")}
            latencies = sorted(stats["latencies"])
            for p in (50, 95, 99):
                entry[f"p{p}_ms"] = round(latencies[math.ceil(len(latencies) * p / 100) - 1], 1)
            duration = stats["last"] - stats["first"]
            entry["elapsed_s"] = round(duration, 3)
            entry["avg_rps"] = round(stats["attempts"] / duration, 3) if duration > 0 else None
            result[key] = entry
        return result
