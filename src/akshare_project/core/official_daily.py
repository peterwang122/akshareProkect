"""Rules for resumable exchange quotes. No network or database I/O."""

import json
import math
from datetime import date, datetime

PRICE_FIELDS = ("open_price", "high_price", "low_price", "close_price", "volume", "turnover_amount")
METRICS = ("total_market_value", "circulating_market_value", "total_share_capital",
           "circulating_share_capital", "turnover_rate")
SZ_FIELDS = ("now_sjzz", "now_ltsz", "now_zgb", "now_ltgb", "now_syl", "now_hsl")
PENDING_SOURCE = "szse_official_daily_history_no_metrics"


def unpack(raw):
    if isinstance(raw, str):
        try:
            return json.loads(raw)
        except ValueError:
            return None
    return raw


def day_of(value):
    try:
        text = str(value).strip()
        if len(text) == 8 and text.isdigit():
            return datetime.strptime(text, "%Y%m%d").date().isoformat()
        return date.fromisoformat(text.split(" ")[0].split("T")[0]).isoformat()
    except ValueError:
        return None


def numeric(value):
    try:
        return math.isfinite(float(str(value).replace(",", "")))
    except (ValueError, TypeError):
        return False


def sz_metrics(payload):
    result = {}
    if isinstance(payload, dict) and isinstance(payload.get("data"), list):
        for block in payload["data"]:
            if isinstance(block, dict):
                result.update({k: v for k, v in block.items() if k in SZ_FIELDS})
    return result


def metrics_match(payload, day):
    if not isinstance(payload, dict) or day_of(payload.get("lastDate")) != day:
        return False
    values = sz_metrics(payload)
    return all(numeric(values.get(k)) for k in SZ_FIELDS)


def has_price(row, day):
    if (not day or row.get("exchange") not in ("SH", "SZ")
            or day_of(row.get("trade_date")) != day
            or row.get("prefixed_code") != row["exchange"].lower() + str(row.get("stock_code"))
            or any(not numeric(row.get(k)) for k in PRICE_FIELDS)
            or float(str(row["close_price"]).replace(",", "")) <= 0):
        return False
    raw = unpack(row.get("raw_trading_json"))
    if row["exchange"] == "SZ":
        return (isinstance(raw, list) and len(raw) >= 9 and day_of(raw[0]) == day
                and all(numeric(raw[i]) for i in (1, 2, 3, 4, 7, 8)))
    return (isinstance(raw, dict) and raw.get("DATE_TYPE") == "D"
            and day_of(raw.get("TX_DATE")) == day and raw.get("SEC_CODE") == row["stock_code"])


def complete(row, day):
    if not has_price(row, day) or any(not numeric(row.get(k)) for k in METRICS):
        return False
    raw = unpack(row.get("raw_metrics_json"))
    if row["exchange"] == "SZ":
        return (row.get("data_source") == "szse_official_daily" and numeric(row.get("pe_rate"))
                and metrics_match(raw, day))
    # Shanghai publishes a literal dash for an inapplicable PE.
    return (row.get("data_source") == "sse_official_daily" and isinstance(raw, dict)
            and raw.get("SEC_CODE") == row["stock_code"] and day_of(raw.get("TX_DATE")) == day
            and (numeric(row.get("pe_rate")) or raw.get("PE_RATE") == "-"))
