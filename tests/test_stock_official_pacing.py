"""No live exchange calls, clock waits or database connections."""
import asyncio
import json
from datetime import date, datetime, timedelta, timezone
from email.utils import format_datetime

import pytest

from akshare_project.collectors import stock


TODAY = date.today().isoformat()
OLD = (date.today() - timedelta(days=1)).isoformat()
BAR = [TODAY, "10", "11", "9", "12", "1", "10", "300", "345600"]


@pytest.fixture
def clock(monkeypatch):
    now = [100.0]

    async def sleep(seconds):
        now[0] += seconds

    limiter = stock.OfficialExchangeRateLimiter
    monkeypatch.setattr(stock, "OfficialExchangeRateLimiter",
                        lambda interval: limiter(interval, sleep, lambda: now[0]))
    monkeypatch.delenv("SZSE_OFFICIAL_INTERVAL_SECONDS", raising=False)
    return now, sleep


@pytest.mark.parametrize("exchange,env,override,interval", [
    ("SH", None, None, 2), ("SZ", None, None, 1),
    ("SZ", "2", None, 2), ("SZ", "invalid", None, 2),
    ("SZ", "2", 0, 0), ("SH", None, 3, 3),
])
def test_market_request_spacing(clock, monkeypatch, exchange, env, override, interval):
    now, _ = clock
    if env:
        monkeypatch.setenv("SZSE_OFFICIAL_INTERVAL_SECONDS", env)
    starts = []

    def request(*args):
        starts.append(now[0])
        return "{}"

    monkeypatch.setattr(stock.OfficialExchangeHttpClient, "_get_text_sync", request)
    rows = [{"stock_code": code} for code in ("000001", "000002", "000003")]
    result = asyncio.run(stock.collect_exchange_official_rows(
        exchange, rows, TODAY, request_interval_seconds=override,
    ))
    assert result["missing_count"] == 3
    assert starts == [100, 100 + interval, 100 + 2 * interval]


def http_error(status, retry_after):
    response = stock.requests.Response()
    response.status_code = status
    response.headers["Retry-After"] = retry_after
    return stock.requests.HTTPError(response=response)


@pytest.mark.parametrize("error,delay", [
    (http_error(429, "9"), 9), (http_error(503, "7"), 7),
    (stock.requests.Timeout(), 2), (stock.requests.ConnectionError(), 2),
])
def test_transient_error_slows_subsequent_requests_then_recovers(clock, monkeypatch, error, delay):
    now, sleep = clock
    starts = []

    def request(*args):
        starts.append(now[0])
        if len(starts) == 1:
            raise error
        return "ok"

    async def run():
        client = stock.OfficialExchangeHttpClient("SZ", sleep_func=sleep)
        monkeypatch.setattr(client, "_get_text_sync", request)
        try:
            await client.get_text("history")
            await client.get_text("metrics")
            now[0] = 500
            await client.get_text("history")
            await client.get_text("metrics")
        finally:
            client.close()

    asyncio.run(run())
    assert starts == [100, 100 + delay, 102 + delay, 500, 501]


def test_http_date_and_invalid_retry_after():
    later = datetime.now(timezone.utc) + timedelta(seconds=60)
    assert 57 < stock.retry_after_seconds(format_datetime(later, usegmt=True)) <= 60
    assert stock.retry_after_seconds("invalid") == 0


class FakeDb:
    def __init__(self, *codes):
        self.codes = codes
        self.rows = {}

    async def ensure_stock_exchange_official_daily_table(self):
        pass

    async def get_all_stock_info_rows(self):
        return [{"stock_code": code, "prefixed_code": "sz" + code, "exchange": "SZ", "security_type": "A"}
                for code in self.codes]

    async def get_stock_exchange_official_daily_coverage_by_date(self, target, exchange):
        return {code: True for code, row in self.rows.items()
                if row["trade_date"] == target and row["exchange"] == exchange}

    async def upsert_stock_exchange_official_daily_data(self, rows):
        [row] = rows
        assert row["prefixed_code"] not in self.rows
        self.rows[row["prefixed_code"]] = row
        return 1


@pytest.mark.parametrize("retry_after,budget", [("121", 13800), ("20", 5)])
def test_cooldown_beyond_budget_stops_without_hammering_other_codes(clock, monkeypatch, retry_after, budget):
    now, _ = clock
    starts = []

    def request(*args):
        starts.append(now[0])
        raise http_error(429, retry_after)

    monkeypatch.setattr(stock, "OFFICIAL_REQUEST_BUDGET_SECONDS", budget)
    monkeypatch.setattr(stock.OfficialExchangeHttpClient, "_get_text_sync", request)
    with pytest.raises(RuntimeError, match="SZ采集暂停"):
        asyncio.run(stock.sync_exchange_official_daily(db_tools=FakeDb("000001", "000002")))
    assert starts == [100]


def test_metrics_rechecked_after_first_pass_then_resume_only_incomplete_codes(clock, monkeypatch):
    now, _ = clock
    db = FakeDb("000001", "000002", "000003", "000004")
    calls = []
    # The third and fourth lagging codes respectively stay stale and exceed the cap.
    dates = iter([OLD, TODAY, OLD, OLD, TODAY, OLD, TODAY, TODAY])

    def request(client, url, params, headers):
        if url == stock.SZSE_OFFICIAL_HISTORY_URL:
            calls.append(("history", params["code"], now[0]))
            return json.dumps({"data": {"picupdata": [BAR]}})
        calls.append(("metrics", params["secCode"], now[0]))
        return json.dumps({"lastDate": next(dates), "data": [{"now_syl": "5"}]})

    monkeypatch.setattr(stock, "SZSE_METRICS_RECHECK_LIMIT", 2)
    monkeypatch.setattr(stock.OfficialExchangeHttpClient, "_get_text_sync", request)
    first = asyncio.run(stock.sync_exchange_official_daily(db_tools=db))["sz"]
    assert [kind for kind, _, _ in calls] == ["history", "metrics"] * 4 + ["metrics"] * 2
    assert calls[-2:] == [("metrics", "000001", 108), ("metrics", "000003", 109)]
    assert list(db.rows) == ["sz000002", "sz000001"]
    assert db.rows["sz000001"]["raw_trading_json"] == BAR
    assert all(row["raw_metrics_json"]["lastDate"] == TODAY for row in db.rows.values())
    assert first["metrics_rechecks"] == 2 and first["metrics_recovered"] == 1
    assert first["failed_count"] == first["missing_count"] == 2
    calls.clear()
    second = asyncio.run(stock.sync_exchange_official_daily(db_tools=db))["sz"]
    assert [code for _, code, _ in calls] == ["000003", "000003", "000004", "000004"]
    assert second["resumed_count"] == 2 and second["row_count"] == 4
    assert second["failed_count"] == 0


@pytest.mark.parametrize("metrics_date", [None, "invalid", "2099-08-26"])
def test_unknown_or_future_metrics_are_not_retry_candidates(clock, monkeypatch, metrics_date):
    def request(client, url, params, headers):
        if url == stock.SZSE_OFFICIAL_HISTORY_URL:
            return json.dumps({"data": {"picupdata": [BAR]}})
        return json.dumps({"lastDate": metrics_date, "data": [{"now_syl": "5"}]})

    monkeypatch.setattr(stock.OfficialExchangeHttpClient, "_get_text_sync", request)
    db = FakeDb("000001")
    result = asyncio.run(stock.collect_exchange_official_rows(
        "SZ", asyncio.run(db.get_all_stock_info_rows()), TODAY, db_tools=db,
    ))
    assert result["metrics_rechecks"] == 0
    assert result["failed_count"] == 1 and not db.rows
