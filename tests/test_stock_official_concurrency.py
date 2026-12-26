"""Offline checks for the scheduled exchange-job profile, admission control and recovery."""
import asyncio
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import date, datetime, timedelta
import json
from unittest.mock import AsyncMock

import pytest

from akshare_project.collectors import stock
from akshare_project.core import official_pacing as pacing
from akshare_project.services import stock_temp_service


DAY = "2026-12-28"
PLAN = {"SH": {"rps": 6, "workers": 2}, "SZ": {"rps": 14, "workers": 4}}


@pytest.fixture
def profile(monkeypatch, tmp_path):
    monkeypatch.setattr(pacing, "get_state_path", lambda name, suffix: tmp_path / f"{name}.{suffix}")
    path = tmp_path / "stock_official_rate.json"
    path.write_text(json.dumps({"trade_date": DAY, **PLAN}))
    return path


def test_only_one_run_on_exact_local_day(profile):
    start = datetime(2026, 12, 28, 18, 30)
    assert pacing.claim_profile(DAY, start - timedelta(seconds=1)) is None
    assert pacing.claim_profile(DAY, start + timedelta(days=1)) is None
    assert pacing.claim_profile("2026-12-25", start) is None
    assert pacing.profile_status()["used"] is False
    assert pacing.claim_profile(DAY, start) == PLAN
    assert pacing.profile_status()["used"] is True
    assert pacing.claim_profile(DAY, start) is None


@pytest.mark.parametrize("content", [
    "{", "null", "{}", '["missing"]', "invalid",
    *[json.dumps({"trade_date": DAY, **PLAN, "SZ": {"rps": r, "workers": w}})
      for r, w in [(15, 4), (14, 5), (0, 1), (1, 0), (True, 1), (2, False), (0.1, 1)]],
])
def test_malformed_or_excessive_config_uses_legacy_pacing(profile, content):
    profile.write_text(content)
    assert pacing.profile_status() == {}


@pytest.mark.parametrize("kwargs,called", [
    ({}, False), ({"repair": True}, False), ({"scheduled": True}, True),
    ({"scheduled": True, "repair": True}, False),
    ({"scheduled": True, "selected_codes": ["000001"]}, False),
    ({"scheduled": True, "request_interval_seconds": 2}, False),
])
def test_profile_selected_inside_lock_only_for_full_schedule(monkeypatch, kwargs, called):
    claims = []
    entered = []

    class DB:
        init_pool = close = AsyncMock()

        @asynccontextmanager
        async def official_daily_lock(self):
            entered.append(1)
            yield
            entered.pop()

    def claim(day):
        assert entered
        claims.append(day)
        return PLAN

    run = AsyncMock()
    monkeypatch.setattr(stock, "DbTools", DB)
    monkeypatch.setattr(pacing, "claim_profile", claim)
    monkeypatch.setattr(stock, "_sync_official", run)
    today = date.today().isoformat()
    asyncio.run(stock.sync_exchange_official_daily(target_date=today, **kwargs))
    assert claims == ([today] if called else [])
    assert run.await_args.args[-1] == (PLAN if called else None)


@pytest.mark.parametrize("payload,expected", [
    ({"target_date": DAY}, 200),
    ({"target_date": DAY, "scheduled": True}, 200),
    ({"target_date": DAY, "repair": True}, 200),
    ({"scheduled": True}, 400),
    ({"target_date": DAY, "scheduled": 1}, 400),
    ({"target_date": DAY, "scheduled": True, "repair": True}, 400),
    ({"target_date": DAY, "rps": 20}, 400),
])
def test_official_route_does_not_accept_client_rate(payload, expected):
    handler = object.__new__(stock_temp_service.StockTempHandler)
    statuses = []
    handler._send_json = lambda status, data: statuses.append(status)
    route = stock_temp_service.DAILY_ROUTES["/collect-stock-exchange-official-daily"]
    run = AsyncMock(return_value={})
    handler._run_daily_route(replace(route, handler=run, direct_network=False), payload)
    assert statuses == [expected]
    if expected == 200:
        run.assert_awaited_once_with(**payload)
    else:
        run.assert_not_called()


def test_market_queue_rechecks_stop_and_global_cooldown_after_sleep():
    async def run(stop):
        now = [500]
        sleeps = []

        async def pause(delay):
            sleeps.append(delay)
            now[0] += delay
            if len(sleeps) == 1:
                if stop:
                    limiter.stop("HTTP 429")
                else:
                    limiter.defer(4)

        limiter = stock.OfficialExchangeRateLimiter(0.1, pause, lambda: now[0])
        await limiter.wait()
        if stop:
            with pytest.raises(TimeoutError, match="429"):
                await limiter.wait()
        else:
            await limiter.wait()
            assert now[0] == pytest.approx(504.1)

    asyncio.run(run(True))
    asyncio.run(run(False))


def test_market_workers_share_budget_sessions_and_phase_barrier(monkeypatch):
    today = date.today().isoformat()
    bar = [today, "10", "11", "9", "12", "1", "10", "300", "345600"]
    rows = [{"stock_code": f"{i:06d}", "prefixed_code": f"sz{i:06d}"} for i in range(1, 13)]
    in_use, sessions, prices, synced = set(), set(), set(), set()
    order = []
    peak = [0]

    class DB:
        async def upsert_stock_exchange_official_daily_data(self, records):
            [row] = records
            await asyncio.sleep(0)
            bucket = prices if row["pe_rate"] is None else synced
            assert row["stock_code"] not in bucket
            bucket.add(row["stock_code"])
            return 1

    async def fake_request(client, url, params, headers):
        session = id(client.session)
        assert session not in in_use
        sessions.add(session)
        in_use.add(session)
        peak[0] = max(peak[0], len(in_use))
        order.append(url)
        await asyncio.sleep(0.105)
        in_use.remove(session)
        if url == stock.SZSE_OFFICIAL_HISTORY_URL:
            return json.dumps({"data": {"picupdata": [bar]}})
        assert len(prices) == len(rows)
        return json.dumps({"lastDate": today, "data": [{k: "1.2" for k in stock.official_daily.SZ_FIELDS}]})

    monkeypatch.setattr(stock.OfficialExchangeHttpClient, "_request", fake_request)
    result = asyncio.run(stock.collect_exchange_official_rows("SZ", rows, today, DB(), plan=PLAN["SZ"]))
    assert result["failed_count"] == 0 and result["write_count"] == len(rows) * 2
    assert len(prices) == len(synced) == len(rows)
    assert 1 < peak[0] <= len(sessions) <= 4
    assert order == [stock.SZSE_OFFICIAL_HISTORY_URL] * 12 + [stock.SZSE_OFFICIAL_KEY_INDEX_URL] * 12
    assert result["pacing"]["peak_1s"] <= 14
    assert result["pacing"]["rps_cap"] == 14
    assert result["pacing"]["interval_ms"] * 14 == pytest.approx(1040, abs=0.01)
    for stats in result["requests"].values():
        assert stats["http"] == {"200": 12}
        assert 0 < stats["p50_ms"] <= stats["p95_ms"] <= stats["p99_ms"]


@pytest.mark.parametrize("headers", [{"ratelimit-remaining": "0"}, {"x-ratelimit-remaining": "0"},
                                     {"ratelimit": '"default";r=0;t=100'}, {"retry-after": "125"}])
def test_success_with_exhausted_budget_stops_waiters(monkeypatch, headers):
    request = AsyncMock(return_value=("{}", 200, headers))
    monkeypatch.setattr(stock.OfficialExchangeHttpClient, "_request", request)
    result = asyncio.run(stock.collect_exchange_official_rows(
        "SZ", [{"stock_code": f"{i:06d}"} for i in range(1, 21)], DAY, plan=PLAN["SZ"]))
    assert request.await_count == 1 and result["stopped_reason"]
    assert result["requests"]["getHistoryData"]["quota"] == headers


def test_only_rate_headers_recorded():
    assert pacing.quota_headers({"X-RateLimit-Limit": "3", "Set-Cookie": "s", "Cookie": "abc",
                                 "Retry-After": "10"}) == {"x-ratelimit-limit": "3", "retry-after": "10"}
