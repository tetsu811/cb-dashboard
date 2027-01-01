"""TWSE session dates shared by the Taiwan dashboard jobs."""

import json
from datetime import date, datetime, timedelta
from functools import lru_cache
from pathlib import Path
from zoneinfo import ZoneInfo

import requests


TAIPEI = ZoneInfo("Asia/Taipei")
HOLIDAYS_URL = "https://openapi.twse.com.tw/v1/holidaySchedule/holidaySchedule"
BREADTH_HISTORY = Path(__file__).with_name("market_breadth_ma_latest.json")


@lru_cache
def known_sessions():
    """Use the existing official close history for dates it covers."""
    if not BREADTH_HISTORY.exists():
        return frozenset()
    data = json.loads(BREADTH_HISTORY.read_text(encoding="utf-8"))
    return frozenset(date.fromisoformat(row["date"]) for row in data["series"])


@lru_cache
def exchange_holidays(year):
    response = requests.get(HOLIDAYS_URL, timeout=15)
    response.raise_for_status()
    rows = response.json()
    if not isinstance(rows, list):
        raise ValueError("TWSE returned an invalid holiday calendar")
    roc_year = str(year - 1911)
    calendar = {}
    for row in rows:
        raw = str(row["Date"])
        if len(raw) == len(roc_year) + 4 and raw.startswith(roc_year):
            day = date(year, int(raw[-4:-2]), int(raw[-2:]))
            name = str(row["Name"])
            calendar[day] = any(marker in name for marker in ("開始交易日", "最後交易日"))
    if not calendar:
        raise ValueError(f"TWSE holiday calendar for {year} was not available")
    return calendar


def is_trading_day(day):
    if day.weekday() >= 5:
        return False
    known = known_sessions()
    if known and min(known) <= day <= max(known):
        return day in known
    return exchange_holidays(day.year).get(day, True)


def trading_day_on_or_before(day):
    while not is_trading_day(day):
        day -= timedelta(days=1)
    return day


def report_date(cutoff, now=None):
    now = now or datetime.now(TAIPEI)
    candidate = now.date() - timedelta(days=now.time() < cutoff)
    return trading_day_on_or_before(candidate)
