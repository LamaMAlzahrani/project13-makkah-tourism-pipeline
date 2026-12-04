"""Unit tests for the validation schemas (validation/schemas.py)."""

import json
from pathlib import Path

from validation.schemas import (BusEtaItem, UmrahMonth, UmrahStreamRecord,
                                WikiPageviewItem, check)

SAMPLE = json.loads((Path(__file__).parent / "fixtures" / "eta_sample.json").read_text(encoding="utf-8"))
REAL_ITEMS = [item for items in SAMPLE.values() for item in items]


def test_real_bus_items_are_valid():
    for item in REAL_ITEMS:
        model, error = check(BusEtaItem, item)
        assert error is None, error


def test_bus_item_stop_index_outside_route_is_refused():
    bad = {**REAL_ITEMS[0], "stopIndex": 9, "stopCount": 3}
    _, error = check(BusEtaItem, bad)
    assert "outside route" in error


def test_bus_item_without_time_zone_is_refused():
    bad = {**REAL_ITEMS[0], "scheduledDeparture": "2026-11-10T09:56:00"}
    _, error = check(BusEtaItem, bad)
    assert "time zone" in error


def test_bus_item_absurd_realtime_estimate_is_refused():
    bad = {**REAL_ITEMS[0], "realtime": True,
           "scheduledDeparture": "2026-11-10T09:00:00+0000",
           "realtimeDeparture": "2026-11-10T14:00:00+0000"}
    _, error = check(BusEtaItem, bad)
    assert "2 hours" in error


def test_bus_item_unknown_extra_field_is_tolerated():
    _, error = check(BusEtaItem, {**REAL_ITEMS[0], "newUpstreamField": 1})
    assert error is None


WIKI_OK = {"project": "en.wikipedia", "article": "Mecca", "granularity": "daily",
           "timestamp": "2026110100", "agent": "user", "views": 4321}


def test_wiki_item_valid():
    assert check(WikiPageviewItem, WIKI_OK)[1] is None


def test_wiki_crawler_traffic_is_refused():
    _, error = check(WikiPageviewItem, {**WIKI_OK, "agent": "spider"})
    assert error and "agent" in error


def test_wiki_negative_views_are_refused():
    assert check(WikiPageviewItem, {**WIKI_OK, "views": -1})[1]


def test_umrah_stream_record_from_unknown_file_is_refused():
    msg = {"type": "record", "file": "hacked.csv", "file_year": 1447,
           "row_number": 1, "values": ["1447", "صفر", "5"]}
    _, error = check(UmrahStreamRecord, msg)
    assert "unknown source file" in error


def test_umrah_month_must_last_29_or_30_days():
    ok = {"hijri_year": 1447, "hijri_month": 2, "entries": 965324,
          "period_start": "2025-07-26", "period_end": "2025-08-23"}
    assert check(UmrahMonth, ok)[1] is None
    bad = {**ok, "period_end": "2025-09-23"}
    assert "29 or 30 days" in check(UmrahMonth, bad)[1]
