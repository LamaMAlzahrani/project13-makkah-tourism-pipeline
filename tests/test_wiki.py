"""Unit tests for the Wikipedia pageview transformations (etl/wiki_pageviews.py)."""

from datetime import date

import pandas as pd

from etl.wiki_pageviews import daily_frame, items_to_series


def test_timestamps_without_time_zone_are_read_as_utc_days():
    s = items_to_series({"items": [{"timestamp": "2026110100", "views": 10},
                                   {"timestamp": "2026110200", "views": 20}]})
    assert list(s.index) == [date(2026, 11, 1), date(2026, 11, 2)]
    assert list(s.values) == [10, 20]


def test_empty_or_missing_payload_gives_empty_series():
    assert items_to_series(None).empty
    assert items_to_series({"items": []}).empty


def test_days_omitted_by_the_api_are_filled_with_zero_and_marked():
    direct = pd.Series([10, 30], index=[date(2026, 11, 1), date(2026, 11, 3)])
    out = daily_frame(direct, pd.Series(dtype="int64"), date(2026, 11, 1), date(2026, 11, 3))
    assert list(out["views"]) == [10, 0, 30]
    assert list(out["is_zero_filled"]) == [False, True, False]


def test_redirect_views_are_added_and_kept_separately():
    # the French article was renamed: old title before, new title after
    direct = pd.Series([50], index=[date(2025, 7, 17)])
    via = pd.Series([40], index=[date(2025, 7, 16)])
    out = daily_frame(direct, via, date(2025, 7, 16), date(2025, 7, 17))
    assert list(out["views"]) == [40, 50]
    assert list(out["views_direct"]) == [0, 50]
    assert list(out["views_via_redirects"]) == [40, 0]
    assert not out["is_zero_filled"].any()          # a day with views under any title is not empty
