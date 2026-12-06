"""Unit tests for the official Umrah data cleaning (etl/umrah_monthly.py)."""

from datetime import date

import pandas as pd
import pytest

from etl.umrah_monthly import (build, gregorian_range, month_number, parse_record,
                               series_flags, to_int)


@pytest.mark.parametrize("raw, expected", [
    ("752,634 ", 752634),        # thousands separator + trailing space (1447 CSV)
    ("38,836", 38836),
    (38836, 38836),               # numeric cell (XLSX)
    ("2", 2),
])
def test_to_int_handles_text_numbers(raw, expected):
    assert to_int(raw) == expected


@pytest.mark.parametrize("name, number", [
    ("محرم", 1), ("ربيع الأول", 3), ("ربيع الاول", 3),
    ("جماد الأول", 5), ("جمادى الأولى", 5),          # spelling variants
    ("ذوالقعدة", 11), ("ذو القعدة", 11), ("ذوالحجة", 12), (" رمضان ", 9),
])
def test_month_names_and_variants(name, number):
    assert month_number(name) == number


def test_unknown_month_name_is_an_error():
    with pytest.raises(ValueError):
        month_number("شهر غلط")


def test_umm_al_qura_conversion_known_dates():
    # 1 Ramadan 1446 = 1 March 2025 ; 1 Muharram 1446 = 7 July 2024 (Umm al-Qura)
    assert gregorian_range(1446, 9)[0] == date(2025, 3, 1)
    assert gregorian_range(1446, 1)[0] == date(2024, 7, 7)
    # Dhu al-Hijjah wraps into the next Hijri year
    start, end = gregorian_range(1446, 12)
    assert (end - start).days + 1 in (29, 30)


def test_every_converted_month_lasts_29_or_30_days():
    for year in (1445, 1446, 1447, 1448):
        for month in range(1, 13):
            start, end = gregorian_range(year, month)
            assert (end - start).days + 1 in (29, 30), (year, month)


def test_parse_record_flags_rows_from_another_years_file():
    own = parse_record(["1447", "صفر", "965,324 "], "umrah_1447_in_month.csv", 1447)
    other = parse_record(["1446", "ذوالحجة", "35,552 "], "umrah_1447_in_month.csv", 1447)
    assert own["quality_flags"] == [] and own["entries"] == 965324
    assert other["quality_flags"] == ["row_from_other_year_file"]


def test_series_flags_outlier_and_year_on_year_drop():
    df = pd.DataFrame({
        "hijri_year":  [1446, 1446, 1446, 1447],
        "hijri_month": [8, 9, 11, 9],
        "entries":     [1_600_000, 1_270_000, 2, 700_000],
        "from_own_year_file": [True, True, True, True],
    })
    flags = series_flags(df)
    assert flags[2] == ["suspected_outlier"]           # 2 entries in a month
    assert flags[3] == ["partial_month_or_drop"]       # < 60% of the same month last year
    assert flags[0] == [] and flags[1] == []


def test_full_build_on_the_real_files():
    df = build()
    assert len(df) == 22                                # Dhu al-Hijjah 1445 .. Ramadan 1447
    assert df["period_start"].is_monotonic_increasing
    assert sum(1 for f in df["quality_flags"] if f) == 4
