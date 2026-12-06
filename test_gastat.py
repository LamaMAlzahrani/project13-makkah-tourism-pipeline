"""GASTAT quarterly Umrah workbooks: table detection and cleaning."""

from datetime import date

import pytest

from etl import gastat_umrah as g
from validation.schemas import GastatStat, GastatStreamRecord, check

FILES = sorted(g.RAW.glob("gastat_umrah_*.xlsx"))
QUARTERLY = [f for f in FILES if "_q" in f.name]
ANNUAL = [f for f in FILES if "_annual_" in f.name]


def rec(table, label, cells, year=2025, quarter=4):
    return {"file": f"gastat_umrah_{year}_q{quarter}_ar.xlsx", "year": year, "quarter": quarter,
            "table": table, "label": label, "cells": cells}


def test_spelling_variants_are_equal():
    assert g.ENTRY_LOOKUP[g.norm("جوا")] == g.ENTRY_LOOKUP[g.norm("جوي")] == "air"
    assert g.MONTH_LOOKUP[g.norm("أغسطس")] == g.MONTH_LOOKUP[g.norm("اغسطس")] == 8


def test_month_row_becomes_one_clean_row():
    [row] = g.parse_record(rec("external_by_month", "أكتوبر", ["900", "100", "1000"]))
    assert row["value"] == 1000 and row["period_start"] == date(2025, 10, 1)
    assert row["period_end"] == date(2025, 10, 31) and row["quality_flags"] == []


def test_gender_split_mismatch_is_flagged():
    [row] = g.parse_record(rec("external_by_month", "نوفمبر", ["900", "100", "1500"]))
    assert row["quality_flags"] == ["gender_split_mismatch"]


def test_month_outside_the_file_quarter_is_refused():
    with pytest.raises(ValueError, match="outside Q4"):
        g.parse_record(rec("external_by_month", "يناير", ["1", "1", "2"]))


def test_entry_share_covers_the_whole_quarter():
    [row] = g.parse_record(rec("entry_ports", "بري", ["0.1227"]))
    assert row["measure"] == "umrah_external_share_land" and row["unit"] == "share"
    assert (row["period_start"], row["period_end"]) == (date(2025, 10, 1), date(2025, 12, 31))
    assert check(GastatStat, row)[1] is None


def test_count_read_as_share_is_rejected():
    [row] = g.parse_record(rec("entry_ports", "جوي", ["4976861.1725"]))
    assert "between 0 and 1" in check(GastatStat, row)[1]


def test_stream_message_schema():
    msg = {"type": "record", "dataset": "gastat", "row_number": 1, **rec("entry_ports", "جوي", ["0.8"])}
    assert check(GastatStreamRecord, msg)[1] is None
    assert check(GastatStreamRecord, {**msg, "file": "other.xlsx"})[1]


@pytest.mark.skipif(not QUARTERLY, reason="GASTAT workbooks not present")
def test_every_quarterly_workbook_gives_three_months_and_three_shares():
    for path in QUARTERLY:
        records = g.extract_records(path)
        tables = [r["table"] for r in records]
        assert tables.count("external_by_month") == 3, path.name
        assert tables.count("internal_by_month") == 3, path.name
        assert tables.count("entry_ports") == 3, path.name
        shares = [float(r["cells"][0]) for r in records if r["table"] == "entry_ports"]
        assert abs(sum(shares) - 1) < 0.01, path.name


def test_annual_file_names_and_years():
    assert g.file_period("gastat_umrah_2019_annual_ar.xlsx") == (2019, None)
    assert g.BULLETIN_HIJRI_YEAR[2019] == 1440


def test_hijri_month_spellings():
    assert g.HIJRI_LOOKUP[g.norm("ربيع أول")] == g.HIJRI_LOOKUP[g.norm("ربيع الأول")] == 3
    assert g.HIJRI_LOOKUP[g.norm("جمادى الثانية")] == g.HIJRI_LOOKUP[g.norm("جمادى الآخرة")] == 6


def test_hijri_months_must_add_up_to_the_printed_total():
    r = {"file": "gastat_umrah_2019_annual_ar.xlsx", "year": 2019, "quarter": None,
         "table": "external_by_hijri_month", "label": "1440-09", "cells": ["100"],
         "hijri_year": 1440, "hijri_month": 9, "all_months": ["100", "50"], "published_total": "999"}
    with pytest.raises(ValueError, match="add up"):
        g.parse_record(r)
    [row] = g.parse_record({**r, "published_total": "150"})
    assert row["period_type"] == "hijri_month" and row["value"] == 100
    assert (row["period_end"] - row["period_start"]).days + 1 in (29, 30)


def test_survey_decimals_and_zero_months_are_flagged():
    r = {"file": "gastat_umrah_2020_annual_ar.xlsx", "year": 2020, "quarter": None,
         "table": "internal_by_hijri_month", "label": "1441-03", "cells": ["129284.4"],
         "hijri_year": 1441, "hijri_month": 3}
    assert g.parse_record(r)[0]["quality_flags"] == ["survey_estimate"]
    assert g.parse_record({**r, "cells": ["0"]})[0]["quality_flags"] == ["zero_reported"]


@pytest.mark.skipif(not ANNUAL, reason="GASTAT annual workbooks not present")
def test_every_annual_workbook_parses_and_reversed_columns_map_right():
    by_label = {}
    for path in ANNUAL:
        for rec in g.extract_records(path):
            for row in g.parse_record(rec):           # raises if the months do not add up
                assert check(GastatStat, row)[1] is None, (path.name, rec["label"])
                by_label[(rec["table"], rec["label"])] = row["value"]
    # 2017 bulletin lists months right-to-left with the total first; Ramadan 1438:
    assert by_label[("external_by_hijri_month", "1438-09")] == 946265
    # 2019 bulletin lists them left-to-right with the total last; Ramadan 1440:
    assert by_label[("external_by_hijri_month", "1440-09")] == 1156070
