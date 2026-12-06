"""
Static source 2: GASTAT Umrah statistics (General Authority for Statistics,
stats.gov.sa -> Statistics -> Umrah Statistics -> "XLS" button of each publication).

Raw files (data/raw/gastat/), downloaded manually from the GASTAT website and kept
exactly as published (only renamed to a clean, sortable name):
  gastat_umrah_<year>_annual_ar.xlsx       2016 .. 2023, one bulletin per year
  gastat_umrah_<year>_q<quarter>_ar.xlsx   2024 Q1 .. 2026 Q1, one bulletin per quarter

The publication changed THREE times, so the workbooks fall into three formats:

  year      calendar   what we take                                           dataset
  2016      Hijri      internal performers, Makkah region (household survey)  gastat_umrah_hijri
  2017-21   Hijri      external performers per Hijri month (source cited:     gastat_umrah_hijri
                       Ministry of Hajj and Umrah) + internal Makkah region
                       (survey estimates, 2019+ published with decimals)
  2022-23   Gregorian  external per month, internal Makkah per month,         gastat_umrah_gregorian
                       entry type shares for the year (2023 only)
  2024-26   Gregorian  same tables, published per quarter, shares per quarter gastat_umrah_gregorian

Provenance problems this script handles:
  - Sheet numbers change between years ("9" in 2024, "1.10" from 2025, "1." for the
    external table in 2017-21), and titles sit in row 1 or row 3, so tables are found
    by the words of their TITLE (first cell mentioning "معتمر"), never by position.
  - Labels are spelled differently: "جوا"/"جوي", "ربيع أول"/"ربيع الأول",
    "جمادى الثانية"/"جمادى الآخرة", "الذكور"/"ذكور", typos such as "حدول".
  - Column order: the 2017 and 2021 Hijri tables list months right-to-left with the total
    FIRST; 2019-20 list them left-to-right with the total LAST. Columns are mapped by
    the month name in the header, and the 12 months must add up to the published total.
  - The Hijri year a bulletin covers is not always printed (2017-19); it is taken from
    the bulletin year (2017 -> 1438 ...) and checked against any "14xx" in the sheet.
  - Internal performers before 2022 are survey estimates (decimals): kept, flagged
    "survey_estimate". Months with 0 external performers (Hajj season, COVID-19
    suspension from March 2020) are real zeros: kept, flagged "zero_reported".
  - 2025 Q4 adds a column of counts derived from the shares (fractional people): the
    share column is found by its header "التوزيع النسبي".
  - 2025+ workbooks add Madinah visitors tables with near-identical titles ("زوار"): skipped.

The same two functions are used by the batch run below and by the WebSocket
consumer, which receives these records one by one from the producer:
  extract_records(path)  workbook -> list of raw records (cells kept as text)
  parse_record(record)   one raw record -> clean Silver rows

Run:
    python etl/gastat_umrah.py                 # parse + report only
    set DATABASE_URL=postgresql://p13:PASSWORD@localhost:5432/makkah_tourism
    python etl/gastat_umrah.py                 # parse + report + load
"""

import calendar
import os
import re
import sys
from datetime import date
from pathlib import Path

import openpyxl

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
RAW = ROOT / "data" / "raw" / "gastat"

GREGORIAN_DATASET = "gastat_umrah_gregorian"
HIJRI_DATASET = "gastat_umrah_hijri"
PUBLISHER = "GASTAT"
FILE_RE = re.compile(r"^gastat_umrah_(\d{4})_(?:q([1-4])|annual)_ar\.xlsx$")
FIRST_GREGORIAN_YEAR = 2022            # bulletins before this use Hijri months
BULLETIN_HIJRI_YEAR = {2016: 1437, 2017: 1438, 2018: 1439, 2019: 1440, 2020: 1441, 2021: 1442}


def norm(s):
    """Unify spelling so variants compare equal: alef forms, alef maqsura, ta marbuta,
    tatweel and spaces."""
    s = str(s).strip().replace("ـ", "")
    s = re.sub(r"[إأآ]", "ا", s).replace("ى", "ي").replace("ة", "ه")
    return re.sub(r"\s+", "", s)


GREGORIAN_MONTHS = {
    "يناير": 1, "فبراير": 2, "مارس": 3, "أبريل": 4, "مايو": 5, "يونيو": 6, "يوليو": 7,
    "أغسطس": 8, "سبتمبر": 9, "أكتوبر": 10, "نوفمبر": 11, "ديسمبر": 12,
}
HIJRI_MONTHS = {
    1: ["محرم"], 2: ["صفر"],
    3: ["ربيع أول", "ربيع الأول"], 4: ["ربيع ثاني", "ربيع الثاني", "ربيع الآخر"],
    5: ["جمادى الأولى", "جمادى الأول", "جماد الأول"],
    6: ["جمادى الثانية", "جمادى الآخرة", "جماد الثاني", "جماد الآخر"],
    7: ["رجب"], 8: ["شعبان"], 9: ["رمضان"], 10: ["شوال"],
    11: ["ذو القعدة"], 12: ["ذو الحجة"],
}
ENTRY_TYPES = {"جوا": "air", "جوي": "air", "برا": "land", "بري": "land",
               "بحرا": "sea", "بحري": "sea"}

MONTH_LOOKUP = {norm(k): v for k, v in GREGORIAN_MONTHS.items()}
HIJRI_LOOKUP = {norm(n): m for m, names in HIJRI_MONTHS.items() for n in names}
ENTRY_LOOKUP = {norm(k): v for k, v in ENTRY_TYPES.items()}
TOTALS = {norm("الإجمالي"), norm("الجملة"), norm("المجموع")}
MAKKAH = norm("مكة المكرمة")
SHARE_HEADER = norm("التوزيع النسبي")

# A table is recognised when its title contains every "need" word and no "avoid" word.
GENDER_ONLY = ["الذكور", "الاناث", "المعتمرات"]
GREGORIAN_TABLES = {
    "external_by_month": {"need": ["الخارج", "الجنس", "الشهر"],
                          "avoid": ["زوار", "الفئات", "منافذ", "التاشيره"]},
    "entry_ports":       {"need": ["الخارج", "منافذ"], "avoid": ["زوار"], "optional": True},
    "internal_by_month": {"need": ["الداخل", "الشهر", "المناطق"],
                          "avoid": ["زوار", "السعودي"] + GENDER_ONLY},
}
HIJRI_TABLES = {
    "external_by_hijri_month": {"need": ["الخارج", "الشهر", "الفئات"],
                                "avoid": ["زوار"] + GENDER_ONLY, "optional": True},   # none in 2016
    "internal_by_hijri_month": {"need": ["الشهر", "المنطق"],
                                "avoid": ["زوار", "السعودي", "الخارج", "رمضان", "الاقامه"] + GENDER_ONLY},
}


def file_period(name):
    """'gastat_umrah_2025_q4_ar.xlsx' -> (2025, 4); annual bulletins -> (year, None)."""
    m = FILE_RE.match(name)
    if not m:
        raise ValueError(f"unexpected GASTAT file name {name!r}")
    return int(m.group(1)), (int(m.group(2)) if m.group(2) else None)


def sheet_title(ws):
    """The table title: first cell of the first 6 rows that mentions Umrah performers."""
    for row in ws.iter_rows(max_row=6, values_only=True):
        for v in row:
            if v not in (None, "") and "معتمر" in norm(v):
                return str(v).strip()
    return ""


def find_tables(wb, rules):
    """table name -> (sheet, title). Raises if a required table is missing or found twice."""
    found = {}
    for ws in wb.worksheets:
        t = norm(sheet_title(ws))
        for name, rule in rules.items():
            if all(norm(w) in t for w in rule["need"]) and not any(norm(w) in t for w in rule["avoid"]):
                if name in found:
                    raise ValueError(f"table {name} matched twice: {found[name][0].title} and {ws.title}")
                found[name] = (ws, sheet_title(ws))
    missing = {n for n in rules if n not in found and not rules[n].get("optional")}
    if missing:
        raise ValueError(f"tables not found: {sorted(missing)}")
    return found


def cells(row):
    return ["" if v is None else str(v).strip() for v in row]


def is_number(x):
    try:
        float(str(x).replace(",", ""))
        return str(x).strip() != ""
    except ValueError:
        return False


def month_columns(rows, lookup, minimum):
    """Header row with at least `minimum` month names -> {column index: month number}
    plus the column of the total ("الجملة"/"الإجمالي") if the same row has one."""
    for r in rows:
        cols = {i: lookup[norm(x)] for i, x in enumerate(r) if norm(x) in lookup}
        if len(cols) >= minimum:
            total = next((i for i, x in enumerate(r) if norm(x) in TOTALS), None)
            return cols, total
    return None, None


def extract_records(path):
    """Workbook -> raw records. Values stay text, exactly as in the cells."""
    path = Path(path)
    year, quarter = file_period(path.name)
    wb = openpyxl.load_workbook(path, read_only=True, data_only=True)
    out = []

    def add(table, ws, title, label, values, **extra):
        out.append({"file": path.name, "year": year, "quarter": quarter, "table": table,
                    "sheet": ws.title, "title": title, "label": label, "cells": values, **extra})

    if year < FIRST_GREGORIAN_YEAR:
        hijri_year = BULLETIN_HIJRI_YEAR[year]
        tables = find_tables(wb, HIJRI_TABLES)
        for table, (ws, title) in tables.items():
            rows = [cells(r) for r in ws.iter_rows(values_only=True)]
            printed = {int(y) for r in rows for x in r
                       for y in re.findall(r"(?<![\d.])(14[2-5]\d)\s*(?:هـ|ه\b|AH)", x)}
            if printed - {hijri_year}:
                raise ValueError(f"{path.name} {ws.title}: prints Hijri year {sorted(printed)}, "
                                 f"expected {hijri_year}")
            cols, total_col = month_columns(rows, HIJRI_LOOKUP, minimum=10)
            if cols is None:
                raise ValueError(f"{path.name} {ws.title}: Hijri month header not found")
            # the data row: the total row of the age-group table (external) or the Makkah
            # region row (internal). Its label may be in Arabic on the right or in English
            # on the left, so every cell is checked; header rows are skipped by requiring numbers.
            if table == "external_by_hijri_month":
                is_label = lambda x: norm(x) in TOTALS or x.strip().lower() == "total"   # noqa: E731
            else:
                is_label = lambda x: MAKKAH in norm(x) or x.strip().lower().startswith("makkah")  # noqa: E731
            row = next((r for r in rows if any(is_label(x) for x in r) and sum(is_number(x) for x in r) >= 5),
                       None)
            if row is None:
                raise ValueError(f"{path.name} {ws.title}: data row for {table} not found")
            published_total = row[total_col] if total_col is not None else ""
            for i, month in sorted(cols.items(), key=lambda kv: kv[1]):
                add(table, ws, title, f"{hijri_year}-{month:02d}", [row[i]],
                    hijri_year=hijri_year, hijri_month=month, published_total=published_total,
                    all_months=[row[j] for j in cols])
        return out

    tables = find_tables(wb, GREGORIAN_TABLES)

    # 1) external performers per month: label = month, cells = male, female, total
    ws, title = tables["external_by_month"]
    for row in ws.iter_rows(values_only=True):
        c = [x for x in cells(row) if x]
        if c and norm(c[0]) in MONTH_LOOKUP:
            add("external_by_month", ws, title, c[0], c[1:4])

    # 2) entry ports: label = entry type, cells = share. The share column is found by its
    #    header ("التوزيع النسبي"): 2025 Q4 inserts a column of counts before it.
    if "entry_ports" in tables:
        ws, title = tables["entry_ports"]
        rows = [cells(r) for r in ws.iter_rows(values_only=True)]
        header = next((r for r in rows if SHARE_HEADER in [norm(x) for x in r]), None)
        if header is None:
            raise ValueError(f"{path.name}: share column not found in {ws.title}")
        col = [norm(x) for x in header].index(SHARE_HEADER)
        for r in rows:
            if r and norm(r[0]) in ENTRY_LOOKUP:
                add("entry_ports", ws, title, r[0], [r[col]])

    # 3) internal performers, Makkah region: months are spread over 3 columns each
    ws, title = tables["internal_by_month"]
    rows = [cells(r) for r in ws.iter_rows(values_only=True)]
    header = next((r for r in rows if any(norm(x) in MONTH_LOOKUP for x in r)), None)
    makkah = next((r for r in rows if r and any(norm(x) == MAKKAH for x in r)), None)
    if header is None or makkah is None:
        raise ValueError(f"{path.name}: month header or Makkah row not found in {ws.title}")
    # quarterly bulletins: 3 columns per month (male, female, total);
    # annual bulletins 2022-23: 1 column per month (total only)
    positions = [i for i, h in enumerate(header) if norm(h) in MONTH_LOOKUP]
    width = positions[1] - positions[0] if len(positions) > 1 else 3
    for i in positions:
        add("internal_by_month", ws, title, header[i], makkah[i:i + width] if width == 3 else [makkah[i]])
    return out


def to_number(s):
    s = str(s).replace(",", "").replace("٬", "").strip()
    if s in ("", "-", "None"):
        raise ValueError(f"empty number {s!r}")
    return float(s)


def month_bounds(y, m):
    return date(y, m, 1), date(y, m, calendar.monthrange(y, m)[1])


def hijri_bounds(hy, hm):
    from hijridate import Hijri
    start = Hijri(hy, hm, 1).to_gregorian()
    nxt = Hijri(hy + (hm == 12), hm % 12 + 1, 1).to_gregorian()
    return date(start.year, start.month, start.day), date.fromordinal(
        date(nxt.year, nxt.month, nxt.day).toordinal() - 1)


def parse_record(r):
    """One raw record -> list of clean rows for silver.fact_official_stat."""
    year, quarter, table = int(r["year"]), r.get("quarter"), r["table"]
    base = {"publisher": PUBLISHER, "source_file": r["file"], "quality_flags": [],
            "hijri_year": None, "hijri_month": None}

    if table in ("external_by_hijri_month", "internal_by_hijri_month"):
        hy, hm = int(r["hijri_year"]), int(r["hijri_month"])
        value = to_number(r["cells"][0])
        flags = []
        months = [to_number(x) for x in r.get("all_months") or []]
        if r.get("published_total") and abs(sum(months) - to_number(r["published_total"])) > 1:
            raise ValueError(f"the 12 months add up to {sum(months):,.0f}, "
                             f"the bulletin prints {to_number(r['published_total']):,.0f}")
        if value != int(value):
            flags.append("survey_estimate")
        if value == 0:
            flags.append("zero_reported")
        start, end = hijri_bounds(hy, hm)
        external = table == "external_by_hijri_month"
        return [{**base, "source_dataset": HIJRI_DATASET, "period_start": start, "period_end": end,
                 "period_type": "hijri_month", "hijri_year": hy, "hijri_month": hm,
                 "entity_type": "kingdom" if external else "region",
                 "entity_name": "Saudi Arabia" if external else "Makkah Region",
                 "measure": "umrah_external_performers" if external else "umrah_internal_performers",
                 "value": round(value), "unit": "count", "quality_flags": flags}]

    base["source_dataset"] = GREGORIAN_DATASET
    if table == "entry_ports":
        mode = ENTRY_LOOKUP.get(norm(r["label"]))
        if mode is None:
            raise ValueError(f"unknown entry type {r['label']!r}")
        if quarter:
            start, end = date(year, 3 * quarter - 2, 1), month_bounds(year, 3 * quarter)[1]
        else:
            start, end = date(year, 1, 1), date(year, 12, 31)
        return [{**base, "period_start": start, "period_end": end,
                 "period_type": "quarter" if quarter else "year",
                 "entity_type": "kingdom", "entity_name": "Saudi Arabia",
                 "measure": f"umrah_external_share_{mode}", "value": to_number(r["cells"][0]),
                 "unit": "share"}]

    month = MONTH_LOOKUP.get(norm(r["label"]))
    if month is None:
        raise ValueError(f"unknown month {r['label']!r}")
    if quarter and not 3 * quarter - 2 <= month <= 3 * quarter:
        raise ValueError(f"month {month} is outside Q{quarter} of the file")
    if len(r["cells"]) >= 3:                                      # male, female, total
        male, female, total = (to_number(x) for x in r["cells"][:3])
        flags = [] if abs(male + female - total) < 0.5 else ["gender_split_mismatch"]
    else:                                                         # total only
        total, flags = to_number(r["cells"][0]), []
    start, end = month_bounds(year, month)
    if table == "external_by_month":
        entity_type, entity_name, measure = "kingdom", "Saudi Arabia", "umrah_external_performers"
    elif table == "internal_by_month":
        entity_type, entity_name, measure = "region", "Makkah Region", "umrah_internal_performers"
    else:
        raise ValueError(f"unknown table {table!r}")
    return [{**base, "period_start": start, "period_end": end, "period_type": "month",
             "entity_type": entity_type, "entity_name": entity_name, "measure": measure,
             "value": total, "unit": "count", "quality_flags": flags}]


UPSERT_SQL = """
    INSERT INTO silver.fact_official_stat
        (source_dataset, publisher, period_start, period_end, period_type, hijri_year, hijri_month,
         entity_type, entity_name, measure, value, unit, quality_flags, source_file)
    VALUES (%(source_dataset)s, %(publisher)s, %(period_start)s, %(period_end)s, %(period_type)s,
            %(hijri_year)s, %(hijri_month)s, %(entity_type)s, %(entity_name)s, %(measure)s,
            %(value)s, %(unit)s, %(quality_flags)s, %(source_file)s)
    ON CONFLICT (source_dataset, period_start, period_type, entity_name, measure)
    DO UPDATE SET value = EXCLUDED.value, period_end = EXCLUDED.period_end,
                  quality_flags = EXCLUDED.quality_flags, source_file = EXCLUDED.source_file,
                  loaded_at = now()
    WHERE (silver.fact_official_stat.value, silver.fact_official_stat.quality_flags)
          IS DISTINCT FROM (EXCLUDED.value, EXCLUDED.quality_flags)
"""


def upsert_rows(conn, rows):
    with conn.cursor() as cur:
        cur.executemany(UPSERT_SQL, list(rows))


def build():
    from validation.schemas import GastatStat, check
    rows, problems = [], []
    files = sorted(RAW.glob("gastat_umrah_*.xlsx"))
    for path in files:
        try:
            records = extract_records(path)
        except (ValueError, StopIteration) as e:
            problems.append(f"{path.name}: {e}")
            continue
        for rec in records:
            try:
                for row in parse_record(rec):
                    _, err = check(GastatStat, row)
                    if err:
                        raise ValueError(err)
                    rows.append(row)
            except ValueError as e:
                problems.append(f"{path.name} {rec['table']} {rec['label']}: {e}")
    print(f"{len(files)} workbooks, {len(rows)} clean rows, {len(problems)} rejected")
    for p in problems:
        print("  REJECTED", p)
    by = {}
    for r in rows:
        by.setdefault((r["source_dataset"], r["measure"]), []).append(r)
    for (ds, measure), rs in sorted(by.items()):
        rs.sort(key=lambda r: r["period_start"])
        print(f"\n{ds} / {measure}: {len(rs)} periods, {rs[0]['period_start']} .. {rs[-1]['period_end']}")
        for r in rs:
            v = f"{r['value']:.4f}" if r["unit"] == "share" else f"{r['value']:,.0f}"
            label = (f"{r['hijri_year']}-{r['hijri_month']:02d}" if r["hijri_year"]
                     else str(r["period_start"]))
            print(f"  {label:<10} {v:>12}  {','.join(r['quality_flags'])}")
    return rows


if __name__ == "__main__":
    data = build()
    url = os.getenv("DATABASE_URL")
    if url:
        import psycopg
        with psycopg.connect(url) as conn:
            upsert_rows(conn, data)
        print(f"\nupserted {len(data)} rows into silver.fact_official_stat")
