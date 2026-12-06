"""
Static source: Umrah performers entering, by Hijri month (Ministry of Hajj and Umrah,
published on the Saudi Open Data Portal, open.data.gov.sa).

Raw files (data/raw/), downloaded manually by a team member inside Saudi Arabia,
because the portal blocks automated access and is unreachable from Egypt:
  umrah_1446_with_month.csv  + umrah_1446_by_month.xlsx   (dataset "عدد دخول المعتمرين في عام 1446 حسب الأشهر")
  umrah_1447_in_month.csv    + umrah_1447_by_month.xlsx   (dataset "عدد دخول المعتمرين في عام 1447 حسب الأشهر")

What this script does (Bronze -> Silver):
  1. Reads every CSV and XLSX file and checks that each CSV/XLSX pair holds the same numbers.
  2. Normalises the messy layout: different header spellings, trailing spaces,
     numbers stored as text with thousands separators ("752,634 ").
  3. Maps Arabic Hijri month names to month numbers (accepts spelling variants).
  4. Converts each Hijri month to its Gregorian start/end dates with the official
     Umm al-Qura calendar (hijridate library).
  5. Flags data-quality problems instead of silently fixing them:
       - row_from_other_year_file : a row whose Hijri year differs from the file's year
       - suspected_outlier        : a value below 1% of the series median
       - partial_month_or_drop    : a value below 60% of the same month one year earlier
  6. Reports gaps (months missing between the first and last published month).
  7. Writes data/clean/umrah_entries_monthly.csv, and optionally upserts it into
     PostgreSQL (silver.fact_official_stat) when DATABASE_URL is set.

Run:
    pip install pandas openpyxl hijridate psycopg[binary]
    python etl/umrah_monthly.py                      # clean + report only
    set DATABASE_URL=postgresql://p13:PASSWORD@localhost:5432/makkah_tourism
    python etl/umrah_monthly.py                      # clean + report + load
"""

import os
import re
import sys
from pathlib import Path

import pandas as pd
from hijridate import Hijri

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))      # so "validation" imports work when run as a script
RAW = ROOT / "data" / "raw"
CLEAN = ROOT / "data" / "clean"

SOURCE_DATASET = "moh_umrah_entries_by_hijri_month"
PUBLISHER = "Ministry of Hajj and Umrah"

# file -> the Hijri year the dataset claims to cover (from its title)
FILES = {
    "umrah_1446_with_month.csv": 1446,
    "umrah_1446_by_month.xlsx": 1446,
    "umrah_1447_in_month.csv": 1447,
    "umrah_1447_by_month.xlsx": 1447,
}

# Arabic month names -> number. Several spellings are accepted because
# publishers write them differently (with/without spaces, alif maqsura, etc.).
MONTHS = {
    1: ["محرم"],
    2: ["صفر"],
    3: ["ربيع الأول", "ربيع الاول"],
    4: ["ربيع الثاني", "ربيع الآخر", "ربيع الاخر"],
    5: ["جماد الأول", "جمادى الأولى", "جمادى الاولى", "جماد الاول"],
    6: ["جماد الثاني", "جمادى الآخرة", "جمادى الاخرة", "جماد الآخر", "جماد الاخر"],
    7: ["رجب"],
    8: ["شعبان"],
    9: ["رمضان"],
    10: ["شوال"],
    11: ["ذوالقعدة", "ذو القعدة"],
    12: ["ذوالحجة", "ذو الحجة"],
}


def _norm_text(s):
    """Remove spaces/tatweel and unify alef forms so spelling variants compare equal."""
    s = str(s).strip().replace("ـ", "")
    s = re.sub(r"[إأآ]", "ا", s)
    s = s.replace("ى", "ي")
    return re.sub(r"\s+", "", s)


MONTH_LOOKUP = {_norm_text(name): num for num, names in MONTHS.items() for name in names}


def month_number(name):
    key = _norm_text(name)
    if key not in MONTH_LOOKUP:
        raise ValueError(f"Unknown Hijri month name: {name!r}")
    return MONTH_LOOKUP[key]


def to_int(value):
    """'752,634 ' -> 752634 ; 38836 -> 38836"""
    return int(re.sub(r"[^\d]", "", str(value)))


def read_file(path):
    """Read one CSV/XLSX file into columns: hijri_year, month_name, entries."""
    if path.suffix == ".csv":
        df = pd.read_csv(path, encoding="utf-8-sig", dtype=str)   # utf-8-sig strips the BOM
    else:
        df = pd.read_excel(path, dtype=str)
    # Headers differ between files ("السنة بالهجري " vs "السنة الهجرية ") -> use positions
    df = df.iloc[:, :3]
    df.columns = ["hijri_year", "month_name", "entries"]
    df = df.dropna(how="all")
    df["hijri_year"] = df["hijri_year"].map(to_int)
    df["month_name"] = df["month_name"].str.strip()
    df["entries"] = df["entries"].map(to_int)
    df["hijri_month"] = df["month_name"].map(month_number)
    df["source_file"] = path.name
    df["file_year"] = FILES[path.name]
    return df


def check_pairs(frames):
    """Each dataset ships the same table as CSV and XLSX: they must agree."""
    problems = []
    by_year = {}
    for name, df in frames.items():
        by_year.setdefault(FILES[name], []).append((name, df))
    for year, pair in by_year.items():
        if len(pair) != 2:
            continue
        (n1, a), (n2, b) = pair
        cols = ["hijri_year", "hijri_month", "entries"]
        if not a[cols].reset_index(drop=True).equals(b[cols].reset_index(drop=True)):
            problems.append(f"{n1} and {n2} disagree")
    return problems


def gregorian_range(year, month):
    start = Hijri(year, month, 1).to_gregorian()
    nxt = Hijri(year + (month == 12), month % 12 + 1, 1).to_gregorian()
    end = pd.Timestamp(nxt.isoformat()) - pd.Timedelta(days=1)
    return pd.Timestamp(start.isoformat()).date(), end.date()


def series_flags(df):
    """Quality flags for every row. Needs the whole series (median, previous year).
    df columns: hijri_year, hijri_month, entries, from_own_year_file."""
    median = df["entries"].median()
    prev = df.set_index(["hijri_year", "hijri_month"])["entries"]
    flags = []
    for _, r in df.iterrows():
        f = []
        if not r["from_own_year_file"]:
            f.append("row_from_other_year_file")
        if r["entries"] < 0.01 * median:
            f.append("suspected_outlier")
        last_year = prev.get((r["hijri_year"] - 1, r["hijri_month"]))
        if last_year is not None and r["entries"] < 0.6 * last_year:
            f.append("partial_month_or_drop")
        flags.append(f)
    return flags


def parse_record(values, file_name, file_year):
    """One raw row (list of cell values, as in the file) -> clean dict.
    Used by the WebSocket consumer, which receives the files row by row."""
    year, month_name, entries = values[0], values[1], values[2]
    hijri_year, hijri_month = to_int(year), month_number(month_name)
    start, end = gregorian_range(hijri_year, hijri_month)
    return {
        "hijri_year": hijri_year, "hijri_month": hijri_month,
        "month_name": str(month_name).strip(), "entries": to_int(entries),
        "period_start": start, "period_end": end,
        "source_file": file_name, "file_year": file_year,
        "from_own_year_file": hijri_year == file_year,
        # series-level flags are added later by recompute_flags()
        "quality_flags": [] if hijri_year == file_year else ["row_from_other_year_file"],
    }


UPSERT_SQL = """
    INSERT INTO silver.fact_official_stat
        (source_dataset, publisher, period_start, period_end, period_type,
         hijri_year, hijri_month, entity_type, entity_name, measure, value,
         quality_flags, source_file)
    VALUES (%s, %s, %s, %s, 'hijri_month', %s, %s, 'region', 'Makkah Region',
            'umrah_performers_entering', %s, %s, %s)
    ON CONFLICT (source_dataset, period_start, period_type, entity_name, measure)
    DO UPDATE SET value = EXCLUDED.value,
                  period_end = EXCLUDED.period_end,
                  quality_flags = EXCLUDED.quality_flags,
                  source_file = EXCLUDED.source_file,
                  loaded_at = now()
    -- never let a copy from another year's file overwrite the month's own-year copy
    WHERE NOT (EXCLUDED.quality_flags @> ARRAY['row_from_other_year_file']
               AND NOT silver.fact_official_stat.quality_flags @> ARRAY['row_from_other_year_file'])
"""


def upsert_rows(conn, rows):
    """rows: iterable of dicts/namedtuples with the clean columns."""
    params = []
    for r in rows:
        g = r.get if isinstance(r, dict) else (lambda k, r=r: getattr(r, k))
        params.append((SOURCE_DATASET, PUBLISHER, g("period_start"), g("period_end"),
                       int(g("hijri_year")), int(g("hijri_month")), int(g("entries")),
                       list(g("quality_flags")), g("source_file")))
    with conn.cursor() as cur:
        cur.executemany(UPSERT_SQL, params)
    return len(params)


def recompute_flags(conn):
    """Re-derive all quality flags from the rows now in the database."""
    with conn.cursor() as cur:
        cur.execute("""
            SELECT stat_id, hijri_year, hijri_month, value,
                   NOT quality_flags @> ARRAY['row_from_other_year_file']
            FROM silver.fact_official_stat
            WHERE source_dataset = %s""", (SOURCE_DATASET,))
        rows = cur.fetchall()
        if not rows:
            return 0
        df = pd.DataFrame(rows, columns=["stat_id", "hijri_year", "hijri_month",
                                         "entries", "from_own_year_file"])
        df["entries"] = df["entries"].astype(float)
        df["flags"] = series_flags(df)
        cur.executemany("UPDATE silver.fact_official_stat SET quality_flags = %s WHERE stat_id = %s",
                        [(f, int(i)) for f, i in zip(df["flags"], df["stat_id"])])
    return len(rows)


def build():
    frames = {name: read_file(RAW / name) for name in FILES}

    print("=" * 70)
    print("1) CSV vs XLSX consistency")
    print("=" * 70)
    problems = check_pairs(frames)
    print("  all pairs identical" if not problems else "\n".join("  " + p for p in problems))

    # Use the CSV of each pair as the primary copy
    df = pd.concat([f for n, f in frames.items() if n.endswith(".csv")], ignore_index=True)

    # Duplicate months across files: keep the copy from the file of that year if possible
    df["from_own_year_file"] = df["hijri_year"] == df["file_year"]
    df = (df.sort_values("from_own_year_file", ascending=False)
            .drop_duplicates(["hijri_year", "hijri_month"])
            .sort_values(["hijri_year", "hijri_month"])
            .reset_index(drop=True))

    # Gregorian dates (Umm al-Qura)
    rng = [gregorian_range(y, m) for y, m in zip(df["hijri_year"], df["hijri_month"])]
    df["period_start"] = [r[0] for r in rng]
    df["period_end"] = [r[1] for r in rng]

    df["quality_flags"] = series_flags(df)

    # Same validation schema as the WebSocket consumer: invalid months are dropped
    from validation.schemas import UmrahMonth, check
    errors = {i: check(UmrahMonth, r.to_dict())[1] for i, r in df.iterrows()}
    bad = {i: e for i, e in errors.items() if e}
    for i, e in bad.items():
        print(f"  REJECTED {df.loc[i, 'hijri_year']}-{df.loc[i, 'hijri_month']:02d}: {e}")
    df = df.drop(index=list(bad)).reset_index(drop=True)

    print("\n" + "=" * 70)
    print("2) Clean monthly series")
    print("=" * 70)
    show = df[["hijri_year", "hijri_month", "month_name", "period_start", "period_end",
               "entries", "source_file", "quality_flags"]]
    print(show.to_string(index=False))

    print("\n" + "=" * 70)
    print("3) Gaps (months missing between first and last published month)")
    print("=" * 70)
    first = (df["hijri_year"].iloc[0], df["hijri_month"].iloc[0])
    last = (df["hijri_year"].iloc[-1], df["hijri_month"].iloc[-1])
    have = set(zip(df["hijri_year"], df["hijri_month"]))
    y, m, missing = *first, []
    while (y, m) <= last:
        if (y, m) not in have:
            missing.append(f"{y}-{m:02d}")
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)
    print("  none" if not missing else "  missing: " + ", ".join(missing))
    print(f"  series covers {first[0]}-{first[1]:02d} .. {last[0]}-{last[1]:02d} "
          f"({df['period_start'].min()} .. {df['period_end'].max()})")

    CLEAN.mkdir(parents=True, exist_ok=True)
    out = df.assign(quality_flags=df["quality_flags"].map(lambda f: ";".join(f)))
    out = out[["hijri_year", "hijri_month", "month_name", "period_start", "period_end",
               "entries", "quality_flags", "source_file"]]
    out.to_csv(CLEAN / "umrah_entries_monthly.csv", index=False, encoding="utf-8-sig")
    print(f"\n  written: {CLEAN / 'umrah_entries_monthly.csv'}")
    return df


def load(df, url):
    import psycopg

    with psycopg.connect(url) as conn:
        n = upsert_rows(conn, df.itertuples())
    print(f"  upserted {n} rows into silver.fact_official_stat")


if __name__ == "__main__":
    data = build()
    url = os.getenv("DATABASE_URL")
    if url:
        load(data, url)
    else:
        print("  (DATABASE_URL not set: skipped database load)", file=sys.stderr)
