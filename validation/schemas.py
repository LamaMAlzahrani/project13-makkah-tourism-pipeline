"""
Validation schemas for every source (Pydantic models).

Each incoming record is checked against the schema of its source BEFORE it can
reach the Silver layer. A record that fails is not loaded: it is written to
ops.rejected_record with the exact reason, and the rest of the batch continues.
The raw response itself always stays untouched in Bronze.

Schemas:
  BusEtaItem        one element of a Makkah Bus ETA response (per trip and stop)
  WikiPageviewItem  one day of one article from the Wikimedia Pageviews API
  UmrahStreamRecord one message received from the WebSocket producer
  UmrahMonth        one cleaned official month (after Hijri -> Gregorian conversion)
  GastatStreamRecord / GastatStat   GASTAT quarterly Umrah table rows (raw message / clean value)
  OpenSkyResponse / OpenSkyState    OpenSky /states/all response and one aircraft state vector
  AdsbfiResponse / AdsbfiAircraft   adsb.fi response and one aircraft (second ADS-B network)

DB constraints (PRIMARY KEY, FOREIGN KEY, CHECK) are a second line of defence.
"""

from datetime import date, datetime, timedelta
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator, model_validator

KNOWN_UMRAH_FILES = {"umrah_1446_with_month.csv", "umrah_1447_in_month.csv"}


class BusEtaItem(BaseModel):
    """GET /mtbp/service/ui/eta/stop/{stopId}/{unixTime}/{maxResults}"""
    model_config = ConfigDict(extra="allow")          # new upstream fields are tolerated

    stopId: str = Field(pattern=r"^Makkah Bus:\d+-\d+$")
    stopIndex: int = Field(ge=0)
    stopCount: int = Field(ge=2)
    tripId: str = Field(pattern=r"^Makkah Bus:\d+$")
    routeId: str = Field(pattern=r"^Makkah Bus:\w+$")
    scheduledDeparture: datetime
    realtimeDeparture: datetime
    realtime: bool

    @field_validator("scheduledDeparture", "realtimeDeparture")
    @classmethod
    def must_have_timezone(cls, v):
        if v.tzinfo is None:
            raise ValueError("timestamp has no time zone")
        return v

    @model_validator(mode="after")
    def consistent(self):
        if self.stopIndex >= self.stopCount:
            raise ValueError(f"stopIndex {self.stopIndex} outside route of {self.stopCount} stops")
        if self.realtime and abs(self.realtimeDeparture - self.scheduledDeparture) > timedelta(hours=2):
            raise ValueError("real-time estimate more than 2 hours from the timetable")
        return self


class WikiPageviewItem(BaseModel):
    """GET /api/rest_v1/metrics/pageviews/per-article/{project}/all-access/user/{article}/daily/..."""
    model_config = ConfigDict(extra="allow")

    project: str = Field(pattern=r"^(ar|en|fr)\.wikipedia$")
    article: str = Field(min_length=1)
    granularity: Literal["daily"]
    timestamp: str = Field(pattern=r"^\d{8}00$")     # YYYYMMDD00, no time zone (UTC by definition)
    agent: Literal["user"]                            # crawlers must never get in
    views: int = Field(ge=0, le=10_000_000)


class UmrahStreamRecord(BaseModel):
    """Message emitted by streaming/umrah_ws_producer.py"""
    type: Literal["record"]
    file: str
    file_year: int = Field(ge=1440, le=1460)
    row_number: int = Field(ge=1)
    values: list[str] = Field(min_length=3)
    sent_at: datetime | None = None

    @field_validator("file")
    @classmethod
    def known_file(cls, v):
        if v not in KNOWN_UMRAH_FILES:
            raise ValueError(f"unknown source file {v!r}")
        return v


class UmrahMonth(BaseModel):
    """One official month after cleaning."""
    hijri_year: int = Field(ge=1440, le=1460)
    hijri_month: int = Field(ge=1, le=12)
    entries: int = Field(ge=0, le=10_000_000)
    period_start: date
    period_end: date

    @model_validator(mode="after")
    def month_length(self):
        days = (self.period_end - self.period_start).days + 1
        if not 29 <= days <= 30:
            raise ValueError(f"a Hijri month must last 29 or 30 days, got {days}")
        return self


class OpenSkyResponse(BaseModel):
    """GET https://opensky-network.org/api/states/all?lamin=..&lomin=..&lamax=..&lomax=.."""
    model_config = ConfigDict(extra="allow")
    time: int = Field(gt=1_600_000_000)              # Unix seconds, UTC
    states: list[list] | None = None                 # null when no aircraft is in the box


class OpenSkyState(BaseModel):
    """One aircraft state vector, after naming the fields of the list."""
    model_config = ConfigDict(extra="allow")
    icao24: str = Field(pattern=r"^[0-9a-f]{6}$")
    callsign: str | None = None
    origin_country: str | None = None
    longitude: float | None = Field(default=None, ge=-180, le=180)
    latitude: float | None = Field(default=None, ge=-90, le=90)
    baro_altitude: float | None = Field(default=None, ge=-500, le=20_000)
    on_ground: bool
    velocity: float | None = Field(default=None, ge=0, le=400)
    vertical_rate: float | None = None


class AdsbfiResponse(BaseModel):
    """GET https://opendata.adsb.fi/api/v3/lat/{lat}/lon/{lon}/dist/{nm}"""
    model_config = ConfigDict(extra="allow")
    ac: list[dict] = Field(default_factory=list)
    total: int = Field(ge=0)
    now: int = Field(gt=1_600_000_000_000)          # Unix MILLIseconds, UTC

    @model_validator(mode="after")
    def total_matches(self):
        if self.total != len(self.ac):
            raise ValueError(f"total says {self.total} but {len(self.ac)} aircraft were sent")
        return self


class AdsbfiAircraft(BaseModel):
    """One aircraft in ADS-B Exchange v2 format: feet, knots, ft/min."""
    model_config = ConfigDict(extra="allow")
    hex: str = Field(pattern=r"^~?[0-9a-f]{6}$")    # "~" = non-ICAO (TIS-B) address
    flight: str | None = None
    lat: float | None = Field(default=None, ge=-90, le=90)
    lon: float | None = Field(default=None, ge=-180, le=180)
    alt_baro: Literal["ground"] | float | None = None
    gs: float | None = Field(default=None, ge=0, le=800)        # knots (800 kn = 411 m/s)
    baro_rate: float | None = None

    @model_validator(mode="after")
    def plausible_altitude(self):
        if isinstance(self.alt_baro, float) and not -1500 <= self.alt_baro <= 65000:
            raise ValueError(f"alt_baro {self.alt_baro} ft is not a possible altitude")
        return self


class GastatStreamRecord(BaseModel):
    """GASTAT message emitted by streaming/umrah_ws_producer.py (one table row)."""
    type: Literal["record"]
    dataset: Literal["gastat"]
    file: str = Field(pattern=r"^gastat_umrah_\d{4}_(q[1-4]|annual)_ar\.xlsx$")
    year: int = Field(ge=2016, le=2035)
    quarter: int | None = Field(default=None, ge=1, le=4)     # None for annual bulletins
    row_number: int = Field(ge=1)
    table: Literal["external_by_month", "entry_ports", "internal_by_month",
                   "external_by_hijri_month", "internal_by_hijri_month"]
    label: str = Field(min_length=1)
    cells: list[str] = Field(min_length=1)
    sent_at: datetime | None = None


class GastatStat(BaseModel):
    """One cleaned GASTAT value before it reaches Silver."""
    period_start: date
    period_end: date
    period_type: Literal["month", "quarter", "year", "hijri_month"]
    measure: Literal["umrah_external_performers", "umrah_internal_performers",
                     "umrah_external_share_air", "umrah_external_share_land",
                     "umrah_external_share_sea"]
    value: float = Field(ge=0)
    unit: Literal["count", "share"]

    @model_validator(mode="after")
    def plausible(self):
        if self.unit == "share" and not 0 <= self.value <= 1:
            raise ValueError(f"a share must be between 0 and 1, got {self.value}")
        if self.unit == "count" and self.value > 20_000_000:
            raise ValueError(f"{self.value:,.0f} performers in one month is implausible")
        days = (self.period_end - self.period_start).days + 1
        expected = {"month": (28, 31), "quarter": (90, 92), "year": (365, 366),
                    "hijri_month": (29, 30)}[self.period_type]
        if not expected[0] <= days <= expected[1]:
            raise ValueError(f"a {self.period_type} cannot last {days} days")
        return self


def check(model, data):
    """Return (validated_model, None) or (None, short error text)."""
    try:
        return model.model_validate(data), None
    except ValidationError as e:
        def one(x):
            where = ".".join(map(str, x["loc"])) or "record"
            got = x.get("input")
            shown = "" if isinstance(got, (dict, list)) else f" (got {str(got)[:40]!s})"
            return f"{where}: {x['msg']}{shown}"
        errs = "; ".join(one(x) for x in e.errors())
        return None, errs[:500]


def reject(cur, source, item_key, error, raw, run_id=None, response_id=None):
    """Record a refused record in ops.rejected_record."""
    from psycopg.types.json import Jsonb
    cur.execute("""
        INSERT INTO ops.rejected_record (run_id, response_id, source, item_key, error, raw)
        VALUES (%s, %s, %s, %s, %s, %s)""",
        (run_id, response_id, source, item_key, error, Jsonb(raw)))
