"""adsb.fi responses (second ADS-B network): validation and unit conversion."""

import json
from pathlib import Path

from collectors.adsbfi_collector import AREAS, PAUSE_SECONDS, to_state
from validation.schemas import AdsbfiAircraft, AdsbfiResponse, check

SAMPLE = json.loads((Path(__file__).parent / "fixtures" / "adsbfi_sample.json").read_text())


def test_empty_area_is_a_valid_response():
    resp, err = check(AdsbfiResponse, {"ac": [], "msg": "No error", "now": 1795174728000, "total": 0})
    assert err is None and resp.ac == []


def test_total_must_match_the_aircraft_sent():
    assert "total says 3" in check(AdsbfiResponse, {"ac": [], "now": 1795174728000, "total": 3})[1]


def test_real_sample_good_and_bad_aircraft():
    results = [check(AdsbfiAircraft, a) for a in SAMPLE["ac"]]
    assert [e is None for _, e in results] == [True, True, True, True, False]
    assert "got 950" in results[4][1]                      # 950 knots is impossible


def test_units_are_converted_to_metres_and_ms():
    air = check(AdsbfiAircraft, SAMPLE["ac"][0])[0]
    s = to_state(air)
    assert abs(s["baro_altitude_m"] - SAMPLE["ac"][0]["alt_baro"] * 0.3048) < 0.1
    assert abs(s["velocity_ms"] - SAMPLE["ac"][0]["gs"] * 0.514444) < 0.1
    ground = to_state(check(AdsbfiAircraft, SAMPLE["ac"][2])[0])
    assert ground["on_ground"] and ground["baro_altitude_m"] is None
    assert to_state(check(AdsbfiAircraft, SAMPLE["ac"][3])[0])["icao24"] == "2a4f10"


def test_polite_request_rate():
    assert PAUSE_SECONDS >= 1 and all(a["dist"] <= 250 for a in AREAS.values())
