"""OpenSky responses: schema checks on real-shaped state vectors."""

import json
from pathlib import Path

from collectors.opensky_collector import BOXES, state_dict
from validation.schemas import OpenSkyResponse, OpenSkyState, check

SAMPLE = json.loads((Path(__file__).parent / "fixtures" / "opensky_sample.json").read_text())


def test_empty_box_is_a_valid_response():
    resp, err = check(OpenSkyResponse, {"time": 1794790800, "states": None})
    assert err is None and resp.states is None


def test_good_states_pass_and_bad_ones_are_refused():
    results = [check(OpenSkyState, state_dict(v)) for v in SAMPLE["states"]]
    assert [e is None for _, e in results] == [True, True, True, False]
    bad = results[3][1]
    assert "icao24" in bad and "latitude" in bad


def test_aircraft_on_ground_without_position_is_kept():
    s, err = check(OpenSkyState, state_dict(SAMPLE["states"][2]))
    assert err is None and s.on_ground and s.latitude is None


def test_boxes_cost_one_credit_each():
    # OpenSky: a box under 25 square degrees costs 1 credit
    for b in BOXES.values():
        assert (b["lamax"] - b["lamin"]) * (b["lomax"] - b["lomin"]) < 25
    assert len(BOXES) * 4 * 24 <= 400            # anonymous daily credits
