"""Clock settings parsed from real FIDE time control texts."""

import pytest

from get_tournament_details import flatten_result
from time_control import UNKNOWN, parse_clock


@pytest.mark.parametrize(
    "raw,periods,base,increment",
    [
        ("Standard: 90 minutes with 30 second increment from move 1", "90", 90, 30),
        (
            "Standard: 90min/40moves+30min/end+30sec increment per move "
            "starting from move 1",
            "40/90+30",
            120,
            30,
        ),
        (
            "Blitz: 3 minutes for game with 2 seconds increment from move 1",
            "3",
            3,
            2,
        ),
        (
            "Standard: 40 Moves in 100 Min. Incr. 30 Sec. / / 50 Min. Incr. 30 Sec.",
            "40/100+50",
            150,
            30,
        ),
        ("Rapid: 15 minutes for game", "15", 15, 0),
        ("Standard: 1h30/40 - 30' + [30'']", "40/90+30", 120, 30),
        ("Standard: 40 in 120, all in 30", "40/120+30", 150, 0),
        (
            "Standard: (90-90 min/40moves + 30-30 min/all) + 30 sec/move",
            "40/90+30",
            120,
            30,
        ),
        ("Standard: 90' + 30", "90", 90, 30),
        ("Standard: 90' /40 ms + 15' + 30", "40/90+15", 105, 30),
        ("Standard: 40/2; SD/1", "40/120+60", 180, 0),
        ("Standard: 1 hour 15 minutes", "75", 75, 0),
        ("Blitz: 3'+2", "3", 3, 2),
    ],
)
def test_parse_clock(raw, periods, base, increment):
    c = parse_clock(raw)
    assert (c.periods, c.base_minutes, c.increment_seconds) == (
        periods,
        base,
        increment,
    )
    assert c.is_delay is False


def test_delay_is_not_increment():
    c = parse_clock("Standard: 90 minutes for game with 30 seconds delay from move 1")
    assert (c.base_minutes, c.increment_seconds, c.is_delay) == (90, 30, True)


@pytest.mark.parametrize(
    "raw",
    [
        None,
        "",
        "Standard:",
        "Standard: standard",
        "Standard: 40/90, 30",  # 30 minutes or 30 seconds?
        "Standard: 5 minutes for game",  # contradicts its category
        "Rapid: 25' +10'', 10' +10''",  # two formats
        "Standard: 90 Min Fisher",  # increment not given
        "Standard: 75/75 +30 seconds",
        "Classical: 90 min",
    ],
)
def test_unclear_text_gives_no_clock(raw):
    assert parse_clock(raw) == UNKNOWN


def test_flattened_details_keep_text_and_clock():
    raw = "Rapid: 10 minutes for game with 5 seconds increment from move 1"
    row = flatten_result(
        {"tournament_id": "1", "success": True, "details": {"time_control": raw}}
    )
    assert row["time_control"] == "R"
    assert row["time_control_raw"] == raw
    assert row["tc_periods"] == "10"
    assert row["tc_increment_seconds"] == 5
