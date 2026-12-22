"""
Parse FIDE's free-text time controls into clock settings.

FIDE stores one text per tournament, e.g.
"Standard: 90min/40moves+30min/end+30sec increment per move" or "Blitz: 3'+2".
Older texts were typed by hand in many styles and languages. The parser fails
closed: every number in the text must be understood and the result must fit the
stated category, otherwise all clock fields are None. The original text is
always stored next to them.
"""

import re
from dataclasses import dataclass
from typing import Optional

_CATEGORY = re.compile(r"^\s*(standard|rapid|blitz)\s*:?\s*", re.I)
_MOVES = r"(?:moves?|movs?|mvs?|ms|cps?|coups|jugadas|zuge|züge|m)\b\.?"
_MIN = r"(?:min[a-z]*\b\.?|m\b|')"
_SEC = r"(?:se[ckg][a-z]*\b\.?|sg\b\.?|s\b|\")"
# Seconds a 60-move game adds per player, in minutes, equals the increment in
# seconds, so "minutes + increment" is the length FIDE's categories refer to.
_LENGTH_LIMITS = {"S": (60, 400), "R": (10, 65), "B": (2, 15)}


@dataclass(frozen=True)
class Clock:
    """periods: "40/90+30" = 40 moves in 90 min, then 30 min for the rest."""

    periods: Optional[str] = None
    base_minutes: Optional[float] = None
    increment_seconds: Optional[float] = None
    is_delay: Optional[bool] = None


UNKNOWN = Clock()


def _normalise(text: str) -> str:
    t = text.lower()
    for a, b in (("’", "'"), ("‘", "'"), ("´", "'"), ("`", "'"), ("′", "'")):
        t = t.replace(a, b)
    t = re.sub(r"''|[“”″]", '"', t)
    t = re.sub(r"[\[\]()]", " ", t)
    # "from move 1", "from the first move", "starting from 1st move"
    t = re.sub(r"\bmove\s*(?:no\.?\s*)?1\b(?!\s*[/\d])", " ", t)
    t = re.sub(r"\b1\s*(?:st)?\s+move\b|\b1st\b", " ", t)
    # "90-90 min" (white-black) means 90 min each
    t = re.sub(r"\b(\d+)-\1(?!\d)", r"\1", t)
    # hours to minutes: 1 hour and 15 minutes, 1h30, 1:30, 2h, 2 hours
    t = re.sub(
        r"\b(\d)\s*h(?:ou)?r?s?\b\.?\s*(?:and\s+)?([0-5]?\d)\s*(?:min[a-z]*\b\.?|')",
        lambda m: f"{int(m[1]) * 60 + int(m[2])} min ",
        t,
    )
    t = re.sub(
        r"\b(\d)\s*(?:h|:)\s*([0-5]\d)\b(?:\s*(?:min[a-z]*\b\.?|'|h(?:ou)?rs?\b))?",
        lambda m: f"{int(m[1]) * 60 + int(m[2])} min ",
        t,
    )
    t = re.sub(
        r"\b(\d)\s*(?:h(?:ou)?rs?|h|std)\b\.?",
        lambda m: f"{int(m[1]) * 60} min ",
        t,
    )
    return t


def _take_increment(t: str) -> Optional[tuple[str, Optional[float], bool]]:
    """Remove every "N seconds"; None if the text gives different values."""
    found = {int(n) for n in re.findall(rf"(\d+)\s*{_SEC}", t)}
    if len(found) > 1:
        return None
    is_delay = bool(re.search(r"\bdel(?:ay|\b)", t))
    t = re.sub(rf"\d+\s*{_SEC}", " ; ", t)
    return t, (float(found.pop()) if found else None), is_delay


def _take_periods(t: str) -> tuple[str, list[tuple[Optional[int], int]]]:
    """Remove time periods from left to right as (moves or None, minutes)."""
    pattern = re.compile(
        # 40 moves in 90 min, 40/90, 40 in 90
        rf"(?P<m1>\d+)\s*(?:{_MOVES}\s*(?:in|/|-)?|in\b|/)\s*(?P<t1>\d+)(?![\d.,]\d)"
        rf"\s*(?:{_MIN})?(?!\s*{_MOVES}|\s*/\s*\d)"
        # 90 min/40 moves, 90 minutes for the first 40 moves, 90'/40
        rf"|(?P<t2>\d+)\s*{_MIN}\s*(?:/|for|in|-)?\s*(?:the\s+)?(?:first\s+)?"
        rf"(?P<m2>\d+)\s*(?:{_MOVES}|(?=\s*[-+;,]|\s*$))"
        # 90 min
        rf"|(?P<t3>\d+)\s*{_MIN}"
        # all in 30, sd/60, g/90, game 90
        rf"|\b(?:all(?:\s+moves)?\s+in|sd\s*/?|g\s*/|game\s*/?)\s*(?P<t4>\d+)"
    )
    periods: list[tuple[Optional[int], int]] = []

    def take(m: re.Match) -> str:
        moves = m["m1"] or m["m2"]
        minutes = m["t1"] or m["t2"] or m["t3"] or m["t4"]
        periods.append((int(moves) if moves else None, int(minutes)))
        return " ; "

    return pattern.sub(take, t), periods


def parse_clock(raw: Optional[str]) -> Clock:
    """Clock settings of a FIDE time control text, or UNKNOWN if unclear."""
    text = str(raw or "")
    category = _CATEGORY.match(text)
    if not category:
        return UNKNOWN
    code = category[1][0].upper()
    t = _normalise(text[category.end() :])
    if re.search(r"\d[.,]\d|½", t):
        return UNKNOWN
    taken = _take_increment(t)
    if taken is None:
        return UNKNOWN
    t, increment, is_delay = taken

    # "+ 30 min after move 40": the first period covers those 40 moves
    after = re.search(rf"\bafter\s+(?:the\s+)?(?:{_MOVES}\s*)?(\d+)(?:th)?\b", t)
    if after:
        t = t[: after.start()] + " " + t[after.end() :]
    t, periods = _take_periods(t)
    if after:
        if len(periods) != 2 or periods[0][0] not in (None, int(after[1])):
            return UNKNOWN
        periods[0] = (int(after[1]), periods[0][1])

    left = re.findall(r"\d+", t)
    if not periods and left and re.fullmatch(r"[\s;+/.a-z]*", re.sub(r"\d+", "", t)):
        # "120", "3+2": the first bare number is minutes
        periods = [(None, int(left.pop(0)))]
    if increment is None and len(left) == 1 and periods and periods[-1][0] is None:
        # "90' + 30", "40/90' + 15' + 30": the last period already covers the
        # rest of the game, so another number can only be seconds per move
        if re.search(r"(?:\+|plus|&)\s*\d+\s*[;\s./a-z]*$", t):
            increment = float(left.pop())
    if left or not periods:
        return UNKNOWN

    if increment is None and re.search(r"fis(?:c?h)|incr|bonus|\badd", t):
        return UNKNOWN  # an increment is mentioned but not given
    if len(periods) > 1 and periods[0][0] is None and code != "S":
        return UNKNOWN  # "25'+10'', 10'+10''": two formats in one event
    if len(periods) == 1 and periods[0][0] == periods[0][1]:
        return UNKNOWN  # "75/75": moves in minutes, or white/black minutes

    # "40/2; SD/1" counts hours
    if all(minutes <= 2 for _, minutes in periods) and code == "S":
        periods = [(moves, minutes * 60) for moves, minutes in periods]
    if any(moves is not None and not 10 <= moves <= 80 for moves, _ in periods):
        return UNKNOWN
    if any(moves is not None for moves, _ in periods[-1:]) and len(periods) > 1:
        return UNKNOWN

    base = float(sum(minutes for _, minutes in periods))
    low, high = _LENGTH_LIMITS[code]
    if not low <= base + (increment or 0) <= high or (increment or 0) > 60:
        return UNKNOWN
    return Clock(
        periods="+".join(f"{m}/{n}" if m else str(n) for m, n in periods),
        base_minutes=base,
        increment_seconds=increment or 0.0,
        is_delay=is_delay and bool(increment),
    )
