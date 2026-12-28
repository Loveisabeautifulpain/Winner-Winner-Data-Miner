"""Strict conversions from source JSON values. None means absent or unusable."""

import json
import math
import re
from dataclasses import dataclass
from datetime import datetime, timedelta
from fractions import Fraction

_TIME = re.compile(
    r"([0-9]{4})-([0-9]{2})-([0-9]{2})T([0-9]{2}):([0-9]{2}):([0-9]{2})"
    r"(?:\.([0-9]{1,30}))?(?:Z|([+-])([0-9]{2}):([0-9]{2}))"
)
_EPOCH = datetime(1970, 1, 1)


@dataclass(frozen=True)
class Instant:
    """A UTC instant with every fractional digit of the source."""

    text: str
    seconds: int
    digits: str

    @property
    def order(self):
        """Exact chronological sort key. Digits have no trailing zeros."""
        return self.seconds, self.digits

    def minus(self, other):
        """Difference in seconds, rounded once to a float."""
        return float(self._exact() - other._exact())

    def _exact(self):
        fraction = Fraction(int(self.digits or "0"), 10 ** len(self.digits))
        return self.seconds + fraction


def parse_instant(value):
    """Parse RFC3339 with a time zone. A local time without zone is refused."""
    match = _TIME.fullmatch(value) if isinstance(value, str) else None
    if match is None:
        return None
    year, month, day, hour, minute, second = map(int, match.groups()[:6])
    digits, sign, zone_hours, zone_minutes = match.groups()[6:]
    offset = timedelta()
    if sign:
        if int(zone_hours) > 23 or int(zone_minutes) > 59:
            return None
        offset = timedelta(hours=int(zone_hours), minutes=int(zone_minutes))
        if sign == "-":
            offset = -offset
    try:
        moment = datetime(year, month, day, hour, minute, second) - offset
    except (ValueError, OverflowError):
        return None
    return Instant(
        text=moment.isoformat() + ("." + digits if digits else "") + "Z",
        seconds=(moment - _EPOCH) // timedelta(seconds=1),
        digits=(digits or "").rstrip("0"),
    )


def parse_json(raw):
    """Decode strict UTF-8 JSON. Raises ValueError, also for NaN and Infinity."""
    try:
        return json.loads(raw.decode("utf-8"), parse_constant=_refuse)
    except RecursionError:
        raise ValueError("JSON is nested too deeply") from None


def dump_json(value):
    """Compact JSON text of a value, without a newline."""
    return json.dumps(value, ensure_ascii=True, allow_nan=False,
                      separators=(",", ":"))


def _refuse(name):
    raise ValueError("JSON has no " + name)


def number(value):
    """Finite float of a JSON number. Booleans and strings are not numbers."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    try:
        result = float(value)
    except OverflowError:
        return None
    return result if math.isfinite(result) else None


def integer(value):
    return value if type(value) is int else None


def text(value):
    return value if isinstance(value, str) and value.strip() else None


def mapping(value):
    return value if isinstance(value, dict) else {}


def metres(centimetres):
    return centimetres / 100 + 0.0  # no negative zero


def team(value):
    """Team ID as a string. The source uses 0 when there is no team."""
    result = integer(value)
    return str(result) if result is not None and result > 0 else None


def location(value, size_cm=None):
    """Return ((x, y, z) in metres, reason).

    x and y are both known or both null. z is null on its own. The origin is a
    corner of every map, so a negative x or y is outside even without size_cm.
    """
    if not isinstance(value, dict):
        return (None, None, None), "missing_location"
    x, y, z = (number(value.get(axis)) for axis in "xyz")
    z = None if z is None else metres(z)
    if x is None or y is None:
        return (None, None, z), "invalid_location"
    limit = math.inf if size_cm is None else size_cm
    if not (0 <= x <= limit and 0 <= y <= limit):
        return (None, None, z), "outside_map"
    return (metres(x), metres(y), z), None
