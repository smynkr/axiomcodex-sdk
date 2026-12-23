"""Compare the county codes two public datasets really hold, and say why codes drop out.

This is the reference for the rule that the catalog macro and the atlas page repeat; the tests
hold all three to the same answers. A code change is blamed only when the other dataset holds
the counterpart code. A file with no monitor in a county has not lost it to a code change.
"""

from __future__ import annotations

from collections import Counter
from typing import Any, Iterable

MATCHED = "matched"
FORMAT = "format"
NO_RECORD = "no-record"

AREAS = {
    "puerto-rico": (("72",), "Puerto Rico is outside the other dataset"),
    "island-areas": (("60", "66", "69", "78"), "Island Areas are outside the other dataset"),
    "outside-us": (("80",), "Code is outside the United States"),
}
REASONS = {
    FORMAT: "The two files write county codes in different formats",
    NO_RECORD: "The other dataset has no record for that county",
    **{area: text for area, (_prefixes, text) in AREAS.items()},
}


FIXES = {
    FORMAT: "Build the 5-digit code with state_fips || county_fips. Skip county 000, which is the state total.",
    NO_RECORD: "Check whether the gap matters before treating the result as national.",
    "puerto-rico": "Leave Puerto Rico out of both sides, or say it is missing.",
    "island-areas": "Leave the Island Areas out of both sides, or say they are missing.",
    "outside-us": "Filter these rows out before joining U.S. data.",
}


def pack(codes: Iterable[str], index: dict[str, int]) -> str:
    """Positions in the county list as inclusive ranges, such as "0-66,68,70-94"."""
    ranges: list[list[int]] = []
    for position in sorted({index[code] for code in codes}):
        if ranges and position == ranges[-1][1] + 1:
            ranges[-1][1] = position
        else:
            ranges.append([position, position])
    return ",".join(str(first) if first == last else f"{first}-{last}" for first, last in ranges)


def unpack(packed: str, codes: list[str]) -> frozenset[str]:
    keys: list[str] = []
    previous = -1
    for part in packed.split(",") if packed else []:
        first, dash, last = part.partition("-")
        start, end = int(first), int(last if dash else first)
        if not previous < start <= end < len(codes):
            raise ValueError(f"county positions {part!r} are out of order or outside the county list")
        keys += codes[start:end + 1]
        previous = end
    return frozenset(keys)


def code_systems(keys: frozenset[str], changes: list[dict[str, Any]]) -> dict[str, str]:
    """Which side of each code change a file uses: old, new or both. Merges have no new code."""
    found = {}
    for change in changes:
        if change["kind"] != "recode":
            continue
        old, new = bool(keys & set(change["old"])), bool(keys & set(change["new"]))
        if old or new:
            found[change["id"]] = "both" if old and new else "old" if old else "new"
    return found


def reason(code: str, other: frozenset[str], changes: list[dict[str, Any]]) -> str:
    """Why ``code`` is missing from ``other``."""
    for change in changes:
        if code in change["old"] and other & set(change["new"]):
            return change["id"]
        if change["kind"] == "recode" and code in change["new"] and other & set(change["old"]):
            return change["id"]
    for area, (prefixes, _text) in AREAS.items():
        if code.startswith(prefixes) and not any(key.startswith(prefixes) for key in other):
            return area
    return NO_RECORD


def compare(left: dict[str, Any], right: dict[str, Any], changes: list[dict[str, Any]]) -> dict[str, Any]:
    """Compare two datasets given as {"width", "keys"}."""
    if left["width"] != right["width"]:
        return {"matched": 0, "left_only": len(left["keys"]), "right_only": len(right["keys"]),
                "reasons": {FORMAT: [len(left["keys"]), len(right["keys"])]}}
    a, b = left["keys"], right["keys"]
    left_reasons = Counter(reason(code, b, changes) for code in a - b)
    right_reasons = Counter(reason(code, a, changes) for code in b - a)
    return {"matched": len(a & b), "left_only": len(a - b), "right_only": len(b - a),
            "reasons": {name: [left_reasons[name], right_reasons[name]]
                        for name in sorted(set(left_reasons) | set(right_reasons))}}
