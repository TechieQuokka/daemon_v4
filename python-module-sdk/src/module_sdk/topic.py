"""Bus topic pattern matching (base spec 8.2).

A faithful port of the daemon's `wire::topic::matches` so the Python SDK's event
routing can never diverge from the daemon's: ``*`` matches exactly one segment,
``#`` matches zero or more segments, dot-separated, no intra-segment matching.
"""

from __future__ import annotations


def matches(pattern: str, topic: str) -> bool:
    """Return True if `topic` matches the subscription `pattern`."""
    return _match_segs(pattern.split("."), topic.split("."))


def _match_segs(p: list[str], t: list[str]) -> bool:
    if not p and not t:
        return True
    if p and p[0] == "#":
        if len(p) == 1:
            return True
        # `#` matches zero or more segments: try every split point.
        return any(_match_segs(p[1:], t[i:]) for i in range(len(t) + 1))
    if p and t and p[0] == "*":
        return _match_segs(p[1:], t[1:])
    if p and t and p[0] == t[0]:
        return _match_segs(p[1:], t[1:])
    return False
