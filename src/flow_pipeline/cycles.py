"""Canonical NAESB nomination cycles, shared by every pipeline.

Sites give cycles their own codes (Quorum uses 6 for Intraday 3, not 5), so
each adapter maps its site's cycles to these canonical names and the
normalizer assigns cycle_id from here. Posting order is cycle_id order, which
the Part 2 "latest value" logic relies on. 0 is reserved for Criterion
Estimates, which this scraper never produces.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Cycle:
    cycle_id: int
    name: str


CYCLES: tuple[Cycle, ...] = (
    Cycle(1, "Timely"),
    Cycle(2, "Evening"),
    Cycle(3, "Intraday 1"),
    Cycle(4, "Intraday 2"),
    Cycle(5, "Intraday 3"),
)

_BY_NAME = {c.name.lower(): c for c in CYCLES}

# Spellings seen on sites, all resolving to a canonical cycle.
_ALIASES = {
    "timely": "timely",
    "evening": "evening",
    "intraday 1": "intraday 1",
    "intraday1": "intraday 1",
    "id1": "intraday 1",
    "intraday 2": "intraday 2",
    "intraday2": "intraday 2",
    "id2": "intraday 2",
    "intraday 3": "intraday 3",
    "intraday3": "intraday 3",
    "id3": "intraday 3",
}


def resolve(text: object) -> Cycle | None:
    """Map a site's cycle text to a canonical cycle, or None if unknown."""
    if not isinstance(text, str):
        return None
    # "Intra-Day 1" (Tallgrass) and "Intraday 1" (Quorum) are the same cycle.
    key = _ALIASES.get(" ".join(text.lower().replace("-", "").split()))
    return _BY_NAME.get(key) if key else None
