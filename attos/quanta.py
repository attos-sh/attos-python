from __future__ import annotations

import re

QUANTA_SCALE = 1_000_000_000
_QUANTA_RE = re.compile(r"^(-)?([0-9]+)(?:\.([0-9]{1,9}))?\Z")


def parse_quanta(raw: str) -> int | None:
    """Parse an exact gateway decimal string into scaled 10^9 integer quanta, or None if invalid."""
    if not isinstance(raw, str):
        return None
    m = _QUANTA_RE.match(raw)
    if m is None:
        return None
    neg = m.group(1) == "-"
    whole = int(m.group(2))
    frac_str = (m.group(3) or "").ljust(9, "0")
    scaled = whole * QUANTA_SCALE + int(frac_str)
    if scaled == 0:
        return 0
    return -scaled if neg else scaled
