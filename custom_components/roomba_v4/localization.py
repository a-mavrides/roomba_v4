"""Stable display keys for Home Assistant state translations."""

import re


def state_key(value: str) -> str:
    """Convert an existing robot label into a translation key."""
    return re.sub(r"[^a-z0-9]+", "_", value.lower()).strip("_")
