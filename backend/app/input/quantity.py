from __future__ import annotations

from decimal import Decimal
from typing import Any


CPU_SUFFIXES = {
    "n": Decimal("0.000000001"),
    "u": Decimal("0.000001"),
    "m": Decimal("0.001"),
}

BYTE_SUFFIXES = {
    "Ki": Decimal(1024),
    "Mi": Decimal(1024**2),
    "Gi": Decimal(1024**3),
    "Ti": Decimal(1024**4),
    "K": Decimal(1000),
    "M": Decimal(1000**2),
    "G": Decimal(1000**3),
    "T": Decimal(1000**4),
}


def cpu_cores(value: Any) -> float:
    text = str(value or "0").strip()
    for suffix, multiplier in CPU_SUFFIXES.items():
        if text.endswith(suffix):
            return float(Decimal(text[: -len(suffix)]) * multiplier)
    return float(Decimal(text))


def bytes_value(value: Any) -> float:
    text = str(value or "0").strip()
    for suffix, multiplier in BYTE_SUFFIXES.items():
        if text.endswith(suffix):
            return float(Decimal(text[: -len(suffix)]) * multiplier)
    return float(Decimal(text))


def gibibytes(value: Any) -> float:
    return round(bytes_value(value) / (1024**3), 6)


def numeric(value: Any, default: float = 0.0) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default
