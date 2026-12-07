# Copyright (c) 2026 Hans Valerie
"""Synthetic calibration evidence for tests that replace trial measurement."""

from tachyron.execution import adaptive


def record_first_acknowledgement(seconds: float) -> None:
    """Report a synthetic trial's first committed acknowledgement.

    Tests that replace ``adaptive._measure`` with a synthetic clock never reach the
    real acknowledgement hook. They report the modeled pre-first-output interval
    here so adaptive-calibration-v6 receives the same evidence a real run records.

    Args:
        seconds: Modeled seconds from trial start to the first committed outcome.
    """
    sink = adaptive._FIRST_ACKNOWLEDGEMENT.get()
    if sink is not None and not sink:
        sink.append(seconds)
