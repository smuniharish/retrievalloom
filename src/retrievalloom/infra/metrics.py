"""Metrics sink used when the application does not provide one."""

from __future__ import annotations

from typing import TYPE_CHECKING

from refresh_engine import MetricsSink

if TYPE_CHECKING:
    from refresh_engine import MetricMeasurement


class NullMetrics(MetricsSink):
    """Discards every metric."""

    async def increment(self, measurement: MetricMeasurement[int], /) -> None:
        """Ignore a counter increment."""

    async def observe(self, measurement: MetricMeasurement[float], /) -> None:
        """Ignore an observation."""


__all__ = ["NullMetrics"]
