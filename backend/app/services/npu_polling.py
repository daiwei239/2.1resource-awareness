from __future__ import annotations

from dataclasses import dataclass, field
from math import isfinite
from typing import Any, Iterable, Mapping


@dataclass
class NpuObservation:
    observed_at: float
    cards: dict[str, tuple[str, float | None]]
    risk: float


@dataclass
class NpuPollingPolicy:
    """Use observed state changes and sample age to schedule exporter reads."""

    min_interval: float
    max_interval: float
    high_watermark: float
    observations: dict[str, NpuObservation] = field(default_factory=dict, init=False)
    last_attempt: dict[str, float] = field(default_factory=dict, init=False)

    def mark_attempted(self, node_ids: Iterable[str], now: float) -> None:
        self.last_attempt.update(dict.fromkeys(node_ids, now))

    def select(self, node_ids: Iterable[str], now: float, budget: int) -> tuple[str, ...]:
        candidates = []
        for node_id in node_ids:
            attempted_at = self.last_attempt.get(node_id, float("-inf"))
            if now - attempted_at < self.min_interval:
                continue
            observation = self.observations.get(node_id)
            if observation is None:
                candidates.append((0, attempted_at, 0.0, node_id))
                continue
            age = max(0.0, now - observation.observed_at)
            # A high risk shortens the interval, while all nodes have the same age limit.
            interval = self.min_interval + (self.max_interval - self.min_interval) * (
                1.0 - observation.risk
            ) ** 2
            if age >= interval:
                overdue = age >= self.max_interval
                candidates.append((
                    0 if overdue else 1,
                    observation.observed_at if overdue else -age / interval,
                    attempted_at,
                    node_id,
                ))
        candidates.sort()
        return tuple(node_id for _, _, _, node_id in candidates[:budget])

    def observe(
        self, node_id: str, observed_at: float, devices: Iterable[Mapping[str, Any]]
    ) -> bool:
        previous = self.observations.get(node_id)
        if previous is not None and observed_at <= previous.observed_at:
            return False
        cards = {}
        risk = 0.0
        for device in devices:
            device_id = device.get("device_id") or device.get("physical_id")
            if device_id is None:
                continue
            state = str(device.get("health_status") or "Unknown").casefold()
            hbm = device.get("memory_utilization")
            utilization = (
                min(1.0, max(0.0, hbm / 100.0))
                if isinstance(hbm, (int, float)) and isfinite(hbm)
                else None
            )
            cards[str(device_id)] = (state, utilization)
            # Check unknown health sooner, but leave capacity for healthy devices.
            health_risk = {"healthy": 0.0, "unknown": 0.6}.get(state, 1.0)
            risk = max(risk, health_risk)
            old_state, old_utilization = (
                previous.cards.get(str(device_id), ("", None)) if previous else ("", None)
            )
            if old_state and old_state != state:
                risk = 1.0
            if utilization is None:
                continue
            rise = 0.0
            if old_utilization is not None and previous is not None:
                elapsed = max(self.min_interval, observed_at - previous.observed_at)
                rise = max(0.0, utilization - old_utilization) * self.max_interval / elapsed
            # Near the configured HBM threshold, rising utilization raises the priority.
            projected = min(1.0, utilization + rise)
            hbm_risk = (projected - (self.high_watermark - 0.2)) / 0.2
            risk = max(risk, min(1.0, hbm_risk))
        if not cards:
            return False
        self.observations[node_id] = NpuObservation(observed_at, cards, risk)
        return True

    def retain(self, node_ids: Iterable[str]) -> None:
        active = set(node_ids)
        self.observations = {node: sample for node, sample in self.observations.items() if node in active}
        self.last_attempt = {node: when for node, when in self.last_attempt.items() if node in active}
