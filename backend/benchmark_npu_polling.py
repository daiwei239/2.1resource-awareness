"""Replay archived 2.1 observations to compare NPU polling schedules."""

from __future__ import annotations

import argparse
from collections import Counter
from datetime import datetime
import json
from math import ceil, isfinite
from pathlib import Path
from statistics import mean

from app.input.config import ResourceCollectionConfig
from app.services.collection_scheduler import AdaptiveCollectionScheduler, CollectionScope
from app.services.npu_polling import NpuPollingPolicy


def read_frames(directory):
    frames = []
    for path in directory.glob("snapshot-*.json"):
        snapshot = json.loads(path.read_text(encoding="utf-8-sig"))
        captured_at = datetime.fromisoformat(snapshot["snapshot_time"].replace("Z", "+00:00"))
        observations = {}
        for node in snapshot["resource_state"]["payload"]["nodes"]:
            accelerator = node.get("accelerator", {})
            cards = accelerator.get("devices")
            observed = accelerator.get("observed_at")
            if cards and observed:
                observed_at = datetime.fromisoformat(observed.replace("Z", "+00:00"))
                observations[node["node_id"]] = (observed_at.timestamp(), cards)
        frames.append((captured_at, observations, snapshot.get("adaptive_sensing", {})))
    if not frames:
        raise ValueError(f"No snapshots found in {directory}")
    return sorted(frames, key=lambda frame: frame[0])


def replay(frames, config, *, adaptive):
    now = frames[0][0]
    polling = NpuPollingPolicy(
        config.npu_min_poll_interval_seconds, config.npu_max_poll_interval_seconds,
        config.npu_hbm_high_watermark,
    )
    scheduler = AdaptiveCollectionScheduler(
        top_fraction=config.top_node_fraction,
        full_calibration_interval_seconds=config.full_calibration_interval_seconds,
        clock=lambda: now,
        npu_polling=polling if adaptive else None,
    )
    counts = Counter()
    ages = []
    hbm_errors = []
    health_disagreements = 0
    health_changes = 0
    hbm_crossings = 0
    previous_health = {}
    previous_hbm_band = {}
    for now, reference, status in frames:
        node_ids = tuple(sorted(reference))
        if not node_ids:
            continue
        plan = scheduler.next_plan(node_ids, dict(zip(node_ids, node_ids)), status, node_ids)
        if plan.full_calibration:
            targets = node_ids
        elif CollectionScope.NPU_METRICS in plan.scopes:
            targets = plan.targets_for(CollectionScope.NPU_METRICS)
        else:
            targets = ()
        polling.mark_attempted(targets, now.timestamp())
        for node in targets:
            counts[node] += 1
            observed_at, cards = reference[node]
            polling.observe(node, observed_at, cards)
        scheduler.mark_completed(plan)

        for node, (_, cards) in reference.items():
            cached = polling.observations.get(node)
            if cached is None:
                continue
            ages.append(max(0.0, now.timestamp() - cached.observed_at))
            for card in cards:
                device_id = str(card["device_id"])
                key = (node, device_id)
                state = str(card.get("health_status") or "Unknown").casefold()
                cached_state, cached_hbm = cached.cards.get(device_id, ("", None))
                health_changes += key in previous_health and previous_health[key] != state
                previous_health[key] = state
                health_disagreements += cached_state != state
                hbm = card.get("memory_utilization")
                if isinstance(hbm, (int, float)) and isfinite(hbm):
                    high = hbm / 100.0 >= config.npu_hbm_high_watermark
                    hbm_crossings += key in previous_hbm_band and previous_hbm_band[key] != high
                    previous_hbm_band[key] = high
                    if cached_hbm is not None:
                        hbm_errors.append(abs(hbm - cached_hbm * 100.0))

    ages.sort()
    return {
        "npu_requests": sum(counts.values()),
        "nodes": len(counts),
        "observation_age_p95_seconds": round(ages[ceil(0.95 * len(ages)) - 1], 2) if ages else None,
        "observation_age_max_seconds": round(max(ages), 2) if ages else None,
        "hbm_mae_percentage_points": round(mean(hbm_errors), 3) if hbm_errors else None,
        "health_disagreements": health_disagreements,
        "reference_health_changes": health_changes,
        "reference_hbm_threshold_crossings": hbm_crossings,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("snapshot_dirs", type=Path, nargs="+")
    parser.add_argument("--config", type=Path, required=True)
    args = parser.parse_args()
    config = ResourceCollectionConfig.read(args.config).adaptive_sensing
    for directory in args.snapshot_dirs:
        frames = read_frames(directory)
        legacy = replay(frames, config, adaptive=False)
        new = replay(frames, config, adaptive=True)
        print(json.dumps({
            "dataset": directory.parent.name,
            "frames": len(frames),
            "legacy": legacy,
            "risk_adaptive": new,
            "npu_request_reduction_percent": round(
                100 * (1 - new["npu_requests"] / legacy["npu_requests"]), 2
            ) if legacy["npu_requests"] else None,
        }))


if __name__ == "__main__":
    main()
