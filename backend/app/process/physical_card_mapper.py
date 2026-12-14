from __future__ import annotations

from typing import Any, Dict


class PhysicalCardMapper:
    """Annotate accelerator allocation units with their physical-card relation.

    The mapper deliberately does not aggregate utilization, memory, power, or
    availability.  Each allocation unit remains an independently observable
    and schedulable device; the two added fields only describe static hardware
    membership.
    """

    def apply(
        self,
        attributes: Dict[str, Any],
        metrics: Dict[str, Any],
    ) -> None:
        accelerator_profile = attributes.get("accelerator")
        accelerator_state = metrics.get("accelerator")
        if not isinstance(accelerator_profile, dict) or not isinstance(
            accelerator_state, dict
        ):
            return

        devices = accelerator_state.get("devices")
        if not isinstance(devices, list):
            return

        units_per_card = self._positive_int(
            accelerator_profile.get("allocation_units_per_physical_card")
        )
        physical_card_total = self._positive_int(
            accelerator_profile.get("physical_card_total_count")
        )

        for device in devices:
            if not isinstance(device, dict):
                continue
            device.pop("physical_card_id", None)
            device.pop("die_index_on_card", None)

            # Do not guess a hardware relation when the node profile has not
            # explicitly declared its physical-card topology.
            if units_per_card is None:
                continue

            allocation_unit_index = self._allocation_unit_index(device)
            if allocation_unit_index is None:
                continue

            physical_card_id = allocation_unit_index // units_per_card
            if (
                physical_card_total is not None
                and physical_card_id >= physical_card_total
            ):
                continue

            device["physical_card_id"] = str(physical_card_id)
            device["die_index_on_card"] = allocation_unit_index % units_per_card

    @staticmethod
    def _positive_int(value: Any) -> int | None:
        if isinstance(value, bool):
            return None
        try:
            parsed = int(value)
        except (TypeError, ValueError):
            return None
        return parsed if parsed > 0 else None

    @staticmethod
    def _allocation_unit_index(device: Dict[str, Any]) -> int | None:
        for field in ("source_device_id", "physical_id"):
            value = device.get(field)
            if isinstance(value, bool) or value in (None, ""):
                continue
            try:
                parsed = int(str(value))
            except ValueError:
                continue
            if parsed >= 0:
                return parsed
        return None


physical_card_mapper = PhysicalCardMapper()
