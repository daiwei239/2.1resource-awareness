from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable, Iterable, Optional

from app.input.config import IcmpInterfaceConfig
from app.schemas.resource_schema import SensedResourceState, utc_now_iso


class IcmpResourceAdapter:
    """Measure collector-to-node latency and packet loss from the bastion host."""

    def __init__(
        self,
        config: IcmpInterfaceConfig,
        ping_func: Optional[Callable[..., Any]] = None,
    ) -> None:
        self.config = config
        self.ping_func = ping_func or self._ping

    def enrich(
        self,
        state: SensedResourceState,
        resource_ids: Optional[Iterable[str]] = None,
    ) -> SensedResourceState:
        selected = set(resource_ids) if resource_ids is not None else None
        resources = [
            resource for resource in state.resources
            if selected is None or resource.id in selected
        ]
        worker_count = min(self.config.max_workers, len(resources)) if resources else 1
        with ThreadPoolExecutor(
            max_workers=worker_count,
            thread_name_prefix="icmp-collector",
        ) as executor:
            measurements = list(executor.map(self._measure, resources))

        for resource, (address, host, error) in zip(resources, measurements):
            if not address:
                resource.metrics.setdefault("network", {}).update(
                    {
                        "icmp_probe_status": "Unavailable",
                        "icmp_measurement_scope": "collector_to_node",
                        "icmp_observed_at": utc_now_iso(),
                    }
                )
                self._record_error(resource.metrics, "icmp: node has no target address")
                continue
            try:
                if error is not None:
                    raise error
                packet_loss = float(getattr(host, "packet_loss", 1.0))
                if packet_loss > 1:
                    packet_loss /= 100

                network = resource.metrics.setdefault("network", {})
                network["packet_loss_rate"] = round(min(max(packet_loss, 0.0), 1.0), 6)
                is_alive = bool(getattr(host, "is_alive", False))
                network.update(
                    {
                        "icmp_probe_status": "Reachable" if is_alive else "Unreachable",
                        "icmp_measurement_scope": "collector_to_node",
                        "icmp_observed_at": utc_now_iso(),
                    }
                )
                if is_alive:
                    network["network_latency_ms"] = round(float(host.avg_rtt), 6)
                elif self.config.required:
                    raise RuntimeError("target did not reply")

                resource.metrics.setdefault("source_data", {})["icmp"] = {
                    "probe_status": network["icmp_probe_status"],
                    "measurement_scope": "collector_to_node",
                    "observed_at": network["icmp_observed_at"],
                    "target": str(address),
                    "packets_sent": int(getattr(host, "packets_sent", self.config.count)),
                    "packets_received": int(getattr(host, "packets_received", 0)),
                    "avg_rtt_ms": (
                        round(float(host.avg_rtt), 6)
                        if bool(getattr(host, "is_alive", False))
                        else None
                    ),
                    "packet_loss_rate": network["packet_loss_rate"],
                }
            except Exception as exc:
                message = f"icmp {address}: {type(exc).__name__}: {exc}"
                if self.config.required:
                    raise RuntimeError(message) from exc
                observed_at = utc_now_iso()
                resource.metrics.setdefault("network", {}).update(
                    {
                        "icmp_probe_status": "Error",
                        "icmp_measurement_scope": "collector_to_node",
                        "icmp_observed_at": observed_at,
                        "icmp_failure_reason": message,
                    }
                )
                resource.metrics.setdefault("source_data", {})["icmp"] = {
                    "probe_status": "Error",
                    "measurement_scope": "collector_to_node",
                    "observed_at": observed_at,
                    "target": str(address),
                    "error": message,
                }
                self._record_error(resource.metrics, message)
        return state

    def _measure(self, resource: Any) -> tuple[Optional[str], Any, Optional[Exception]]:
        address = self.config.node_addresses.get(resource.id) or resource.attributes.get(
            "source", {}
        ).get("node_internal_ip")
        if not address:
            return None, None, None
        try:
            host = self.ping_func(
                str(address),
                count=self.config.count,
                interval=self.config.interval_seconds,
                timeout=self.config.timeout_seconds,
                privileged=self.config.privileged,
            )
            return str(address), host, None
        except Exception as exc:
            return str(address), None, exc

    def _ping(self, address: str, **kwargs: Any) -> Any:
        try:
            from icmplib import ping
        except ImportError as exc:
            raise RuntimeError("icmplib package is required for the icmp interface") from exc
        return ping(address, **kwargs)

    def _record_error(self, metrics: dict, message: str) -> None:
        metrics.setdefault("collection_errors", []).append(message)
