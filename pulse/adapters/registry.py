from __future__ import annotations

from dataclasses import dataclass

from pulse.adapters.exchange_simulator import ExchangeSimulatorAdapter, SimulatorAdapterConfig
from pulse.adapters.telemetry_chronos import ChronosTelemetrySink
from pulse.config import AppConfig, ConfigError
from pulse.core.ports import BrokerCapabilities, BrokerPort, TelemetrySinkPort


@dataclass(frozen=True)
class BrokerAdapterSpec:
    adapter_id: str
    display_name: str
    capabilities: BrokerCapabilities


_CHRONOS_ADAPTER_ALIASES = {
    "chronos",
    "chronos_simulator",
    "exchange_simulator",
}


def list_broker_specs() -> list[BrokerAdapterSpec]:
    return [
        BrokerAdapterSpec(
            adapter_id=ExchangeSimulatorAdapter.CAPABILITIES.adapter_id,
            display_name=ExchangeSimulatorAdapter.CAPABILITIES.display_name,
            capabilities=ExchangeSimulatorAdapter.CAPABILITIES,
        )
    ]


def build_broker_adapter(cfg: AppConfig) -> BrokerPort:
    adapter_name = (cfg.broker.adapter or "").strip().lower()
    if not adapter_name:
        raise ConfigError("broker.adapter is required")

    if adapter_name in _CHRONOS_ADAPTER_ALIASES:
        return ExchangeSimulatorAdapter(
            SimulatorAdapterConfig(
                base_url=cfg.run.base_url,
                ws_url=cfg.run.ws_url,
                symbol=cfg.run.symbol,
                stream_mode=cfg.run.stream_mode,
                interval=cfg.run.interval,
                api_key=cfg.run.api_key,
                api_secret=cfg.run.api_secret,
                recv_window_ms=cfg.run.recv_window_ms,
            )
        )

    available = ", ".join(spec.adapter_id for spec in list_broker_specs())
    raise ConfigError(
        f"unsupported broker.adapter '{adapter_name}'. Available adapters: {available}"
    )


def build_telemetry_sink(cfg: AppConfig, broker: BrokerPort) -> TelemetrySinkPort | None:
    if not cfg.chronos.enabled:
        return None
    if not broker.capabilities.supports_chronos_telemetry_ingest:
        raise ConfigError(
            f"broker '{broker.capabilities.adapter_id}' does not support Chronos telemetry ingest"
        )

    publish_func = getattr(broker, "post_live_telemetry", None)
    if publish_func is None or not callable(publish_func):
        raise ConfigError(
            f"broker '{broker.capabilities.adapter_id}' cannot publish Chronos telemetry"
        )

    return ChronosTelemetrySink(
        publish_func=publish_func,
        ingest_path=cfg.chronos.ingest_path,
        publish_interval_seconds=cfg.chronos.publish_interval_seconds,
        timeout_seconds=cfg.chronos.timeout_seconds,
    )
