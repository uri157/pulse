from __future__ import annotations

from pulse.config import ConfigError, RunConfig
from pulse.core.ports import BrokerCapabilities


def normalize_stream_mode(value: str) -> str:
    raw = (value or "").strip().lower()
    if raw == "kline":
        return "kline"
    if raw in {"aggtrade", "agg_trade"}:
        return "aggTrade"
    raise ConfigError(f"unsupported stream_mode '{value}'")


def validate_runtime_config(
    run_cfg: RunConfig,
    capabilities: BrokerCapabilities,
    *,
    chronos_enabled: bool,
) -> None:
    run_cfg.stream_mode = normalize_stream_mode(run_cfg.stream_mode)

    if not capabilities.supports_stream_mode(run_cfg.stream_mode):
        supported = ", ".join(capabilities.supported_stream_modes)
        raise ConfigError(
            f"broker '{capabilities.adapter_id}' does not support stream_mode "
            f"'{run_cfg.stream_mode}' (supported: {supported})"
        )

    if chronos_enabled and not capabilities.supports_chronos_telemetry_ingest:
        raise ConfigError(
            f"broker '{capabilities.adapter_id}' does not support Chronos telemetry ingest"
        )

    if run_cfg.queue_maxsize < 1:
        raise ConfigError("run.queue_maxsize must be >= 1")
    if run_cfg.queue_offer_timeout_seconds <= 0:
        raise ConfigError("run.queue_offer_timeout_seconds must be > 0")
    if run_cfg.pending_poll_seconds <= 0:
        raise ConfigError("run.pending_poll_seconds must be > 0")
