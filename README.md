# Pulse

Pulse is a lightweight runtime for running trading strategies behind a stable
execution boundary.

The current v1 runtime focuses on Chronos simulator workflows. It
handles market-data streaming, signed REST calls, strategy dispatch, health
checks, metrics, and optional Chronos telemetry publishing. Strategies stay
small: they receive market events and return decisions.

## Current Scope

Pulse currently ships with:

- One broker adapter: `chronos_simulator`.
- Two built-in strategies: `ema_cross` and `buy_and_hold`.
- External strategy loading with `strategy_name="<module>:<factory_or_class>"`
  and explicit `strategy_paths`.
- Health endpoints on `127.0.0.1:9109` by default.
- Prometheus-style runtime metrics.
- Optional file logging.
- Optional Chronos telemetry publishing to `/api/v1/live/telemetry`.

Pulse is designed around adapter boundaries, but this repository does not yet
include production exchange adapters, a backtesting engine, a dashboard, a
portfolio system, or an indicator framework.

## Install

```bash
cd /path/to/pulse
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

## Quick Start

List built-in strategies:

```bash
python -m pulse strategies
```

List broker adapters:

```bash
python -m pulse adapters
```

Create simulator credentials:

```bash
python -m pulse bootstrap-bot \
  --base-url http://localhost:3001 \
  --label pulse-ema-01
```

Copy the example config, fill in credentials, and run:

```bash
cp config.example.json config.local.json
python -m pulse run --config config.local.json
```

For full runtime options and config notes, see
[docs/runtime-v1.md](docs/runtime-v1.md).

## Runtime Contract

Pulse keeps strategy code separate from infrastructure:

```text
Chronos / Simulator
        |
       Pulse
        |
     Strategy
        |
       Pulse
        |
Chronos / Simulator
```

The runtime owns networking, retries, order submission, telemetry, and health
reporting. Strategies implement the decision logic and can be built in or loaded
from explicit import paths.

## Observability

Pulse exposes:

- `GET /healthz`
- `GET /readyz`
- `GET /metrics`

The metrics endpoint remains available whether Chronos telemetry publishing is
enabled or disabled.

## Status

Early v1. The public contract is the runtime config, broker adapter interface,
strategy interface, and CLI documented in `docs/runtime-v1.md`.
