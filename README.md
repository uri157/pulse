# Pulse

Pulse is a lightweight, observable runtime for executing trading strategies behind a stable execution boundary.

By isolating strategy logic from infrastructure plumbing, Pulse keeps strategies small and focused on receiving market events and returning trading decisions.

## Architecture & Scope

Pulse v1 is purposely scoped to support **Krono** simulator workflows. It handles market-data streaming, signed REST calls, strategy dispatch, health checks, metrics, and optional Krono telemetry publishing.

Pulse currently ships with:

- One broker adapter: `chronos_simulator`.
- Two built-in strategies: `ema_cross` and `buy_and_hold`.
- External strategy loading with `strategy_name="<module>:<factory_or_class>"` and explicit `strategy_paths`.
- Health endpoints on `127.0.0.1:9109` by default.
- Prometheus-style runtime metrics.
- Optional file logging.
- Optional Krono telemetry publishing through the current `chronos.*` config fields to `/api/v1/live/telemetry`.

The user-facing product is Krono. Some code and config identifiers still use `chronos` names for compatibility, including `chronos_simulator`, `chronos.enabled`, and `--chronos-enabled`.

*Note: Pulse is strictly designed around adapter boundaries. This repository focuses solely on the execution runtime and does not yet include production exchange adapters, a backtesting engine, a dashboard, a portfolio system, or an indicator framework.*

## Runtime Contract

Pulse keeps strategy code strictly separate from infrastructure:

```mermaid
flowchart TD
    Simulator["Krono Simulator<br/>(Market Data & Execution)"]
    Exchange["eg. Binance"]
    PulseAdapter["Pulse Runtime Adapter<br/>(Networking, Retries & Telemetry)"]
    Strategy["Strategy Logic<br/>(Decisions & Signals)"]

    Exchange <==>|Raw WebSockets & Signed REST| PulseAdapter
    Simulator <==>|Raw WebSockets & Signed REST| PulseAdapter
    PulseAdapter <==>|Clean Market Events & Trading Decisions| Strategy

    classDef default fill:#111113,stroke:#3f3f46,stroke-width:1px,color:#e4e4e7;
    classDef highlight fill:#064e3b,stroke:#10b981,stroke-width:2px,color:#f8fafc;

    class PulseAdapter highlight;

```

The runtime owns networking, retries, order submission, telemetry, and health reporting. Strategies only implement the decision logic and can be built in or loaded from explicit import paths.

## Observability

Pulse treats bot health as a first-class citizen, exposing:

* `GET /healthz`
* `GET /readyz`
* `GET /metrics`

The metrics endpoint remains fully available whether Krono telemetry publishing is enabled or disabled.

## Terminal Orchestration: Pulse Launcher

While Pulse acts as the core execution boundary, managing raw JSON configurations, credentials, and subprocess execution manually can introduce operational friction.

To solve this, the ecosystem includes **[Pulse Launcher](https://www.google.com/search?q=https://github.com/uri157/pulse-launcher)** *(update link if necessary)*, a Textual-based Terminal UI (TUI) designed for seamless orchestration across both local developer environments and remote servers.

Because it runs entirely in the terminal, the Launcher is perfect for SSH sessions and headless servers. It operates strictly outside the engine and the runtime, acting as a developer and operator tool that:

* Discovers and parses strategy catalogs and manifests.
* Merges configuration presets dynamically.
* Resolves cryptographic secrets from a secure keyring (preventing plain-text credentials in config files).
* Manages the Pulse runtime as a supervised subprocess.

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

For full runtime options and config notes, see [docs/runtime-v1.md](https://www.google.com/search?q=docs/runtime-v1.md).

## Status

Early v1. The public contract is the runtime config, broker adapter interface, strategy interface, and CLI documented in `docs/runtime-v1.md`.
