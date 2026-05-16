# Pulse Runtime v1 (Chronos simulator)

## Install

```bash
cd /path/to/pulse
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

## Bootstrap bot credentials

```bash
python -m pulse bootstrap-bot \
  --base-url http://localhost:3001 \
  --label pulse-ema-01
```

This prints JSON including:
- `apiKey`
- `secret`

## Run

### Using config file

1. Copy and fill the sample config:

```bash
cp config.example.json config.local.json
```

2. Run:

```bash
python -m pulse run --config config.local.json
```

### Using flags

```bash
python -m pulse run \
  --base-url http://localhost:3001 \
  --ws-url ws://localhost:3001 \
  --symbol BTCUSDT \
  --api-key <API_KEY> \
  --api-secret <API_SECRET> \
  --broker-adapter chronos_simulator \
  --strategy-name ema_cross \
  --strategy-param fast_period=40 \
  --strategy-param slow_period=200 \
  --strategy-param quantity=0.001 \
  --stream-mode kline \
  --interval 1m \
  --chronos-enabled \
  --chronos-ingest-path /api/v1/live/telemetry
```

Use `--strategy-path /absolute/path/to/strategy/package/src` only when
`--strategy-name` references an external `<module>:<factory_or_class>`.

### List available built-in strategies

```bash
python -m pulse strategies
```

This prints built-ins and their default config schema.

### List available broker adapters

```bash
python -m pulse adapters
```

## Health and metrics

Default bind: `127.0.0.1:9109`

- `GET /healthz`
- `GET /readyz`
- `GET /metrics`

Examples:

```bash
curl -s http://127.0.0.1:9109/healthz | jq
curl -s http://127.0.0.1:9109/metrics | head -n 60
```

## Notes

- v1 ships the `chronos_simulator` broker adapter.
- Trading calls are signed against `/api/v3/*` using `X-MBX-APIKEY`.
- WS source is `/ws?...` and is authenticated with `X-MBX-APIKEY` + signed query.
- Session routing on `run` is automatic via API key binding in Chronos (no `run.session_id` input in Pulse runtime).
- `credentials.*` can be carried in config for launcher-driven credential selection (multi-venue). Pulse runtime still executes with resolved `run.api_key` + `run.api_secret`.
- Stream mode can be `kline` or `aggTrade`.
- Broker adapter is selected via `broker.adapter` (or `--broker-adapter`).
- Standard plane remains open: `/metrics` works independently of Chronos integration.
- Chronos plane is optional: enable with `chronos.enabled=true` (or `--chronos-enabled`) to publish telemetry snapshots to `/api/v1/live/telemetry`.
- Legacy `platform.*` config and `--platform-*` flags remain accepted as aliases.
- `strategy_name` accepts built-ins (`ema_cross`, `buy_and_hold`) or external `<module>:<factory_or_class>`.
- Use `strategy_paths` in config (or `--strategy-path` flags) so Pulse can import external strategy code from explicit directories.
- Built-in strategies do not require `strategy_paths`.
