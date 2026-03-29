# Pulse Runtime v1 (exchange-simulator)

## Install

```bash
cd /home/dev/Developments/pulse-project/pulse
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

## Bootstrap bot credentials

```bash
python -m pulse bootstrap-bot \
  --base-url http://localhost:3001 \
  --session-id <SESSION_ID> \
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
  --session-id <SESSION_ID> \
  --symbol BTCUSDT \
  --api-key <API_KEY> \
  --api-secret <API_SECRET> \
  --strategy-name ema_cross \
  --strategy-path /absolute/path/to/strategy/package/src \
  --strategy-param fast_period=40 \
  --strategy-param slow_period=200 \
  --strategy-param quantity=0.001 \
  --stream-mode kline \
  --interval 1m \
  --platform-enabled \
  --platform-ingest-path /api/v1/live/telemetry \
  --auto-start-session
```

### List available built-in strategies

```bash
python -m pulse strategies
```

This prints built-ins and their default config schema.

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

- v1 targets `exchange-simulator` first.
- Trading calls are signed against `/api/v3/*` using `X-MBX-APIKEY`.
- WS source is `/ws?sessionId=...&streams=...`.
- Stream mode can be `kline` or `aggTrade`.
- Standard plane remains open: `/metrics` works independently of platform integration.
- Platform plane is optional: enable with `platform.enabled=true` (or `--platform-enabled`) to publish telemetry snapshots to `/api/v1/live/telemetry`.
- `strategy_name` accepts built-ins (`ema_cross`, `buy_and_hold`) or external `<module>:<factory_or_class>`.
- Use `strategy_paths` in config (or `--strategy-path` flags) so Pulse can import external strategy code from explicit directories.
