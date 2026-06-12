# Railway Application Relay Setup

## What this adds

A new rate-limit-aware proxy endpoint in `app/main.py`:

- `POST /application/webhook`
- `GET /application/health`

It accepts your existing Roblox Discord webhook JSON payload and forwards it to Discord from Railway with queueing + 429 backoff.

## Required Railway environment variables

- `BRIDGE_TOKEN`
  - Shared secret used by Roblox -> Railway.
- `APPLICATION_WEBHOOK_URLS`
  - Comma-separated Discord webhook URLs.
  - Example: `https://discord.com/api/webhooks/AAA/BBB,https://discord.com/api/webhooks/CCC/DDD`

## Optional environment variables

- `APPLICATION_QUEUE_SIZE` (default `200`)
- `APPLICATION_MAX_RETRIES` (default `6`)
- `APPLICATION_MIN_INTERVAL_SECONDS` (default `1.25`)
- `APPLICATION_DEFAULT_RETRY_AFTER_SECONDS` (default `10`)
- `APPLICATION_REQUEST_TIMEOUT_SECONDS` (default `12`)

## Railway deploy

Deploy from the `.copilot-cache` folder.

Start command uses `Procfile`:

`web: uvicorn app.main:app --host 0.0.0.0 --port ${PORT:-8000}`

Dependencies are in `.copilot-cache/requirements.txt`.

## Roblox integration

In `sync/ServerScriptService/ApplicationHandler.server.luau`, set:

- `APPLICATION_PROXY_URL` to:

`https://<your-railway-domain>/application/webhook?token=<BRIDGE_TOKEN>`

Because your Lua code already checks `APPLICATION_PROXY_URL` first, all application submits will go to Railway and stop posting directly from Roblox to Discord.

## Health check

- `GET https://<your-railway-domain>/application/health`

Expected response fields:

- `configured`
- `queueDepth`
- `nextSendInSeconds`
- `lastError`
