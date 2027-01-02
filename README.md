# service-candle

Stores candlesticks for Yield Sync. It reads the Massive minute-bar websocket, keeps bars only for stocks already in
the `yield_sync_v1` database, and builds 3m, 5m, 15m, 60m and daily candles from them. Other services read candles
through its API (see API).

## Who owns which tables

Every Yield Sync service shares one MySQL 8 database (`yield_sync_v1`). Each service creates and changes only its own
tables, listed here. It can read the others, but never changes them.

| Service | Owns |
|---|---|
| server | `user`, `user_recovery`, `user_verification` |
| service-asset | `asset`, `sector`, `industry` |
| service-security | `security`, `security_profile`, `security_exchange_ticker`, `security_estimated_earnings_and_revenue`, `filing`, the `filing_*` tables, `sec_filing_info`, `sec_submission_file_hash` |
| service-cryptocurrency | `cryptocurrency`, `cryptocurrency_platform`, `query_cryptocurrency`, the `v_asset_cryptocurrency` view and the `create_cryptocurrency` procedure |
| service-portfolio | `portfolio`, `portfolio_allocation_sector`, `position`, its triggers and the `v_position_detail` view |
| service-candle | `asset_candle` |

The code that actually creates each service's tables is its migrations file.

- **This service** owns `asset_candle`. It creates it on start (migrations in
  `src/database_schema/migration.rs`, recorded in `service_candle_schema_migration`).
- **service-asset** owns `asset`. Every 10 minutes this service asks it for every security's CIK and asset id
  (`GET /asset/security`) to know which asset a ticker's candles belong to.
- **service-security** adds securities and their tickers. This service reads `security_exchange_ticker` (ticker ->
  CIK) and never creates securities.
- **server** (the API) asks this service's `GET /candles/:asset_id` and serves the answer at
  `GET /api/stock/:cik/candles`. It never reads `asset_candle`.

**Deploy order:** service-asset, then service-security (and service-cryptocurrency for crypto), then this. It exits with an error on start if `asset` or
`security_exchange_ticker` is missing.

## How it works

Three tasks run side by side:

| Task | What it does |
|---|---|
| Websocket | Subscribes to `AM.*` (every stock's minute bar). Each bar's ticker is looked up in a ticker → asset map built from `security_exchange_ticker` (ticker → CIK) and service-asset (CIK → asset id); bars with no match, or on `BLACK_LISTED_SYMBOLS`, are dropped. The rest are upserted as 1m candles. The map reloads every 10 minutes, so stocks service-security adds start getting candles without a restart. Reconnects with exponential backoff (2 s up to 5 min). |
| Rollups | 20 seconds past every minute, builds the most recently closed window of each timeframe in order: 3m and 5m from 1m, 15m from 5m, 60m from 15m, daily from 60m. One set-based query per timeframe covers every asset. The daily window is New York midnight to midnight (23 or 25 hours around DST). On the delayed feed, windows are built 15 minutes late to match. |
| Pruner | Every 30 minutes, keeps only the newest `APP__CANDLESTICKS__MAXIMUM_CANDLES_PER_INTERVAL` candles per asset per timeframe. |

Without `API__MASSIVE__KEY` there are no new stock candles. Rollups and pruning run when stocks or crypto are on.

### Crypto

Set `APP__SERVICE_CRYPTOCURRENCY__URL` and `__KEY` to turn it on. service-cryptocurrency's `GET /exchange-pairs` says
which market belongs to which asset. No exchange account or API key is needed.

- **Coinbase** is first choice: 1m candles are built from its trade feed.
- **Binance.US** (1m klines) is the backup: it supplies coins Coinbase doesn't list, and every coin while the Coinbase
  connection is down. `APP__BINANCE__URL` overrides the endpoint.
- Crypto rollups are never delayed, and the daily candle is New York midnight to midnight, as for stocks.

The exchanges' market data terms limit showing their data to third parties. Check them before showing it to users.

If any task stops (a panic), the process exits non-zero so the platform restarts it.

**Run exactly one instance.** Two would open two websockets and build and prune the same candles twice.

## Run

```shell
cp .env.example .env    # then fill it in
cargo run --release
```

On start it creates the database in the URL (e.g. `yield_sync_v1`) if it doesn't exist yet, so the MySQL user needs
`CREATE` permission on it.

Docker:

```shell
docker build -t yield-sync-service-candle .
docker run --env-file .env yield-sync-service-candle
```

On Railway, deploy it as its own service with one replica and no public domain. server reaches the API over
Railway's private network.

## API

It listens on `PORT` (default 8080).

### `GET /health`

Returns `ok`. Needs no key.

### `GET /candles/:asset_id?timeframe=1&limit=600`

Needs `Authorization: Bearer <APP__SERVICE_KEY>` (wrong or missing: 401). server calls it for
`/api/stock/:cik/candles`, after asking service-asset for the stock's asset id.

Returns the newest `limit` candles of one asset and timeframe, oldest first (chart order):

```json
{
	"asset_id": 1,
	"timeframe": 1,
	"candles": [
		{ "open": 200.1, "close": 201.2, "high": 201.5, "low": 199.9, "volume": 1000, "start": "2025-11-24T16:00:00Z", "end": "2025-11-24T16:01:00Z", "unix_ms_start": 1764000000000, "unix_ms_end": 1764000060000 }
	]
}
```

- `timeframe` is in minutes: 1, 3, 5, 15, 60 or 1440 (daily). It defaults to 1; anything else answers 400.
- `limit` defaults to, and is capped at, `APP__CANDLESTICKS__MAXIMUM_CANDLES_PER_INTERVAL`.
- An asset with no candles answers 200 with an empty list.

### `POST /candles/changes`

Same key. Body `{"asset_ids": [1, 2]}` (at most 500). service-portfolio calls it to price a watchlist.

Returns each asset's latest 1m close and its percent gain over every timeframe. Assets with no candles are left out.

```json
[
	{ "asset_id": 1, "price": 201.2, "at": "2025-11-24T16:01:00Z", "changes": { "1": 0.5, "3": 0.8, "5": null, "15": null, "60": null, "1440": -1.2 } }
]
```

`1` to `60` compare with the last 1m close at least that many minutes earlier. `1440` compares with the previous
day's close. A change is `null` when there is no candle that old.

## Tests

```shell
cargo test                                   # unit tests
```

Database tests need a fresh `yield_sync_v1` that service-asset, service-security and this service have each set up
(start each once), loaded with the test data:

```shell
mysql yield_sync_v1 < tests/seed.sql
TEST_DATABASE_URL=mysql://root:password@127.0.0.1:3306/yield_sync_v1 cargo test -- --ignored --test-threads=1
```

They modify data, so reload `seed.sql` before each run.
