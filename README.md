# Finance Tools

This repository contains a shared Temporal worker pool that monitors:

- The Federal Reserve's target federal funds range.
- Kalshi's APY for eligible prediction-account cash and open positions.
- Marcus Online Savings Account APY.
- Every CD rate currently advertised by Marcus.
- X Money Premium+ standard APY for each published balance tier.
- Newly created Kalshi prediction markets in configured categories.
- Kalshi liquidity incentives, with a daily Discord digest and market-level CSV.
- A daily Kalshi Predictions account statement with estimated sale proceeds,
  lifetime and daily P&L, and open order progress.
- Coinbase Bitcoin spot prices and annualized carry yields for dated Coinbase
  BIT futures.
- Daily ThetaData stock symbols and option underlyings, stored as dated CSVs
  in Garage and appended to the `securities_data` Iceberg warehouse.
- The previous session's option prices, volume, and open interest for symbols
  that have both a stock listing and an options chain.
- One year of that same option history for those symbols, excluding the latest
  session, which the daily option load still owns.
- One year of MarketParquet daily stock and ETF bars, the free-account window,
  stored as dated CSVs in Garage and appended to
  `securities_data.securities.stock_data`.

The worker process registers every workflow and all of their activities on the
single `finance-tools` task queue. The interest-rate workflow runs its five
source activities concurrently, saves every successful result to PostgreSQL,
and sends a Discord webhook message when rates or products change. Successful
sources are retained even if another source exhausts its retries.

## Configuration

Copy `.env.example` to `.env` and set:

```dotenv
DISCORD_WEBHOOK_URL=https://discord.com/api/webhooks/...
FRED_API_KEY=your-fred-api-key
```

The Federal Reserve activity uses the official FRED API. Keep its API key in
`.env`; that file is excluded from Git.

The default `TEMPORAL_ADDRESS=host.docker.internal:7233` connects from the
worker container to a Temporal frontend published on port 7233 of the same
Linux host. Override it if Temporal is available under another hostname.

Every replica in the worker pool registers this complete Temporal contract:

| Workflow type | Task queue | Input |
| --- | --- | --- |
| `InterestRateScrapeWorkflow` | `finance-tools` | None |
| `KalshiMarketMonitorWorkflow` | `finance-tools` | None |
| `KalshiIncentiveMonitorWorkflow` | `finance-tools` | None |
| `KalshiAccountStatementWorkflow` | `finance-tools` | None |
| `CryptoCarryWorkflow` | `finance-tools` | None |
| `CryptoCarryWeeklyWorkflow` | `finance-tools` | None |
| `ThetaDataSecuritiesWorkflow` | `finance-tools` | None |
| `ThetaDataOptionDataWorkflow` | `finance-tools` | None |
| `ThetaDataOptionBackfillWorkflow` | `finance-tools` | None |
| `MarketParquetStockDataWorkflow` | `finance-tools` | None |

The namespace defaults to `default`. Do not run workers with different workflow
registrations on the shared queue; every `finance-tools` worker must register
every workflow type and every activity. Temporal Schedules are configured
externally through the CLI rather than managed by this repository.

## Run with Docker

```bash
docker compose up --build -d
docker compose logs -f worker
```

The Compose project starts PostgreSQL 18, starts Redis for the shared ThetaData
request gate, applies Alembic migrations, and then starts one combined worker
service. Redis listens on the compose network at `redis://redis:6379/0`. Scale
the worker service when additional worker capacity or redundancy is needed:

```bash
docker compose up -d --scale worker=2
```

PostgreSQL is published on host port `11001` for other tools and projects in
this repository:

```text
Host: <Docker host address>
Port: 11001
Database: finance_tools
Username: finance-tools
Password: finance-tools
```

The scraper owns the `interest_rates` schema inside the `finance_tools`
database. Other projects in this repository can use their own schemas while
remaining available for ordinary cross-schema queries.

The Kalshi market monitor owns the separate `kalshi_markets` schema. It stores
only its latest polling window and a singleton delivery checkpoint; it does not
retain market history. It also keeps a small category registry seeded with all
categories known when the feature was introduced.

To start one check manually with the Temporal CLI:

```bash
temporal workflow start \
  --type InterestRateScrapeWorkflow \
  --task-queue finance-tools \
  --workflow-id "interest-rates-$(date +%s)"
```

## Kalshi market monitor

`KalshiMarketMonitorWorkflow` runs on the same `finance-tools` task queue:

```bash
temporal workflow start \
  --type KalshiMarketMonitorWorkflow \
  --task-queue finance-tools \
  --workflow-id "kalshi-markets-$(date +%s)"
```

Configure the shared worker with:

```dotenv
KALSHI_API_KEY_ID=your-read-only-key-id
KALSHI_PRIVATE_KEY_BASE64=base64-encoded-private-key-pem
KALSHI_DISCORD_WEBHOOK_URL=https://discord.com/api/webhooks/...
KALSHI_CATEGORY_WHITELIST=Economics,Elections,Financials,Politics,Science and Technology
KALSHI_EVENT_RESOLUTION_TIMEOUT_SECONDS=60
KALSHI_MIN_MARKET_DURATION_DAYS=0
```

The first run establishes a cutoff without backfilling old markets. Later runs
query markets created since the last successful cutoff, exclude multivariate
markets, resolve canonical categories through Kalshi series, and send one or
more Discord messages. A successful run with no eligible additions still sends
a status message. If Kalshi publishes a category outside the seeded registry,
the worker stores it and sends a separate category-release message; the new
category remains excluded from market alerts until it is explicitly added to
`KALSHI_CATEGORY_WHITELIST`. Exhausted polling retries send a failure message
and leave the cutoff unchanged.

The monitor requests 250 markets per page to reduce gateway timeouts.
For HTTP 429, 500, 502, 503, or 504, it retries the same Kalshi request
with exponential backoff for up to six attempts, keeping earlier pages.
After a 504 it halves the market page size for the retry and restores the
usual limit on the next page. Polling allows 45 minutes per attempt and
95 minutes across attempts to accommodate multi-day catch-ups.

`KALSHI_MIN_MARKET_DURATION_DAYS` filters markets whose scheduled trading
window (`open_time` through `close_time`) is shorter than the configured number
of 24-hour days. The default `0` disables the filter, decimal values are
supported, and a market exactly equal to the threshold is retained. Markets
with missing or invalid duration timestamps are retained and logged so
incomplete Kalshi metadata does not silently suppress an alert. Kalshi may
move `close_time` earlier after creation, so this filter applies only to the
schedule reported when the market is first discovered.

The polling window's upper bound is captured when the workflow starts. If
Kalshi returns a new market before its event metadata becomes visible, the
worker retains that market response and retries only the unresolved events
with exponential backoff for up to
`KALSHI_EVENT_RESOLUTION_TIMEOUT_SECONDS` (one minute by default). Markets
whose events remain unresolved are ignored, while markets with resolved events
continue through category filtering and notification. A
successful run saves the original upper bound as its next cutoff, so markets
created while event resolution is waiting are included in the following run.

The downloaded key files under `kalshi_markets/` are not read by the worker.
After putting the key ID and a base64-encoded PEM in `.env`, delete those local
plaintext files manually if they are no longer needed.

## Kalshi liquidity incentives

`KalshiIncentiveMonitorWorkflow` runs once every morning at 5:30 Eastern,
including weekends. Set `KALSHI_INCENTIVES_DISCORD_WEBHOOK_URL` in `.env`
to a dedicated channel's webhook, redeploy the workers with migration
`0006`, and create the schedule below. A blank webhook skips polling and
leaves the first full inventory pending until the first configured run.

The job uses the existing credentials to read the [active and upcoming
liquidity programs](https://docs.kalshi.com/api-reference/incentive-programs/get-incentives)
and market metadata. It applies `KALSHI_CATEGORY_WHITELIST` and
`KALSHI_MIN_MARKET_DURATION_DAYS` to each morning's market schedules, even
for short incentive periods. It excludes paused, closed and settled markets,
including from removal notices. A pause followed by a return to trading
can therefore cause a market to reappear as new. The monitor skips invalid
incentive windows and ignores anticipated schedules.

- The initial digest lists every matching event by category. Later reports
  group changes by type, category and event, with the largest daily pools
  first. Only the summary requests normal Discord notifications.
- New coverage is announced when first seen and again on the first morning
  it is active. A first sighting after the start generates one notice.
  Programs entirely between checks can be missed.
- Consecutive coverage continues silently unless the pool per 24 hours
  changes by at least 5%, or target size, discount factor or account cap
  changes. The monitor also flags date edits. Material renewals appear
  when listed and again when they take effect.
- An ending warning means no continuation was listed through the next
  5:30 check. The next report confirms actual losses of coverage and
  distinguishes scheduled endings, early removals and withdrawn listings.
- Every summary includes a CSV, even with no changes. It has one row per
  market and incentive period plus newly removed periods for one report.
  Filter `change` for transitions, including small adjustments and renewals.
  Quotes, spread, volume and open interest reflect the morning scan.
  Daily pools scale the full shared reward by 24 hours divided by the period
  length in hours. Actual earnings depend on [Kalshi's scoring rules](https://help.kalshi.com/en/articles/13823851-liquidity-incentive-program).
  Large CSVs (9 MB or more) are zipped.

PostgreSQL keeps snapshots, CSVs, messages and delivery progress in
`kalshi_markets.incentive_reports`. A missing page or unresolved required
metadata fails the poll without replacing the previous baseline. Unexpected
losses of at least 20% of unexpired periods trigger a second scan. Discord
retries resume at the first unconfirmed message before polling again.
If Discord accepts a message just before a connection or worker failure,
that message may be repeated. Exhausted retries trigger a failure alert.

A manual run also updates the comparison baseline.

```bash
temporal workflow start \
  --type KalshiIncentiveMonitorWorkflow \
  --task-queue finance-tools \
  --workflow-id "kalshi-incentives-$(date +%s)"
```

## Kalshi account statement

`KalshiAccountStatementWorkflow` runs at 4:55 a.m. Eastern on its own
Temporal schedule. It reads the primary Predictions account across exchange
shards using the monitor's existing Kalshi credentials. It never places or
cancels orders. The screener's categories and duration filters do not apply.

Set `KALSHI_STATEMENT_DISCORD_WEBHOOK_URL` in `.env` to a private channel's
webhook. When blank, the job saves the daily baseline silently. Statements
and failure alerts use only this webhook. After editing the value, recreate
the worker with the following command.

```bash
docker compose up -d --no-deps --force-recreate worker
```

- **Account value** adds cash to estimated net sale proceeds and separately
  marked remainders. The job walks [YES or NO bids](https://docs.kalshi.com/getting_started/orderbook_responses)
  from highest to lowest, excluding your own resting bids. It assumes your
  resting orders can be canceled before selling. It applies the
  [taker fee](https://kalshi.com/docs/kalshi-fee-schedule.pdf) at each level,
  including series multipliers, event overrides, market waivers and
  [direct-member rounding](https://docs.kalshi.com/getting_started/fee_rounding).
  Depth is aggregated and can move during collection, so execution and exact
  fees may differ. The job supports the quadratic fee schedules for $1
  contracts and fails on an unknown fee model. Unsellable contracts use the
  published settlement value when available, otherwise the last trade
  (complemented for NO). These amounts are labeled separately.
- **All-time net P&L** subtracts net funding from account value. Funding
  includes applied deposits, withdrawals and transfers across the primary
  account boundary. Trading sums realized P&L less fees and remaining cost
  basis plus current position value across [live](https://docs.kalshi.com/api-reference/portfolio/get-positions)
  and [archived](https://docs.kalshi.com/api-reference/historical/get-historical-positions)
  markets. Applied interest and incentive credits are itemized separately.
  Other credits and any remaining reconciliation difference appear separately.
- **Open-position P&L** compares each currently held market's cumulative
  trading P&L with the latest saved observation. The report shows both
  timestamps, includes new positions and partial sales, and excludes markets
  that are now flat. The first observation has no comparison.
- **Open orders** show price, filled and original quantities, fill percentage
  and remaining quantity.

Migration `0005` adds `kalshi_markets.account_statements`. Each observation
retains per-market P&L for unsettled markets, including flat markets that can
be reopened. Pending Discord messages are cleared as delivery succeeds.
Temporal receives only a run identifier. A manual run also sets the baseline
for the next statement.

```bash
temporal workflow start \
  --type KalshiAccountStatementWorkflow \
  --task-queue finance-tools \
  --workflow-id "kalshi-statement-$(date +%s)"
```

## Bitcoin carry alerts

`CryptoCarryWorkflow` runs on the same `finance-tools` task queue:

```bash
temporal workflow start \
  --type CryptoCarryWorkflow \
  --task-queue finance-tools \
  --workflow-id "crypto-carry-$(date +%s)"
```

Configure the shared worker with:

```dotenv
CRYPTO_CARRY_DISCORD_WEBHOOK_URL=https://discord.com/api/webhooks/...
```

Every 15 minutes the workflow reads Coinbase's public BTC-USD and dated BIT
order books. For each expiry with at least seven days remaining, it considers
buying spot at the ask and shorting futures at the bid, and shorting spot at
the bid and buying futures at the ask. It uses enough quoted spot depth to
match one futures contract, takes the higher signed yield, and annualizes it
on spot notional using the time to expiry. Fees, margin and financing costs
are excluded. The alert's BTC price is the spot midpoint.

The workflow skips futures books with missing, stale, or insufficient quotes.
It flags contracts marked view-only in Coinbase's public listing. It writes
each measured yield to PostgreSQL in the `crypto_carry` schema and alerts
when the highest observed yield exceeds 15% while armed. A valid observation
strictly below 15% re-arms the alert. An empty check or a yield of exactly 15%
leaves the alert armed or disarmed as before. Failed activities surface in
Temporal.

`CryptoCarryWeeklyWorkflow` sends the current BTC midpoint and the minimum
and maximum recorded yields across expiries over the preceding week at
6:00 a.m. Eastern on Saturday. The report includes the number of contract
observations, or indicates when the week has no recorded data.

## ThetaData securities snapshot

`ThetaDataSecuritiesWorkflow` runs on the same `finance-tools` task queue:

```bash
temporal workflow start \
  --type ThetaDataSecuritiesWorkflow \
  --task-queue finance-tools \
  --workflow-id "thetadata-securities-$(date +%s)"
```

Configure the shared worker with:

```dotenv
THETADATA_API_KEY=your-thetadata-api-key
GARAGE_ACCESS_KEY_ID=your-garage-access-key
GARAGE_SECRET_ACCESS_KEY=your-garage-secret-key
QUACK_TOKEN=your-quack-token
ETL_PIPELINE_DISCORD_WEBHOOK=https://discord.com/api/webhooks/...
```

The securities snapshot, the daily option sync, and the option backfill each
post a status message to that webhook when the run finishes. The backfill
also posts when it starts work and when it finds nothing to do. A failed run
posts the reason. A weekend or holiday morning for the option sync posts the
skip reason.

Each run uses the America/New_York calendar day. For `stocks` and
`option_underlyings`, it checks Garage for
`s3://securities-data/securities/<dataset>/YYYY-MM-DD.csv`. A missing object
is fetched from ThetaData, given a `date` column, and uploaded. The workflow
then attaches the `securities_data` Lakekeeper warehouse through the DuckDB
server on port 9494, creates `securities_data.securities` and the symbol
tables when they are absent, and inserts that day's CSV. DuckDB writes the
Iceberg data files as Parquet. A date already present in the table is not
inserted again. Both symbol-list calls take a lease from the shared ThetaData
gate described below.

## ThetaData option chains

`ThetaDataOptionDataWorkflow` loads the previous trading session's option
prices, volume, and open interest for every symbol present in both the latest
Garage stock snapshot and the latest option-underlying snapshot.

```bash
temporal workflow start \
  --type ThetaDataOptionDataWorkflow \
  --task-queue finance-tools \
  --workflow-id "thetadata-option-data-$(date +%s)"
```

The workflow asks ThetaData's calendar which session to store. The `date`
column is that session. A weekend or full-market holiday morning finishes
successfully and leaves the table as it is, because that morning does not
publish the prior session's open interest.

On a trading morning, before any contracts are written, one activity loads
open interest for the highest-volume symbol stored before this trade date.
An empty volume history uses AAPL. ThetaData returns no data when today's
print is not up yet. A print whose timestamps fall on the trade date is the
previous session. Either result fails that activity. Its Temporal retry
policy waits 5 minutes and tries again, up to 6 attempts. The first attempt
runs immediately, so the last attempt is 25 minutes after the start. The
activity's schedule-to-close limit is 30 minutes.

Open interest is stored as `0` when ThetaData sends zero or omits the print
for a symbol after that probe has succeeded. That includes a contract with
no print and a symbol whose whole chain is absent. Thin names are saved that
way.

Symbols go out in descending order of total option volume on the latest stored
session before this trade date. Ties break alphabetically by symbol. The first
run, with an empty volume history, is alphabetical. Each batch is appended to
`securities_data.securities.option_data` when its checkpoints are written.
`securities_data.securities.option_symbol_volume` gets that session's total
volume for each symbol. `securities_data.securities.option_symbol_open_interest`
gets that session split by right, so calls and puts are separate rows and each
row is the sum of that right's open interest. Contracts already stored for that
session still receive a summary row that is missing. After the full session is
stored, the
workflow writes `securities/option_data/YYYY-MM-DD/_COMPLETE`. The next run for
that session reads the marker and returns the stored row count.

## ThetaData option history backfill

`ThetaDataOptionBackfillWorkflow` fills price, volume, and open interest for
every symbol in that same stock and option-underlying join. The window is the
trading sessions on or after the Options Value plan's first access date,
2020-01-01, up to but not including the latest session. Weekends and full
closures are skipped.
Early closes are included. The latest session stays with the 7:00 a.m. job.

```bash
temporal workflow start \
  --type ThetaDataOptionBackfillWorkflow \
  --task-queue finance-tools \
  --workflow-id thetadata-option-backfill-daily
```

Each symbol is requested a few sessions at a time. A range that comes back
short, or that ThetaData rejects, is split, and a single session uses the same
loader as the daily job. Empty chains are stored as empty checkpoints. Rows
already in `option_data` for that symbol and date are not inserted again.
`option_symbol_volume` gets the daily volume total. `option_symbol_open_interest`
gets one open-interest total per right (`call` and `put`). The same append
writes `option_contract_key`, one row per symbol, date, and right.
A stored symbol-day with either summary missing is found from that key table
and filled from `option_data`, including a symbol whose checkpoint marker
already covers the window, and that fill does not call ThetaData. A symbol
is finished only when every session in the window has a checkpoint and every
stored contract day has both summaries. The next morning
fills symbols that are new to the join and any session the daily job missed
once that session is no longer the latest one. A morning with nothing missing
does no ThetaData work.

Progress is the per-session checkpoint under
`securities/option_data/YYYY-MM-DD/symbols/` plus
`securities/option_backfill/{symbol}.json` written after the Iceberg append.
The workflow passes its place through `continue-as-new`. Stopping this
compose, or restarting the worker, leaves the Temporal run open so it
continues when the worker is back. Redis does not store that progress.
Terminating the workflow and starting it again reads the checkpoints and
continues from the symbol-days that are still missing. A symbol that still
fails after five data attempts is left unmarked and retried on the next run.

The backfill acquires the shared gate as `ThetaDataOptionBackfillWorkflow`
(priority 100). While a morning job is waiting, the backfill parks between
calls.

## MarketParquet daily stock and ETF bars

`MarketParquetStockDataWorkflow` loads every `stock_daily` and `etf_daily`
session the free MarketParquet key can see. Each dataset has its own dates
API list. Futures and intraday files are not loaded. The free window is the
last year of daily bars. A later run picks up a newly published session and
leaves rows that have aged out of the free window. A day can load one dataset
when the other is already stored.

```bash
temporal workflow start \
  --type MarketParquetStockDataWorkflow \
  --task-queue finance-tools \
  --workflow-id marketparquet-stock-data-initial
```

Each session is one Parquet file per dataset. Files before 2026-03-27 carry
the trading day in `timestamp` instead of `date`. The workflow writes one
normalized CSV per session to
`s3://securities-data/securities/stock_data/stocks-YYYY-MM-DD.csv` or
`etfs-YYYY-MM-DD.csv` with columns `date`, `symbol`, `asset_type`, `open`,
`high`, `low`, `close`, and `volume`. Stock CSVs already stored as
`YYYY-MM-DD.csv` still count as downloaded. Volume stays a float because
split-adjusted volume is fractional. DuckDB then inserts that CSV into
`securities_data.securities.stock_data`, which stores the Parquet data files
in the Iceberg table. `asset_type` is `Stock` or `ETF`. A stock session with
fewer than 5,000 rows is rejected. An ETF session with fewer than 3,000 rows
is rejected.

A CSV already in Garage is not downloaded again. A dataset already stored for
that date, with at least its row floor, is not inserted again. The job creates
the `securities-data` bucket, the `securities` namespace, and the `stock_data`
table when they are missing. It attaches the existing `securities_data`
warehouse.

Authenticated calls share a Redis bucket at 50 requests per minute, under the
free tier's 60 per minute. A `429` waits for `Retry-After`. Presigned file
downloads do not take a token. Bulk days use the manifest, one call per
missing range, at most 40 dates per activity. Set
`MARKETPARQUET_REQUESTS_PER_MINUTE` from 1 to 60 to change the bucket.

The ETL Discord channel receives a start message and a finished message when
there is work, a single idle message when every session is already stored,
and a failure message when the run raises. Cancellation is not reported.

## Temporal Schedules

Compose runs Redis on the compose network, and every ThetaData call in this
repository takes a lease from it before the request. Worker replicas share the
gate, so a long historical backfill and the morning jobs stay inside the plan's
concurrency limit. `THETADATA_MAX_CONCURRENT` defaults to 2.
`THETADATA_REQUESTS_PER_MINUTE` defaults to 0, which leaves the per-minute
bucket off. `THETADATA_JOB_PRIORITIES` sets the order. A lower number runs
first:

```dotenv
REDIS_URL=redis://redis:6379/0
THETADATA_MAX_CONCURRENT=2
THETADATA_REQUESTS_PER_MINUTE=0
THETADATA_JOB_PRIORITIES=ThetaDataOptionDataWorkflow=10,ThetaDataSecuritiesWorkflow=20,ThetaDataOptionBackfillWorkflow=100
```

The daily option load runs ahead of the symbol snapshot, and both run ahead of
`ThetaDataOptionBackfillWorkflow`. Calls already in flight finish. The morning
job then takes the open slots. A backfill call keeps its lease until the
response returns, refreshing the deadline so a slow week does not lose the slot
while it is still running.

## Temporal Schedules

The following schedules run interest-rate checks hourly on the hour, the
Kalshi statement at 4:55 a.m. Eastern, the Kalshi screener and ThetaData
securities jobs daily at 5:00 a.m. Eastern, the incentive monitor at 5:30 a.m.
Eastern, the ThetaData option chain job daily at 7:00 a.m. Eastern, the option
history backfill daily at 8:30 a.m. Eastern, and the MarketParquet stock and
ETF job daily at 6:00 a.m. Eastern. The Bitcoin carry check runs every 15 minutes
and its weekly report runs at 6:00 a.m. Eastern on Saturday. The carry check
keeps the existing schedule ID `crypto-carry-daily`. Use `temporal schedule
update` for that ID when it already exists. Overlap `Skip` on the backfill
leaves an 8:30 trigger alone while an earlier backfill run is still open.

```bash
temporal schedule create \
  --schedule-id interest-rates-hourly \
  --cron "0 * * * *" \
  --overlap-policy Skip \
  --workflow-id interest-rates-hourly \
  --type InterestRateScrapeWorkflow \
  --task-queue finance-tools

temporal schedule create \
  --schedule-id kalshi-statement-daily \
  --cron "55 4 * * *" \
  --time-zone "America/New_York" \
  --overlap-policy Skip \
  --catchup-window 1h \
  --workflow-id kalshi-statement-daily \
  --type KalshiAccountStatementWorkflow \
  --task-queue finance-tools

temporal schedule create \
  --schedule-id kalshi-markets-daily \
  --cron "0 5 * * *" \
  --time-zone "America/New_York" \
  --overlap-policy Skip \
  --workflow-id kalshi-markets-daily \
  --type KalshiMarketMonitorWorkflow \
  --task-queue finance-tools

temporal schedule create \
  --schedule-id kalshi-incentives-daily \
  --cron "30 5 * * *" \
  --time-zone "America/New_York" \
  --overlap-policy Skip \
  --catchup-window 1h \
  --workflow-id kalshi-incentives-daily \
  --type KalshiIncentiveMonitorWorkflow \
  --task-queue finance-tools

temporal schedule create \
  --schedule-id crypto-carry-daily \
  --interval 15m \
  --catchup-window 5m \
  --overlap-policy Skip \
  --workflow-id crypto-carry-daily \
  --type CryptoCarryWorkflow \
  --task-queue finance-tools

temporal schedule create \
  --schedule-id crypto-carry-weekly \
  --cron "0 6 * * Sat" \
  --time-zone "America/New_York" \
  --overlap-policy Skip \
  --workflow-id crypto-carry-weekly \
  --type CryptoCarryWeeklyWorkflow \
  --task-queue finance-tools

temporal schedule create \
  --schedule-id thetadata-securities-daily \
  --cron "0 5 * * *" \
  --time-zone "America/New_York" \
  --overlap-policy Skip \
  --workflow-id thetadata-securities-daily \
  --type ThetaDataSecuritiesWorkflow \
  --task-queue finance-tools

temporal schedule create \
  --schedule-id thetadata-option-data-daily \
  --cron "0 7 * * *" \
  --time-zone "America/New_York" \
  --overlap-policy Skip \
  --workflow-id thetadata-option-data-daily \
  --type ThetaDataOptionDataWorkflow \
  --task-queue finance-tools

temporal schedule create \
  --schedule-id thetadata-option-backfill-daily \
  --cron "30 8 * * *" \
  --time-zone "America/New_York" \
  --overlap-policy Skip \
  --workflow-id thetadata-option-backfill-daily \
  --type ThetaDataOptionBackfillWorkflow \
  --task-queue finance-tools

temporal schedule create \
  --schedule-id marketparquet-stock-data-daily \
  --cron "0 6 * * *" \
  --time-zone "America/New_York" \
  --catchup-window 0s \
  --overlap-policy Skip \
  --workflow-id marketparquet-stock-data-daily \
  --type MarketParquetStockDataWorkflow \
  --task-queue finance-tools
```

Add `--address` and `--namespace` when the CLI is not already configured for
the intended Temporal frontend and namespace.

## Local development

Install dependencies and run the test suite with `uv`:

```bash
uv sync
uv run pytest
```

Parser tests use local HTML and JSON fixtures and never contact the live
financial sites. Database behavior is tested with SQLite; deployment uses
PostgreSQL, including a transaction-level advisory lock that serializes
snapshot comparison.

## Data and failure behavior

Rates are stored as exact decimal percentages. Each run records successful and
failed sources, every successful observation, the source's advertised effective
date when available, and notification state.

A complete successful source response is compared with that source's previous
complete snapshot:

- New products are reported as additions.
- Changed APYs are shown as old value to new value.
- Missing products are reported as removals.
- An empty or structurally suspicious page fails parsing and is never treated
  as removal of every product.

The initial successful run sends a baseline message. Source failures are
reported to Discord after Temporal exhausts three activity attempts.
