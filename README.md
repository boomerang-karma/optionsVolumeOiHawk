# optionsVolumeOiHawk

Daily tracker for **options positions building up at specific strikes**. It pulls
end-of-day option chains from [Marketdata.app](https://www.marketdata.app/) for a
watchlist and stores one row per contract per trading day in Postgres, so you can
watch volume and open interest move on a strike over time.

## The signal: OI, not just volume

**Volume** is daily flow — it resets every day. **Open interest (OI)** is the
standing inventory of open contracts. Positions *piling up* at a strike show as
**rising OI day over day**; high volume *with* rising OI is fresh accumulation,
high volume with flat/falling OI is just churn or closing. The job stores both and
the views lean on day-over-day ΔOI.

> Honest limitation: daily OI tells you positions are *building*, not whether
> they're being *bought vs sold* — that needs trade-level bid/ask data (a pricier
> feed). ΔOI plus put/call skew gives a directional lean, which is the goal here.

## What's in this repo

| File | Purpose |
|------|---------|
| `schema.sql` | Postgres DDL: `option_snapshot` table, `ingestion_log`, and 4 views |
| `ingest.py` | Pulls chains from Marketdata.app and upserts daily snapshots |
| `watchlist.yml` | Symbols, expiration window, strike count, filters |
| `requirements.txt` | Python deps |
| `.env.example` | Template for `MARKETDATA_TOKEN` + `DATABASE_URL` |
| `run.sh` | venv wrapper used by cron and manual runs |
| `install.sh` | One-shot env setup for an Oracle Cloud VM (deps, venv, schema, cron) |

## Prerequisites

1. **Marketdata.app token** — start the free [Starter Trial](https://www.marketdata.app/docs/account/plans/starter-trial/)
   (no card, 30 days, 10,000 credits/day). Copy the token from the dashboard.
2. **Neon Postgres** — create a free project at [neon.tech](https://neon.tech) and
   copy the connection string (must include `?sslmode=require`).

## Quickstart (local)

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

cp .env.example .env          # then edit: MARKETDATA_TOKEN, DATABASE_URL

python ingest.py --dry-run    # fetch + parse, print top strikes, no DB write
python ingest.py --apply-schema   # create tables, then ingest today's EOD
python ingest.py              # daily run (today's snapshot)
python ingest.py --date 2026-06-03   # backfill a specific trading day
```

`--dry-run` needs only the token (no DB), so it's the fastest way to confirm
real chains are coming back.

## Deploy on an Oracle Cloud VM

Copy the folder to the VM, then:

```bash
chmod +x install.sh run.sh
./install.sh --apply-schema
nano .env          # if install printed the placeholder warning, fill it now
./run.sh --apply-schema   # create tables (first run also ingests)
./run.sh --dry-run        # sanity check
```

`install.sh` auto-detects the package manager (Oracle Linux `dnf`/`yum` or Ubuntu
`apt`), installs Python + venv + cron, builds the venv, scaffolds `.env`, and
installs two cron jobs:

- **21:00 UTC, Mon–Fri** — EOD pull (~17:00 ET, after the close).
- **11:00 UTC, Tue–Sat** — re-pulls the *previous* session with `--date yesterday`
  to capture OI the OCC finalizes overnight.

OCI VMs default to UTC. If yours differs, or for EST in winter (shift +1h), edit
the hours with `crontab -e`. Logs go to `logs/ingest.log`.

## Credit math (keep it under the trial cap)

The trial always gets **delayed** data and bills **1 credit per option symbol
returned** (the cheap cached feed is paid-only), so the job filters tightly:

```
credits/run ≈ Σ_symbols ( 1 + expirations × strike_limit × 2 )
```

Defaults (2 symbols, ≤6 expirations, `strike_limit` 25): ~602 credits/run, two
runs/day ≈ 1,200 — well under 10,000. Tune `watchlist.yml` as you add symbols.
The script reads the rate-limit headers and logs credits used / remaining, and
treats **HTTP 203** (served from cache) as success.

## Data model & example queries

`option_snapshot` holds one row per `(option_symbol, snapshot_date)`. Helpful views:

```sql
-- Is OI piling up on NVDA $200 calls? (ΔOI day over day)
SELECT snapshot_date, strike, side, volume, open_interest, oi_change
FROM v_contract_daily_change
WHERE underlying = 'NVDA' AND strike = 200 AND side = 'call'
ORDER BY snapshot_date;

-- Put/call ratio trend for a ticker
SELECT snapshot_date, pc_ratio_volume, pc_ratio_oi
FROM v_put_call_ratio WHERE underlying = 'NVDA' ORDER BY snapshot_date;

-- "Money on strike": where are the dollars resting? (latest day)
SELECT strike, side, open_interest, oi_notional
FROM v_money_on_strike
WHERE underlying = 'NVDA'
  AND snapshot_date = (SELECT MAX(snapshot_date) FROM option_snapshot)
ORDER BY oi_notional DESC LIMIT 20;
```

## Next

The dashboard (strike ladder, accumulation-over-time, P/C ratio, money-on-strike)
reads these views. Once a few days of snapshots have accumulated, point a web app
at `DATABASE_URL` and render them.
# optionsVolumeOiHawk
