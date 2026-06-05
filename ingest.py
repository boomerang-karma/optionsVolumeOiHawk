#!/usr/bin/env python3
"""
optionsVolumeOiHawk - daily options volume / open-interest ingestion.

Pulls end-of-day option-chain snapshots from Marketdata.app for a watchlist
and upserts one row per contract per trading day into Postgres (Neon).

Why OI and not just volume: volume is daily flow (resets every day); open
interest is the standing inventory of open contracts. Rising OI + high volume
at a strike = fresh accumulation. This job stores both so the dashboard can
lean on day-over-day change in OI.

Usage:
    python ingest.py                      # ingest today's EOD snapshot
    python ingest.py --date 2026-06-03    # ingest a specific trading day (EOD)
    python ingest.py --dry-run            # fetch + parse, print summary, no DB
    python ingest.py --apply-schema       # run schema.sql first, then ingest
    python ingest.py --symbols NVDA,MU    # override watchlist symbols
    python ingest.py -v                   # verbose / debug logging

Env (see .env.example):
    MARKETDATA_TOKEN   Marketdata.app API token (required)
    DATABASE_URL       Neon Postgres URL    (required unless --dry-run)
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
import time
from dataclasses import dataclass
from datetime import date, datetime, timezone
from typing import Any, Optional

try:
    from zoneinfo import ZoneInfo
except ImportError:  # Python < 3.9
    ZoneInfo = None  # type: ignore

import requests

# Optional deps (only needed for certain modes) -----------------------------
try:
    import yaml
except ImportError:
    yaml = None

try:
    from dotenv import load_dotenv
except ImportError:
    load_dotenv = None

try:
    import psycopg2
    from psycopg2.extras import execute_values
except ImportError:
    psycopg2 = None


LOG = logging.getLogger("oihawk")
BASE_URL = "https://api.marketdata.app/v1/options"
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
try:
    EASTERN = ZoneInfo("America/New_York") if ZoneInfo else timezone.utc
except Exception:  # tzdata missing on a slim container
    EASTERN = timezone.utc

# Column order shared by the parsed row dicts and the INSERT statement.
COLUMNS = [
    "snapshot_date", "option_symbol", "underlying", "expiration", "strike",
    "side", "dte", "volume", "open_interest", "bid", "bid_size", "ask",
    "ask_size", "mid", "last", "underlying_price", "iv", "delta", "gamma",
    "theta", "vega", "rho", "in_the_money", "intrinsic_value",
    "extrinsic_value", "updated_at",
]

INSERT_SQL = """
INSERT INTO option_snapshot (
    snapshot_date, option_symbol, underlying, expiration, strike, side, dte,
    volume, open_interest, bid, bid_size, ask, ask_size, mid, last,
    underlying_price, iv, delta, gamma, theta, vega, rho,
    in_the_money, intrinsic_value, extrinsic_value, updated_at
) VALUES %s
ON CONFLICT (option_symbol, snapshot_date) DO UPDATE SET
    volume           = EXCLUDED.volume,
    open_interest    = EXCLUDED.open_interest,
    bid = EXCLUDED.bid, bid_size = EXCLUDED.bid_size,
    ask = EXCLUDED.ask, ask_size = EXCLUDED.ask_size,
    mid = EXCLUDED.mid, last = EXCLUDED.last,
    underlying_price = EXCLUDED.underlying_price,
    iv = EXCLUDED.iv, delta = EXCLUDED.delta, gamma = EXCLUDED.gamma,
    theta = EXCLUDED.theta, vega = EXCLUDED.vega, rho = EXCLUDED.rho,
    in_the_money     = EXCLUDED.in_the_money,
    intrinsic_value  = EXCLUDED.intrinsic_value,
    extrinsic_value  = EXCLUDED.extrinsic_value,
    updated_at       = EXCLUDED.updated_at,
    ingested_at      = now();
"""


# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------
@dataclass
class Config:
    symbols: list[str]
    dte_min: int
    dte_max: int
    max_count: int
    explicit_expirations: Optional[list[str]]
    strike_limit: int
    min_open_interest: int
    min_volume: int


def load_config(path: str) -> Config:
    if yaml is None:
        raise RuntimeError("PyYAML not installed; run: pip install -r requirements.txt")
    with open(path) as fh:
        raw = yaml.safe_load(fh) or {}
    exp = raw.get("expirations", {}) or {}
    strikes = raw.get("strikes", {}) or {}
    filters = raw.get("filters", {}) or {}
    return Config(
        symbols=[s.strip().upper() for s in (raw.get("symbols") or []) if s],
        dte_min=int(exp.get("dte_min", 0)),
        dte_max=int(exp.get("dte_max", 60)),
        max_count=int(exp.get("max_count", 6)),
        explicit_expirations=exp.get("explicit"),
        strike_limit=int(strikes.get("limit", 25)),
        min_open_interest=int(filters.get("min_open_interest", 0)),
        min_volume=int(filters.get("min_volume", 0)),
    )


# ---------------------------------------------------------------------------
# Marketdata.app client
# ---------------------------------------------------------------------------
class RateLimitExceeded(RuntimeError):
    pass


class MarketDataClient:
    """Thin client for the options endpoints with retry + rate-limit handling.

    Trial/free plans always receive delayed data and bill 1 credit per option
    symbol returned, so callers must keep requests tightly filtered. HTTP 203
    means "served from cache" and is treated as success.
    """

    def __init__(self, token: str, timeout: int = 30, max_retries: int = 4):
        self.session = requests.Session()
        self.session.headers.update({
            "Authorization": f"Bearer {token}",
            "Accept": "application/json",
        })
        self.timeout = timeout
        self.max_retries = max_retries
        self.requests_made = 0
        self.limit: Optional[int] = None
        self.remaining: Optional[int] = None
        self.first_remaining: Optional[int] = None

    def _read_rate_headers(self, resp: requests.Response) -> None:
        for key, attr in (("X-Api-Ratelimit-Limit", "limit"),
                          ("X-Api-Ratelimit-Remaining", "remaining")):
            val = resp.headers.get(key)
            if val is not None:
                try:
                    setattr(self, attr, int(float(val)))
                except ValueError:
                    pass
        if self.remaining is not None and self.first_remaining is None:
            self.first_remaining = self.remaining

    def _retry_wait(self, resp: requests.Response) -> Optional[float]:
        ra = resp.headers.get("Retry-After")
        if ra:
            try:
                return float(ra)
            except ValueError:
                pass
        reset = resp.headers.get("X-Api-Ratelimit-Reset")
        if reset:
            try:
                return max(0.0, float(reset) - time.time())
            except ValueError:
                pass
        return None

    def _get(self, path: str, params: dict[str, Any]) -> dict[str, Any]:
        url = f"{BASE_URL}/{path}/"
        last_err: Optional[str] = None
        for attempt in range(self.max_retries):
            try:
                resp = self.session.get(url, params=params, timeout=self.timeout)
            except requests.RequestException as exc:
                last_err = str(exc)
                time.sleep(2 ** attempt)
                continue
            self.requests_made += 1
            self._read_rate_headers(resp)

            if resp.status_code in (200, 203):          # 203 = cache hit, still OK
                try:
                    return resp.json()
                except ValueError:
                    return {"s": "no_data"}
            if resp.status_code == 204:                 # no content
                return {"s": "no_data"}
            if resp.status_code == 429:
                wait = self._retry_wait(resp)
                if wait is None or wait > 90:
                    raise RateLimitExceeded(
                        "Marketdata credit limit reached (daily counter resets "
                        "9:30 AM ET). Reduce watchlist/strikes or try later."
                    )
                LOG.warning("429 rate-limited; sleeping %.0fs then retrying", wait)
                time.sleep(wait)
                continue
            if 500 <= resp.status_code < 600:
                last_err = f"{resp.status_code} server error"
                time.sleep(2 ** attempt)
                continue
            raise RuntimeError(f"{resp.status_code} from {url}: {resp.text[:200]}")
        raise RuntimeError(f"Exhausted retries for {url} ({last_err})")

    def expirations(self, symbol: str, snap_date: Optional[str] = None) -> list[str]:
        params: dict[str, Any] = {}
        if snap_date:
            params["date"] = snap_date
        data = self._get(f"expirations/{symbol}", params)
        if data.get("s") == "ok":
            return list(data.get("expirations", []) or [])
        return []

    def chain(self, symbol: str, expiration: str, strike_limit: int,
              snap_date: Optional[str] = None, min_oi: int = 0,
              min_vol: int = 0) -> dict[str, Any]:
        params: dict[str, Any] = {
            "expiration": expiration,
            "strikeLimit": strike_limit,
        }
        if snap_date:
            params["date"] = snap_date
        if min_oi:
            params["minOpenInterest"] = min_oi
        if min_vol:
            params["minVolume"] = min_vol
        return self._get(f"chain/{symbol}", params)


# ---------------------------------------------------------------------------
# Parsing
# ---------------------------------------------------------------------------
def _col(data: dict[str, Any], name: str, i: int, cast=None):
    arr = data.get(name)
    if not arr or i >= len(arr):
        return None
    val = arr[i]
    if val is None:
        return None
    if cast is not None:
        try:
            return cast(val)
        except (TypeError, ValueError):
            return None
    return val


def _ts_to_dt(ts) -> Optional[datetime]:
    if ts is None:
        return None
    try:
        return datetime.fromtimestamp(int(ts), tz=timezone.utc)
    except (TypeError, ValueError, OSError):
        return None


def parse_chain(data: dict[str, Any], *, underlying: str, expiration: date,
                snapshot_date: date) -> list[dict[str, Any]]:
    """Turn the column-oriented chain response into a list of row dicts."""
    if data.get("s") != "ok":
        return []
    symbols = data.get("optionSymbol") or []
    n = len(symbols)
    dte = (expiration - snapshot_date).days
    rows: list[dict[str, Any]] = []
    for i in range(n):
        side = _col(data, "side", i)
        rows.append({
            "snapshot_date": snapshot_date,
            "option_symbol": symbols[i],
            "underlying": _col(data, "underlying", i) or underlying,
            "expiration": expiration,
            "strike": _col(data, "strike", i, float),
            "side": (side or "").lower() or None,
            "dte": dte,
            "volume": _col(data, "volume", i, int),
            "open_interest": _col(data, "openInterest", i, int),
            "bid": _col(data, "bid", i, float),
            "bid_size": _col(data, "bidSize", i, int),
            "ask": _col(data, "ask", i, float),
            "ask_size": _col(data, "askSize", i, int),
            "mid": _col(data, "mid", i, float),
            "last": _col(data, "last", i, float),
            "underlying_price": _col(data, "underlyingPrice", i, float),
            "iv": _col(data, "iv", i, float),
            "delta": _col(data, "delta", i, float),
            "gamma": _col(data, "gamma", i, float),
            "theta": _col(data, "theta", i, float),
            "vega": _col(data, "vega", i, float),
            "rho": _col(data, "rho", i, float),
            "in_the_money": _col(data, "inTheMoney", i, bool),
            "intrinsic_value": _col(data, "intrinsicValue", i, float),
            "extrinsic_value": _col(data, "extrinsicValue", i, float),
            "updated_at": _ts_to_dt(_col(data, "updated", i)),
        })
    return rows


def select_expirations(all_exps: list[str], snap: date, cfg: Config) -> list[date]:
    if cfg.explicit_expirations:
        out = []
        for s in cfg.explicit_expirations:
            try:
                out.append(date.fromisoformat(str(s)))
            except ValueError:
                LOG.warning("Skipping invalid explicit expiration: %s", s)
        return out
    picked: list[date] = []
    for s in all_exps:
        try:
            d = date.fromisoformat(str(s))
        except ValueError:
            continue
        dte = (d - snap).days
        if cfg.dte_min <= dte <= cfg.dte_max:
            picked.append(d)
    picked.sort()
    return picked[: cfg.max_count]


# ---------------------------------------------------------------------------
# Database
# ---------------------------------------------------------------------------
def get_conn():
    url = os.environ.get("DATABASE_URL")
    if not url:
        raise RuntimeError("DATABASE_URL not set (see .env.example)")
    if psycopg2 is None:
        raise RuntimeError("psycopg2 not installed; run: pip install -r requirements.txt")
    return psycopg2.connect(url)


def apply_schema(conn, path: str) -> None:
    with open(path) as fh:
        ddl = fh.read()
    with conn.cursor() as cur:
        cur.execute(ddl)
    conn.commit()
    LOG.info("Applied schema from %s", path)


def upsert_rows(conn, rows: list[dict[str, Any]]) -> int:
    if not rows:
        return 0
    tuples = [tuple(r[c] for c in COLUMNS) for r in rows]
    with conn.cursor() as cur:
        execute_values(cur, INSERT_SQL, tuples, page_size=500)
    conn.commit()
    return len(tuples)


def write_run_log(conn, *, snapshot_date: date, symbols: list[str],
                  rows: int, requests_made: int, credits: Optional[int],
                  status: str, message: str, started: datetime) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO ingestion_log
                (run_started_at, run_ended_at, snapshot_date, symbols,
                 rows_upserted, requests_made, credits_used, status, message)
            VALUES (%s, now(), %s, %s, %s, %s, %s, %s, %s)
            """,
            (started, snapshot_date, symbols, rows, requests_made,
             credits, status, message),
        )
    conn.commit()


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def today_eastern() -> date:
    return datetime.now(EASTERN).date()


def parse_args(argv: Optional[list[str]] = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Daily options OI/volume ingestion (Marketdata.app -> Postgres)")
    p.add_argument("--date", help="Trading day to snapshot, YYYY-MM-DD (default: today ET)")
    p.add_argument("--config", default=os.environ.get("WATCHLIST_FILE", os.path.join(SCRIPT_DIR, "watchlist.yml")))
    p.add_argument("--symbols", help="Comma-separated symbols to override the watchlist")
    p.add_argument("--dry-run", action="store_true", help="Fetch + parse only; do not touch the DB")
    p.add_argument("--apply-schema", action="store_true", help="Run schema.sql before ingesting")
    p.add_argument("-v", "--verbose", action="store_true", help="Debug logging")
    return p.parse_args(argv)


def main(argv: Optional[list[str]] = None) -> int:
    args = parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)-7s %(message)s",
        datefmt="%H:%M:%S",
    )

    # Load .env if present.
    if load_dotenv is not None:
        load_dotenv(os.path.join(SCRIPT_DIR, ".env"))

    token = os.environ.get("MARKETDATA_TOKEN")
    if not token:
        LOG.error("MARKETDATA_TOKEN not set. Add it to .env (see .env.example).")
        return 2

    cfg = load_config(args.config)
    if args.symbols:
        cfg.symbols = [s.strip().upper() for s in args.symbols.split(",") if s.strip()]
    if not cfg.symbols:
        LOG.error("No symbols configured. Edit %s or pass --symbols.", args.config)
        return 2

    snap = date.fromisoformat(args.date) if args.date else today_eastern()
    snap_param = args.date if args.date else None  # only pass date to API for historical pulls
    LOG.info("Snapshot date %s | symbols: %s", snap, ", ".join(cfg.symbols))

    client = MarketDataClient(token)
    started = datetime.now(timezone.utc)

    # Optional schema apply (needs DB).
    conn = None
    if not args.dry_run:
        conn = get_conn()
        if args.apply_schema:
            apply_schema(conn, os.path.join(SCRIPT_DIR, "schema.sql"))

    all_rows: list[dict[str, Any]] = []
    status = "ok"
    message = ""
    try:
        for symbol in cfg.symbols:
            if cfg.explicit_expirations:
                exps = select_expirations([], snap, cfg)
            else:
                exps = select_expirations(client.expirations(symbol, snap_param), snap, cfg)
            if not exps:
                LOG.warning("%s: no expirations in dte window [%d,%d]",
                            symbol, cfg.dte_min, cfg.dte_max)
                continue
            sym_rows = 0
            for exp in exps:
                data = client.chain(
                    symbol, exp.isoformat(), cfg.strike_limit,
                    snap_date=snap_param,
                    min_oi=cfg.min_open_interest, min_vol=cfg.min_volume,
                )
                rows = parse_chain(data, underlying=symbol, expiration=exp,
                                   snapshot_date=snap)
                all_rows.extend(rows)
                sym_rows += len(rows)
                LOG.debug("%s %s -> %d contracts", symbol, exp, len(rows))
            LOG.info("%s: %d expirations, %d contracts", symbol, len(exps), sym_rows)
    except RateLimitExceeded as exc:
        status, message = "partial", str(exc)
        LOG.error(str(exc))
    except Exception as exc:  # noqa: BLE001
        status, message = "error", str(exc)
        LOG.exception("Ingestion failed")

    credits_used = None
    if client.first_remaining is not None and client.remaining is not None:
        credits_used = max(0, client.first_remaining - client.remaining)

    # Summary
    LOG.info("Fetched %d contract-rows across %d requests%s",
             len(all_rows), client.requests_made,
             f" | ~{credits_used} credits used" if credits_used is not None else "")
    if client.remaining is not None:
        LOG.info("Credits remaining today: %s / %s", client.remaining, client.limit)

    if args.dry_run:
        _print_dry_run_summary(all_rows)
        return 0 if status == "ok" else 1

    written = 0
    try:
        written = upsert_rows(conn, all_rows)
        LOG.info("Upserted %d rows into option_snapshot", written)
        write_run_log(conn, snapshot_date=snap, symbols=cfg.symbols, rows=written,
                      requests_made=client.requests_made, credits=credits_used,
                      status=status, message=message[:500], started=started)
    finally:
        if conn is not None:
            conn.close()

    return 0 if status == "ok" else 1


def _print_dry_run_summary(rows: list[dict[str, Any]]) -> None:
    if not rows:
        print("\n[dry-run] No rows fetched.")
        return
    # Top 10 strikes by open interest, as a sanity check.
    ranked = sorted(rows, key=lambda r: (r["open_interest"] or 0), reverse=True)[:10]
    print(f"\n[dry-run] {len(rows)} contract-rows fetched. Top 10 by open interest:\n")
    print(f"{'symbol':<22}{'side':<6}{'strike':>9}{'OI':>9}{'vol':>9}{'mid':>9}")
    print("-" * 64)
    for r in ranked:
        print(f"{r['option_symbol']:<22}{r['side'] or '':<6}"
              f"{r['strike'] or 0:>9.2f}{r['open_interest'] or 0:>9}"
              f"{r['volume'] or 0:>9}{(r['mid'] or 0):>9.2f}")
    print()


if __name__ == "__main__":
    sys.exit(main())
