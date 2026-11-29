"""Bounded monthly downloads, resumable by manifest; no trading API calls."""
from __future__ import annotations

import json
import math
import os
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

from .storage import raw_root, save_json, sha256_file, utcnow, write_gzip_jsonl


def monthly_ranges(start: str, end: str):
    cursor, stop = date.fromisoformat(start), date.fromisoformat(end)
    while cursor < stop:
        nxt = (cursor.replace(day=28) + timedelta(days=4)).replace(day=1)
        nxt = min(nxt, stop)
        yield cursor.isoformat(), nxt.isoformat()
        cursor = nxt


def http_session(headers=None):
    import requests
    from requests.adapters import HTTPAdapter
    from urllib3.util.retry import Retry
    session = requests.Session()
    retry = Retry(total=5, backoff_factor=1, status_forcelist=[429, 500, 502, 503, 504],
                  allowed_methods=["GET"], respect_retry_after_header=True)
    session.mount("https://", HTTPAdapter(max_retries=retry))
    session.headers.update(headers or {})
    return session


def get_json(session, url, params=None):
    response = session.get(url, params=params, timeout=(15, 120))
    if response.status_code in (401, 403):
        raise RuntimeError(f"Access denied by {url}. Check credentials, User-Agent, and feed entitlement.")
    response.raise_for_status()
    return response.json()


def canonical(cfg, symbol, stamp, values, retrieved):
    numbers = {key: float(value) for key, value in values.items()}
    # Preserve missing/nonfinite values as JSON null so Spark can quarantine them.
    numbers = {key: value if math.isfinite(value) else None for key, value in numbers.items()}
    return {"symbol": symbol, "timestamp": stamp, **numbers,
            "source": cfg["provider"], "feed": cfg["feed"], "interval": cfg["interval"],
            "adjustment": cfg["adjustment"], "retrieved_at": retrieved}


def yf_records(cfg, symbol, start, end, retrieved):
    import yfinance as yf
    frame = yf.Ticker(symbol).history(start=start, end=end, interval="1d", auto_adjust=True,
                                     actions=False, repair=False, raise_errors=True)
    for stamp, row in frame.iterrows():
        # Yahoo's daily index is exchange-local midnight, not UTC midnight.
        stamp = stamp.tz_localize("America/New_York") if stamp.tzinfo is None else stamp
        yield canonical(cfg, symbol, stamp.tz_convert("UTC").isoformat(),
                        {k: row[k.title()] for k in ("open", "high", "low", "close", "volume")}, retrieved)


def alpaca_records(cfg, symbol, start, end, retrieved, response_dir):
    key, secret = os.getenv("APCA_API_KEY_ID"), os.getenv("APCA_API_SECRET_KEY")
    if not key or not secret:
        raise RuntimeError("Set APCA_API_KEY_ID and APCA_API_SECRET_KEY in your environment.")
    session = http_session({"APCA-API-KEY-ID": key, "APCA-API-SECRET-KEY": secret})
    # Project dates are NY session dates; Alpaca's end is inclusive.
    lower = datetime.fromisoformat(start).replace(tzinfo=ZoneInfo("America/New_York"))
    upper = datetime.fromisoformat(end).replace(tzinfo=ZoneInfo("America/New_York"))
    params = {"symbols": symbol, "timeframe": cfg["interval"], "feed": cfg["feed"],
              "adjustment": "all", "start": lower.isoformat(),
              "end": (upper - timedelta(microseconds=1)).isoformat(), "limit": 10000, "sort": "asc"}
    seen = set()
    page = 0
    while True:
        # At most ~150 initial requests/minute in this single downloader; retries back off.
        time.sleep(0.42)
        payload = get_json(session, "https://data.alpaca.markets/v2/stocks/bars", params)
        write_gzip_jsonl(response_dir / f"page-{page:05d}.json.gz", [payload])
        for row in (payload.get("bars") or {}).get(symbol, []):
            yield canonical(cfg, symbol, row["t"],
                            {key: row[src] for key, src in
                             {"open": "o", "high": "h", "low": "l", "close": "c", "volume": "v"}.items()},
                            retrieved)
        page += 1
        token = payload.get("next_page_token")
        if not token:
            break
        if token in seen:
            raise RuntimeError("Provider repeated a pagination token; aborting incomplete download.")
        seen.add(token)
        params["page_token"] = token


def ingest(cfg, refresh=False):
    if cfg["provider"] == "synthetic":
        raise ValueError("Use the demo command to create synthetic data.")
    # Never request the current incomplete NY session. A later invocation can extend end.
    end = min(cfg["end"], datetime.now(ZoneInfo("America/New_York")).date().isoformat())
    base = raw_root(cfg)
    manifests = []
    for symbol in cfg["symbols"]:
        pending = []
        for start, stop in monthly_ranges(cfg["start"], end):
            shard = base / symbol / f"{start}_{stop}"
            meta_path, bars_path = shard / "manifest.json", shard / "bars.jsonl.gz"
            if not refresh and meta_path.exists() and bars_path.exists():
                meta = json.loads(meta_path.read_text())
                if meta.get("complete") and sha256_file(bars_path) == meta.get("sha256"):
                    manifests.append(meta)
                    continue
            pending.append((start, stop, meta_path, bars_path))
        # Daily histories are small: fetch each symbol once, then write monthly cache shards.
        # The multiyear minute path remains paginated and bounded to one month at a time.
        yahoo_records = None
        retrieved = utcnow()
        if pending and cfg["provider"] == "yfinance":
            yahoo_records = list(yf_records(cfg, symbol, pending[0][0], pending[-1][1], retrieved))
        for start, stop, meta_path, bars_path in pending:
            if cfg["provider"] == "yfinance":
                records = (r for r in yahoo_records if start <=
                           datetime.fromisoformat(r["timestamp"]).astimezone(ZoneInfo("America/New_York")).date().isoformat() < stop)
            else:
                retrieved = utcnow()
                response_dir = Path(cfg["root"]) / "bronze" / "responses" / symbol / start / retrieved.replace(":", "-")
                records = alpaca_records(cfg, symbol, start, stop, retrieved, response_dir)
            count = write_gzip_jsonl(bars_path, records)
            if count == 0:
                # No permanent successful cache marker: zero may mean a transient provider issue.
                raise RuntimeError(f"No bars for {symbol}, {start}..{stop}. Investigate coverage before continuing.")
            meta = {"complete": True, "symbol": symbol, "start_inclusive": start, "end_exclusive": stop,
                    "rows": count, "bytes": bars_path.stat().st_size,
                    "sha256": sha256_file(bars_path), "retrieved_at": retrieved,
                    "source": cfg["provider"], "feed": cfg["feed"], "interval": cfg["interval"],
                    "adjustment": cfg["adjustment"]}
            save_json(meta_path, meta)
            manifests.append(meta)
            print(f"Downloaded {symbol} {start}: {count:,} rows", flush=True)
    save_json(Path(cfg["root"]) / "reports" / "ingestion_manifest.json", manifests)
    return manifests


def ingest_sec(cfg):
    """Current financial filing context, deliberately excluded from historical model features."""
    user_agent = os.getenv("SEC_USER_AGENT", "")
    if "@" not in user_agent:
        raise RuntimeError("Set SEC_USER_AGENT to your team/project name and actual contact email.")
    session = http_session({"User-Agent": user_agent, "Accept-Encoding": "gzip, deflate"})
    mapping = get_json(session, "https://www.sec.gov/files/company_tickers.json")
    by_ticker = {x["ticker"]: x for x in mapping.values()}
    retrieved = utcnow()
    base = Path(cfg["root"]) / "bronze" / "sec" / retrieved.replace(":", "-")
    save_json(base / "ticker_map.json", mapping)
    summaries = []
    for symbol in cfg["symbols"]:
        entry = by_ticker.get(symbol.replace(".", "-"))
        if not entry:
            summaries.append({"symbol": symbol, "status": "no_cik_mapping"})
            continue
        time.sleep(0.25)  # Below SEC's aggregate 10 req/s policy; do not parallelize per team.
        cik = str(entry["cik_str"]).zfill(10)
        url = f"https://data.sec.gov/api/xbrl/companyfacts/CIK{cik}.json"
        facts = get_json(session, url)
        save_json(base / f"{symbol}_{cik}.json", facts)
        summaries.append({"symbol": symbol, "cik": cik, "entity": facts.get("entityName"),
                          "concepts": sum(len(x) for x in facts.get("facts", {}).values()),
                          "source_url": url, "retrieved_at": retrieved,
                          "status": "context_only_not_model_input"})
    save_json(Path(cfg["root"]) / "reports" / "sec_context.json", summaries)
    return summaries
