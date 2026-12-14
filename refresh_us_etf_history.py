#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Refresh the completed daily-close tail for VOO and QQQ.

This is a research-data helper. It uses Yahoo Finance's public chart response
to maintain a completed-daily-bar cache. It can bootstrap a missing local
history when the provider returns a sufficiently long sequence. It does not
retrieve a broker quote, NAV, order book, or an executable price. Invalid or
incomplete daily bars are discarded rather than guessed.
"""
import csv
import datetime as dt
import json
import math
import os
import tempfile
import urllib.parse
import urllib.request
from pathlib import Path
from zoneinfo import ZoneInfo


ROOT = Path(__file__).resolve().parent
DATA_DIR = ROOT / "data"
ENDPOINT = "https://query1.finance.yahoo.com/v8/finance/chart/{symbol}"
SYMBOLS = {"VOO": "Vanguard S&P 500 ETF", "QQQ": "Invesco QQQ Trust"}
BOOTSTRAP_START_DAY = dt.date(2010, 1, 1)
MIN_BOOTSTRAP_RECORDS = 252
NEW_YORK = ZoneInfo("America/New_York")
USER_AGENT = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) IndexResearchV1/1.18"


def load_existing(symbol):
    path = DATA_DIR / (symbol + ".csv")
    if not path.exists():
        return {}
    output = {}
    with path.open(encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        required = {"date", "close", "adjusted_close", "source", "basis"}
        if not required <= set(reader.fieldnames or []):
            raise ValueError(path.name + " 格式不完整")
        for row in reader:
            day = dt.date.fromisoformat(row["date"])
            close = float(row["close"])
            adjusted = float(row["adjusted_close"])
            if day in output or close <= 0 or adjusted <= 0 or row["basis"] != "raw":
                raise ValueError(path.name + " 包含无效记录")
            output[day] = {"close": close, "adjusted": adjusted, "source": row["source"]}
    if len(output) < 120:
        raise ValueError(path.name + " 记录不足")
    return output


def latest_completed_us_day(now):
    cutoff = now.date()
    if now.time() < dt.time(16, 15):
        cutoff -= dt.timedelta(days=1)
    return cutoff


def fetch_daily_rows(symbol, start_day, cutoff):
    # A short overlap lets the updater validate the provider tail against the
    # locally imported history before it changes any file.
    period1 = int(dt.datetime.combine(start_day, dt.time(), dt.timezone.utc).timestamp())
    period2 = int((dt.datetime.now(dt.timezone.utc) + dt.timedelta(days=2)).timestamp())
    query = urllib.parse.urlencode({
        "period1": str(period1), "period2": str(period2), "interval": "1d",
        "includePrePost": "false", "events": "history",
    })
    request = urllib.request.Request(
        ENDPOINT.format(symbol=symbol) + "?" + query,
        headers={"User-Agent": USER_AGENT, "Accept": "application/json, text/plain, */*"},
    )
    with urllib.request.urlopen(request, timeout=35) as response:
        payload = json.loads(response.read().decode("utf-8"))
    result = ((payload.get("chart") or {}).get("result") or [])
    if not result:
        raise RuntimeError("美股历史接口未返回有效日线")
    result = result[0]
    timestamps = result.get("timestamp") or []
    quote = ((result.get("indicators") or {}).get("quote") or [{}])[0]
    closes = quote.get("close") or []
    adjusted = (((result.get("indicators") or {}).get("adjclose") or [{}])[0].get("adjclose") or [])
    output, seen = [], set()
    for index, stamp in enumerate(timestamps):
        if index >= len(closes):
            continue
        day = dt.datetime.fromtimestamp(float(stamp), NEW_YORK).date()
        close = closes[index]
        adjusted_close = adjusted[index] if index < len(adjusted) else close
        if day > cutoff or close is None or adjusted_close is None:
            continue
        close, adjusted_close = float(close), float(adjusted_close)
        if not (math.isfinite(close) and close > 0 and math.isfinite(adjusted_close) and adjusted_close > 0):
            continue
        if day in seen:
            raise ValueError("美股日线日期重复")
        seen.add(day)
        output.append((day, close, adjusted_close))
    output.sort()
    if len(output) < 2:
        raise ValueError("美股接口未返回足够的已完成交易日")
    return output


def verify_overlap(existing, fresh_rows):
    fresh = {day: close for day, close, _ in fresh_rows}
    overlap = sorted(set(existing) & set(fresh))
    if len(overlap) < 2:
        raise ValueError("美股近期行情与本地历史重叠记录不足")
    for day in overlap[-5:]:
        prior = existing[day]["close"]
        difference = abs(prior - fresh[day]) / prior
        if difference > 0.03:
            raise ValueError("美股近期收盘价与本地历史偏离超过3%，拒绝覆盖：" + day.isoformat())


def write_merged(symbol, records):
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    destination = DATA_DIR / (symbol + ".csv")
    with tempfile.NamedTemporaryFile(
        mode="w", encoding="utf-8", newline="", dir=str(DATA_DIR), delete=False
    ) as handle:
        writer = csv.writer(handle)
        writer.writerow(["date", "close", "adjusted_close", "source", "basis"])
        for day in sorted(records):
            item = records[day]
            writer.writerow([
                day.isoformat(), "%.6f" % item["close"], "%.6f" % item["adjusted"],
                item["source"], "raw",
            ])
        temporary = handle.name
    os.replace(temporary, destination)


def refresh_histories():
    now = dt.datetime.now(NEW_YORK)
    cutoff = latest_completed_us_day(now)
    retrieved_at = now.astimezone(dt.timezone(dt.timedelta(hours=8))).strftime("%Y-%m-%d %H:%M 北京时间")
    results = []
    for symbol, name in SYMBOLS.items():
        existing = load_existing(symbol)
        bootstrap = not existing
        start_day = BOOTSTRAP_START_DAY if bootstrap else max(min(existing), max(existing) - dt.timedelta(days=16))
        fresh_rows = fetch_daily_rows(symbol, start_day, cutoff)
        if bootstrap:
            if len(fresh_rows) < MIN_BOOTSTRAP_RECORDS:
                raise ValueError("美股历史接口返回记录不足，拒绝创建短序列：" + symbol)
        else:
            verify_overlap(existing, fresh_rows)
        latest_before = max(existing) if existing else None
        source = (
            "Yahoo Finance公开chart历史接口（%s；已完成交易日日线；close为原始收盘，"
            "adjusted_close为供应商复权字段；非实时可成交价/NAV；拉取于%s）" % (name, retrieved_at)
        )
        for day, close, adjusted_close in fresh_rows:
            existing[day] = {"close": close, "adjusted": adjusted_close, "source": source}
        write_merged(symbol, existing)
        latest_after = max(existing)
        results.append({
            "symbol": symbol, "source": "Yahoo Finance公开历史接口", "start": min(existing).isoformat(),
            "end": latest_after.isoformat(), "updated": bootstrap or latest_after > latest_before,
            "bootstrap": bootstrap,
        })
    return {"retrievedAt": now.isoformat(), "cutoff": cutoff.isoformat(), "results": results}


def main():
    result = refresh_histories()
    for item in result["results"]:
        print("已更新 %s：%s 至 %s" % (item["symbol"], item["start"], item["end"]))


if __name__ == "__main__":
    main()
