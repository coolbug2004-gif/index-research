#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Refresh completed daily closes for 513500 and 159513.

The script is limited to completed daily bars. It never retrieves a fund NAV,
IOPV, order book, or a tradable intraday price. Tencent's public K-line
endpoint is the primary tail source. Eastmoney is a labelled fallback.
"""
import csv
import datetime as dt
import json
import math
import os
import tempfile
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path


ROOT = Path(__file__).resolve().parent
DATA_DIR = ROOT / "data"
EASTMONEY_ENDPOINT = "https://push2his.eastmoney.com/api/qt/stock/kline/get"
TENCENT_RAW_ENDPOINT = "https://web.ifzq.gtimg.cn/appstock/app/kline/kline"
TENCENT_ADJUSTED_ENDPOINT = "https://web.ifzq.gtimg.cn/appstock/app/fqkline/get"
FUNDS = {
    "513500": {
        "secid": "1.513500", "quote_code": "sh513500", "exchange": "上交所",
        "name": "博时标普500ETF",
    },
    "159513": {
        "secid": "0.159513", "quote_code": "sz159513", "exchange": "深交所",
        "name": "大成纳斯达克100ETF",
    },
}
USER_AGENT = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) IndexResearchV1/1.18"


def china_now():
    return dt.datetime.now(dt.timezone(dt.timedelta(hours=8)))


def last_completed_market_day(now_cn):
    """Avoid importing a potentially unfinished same-day daily bar before 15:20."""
    cutoff = now_cn.date()
    if now_cn.weekday() < 5 and now_cn.time() < dt.time(15, 20):
        cutoff -= dt.timedelta(days=1)
    return cutoff


def request_json(url):
    request = urllib.request.Request(
        url,
        headers={"User-Agent": USER_AGENT, "Accept": "application/json, text/plain, */*"},
    )
    with urllib.request.urlopen(request, timeout=18) as response:
        return json.loads(response.read().decode("utf-8"))


def fetch_eastmoney_klines(secid, adjustment):
    query = urllib.parse.urlencode({
        "secid": secid,
        "klt": "101",
        "fqt": adjustment,
        "lmt": "5000",
        "end": "20500101",
        "fields1": "f1,f2,f3,f4,f5,f6",
        "fields2": "f51,f52,f53,f54,f55,f56,f57,f58,f59,f60,f61",
    })
    payload = request_json(EASTMONEY_ENDPOINT + "?" + query)
    data = payload.get("data") or {}
    lines = data.get("klines") or []
    if not lines:
        raise RuntimeError("东财历史行情接口未返回日线")
    return data, lines


def parse_eastmoney_rows(lines, cutoff):
    rows = []
    seen = set()
    for line in lines:
        fields = line.split(",")
        if len(fields) < 3:
            raise ValueError("东财日线字段不足")
        day = dt.date.fromisoformat(fields[0])
        if day > cutoff:
            continue
        close = float(fields[2])
        if not math.isfinite(close) or close <= 0 or day in seen:
            raise ValueError("东财日线无效或重复")
        seen.add(day)
        rows.append((day, close))
    rows.sort()
    if len(rows) < 120:
        raise ValueError("东财有效日线少于120条")
    return rows


def join_adjusted(raw_rows, adjusted_rows):
    adjusted_by_day = dict(adjusted_rows)
    raw_days = [day for day, _ in raw_rows]
    if set(raw_days) != set(adjusted_by_day):
        raise ValueError("原始与前复权序列的有效日期不一致")
    return [(day, close, adjusted_by_day[day]) for day, close in raw_rows]


def fetch_tencent_rows(quote_code, adjusted, cutoff):
    endpoint = TENCENT_ADJUSTED_ENDPOINT if adjusted else TENCENT_RAW_ENDPOINT
    fields = [quote_code, "day", "", "", "1000"]
    if adjusted:
        fields.append("qfq")
    query = urllib.parse.urlencode({"param": ",".join(fields)})
    payload = request_json(endpoint + "?" + query)
    data = (payload.get("data") or {}).get(quote_code) or {}
    # Some ETFs have no adjustment factor. In that case Tencent returns day,
    # valid as a transparent raw=adjusted fallback for the recent window.
    candidates = data.get("qfqday") if adjusted else data.get("day")
    candidates = candidates or data.get("day") or []
    output, seen = [], set()
    for item in candidates:
        if not isinstance(item, list) or len(item) < 3:
            continue
        day = dt.date.fromisoformat(str(item[0]))
        if day > cutoff:
            continue
        close = float(item[2])
        if not math.isfinite(close) or close <= 0 or day in seen:
            raise ValueError("腾讯日线无效或重复")
        seen.add(day)
        output.append((day, close))
    output.sort()
    if len(output) < 120:
        raise ValueError("腾讯有效日线少于120条")
    return output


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


def verify_overlap(existing, fresh_rows):
    overlap = sorted(set(existing) & {day for day, _ in fresh_rows})
    if len(overlap) < 5:
        raise ValueError("近期行情与本地历史重叠记录不足")
    fresh = dict(fresh_rows)
    for day in overlap[-10:]:
        prior = existing[day]["close"]
        difference = abs(prior - fresh[day]) / prior
        if difference > 0.03:
            raise ValueError("近期收盘价与本地历史偏离超过3%，拒绝覆盖：" + day.isoformat())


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
                day.isoformat(), "%.4f" % item["close"], "%.4f" % item["adjusted"],
                item["source"], "raw",
            ])
        temporary = handle.name
    os.replace(temporary, destination)
    return destination


def eastmoney_refresh(symbol, fund, cutoff, retrieved_at):
    bootstrap = not (DATA_DIR / (symbol + ".csv")).exists()
    raw_data, raw_lines = fetch_eastmoney_klines(fund["secid"], "0")
    adjusted_data, adjusted_lines = fetch_eastmoney_klines(fund["secid"], "1")
    if raw_data.get("code") != symbol or adjusted_data.get("code") != symbol:
        raise RuntimeError("东财代码校验失败：期望" + symbol)
    rows = join_adjusted(
        parse_eastmoney_rows(raw_lines, cutoff), parse_eastmoney_rows(adjusted_lines, cutoff)
    )
    source = (
        "东财历史K线公开接口（%s %s；close为raw未复权，adjusted_close为供应商fqt=1前复权；"
        "非净值/IOPV；拉取于%s）" % (fund["exchange"], fund["name"], retrieved_at)
    )
    records = {day: {"close": close, "adjusted": adjusted, "source": source} for day, close, adjusted in rows}
    write_merged(symbol, records)
    return {
        "symbol": symbol,
        "source": "东财",
        "start": rows[0][0].isoformat(),
        "end": rows[-1][0].isoformat(),
        "updated": True,
        "bootstrap": bootstrap,
    }


def tencent_refresh(symbol, fund, cutoff, retrieved_at):
    existing = load_existing(symbol)
    bootstrap = not existing
    with ThreadPoolExecutor(max_workers=2) as executor:
        raw_future = executor.submit(fetch_tencent_rows, fund["quote_code"], False, cutoff)
        adjusted_future = executor.submit(fetch_tencent_rows, fund["quote_code"], True, cutoff)
        raw_rows = raw_future.result()
        adjusted_rows = adjusted_future.result()
    if bootstrap:
        if len(raw_rows) < 120:
            raise ValueError("腾讯日线不足，拒绝创建短序列")
    else:
        verify_overlap(existing, raw_rows)
    adjusted_by_day = dict(adjusted_rows)
    source = (
        "腾讯公开K线接口备用源（%s %s；close为场内二级市场日线收盘价；"
        "adjusted_close为qfq字段，缺失时与raw相同；非净值/IOPV；拉取于%s）"
        % (fund["exchange"], fund["name"], retrieved_at)
    )
    raw_by_day = dict(raw_rows)
    latest_before = max(existing) if existing else None
    for day, close in raw_by_day.items():
        existing[day] = {
            "close": close,
            "adjusted": adjusted_by_day.get(day, close),
            "source": source,
        }
    write_merged(symbol, existing)
    latest_after = max(existing)
    return {
        "symbol": symbol, "source": "腾讯公开K线", "start": min(existing).isoformat(),
        "end": latest_after.isoformat(),
        "updated": bootstrap or latest_after > latest_before,
        "bootstrap": bootstrap,
    }


def refresh_histories():
    now_cn = china_now()
    cutoff = last_completed_market_day(now_cn)
    retrieved_at = now_cn.strftime("%Y-%m-%d %H:%M 北京时间")
    results = []
    for symbol, fund in FUNDS.items():
        try:
            results.append(tencent_refresh(symbol, fund, cutoff, retrieved_at))
        except (OSError, RuntimeError, ValueError, KeyError, TypeError, json.JSONDecodeError) as primary_error:
            fallback = eastmoney_refresh(symbol, fund, cutoff, retrieved_at)
            fallback["primaryError"] = str(primary_error)
            fallback["source"] = "东财备用"
            results.append(fallback)
    return {"retrievedAt": now_cn.isoformat(), "cutoff": cutoff.isoformat(), "results": results}


def main():
    result = refresh_histories()
    for item in result["results"]:
        print("已更新 %s：%s 至 %s，来源%s" % (
            item["symbol"], item["start"], item["end"], item["source"]
        ))


if __name__ == "__main__":
    main()
