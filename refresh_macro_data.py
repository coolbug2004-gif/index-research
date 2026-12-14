#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Build the risk history and independent validation inputs for Index Research V1.

This is a manual refresh helper.  It uses public, named sources and standard
library modules only.  It never sends orders or connects to a brokerage.
"""
import bisect
import csv
import datetime as dt
import io
import json
import math
import os
import sys
import tempfile
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path


ROOT = Path(__file__).resolve().parent
OUTPUT = ROOT / "data" / "macro_risk.csv"
TODAY = dt.date.today().isoformat()
USER_AGENT = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) IndexResearchV1/1.18 research-data-refresh"

FRED = "https://fred.stlouisfed.org/graph/fredgraph.csv?id={series_id}&cos=Close"
SHILLER = (
    "https://raw.githubusercontent.com/adambnash-afk/shiller-data/"
    "main/data/stock_market_data.json"
)
FEAR_GREED = (
    "https://raw.githubusercontent.com/whit3rabbit/fear-greed-data/"
    "main/datasets/cnn_fear_greed.csv"
)
CNN_FEAR_GREED_DIRECT = "https://production.dataviz.cnn.io/index/fearandgreed/graphdata/2021-02-01"
YAHOO_USDCNY = "https://query1.finance.yahoo.com/v8/finance/chart/CNY=X?range=2y&interval=1d&includePrePost=false"
HY_ARCHIVE = (
    "https://raw.githubusercontent.com/chatterjee-aryan/macro_regime_modeling/"
    "master/data/BAMLH0A0HYM2.csv"
)


def fetch_text(url):
    request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(request, timeout=45) as response:
        return response.read().decode("utf-8-sig")


def fetch_json(url, extra_headers=None):
    headers = {"User-Agent": USER_AGENT, "Accept": "application/json, text/plain, */*"}
    headers.update(extra_headers or {})
    request = urllib.request.Request(url, headers=headers)
    with urllib.request.urlopen(request, timeout=45) as response:
        return json.loads(response.read().decode("utf-8-sig"))


def fred_series(series_id):
    reader = csv.DictReader(io.StringIO(fetch_text(FRED.format(series_id=series_id))))
    output = []
    for row in reader:
        text = row.get(series_id, "").strip()
        if not text or text == ".":
            continue
        value = float(text)
        if math.isfinite(value):
            output.append((dt.date.fromisoformat(row["observation_date"]), value))
    if not output:
        raise ValueError("FRED series has no usable observations: " + series_id)
    return output


def interpolate(points, day):
    """Linear interpolation; use the final reported GDP value after its date."""
    dates = [item[0] for item in points]
    position = bisect.bisect_right(dates, day)
    if position == 0:
        return points[0][1]
    if position == len(points):
        return points[-1][1]
    before_day, before_value = points[position - 1]
    after_day, after_value = points[position]
    span = (after_day - before_day).days
    return before_value + (after_value - before_value) * (day - before_day).days / span


def nearest_on_or_after(points, day):
    dates = [item[0] for item in points]
    position = bisect.bisect_left(dates, day)
    if position == len(points) or (points[position][0] - day).days > 7:
        raise ValueError("No S&P 500 observation close to Z.1 anchor " + day.isoformat())
    return points[position]


def buffett_daily_estimate(market_value, sp500, gdp):
    """Z.1 public-equity market value, scaled by S&P 500 to each trading day."""
    anchors = []
    for anchor_day, equity_value in market_value:
        try:
            price_day, price = nearest_on_or_after(sp500, anchor_day)
        except ValueError:
            continue
        anchors.append((anchor_day, equity_value, price_day, price))
    if not anchors:
        raise ValueError("No overlapping Z.1 and S&P 500 history")
    anchor_days = [item[0] for item in anchors]
    latest_gdp_date = gdp[-1][0]
    rows = []
    for day, price in sp500:
        position = bisect.bisect_right(anchor_days, day) - 1
        if position < 0:
            continue
        anchor_day, equity_value, price_day, anchor_price = anchors[position]
        # Z.1 equity market value is in millions of dollars; FRED GDP is in
        # billions of dollars at a seasonally adjusted annual rate.
        value = (equity_value / 1000) * price / anchor_price / interpolate(gdp, day) * 100
        if math.isfinite(value):
            source = (
                "FRED BOGZ1LM883164115Q + SP500 + GDP; "
                "Z.1 anchor {} / GDP latest {} / S&P 500 daily scaling; "
                "built {}"
            ).format(anchor_day.isoformat(), latest_gdp_date.isoformat(), TODAY)
            rows.append(("buffett_ratio", day, value, source))
    return rows


def rolling_200dma_gap(points, metric, source_label):
    """Return a transparent 200-valid-observation moving-average gap series."""
    output, window, total = [], [], 0.0
    for day, price in points:
        window.append(price)
        total += price
        if len(window) > 200:
            total -= window.pop(0)
        if len(window) == 200:
            output.append((
                metric, day, (price / (total / 200) - 1) * 100,
                source_label + "; 200 valid-trading-day simple moving average; built " + TODAY,
            ))
    return output


def fred_rows(metric, points, source_label):
    """Keep raw public FRED observations with a per-row provenance string."""
    return [
        (metric, day, value, source_label + "; built " + TODAY)
        for day, value in points
    ]


def validation_input_rows():
    """Fetch independent card inputs concurrently from the public FRED graph.

    These series are separate from the legacy six-factor risk model.  Keeping
    this narrow refresh path lets a local installation update the four card
    validation sets even if an optional historical mirror used by the legacy
    model is temporarily unavailable.
    """
    requested = {
        "nasdaq100": "NASDAQ100",
        "vix": "VIXCLS",
        "vxn": "VXNCLS",
        "us10y": "DGS10",
        "usdcny": "DEXCHUS",
    }
    print("Downloading independent validation inputs from FRED…", flush=True)
    with ThreadPoolExecutor(max_workers=len(requested)) as executor:
        futures = {name: executor.submit(fred_series, series) for name, series in requested.items()}
        data = {name: future.result() for name, future in futures.items()}
    rows = []
    rows.extend(rolling_200dma_gap(
        data["nasdaq100"], "nasdaq100_200dma_gap_pct", "FRED NASDAQ100 (Nasdaq, Inc.)"
    ))
    rows.extend(fred_rows("vix", data["vix"], "FRED VIXCLS (Cboe VIX)"))
    rows.extend(fred_rows("vxn", data["vxn"], "FRED VXNCLS (Cboe Nasdaq-100 Volatility Index)"))
    rows.extend(fred_rows("us10y_yield_pct", data["us10y"], "FRED DGS10 (US 10-Year Treasury Constant Maturity Rate)"))
    rows.extend(fred_rows("usdcny_spot", data["usdcny"], "FRED DEXCHUS (Chinese Yuan Renminbi per US Dollar spot)"))
    return rows


def load_cape():
    payload = json.loads(fetch_text(SHILLER))
    metadata = payload.get("metadata", {})
    source_date = metadata.get("last_updated", "unknown")
    output = []
    for item in payload.get("data", []):
        value = item.get("cape")
        if value is None:
            continue
        value = float(value)
        if math.isfinite(value):
            output.append((
                "cape", dt.date.fromisoformat(item["date_string"]), value,
                "Robert Shiller data (shillerdata.com); audited mirror snapshot {}".format(source_date),
            ))
    if not output:
        raise ValueError("Shiller snapshot contains no usable CAPE values")
    return output


def load_fear_greed():
    reader = csv.DictReader(io.StringIO(fetch_text(FEAR_GREED)))
    by_day = {}
    for row in reader:
        day = dt.date.fromisoformat(row["Date"])
        value = float(row["Fear Greed"])
        if 0 <= value <= 100 and math.isfinite(value):
            by_day[day] = value
    output = []
    for day in sorted(by_day):
        output.append((
            "fear_greed", day, by_day[day],
            "CNN Fear & Greed historical endpoint; audited mirror whit3rabbit/fear-greed-data; built " + TODAY,
        ))
    if not output:
        raise ValueError("CNN Fear & Greed snapshot contains no usable observations")
    return output


def load_fear_greed_direct():
    """Use CNN's current public page payload for the recent daily tail.

    CNN does not document this endpoint as a stable public API, so the caller
    keeps the prior verified history if the response shape or request fails.
    """
    payload = fetch_json(
        CNN_FEAR_GREED_DIRECT,
        {"Referer": "https://edition.cnn.com/markets/fear-and-greed-index"},
    )
    series = ((payload.get("fear_and_greed_historical") or {}).get("data") or [])
    by_day = {}
    for item in series:
        try:
            timestamp = float(item["x"]) / 1000
            day = dt.datetime.fromtimestamp(timestamp, dt.timezone.utc).date()
            value = float(item["y"])
        except (KeyError, TypeError, ValueError, OSError):
            continue
        if 0 <= value <= 100 and math.isfinite(value):
            by_day[day] = value
    if len(by_day) < 60:
        raise ValueError("CNN Fear & Greed直连数据不足60条")
    return [
        (
            "fear_greed", day, value,
            "CNN Fear & Greed页面公开数据；直连更新于" + TODAY,
        )
        for day, value in sorted(by_day.items())
    ]


def load_usdcny_yahoo_tail():
    """Fetch completed USD/CNY daily observations for the validation layer.

    The current day's foreign-exchange bar is intentionally excluded because it
    can still change. The FRED series remains the fallback if this public quote
    response is unavailable or malformed.
    """
    payload = fetch_json(YAHOO_USDCNY)
    result = ((payload.get("chart") or {}).get("result") or [])
    if not result:
        raise ValueError("USD/CNY公开日线未返回数据")
    result = result[0]
    timestamps = result.get("timestamp") or []
    quotes = ((result.get("indicators") or {}).get("quote") or [{}])[0].get("close") or []
    cutoff = dt.date.today() - dt.timedelta(days=1)
    by_day = {}
    for index, stamp in enumerate(timestamps):
        if index >= len(quotes) or quotes[index] is None:
            continue
        day = dt.datetime.fromtimestamp(float(stamp), dt.timezone.utc).date()
        value = float(quotes[index])
        if day <= cutoff and 5 <= value <= 10 and math.isfinite(value):
            by_day[day] = value
    if len(by_day) < 60:
        raise ValueError("USD/CNY公开日线不足60条")
    return [
        (
            "usdcny_spot", day, value,
            "Yahoo Finance公开USD/CNY日线；仅使用已完成日线；直连更新于" + TODAY,
        )
        for day, value in sorted(by_day.items())
    ]


def load_hy_history(current_fred):
    """Join a historical FRED mirror to FRED's current rolling 3-year window.

    ICE/FRED withdrew observations older than roughly three years in April
    2026.  The older history is a local-research mirror, so it is verified
    against the overlapping official FRED observations before use and its
    provenance is deliberately shown separately in the exported rows.
    """
    reader = csv.DictReader(io.StringIO(fetch_text(HY_ARCHIVE)))
    archive = {}
    for row in reader:
        text = row.get("BAMLH0A0HYM2", "").strip()
        if not text or text == ".":
            continue
        day = dt.date.fromisoformat(row.get("observation_date", row.get("DATE", "")))
        value = float(text)
        if value >= 0 and math.isfinite(value):
            archive[day] = value
    if not archive:
        raise ValueError("High-yield archive contains no usable observations")
    official = dict(current_fred)
    overlap = sorted(set(archive) & set(official))
    exact = sum(abs(archive[day] - official[day]) < 1e-9 for day in overlap)
    if len(overlap) < 60 or exact / len(overlap) < 0.99:
        raise ValueError("High-yield historical mirror fails FRED overlap validation")
    rows = []
    for day in sorted(archive):
        if day in official:
            continue
        rows.append((
            "hy_oas_pct", day, archive[day],
            "FRED BAMLH0A0HYM2 historical mirror (chatterjee-aryan/macro_regime_modeling); "
            "overlap checked against direct FRED, built " + TODAY,
        ))
    for day, value in current_fred:
        rows.append((
            "hy_oas_pct", day, value,
            "FRED BAMLH0A0HYM2 (ICE BofA US High Yield OAS); built " + TODAY,
        ))
    return rows


def validate(rows):
    required = {
        "buffett_ratio", "cape", "hy_oas_pct", "curve_10y2y_pct",
        "sp500_200dma_gap_pct", "fear_greed", "nasdaq100_200dma_gap_pct",
        "vix", "vxn", "us10y_yield_pct", "usdcny_spot",
    }
    counts = {key: 0 for key in required}
    seen = set()
    for metric, day, value, source in rows:
        if metric not in required or not isinstance(day, dt.date):
            raise ValueError("Unknown macro row")
        if day > dt.date.today() or not math.isfinite(value) or not source:
            raise ValueError("Invalid macro row: " + metric + " " + day.isoformat())
        pair = (metric, day)
        if pair in seen:
            raise ValueError("Duplicate macro date: " + metric + " " + day.isoformat())
        seen.add(pair)
        counts[metric] += 1
    incomplete = [key for key, count in counts.items() if count < 60]
    if incomplete:
        raise ValueError("Less than 60 observations: " + ", ".join(sorted(incomplete)))
    return counts


def write_rows(rows):
    """Validate and atomically replace the local history file."""
    rows.sort(key=lambda item: (item[0], item[1]))
    counts = validate(rows)
    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(
        "w", encoding="utf-8", newline="", delete=False, dir=str(OUTPUT.parent)
    ) as handle:
        temporary = Path(handle.name)
        writer = csv.writer(handle)
        writer.writerow(["metric", "date", "value", "source"])
        for metric, day, value, source in rows:
            writer.writerow([metric, day.isoformat(), "{:.10g}".format(value), source])
    os.replace(str(temporary), str(OUTPUT))
    print("Wrote", OUTPUT)
    for key in sorted(counts):
        latest = max(row[1] for row in rows if row[0] == key)
        print(key, counts[key], latest.isoformat())


def refresh_validation_only():
    """Merge fresh independent validation inputs into an existing local pack."""
    if not OUTPUT.exists():
        raise ValueError("找不到现有 macro_risk.csv；请先运行完整刷新")
    targets = {
        "nasdaq100_200dma_gap_pct", "vix", "vxn", "us10y_yield_pct", "usdcny_spot",
    }
    retained = []
    with OUTPUT.open(encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        for row in reader:
            if row.get("metric") in targets:
                continue
            retained.append((
                row["metric"], dt.date.fromisoformat(row["date"]),
                float(row["value"]), row["source"],
            ))
    retained.extend(validation_input_rows())
    write_rows(retained)


def existing_rows_by_metric():
    if not OUTPUT.exists():
        raise ValueError("找不到现有 macro_risk.csv；请先运行完整刷新")
    grouped = {}
    with OUTPUT.open(encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        required = {"metric", "date", "value", "source"}
        if not required <= set(reader.fieldnames or []):
            raise ValueError("macro_risk.csv 格式不完整")
        for row in reader:
            metric = row["metric"]
            grouped.setdefault(metric, []).append((
                metric, dt.date.fromisoformat(row["date"]), float(row["value"]), row["source"],
            ))
    return grouped


def merge_metric_tail(previous, fresh):
    """Keep old history before a fresh source's first date, replace its tail."""
    if not fresh:
        raise ValueError("刷新序列为空")
    first_day = min(row[1] for row in fresh)
    retained = [row for row in previous if row[1] < first_day]
    return retained + fresh


def refresh_online_tail():
    """Refresh online macro tails without requiring all optional history mirrors.

    The routine updates each independent group only after that group is fully
    validated. Failed groups retain their prior local records and are returned
    to the page as failures, so a transient source outage never creates a
    synthetic replacement or erases a valid history.
    """
    global TODAY
    TODAY = dt.date.today().isoformat()
    grouped = existing_rows_by_metric()
    series_ids = {
        "market_value": "BOGZ1LM883164115Q", "gdp": "GDP", "sp500": "SP500",
        "hy": "BAMLH0A0HYM2", "curve": "T10Y2Y", "nasdaq100": "NASDAQ100",
        "vix": "VIXCLS", "vxn": "VXNCLS", "us10y": "DGS10", "usdcny": "DEXCHUS",
    }
    fetched, failures = {}, []
    with ThreadPoolExecutor(max_workers=5) as executor:
        futures = {name: executor.submit(fred_series, code) for name, code in series_ids.items()}
        for name, future in futures.items():
            try:
                fetched[name] = future.result()
            except (OSError, ValueError, KeyError, TypeError, UnicodeDecodeError) as exc:
                failures.append({"group": "FRED/" + name, "error": str(exc)})

    updated_groups = []

    def replace_group(label, metric_rows):
        metrics = {row[0] for row in metric_rows}
        by_metric = {metric: [] for metric in metrics}
        for row in metric_rows:
            by_metric[row[0]].append(row)
        for metric, rows in by_metric.items():
            grouped[metric] = merge_metric_tail(grouped.get(metric, []), rows)
        updated_groups.append({"group": label, "metrics": sorted(metrics)})

    required_core = {"market_value", "gdp", "sp500"}
    if required_core <= set(fetched):
        try:
            replace_group("估值与标普趋势", (
                buffett_daily_estimate(fetched["market_value"], fetched["sp500"], fetched["gdp"])
                + rolling_200dma_gap(fetched["sp500"], "sp500_200dma_gap_pct", "FRED SP500")
            ))
        except (ValueError, ArithmeticError) as exc:
            failures.append({"group": "估值与标普趋势", "error": str(exc)})

    if "hy" in fetched:
        replace_group("信用利差", fred_rows(
            "hy_oas_pct", fetched["hy"], "FRED BAMLH0A0HYM2 (ICE BofA US High Yield OAS)"
        ))
    if "curve" in fetched:
        replace_group("期限利差", fred_rows(
            "curve_10y2y_pct", fetched["curve"], "FRED T10Y2Y (US Treasury 10Y minus 2Y)"
        ))

    validation_names = {"nasdaq100", "vix", "vxn", "us10y", "usdcny"}
    if validation_names <= set(fetched):
        replace_group("标的专属验证", (
            rolling_200dma_gap(
                fetched["nasdaq100"], "nasdaq100_200dma_gap_pct", "FRED NASDAQ100 (Nasdaq, Inc.)"
            )
            + fred_rows("vix", fetched["vix"], "FRED VIXCLS (Cboe VIX)")
            + fred_rows("vxn", fetched["vxn"], "FRED VXNCLS (Cboe Nasdaq-100 Volatility Index)")
            + fred_rows("us10y_yield_pct", fetched["us10y"], "FRED DGS10 (US 10-Year Treasury Constant Maturity Rate)")
            + fred_rows("usdcny_spot", fetched["usdcny"], "FRED DEXCHUS (Chinese Yuan Renminbi per US Dollar spot)")
        ))
    else:
        missing = ", ".join(sorted(validation_names - set(fetched)))
        failures.append({"group": "标的专属验证", "error": "缺少FRED序列：" + missing})

    try:
        replace_group("美元兑人民币", load_usdcny_yahoo_tail())
    except (OSError, ValueError, KeyError, TypeError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        failures.append({"group": "美元兑人民币", "error": str(exc)})

    try:
        replace_group("情绪", load_fear_greed_direct())
    except (OSError, ValueError, KeyError, TypeError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        failures.append({"group": "CNN恐惧与贪婪", "error": str(exc)})

    rows = [row for metric_rows in grouped.values() for row in metric_rows]
    write_rows(rows)
    latest = {
        metric: max(rows_for_metric, key=lambda row: row[1])[1].isoformat()
        for metric, rows_for_metric in grouped.items() if rows_for_metric
    }
    return {
        "updatedAt": dt.datetime.now(dt.timezone(dt.timedelta(hours=8))).isoformat(),
        "updatedGroups": updated_groups, "failures": failures, "latest": latest,
    }


def main():
    print("Downloading FRED Z.1 public-equity market value…", flush=True)
    market_value = fred_series("BOGZ1LM883164115Q")
    print("Downloading FRED GDP…", flush=True)
    gdp = fred_series("GDP")
    print("Downloading FRED S&P 500…", flush=True)
    sp500 = fred_series("SP500")
    print("Downloading FRED high-yield OAS…", flush=True)
    hy = fred_series("BAMLH0A0HYM2")
    print("Downloading FRED 10Y–2Y spread…", flush=True)
    curve = fred_series("T10Y2Y")
    print("Downloading FRED Nasdaq-100…", flush=True)
    nasdaq100 = fred_series("NASDAQ100")
    print("Downloading FRED VIX / VXN…", flush=True)
    vix = fred_series("VIXCLS")
    vxn = fred_series("VXNCLS")
    print("Downloading FRED 10-year Treasury / USD-CNY…", flush=True)
    us10y = fred_series("DGS10")
    usdcny = fred_series("DEXCHUS")

    rows = []
    rows.extend(buffett_daily_estimate(market_value, sp500, gdp))
    print("Downloading Shiller CAPE snapshot…", flush=True)
    rows.extend(load_cape())
    print("Downloading high-yield history mirror and checking overlap…", flush=True)
    rows.extend(load_hy_history(hy))
    rows.extend((
        "curve_10y2y_pct", day, value,
        "FRED T10Y2Y (US Treasury 10Y minus 2Y); built " + TODAY,
    ) for day, value in curve)
    rows.extend(rolling_200dma_gap(
        sp500, "sp500_200dma_gap_pct", "FRED SP500"
    ))
    rows.extend(rolling_200dma_gap(
        nasdaq100, "nasdaq100_200dma_gap_pct", "FRED NASDAQ100 (Nasdaq, Inc.)"
    ))
    rows.extend(fred_rows("vix", vix, "FRED VIXCLS (Cboe VIX)"))
    rows.extend(fred_rows("vxn", vxn, "FRED VXNCLS (Cboe Nasdaq-100 Volatility Index)"))
    rows.extend(fred_rows("us10y_yield_pct", us10y, "FRED DGS10 (US 10-Year Treasury Constant Maturity Rate)"))
    rows.extend(fred_rows("usdcny_spot", usdcny, "FRED DEXCHUS (Chinese Yuan Renminbi per US Dollar spot)"))
    print("Downloading CNN Fear & Greed snapshot…", flush=True)
    rows.extend(load_fear_greed())
    write_rows(rows)


if __name__ == "__main__":
    if "--online-tail" in sys.argv:
        result = refresh_online_tail()
        print(json.dumps(result, ensure_ascii=False, indent=2))
    elif "--validation-only" in sys.argv:
        refresh_validation_only()
    else:
        main()
