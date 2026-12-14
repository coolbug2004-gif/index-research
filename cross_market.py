#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Cross-market and QDII data-governance helpers for Index Research.

Routine source scans maintain an explicit automatic status.  A machine-found
risk notice blocks concrete order advice automatically and is rechecked on the
next scan; it does not require the user to re-enter routine status data.
Manual override remains available only for an exceptional source conflict.
Automatic scans never invent a NAV date, IOPV timestamp, or a tradable price.
"""
from __future__ import annotations

import csv
import datetime as dt
import hashlib
import html
import json
import math
import re
import shutil
import subprocess
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from statistics import median
from urllib.request import Request, urlopen
from zoneinfo import ZoneInfo


CST = dt.timezone(dt.timedelta(hours=8))
US_EASTERN = ZoneInfo("America/New_York")

OFFICIAL_CALENDAR_SOURCES = {
    "cn": "https://www.sse.com.cn/aboutus/mediacenter/hotandd/c/c_20251121_10785996.shtml",
    "us": "https://www.nyse.com/markets/hours-calendars",
}

# These dates are an explicit 2026 baseline, not an indefinitely reusable
# calendar.  A local override file can add future years or exceptional closures.
CALENDAR_2026 = {
    "cn": [
        "2026-01-01", "2026-01-02", "2026-02-16", "2026-02-17", "2026-02-18",
        "2026-02-19", "2026-02-20", "2026-02-23", "2026-04-06", "2026-05-01",
        "2026-05-04", "2026-05-05", "2026-06-19", "2026-09-25", "2026-10-01",
        "2026-10-02", "2026-10-05", "2026-10-06", "2026-10-07",
    ],
    "us": [
        "2026-01-01", "2026-01-19", "2026-02-16", "2026-04-03", "2026-05-25",
        "2026-06-19", "2026-07-03", "2026-09-07", "2026-11-26", "2026-12-25",
    ],
}

FUND_SOURCES = {
    "513500": {
        "name": "博时标普500ETF",
        "exchange": "上交所",
        "officialSources": [
            {
                "name": "上交所ETF申购赎回清单",
                "url": "https://www.sse.com.cn/disclosure/fund/etflist/detail.shtml?fundid=513500",
                "marker": "513500",
                "mode": "etf_creation_redemption",
            },
            {
                "name": "博时基金ETF列表",
                "url": "https://www.bosera.com/fund/etfList.do?fundCode=513500",
                "marker": "513500",
                "mode": "etf_creation_redemption",
            },
        ],
    },
    "159513": {
        "name": "大成纳斯达克100ETF",
        "exchange": "深交所",
        "officialSources": [
            {
                "name": "深交所ETF信息披露",
                "url": "https://www.szse.cn/disclosure/fund/etf/index.html",
                "marker": "159513",
            },
            {
                "name": "大成基金官网",
                "url": "https://download.dcfund.com.cn/main/home/index.shtml",
                "marker": "大成纳斯达克100",
                "mode": "notice_feed",
            },
        ],
    },
}

NOTICE_KEYWORDS = (
    ("临时停牌", "临时停牌"),
    ("暂停申购", "暂停申购"),
    ("暂停赎回", "暂停赎回"),
    ("暂停.*申购", "限制或暂停申购"),
    ("暂停.*赎回", "限制或暂停赎回"),
    ("限制.*申购", "限制申购"),
    ("限制.*赎回", "限制赎回"),
    ("溢价风险提示", "溢价风险提示"),
    ("二级市场交易价格.*溢价", "二级市场溢价风险"),
)


def _read_json(path: Path, default: dict) -> dict:
    if not path.exists():
        return default
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return default
    return value if isinstance(value, dict) else default


def _write_json(path: Path, value: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(path.suffix + ".tmp")
    temp.write_text(json.dumps(value, ensure_ascii=False, indent=2), encoding="utf-8")
    temp.replace(path)


def iso_cst(moment: dt.datetime | None = None) -> str:
    moment = moment or dt.datetime.now(tz=CST)
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=CST)
    return moment.astimezone(CST).isoformat(timespec="seconds")


def default_market_calendar() -> dict:
    return {
        "version": 1,
        "source": OFFICIAL_CALENDAR_SOURCES,
        "years": {"2026": CALENDAR_2026},
        "note": "仅内置2026年官方休市日映射。新年度或临时休市须由本机用户更新覆盖文件。",
    }


def load_market_calendar(overrides_path: Path) -> dict:
    calendar = default_market_calendar()
    override = _read_json(overrides_path, {})
    years = override.get("years") if isinstance(override.get("years"), dict) else {}
    for year, value in years.items():
        if not isinstance(year, str) or not isinstance(value, dict):
            continue
        base = calendar["years"].setdefault(year, {"cn": [], "us": []})
        for market in ("cn", "us"):
            additions = value.get(market, [])
            if isinstance(additions, list):
                base[market] = sorted({str(day) for day in base.get(market, []) + additions})
    calendar["overrideLoaded"] = overrides_path.exists()
    return calendar


def _market_closed_on(market: str, moment: dt.datetime, calendar: dict) -> tuple[bool, str]:
    local = moment.astimezone(CST if market == "cn" else US_EASTERN)
    if local.weekday() >= 5:
        return True, "周末"
    year = str(local.year)
    year_data = calendar.get("years", {}).get(year)
    if not isinstance(year_data, dict):
        return False, "未载入该年度官方休市表"
    if local.date().isoformat() in set(year_data.get(market, [])):
        return True, "官方休市日"
    return False, "交易日"


def market_sessions(moment: dt.datetime | None, calendar: dict) -> dict:
    moment = moment or dt.datetime.now(tz=CST)
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=CST)
    cn_now = moment.astimezone(CST)
    us_now = moment.astimezone(US_EASTERN)
    cn_closed, cn_reason = _market_closed_on("cn", cn_now, calendar)
    us_closed, us_reason = _market_closed_on("us", us_now, calendar)
    cn_time = cn_now.time()
    cn_continuous = not cn_closed and (
        dt.time(9, 30) <= cn_time <= dt.time(11, 30)
        or dt.time(13, 0) <= cn_time <= dt.time(15, 0)
    )
    us_time = us_now.time()
    us_premarket = not us_closed and dt.time(4, 0) <= us_time < dt.time(9, 30)
    us_regular = not us_closed and dt.time(9, 30) <= us_time < dt.time(16, 0)
    return {
        "observedAt": iso_cst(moment),
        "cn": {
            "localTime": cn_now.isoformat(timespec="seconds"),
            "marketDay": not cn_closed,
            "reason": cn_reason,
            "continuous": cn_continuous,
            "window": "09:30–11:30，13:00–15:00（北京时间）",
        },
        "us": {
            "localTime": us_now.isoformat(timespec="seconds"),
            "marketDay": not us_closed,
            "reason": us_reason,
            "premarket": us_premarket,
            "regular": us_regular,
            "premarketWindow": "04:00–09:30（纽约时间）",
            "regularWindow": "09:30–16:00（纽约时间）",
        },
        "calendarCoverage": "2026" if cn_now.year == 2026 else "需更新",
        "calendarSource": OFFICIAL_CALENDAR_SOURCES,
    }


def in_cn_continuous(moment: dt.datetime | None, calendar: dict) -> bool:
    return bool(market_sessions(moment, calendar)["cn"]["continuous"])


def in_us_premarket(moment: dt.datetime | None, calendar: dict) -> bool:
    return bool(market_sessions(moment, calendar)["us"]["premarket"])


def default_fund_status() -> dict:
    statuses = {}
    for symbol, spec in FUND_SOURCES.items():
        statuses[symbol] = {
            "symbol": symbol,
            "name": spec["name"],
            "exchange": spec["exchange"],
            "subscription": "自动同步中",
            "redemption": "自动同步中",
            "dailyLimit": None,
            "reviewState": "auto_pending",
            "state": "自动同步中",
            "officialUrl": None,
            "sourceName": None,
            "publishedAt": None,
            "effectiveFrom": None,
            "effectiveUntil": None,
            "officialNavDate": None,
            "iopvAsOf": None,
            "announcement": None,
            "lastConfirmedAt": None,
            "lastDetectedAt": None,
            "documentHash": None,
            "sourceHealth": [],
            "note": "系统将自动扫描交易所与基金公司来源。仅在异常公告、来源冲突或无法识别基金时提示处理。",
        }
    return {"version": 1, "updatedAt": None, "statuses": statuses, "alerts": []}


def load_fund_status(path: Path) -> dict:
    state = default_fund_status()
    raw = _read_json(path, {})
    if not raw:
        return state
    incoming = raw.get("statuses")
    if isinstance(incoming, dict):
        for symbol in state["statuses"]:
            if isinstance(incoming.get(symbol), dict):
                state["statuses"][symbol].update(incoming[symbol])
    state["alerts"] = raw.get("alerts", [])[-50:] if isinstance(raw.get("alerts"), list) else []
    state["updatedAt"] = raw.get("updatedAt") if isinstance(raw.get("updatedAt"), str) else None
    return state


def _clean_text(value: object, limit: int = 800) -> str:
    return str(value or "").strip()[:limit]


def confirm_fund_status(path: Path, payload: dict, moment: dt.datetime | None = None) -> dict:
    """Record a human-confirmed primary-source status.

    This is deliberately separate from notice scanning.  It gives the operator
    an auditable way to confirm the actual status after opening the official
    announcement or product page.
    """
    symbol = _clean_text(payload.get("symbol"), 16)
    if symbol not in FUND_SOURCES:
        raise ValueError("仅支持513500或159513")
    allowed = {"正常", "限大额", "暂停", "待核验"}
    subscription = _clean_text(payload.get("subscription"), 16)
    redemption = _clean_text(payload.get("redemption"), 16)
    if subscription not in allowed or redemption not in allowed:
        raise ValueError("申购与赎回状态须为正常、限大额、暂停或待核验")
    source_name = _clean_text(payload.get("sourceName"), 80)
    official_url = _clean_text(payload.get("officialUrl"), 600)
    if not source_name or not official_url.startswith(("https://", "http://")):
        raise ValueError("须填写官方来源名称与官方链接")
    daily_limit = payload.get("dailyLimit")
    if daily_limit in (None, ""):
        daily_limit = None
    else:
        try:
            daily_limit = float(daily_limit)
        except (TypeError, ValueError) as exc:
            raise ValueError("限额须为非负数字") from exc
        if not math.isfinite(daily_limit) or daily_limit < 0:
            raise ValueError("限额须为非负数字")
    moment = moment or dt.datetime.now(tz=CST)
    state = load_fund_status(path)
    record = state["statuses"][symbol]
    for field in ("publishedAt", "effectiveFrom", "effectiveUntil", "officialNavDate", "iopvAsOf", "announcement"):
        if field in payload:
            record[field] = _clean_text(payload.get(field), 160) or None
    record.update({
        "subscription": subscription,
        "redemption": redemption,
        "dailyLimit": daily_limit,
        "reviewState": "confirmed",
        "state": "已确认",
        "sourceName": source_name,
        "officialUrl": official_url,
        "lastConfirmedAt": iso_cst(moment),
        "note": "由本机用户依据一手来源确认；仍须以盘中IOPV、价差、成交额和时间戳重新核验。",
    })
    state["updatedAt"] = iso_cst(moment)
    _write_json(path, state)
    return state


def _http_get(url: str, timeout: int = 12) -> tuple[bytes, str]:
    request = Request(url, headers={"User-Agent": "IndexResearch/1.20 local research"})
    with urlopen(request, timeout=timeout) as response:
        return response.read(), response.headers.get_content_type() or ""


def _html_text(raw: bytes) -> str:
    decoded = raw.decode("utf-8", errors="ignore")
    decoded = re.sub(r"<(script|style)[^>]*>.*?</\1>", " ", decoded, flags=re.I | re.S)
    decoded = re.sub(r"<[^>]+>", " ", decoded)
    return re.sub(r"\s+", " ", html.unescape(decoded)).strip()


def _pdf_text(raw: bytes) -> str:
    """Optional local PDF text hook.  It remains unavailable without pdftotext."""
    command = shutil.which("pdftotext")
    if not command:
        return ""
    try:
        result = subprocess.run(
            [command, "-", "-"], input=raw, capture_output=True, timeout=20, check=False
        )
    except (OSError, subprocess.SubprocessError):
        return ""
    return result.stdout.decode("utf-8", errors="ignore") if result.returncode == 0 else ""


def _source_text(raw: bytes, content_type: str) -> str:
    return _pdf_text(raw) if "pdf" in content_type.lower() else _html_text(raw)


def _nearby_iso_date(text: str, position: int, radius: int = 500) -> str | None:
    """Return a nearby publication date without guessing one from observation time."""
    excerpt = text[max(0, position - radius): position + radius]
    match = re.search(r"(20\d{2})[年-](\d{1,2})[月-](\d{1,2})", excerpt)
    if not match:
        return None
    year, month, day = (int(part) for part in match.groups())
    try:
        return dt.date(year, month, day).isoformat()
    except ValueError:
        return None


def _source_operational_state(symbol: str, source: dict, text: str) -> dict | None:
    """Parse narrowly scoped, current operational facts from an official page.

    This deliberately handles only pages whose source configuration identifies
    an explicit structured endpoint.  Generic keyword hits remain weaker
    alerts and never become a synthetic fund status.
    """
    marker = str(source.get("marker") or "")
    marker_position = text.casefold().find(marker.casefold()) if marker else -1
    if marker_position < 0:
        return None
    mode = source.get("mode")

    if mode == "etf_creation_redemption":
        # Both the SSE and Bosera current ETF creation/redemption pages expose
        # either “仅允许赎回” or the two explicit yes/no fields.  This is a
        # live operational restriction, distinct from a historical PDF notice.
        nearby = text[max(0, marker_position - 1600): marker_position + 3600]
        redemption_only = "仅允许赎回" in nearby
        no_subscription = bool(re.search(r"是否允许申购\s*[：:]?\s*否", nearby))
        yes_redemption = bool(re.search(r"是否允许赎回\s*[：:]?\s*是", nearby))
        if redemption_only or (no_subscription and yes_redemption):
            return {
                "reviewState": "auto_restricted",
                "state": "自动确认：仅允许赎回",
                "subscription": "暂停",
                "redemption": "正常",
                "announcement": "当前ETF申赎清单：仅允许赎回",
                "publishedAt": _nearby_iso_date(text, marker_position),
                "note": "自动读取当前官方ETF申赎清单：当前仅允许赎回。二级市场仍可交易，但申购暂停会削弱套利机制并提高溢价风险。",
            }
        yes_subscription = bool(re.search(r"是否允许申购\s*[：:]?\s*是", nearby))
        if yes_subscription and yes_redemption:
            return {
                "reviewState": "auto_clear",
                "state": "自动巡检完成",
                "subscription": "正常",
                "redemption": "正常",
                "announcement": "当前ETF申赎清单：允许申购、赎回",
                "publishedAt": _nearby_iso_date(text, marker_position),
                "note": "自动读取当前官方ETF申赎清单，未见申购或赎回限制；仍须核验盘中IOPV、价差、成交额和时间戳。",
            }

    if mode == "notice_feed" and symbol == "159513":
        pattern = re.compile(
            r"大成纳斯达克100.{0,120}?二级市场交易价格溢价风险提示(?:及|与)?停复牌公告"
        )
        match = pattern.search(text)
        if match:
            return {
                "reviewState": "auto_alert",
                "state": "自动风险提示",
                "subscription": "公告风险提示",
                "redemption": "公告风险提示",
                "announcement": "大成纳斯达克100ETF二级市场溢价风险提示及停复牌公告",
                "publishedAt": _nearby_iso_date(text, match.start()),
                "note": "官方信息披露页列出二级市场溢价风险提示及停复牌公告。系统已自动阻断具体下单限价与份额；公告撤销或状态变化前维持观察。",
            }
    return None


def _source_alert(symbol: str, source: dict, raw: bytes, content_type: str, observed_at: str, text: str | None = None) -> dict | None:
    text = text if text is not None else _source_text(raw, content_type)
    marker = source.get("marker", "")
    marker_at = text.find(marker)
    if marker_at < 0:
        return None
    context = text[max(0, marker_at - 1200): marker_at + 2400]
    for pattern, label in NOTICE_KEYWORDS:
        if re.search(pattern, context, flags=re.I):
            return {
                "id": hashlib.sha256((symbol + source["url"] + label + context[:500]).encode("utf-8")).hexdigest()[:16],
                "symbol": symbol,
                "label": label,
                "reviewState": "detected",
                "state": "待复核",
                "sourceName": source["name"],
                "officialUrl": source["url"],
                "observedAt": observed_at,
                "documentHash": hashlib.sha256(raw).hexdigest(),
                "excerpt": context[:700],
                "note": "自动扫描仅发现关键词，未确认公告对象、发布日期、金额上限或生效时间。",
            }
    return None


def _scan_official_source(symbol: str, source: dict, observed_at: str) -> tuple[str, dict, dict | None]:
    """Fetch one source and return source health plus an optional risk alert."""
    try:
        raw, content_type = _http_get(source["url"])
        text = _source_text(raw, content_type)
        marker = str(source.get("marker") or "")
        marker_found = bool(marker and marker.casefold() in text.casefold())
        operational_state = _source_operational_state(symbol, source, text) if marker_found else None
        health = {
            "sourceName": source["name"],
            "officialUrl": source["url"],
            "checkedAt": observed_at,
            "ok": True,
            "markerFound": marker_found,
            "contentType": content_type,
            "documentHash": hashlib.sha256(raw).hexdigest(),
            "operationalState": operational_state,
        }
        alert = None if operational_state else _source_alert(symbol, source, raw, content_type, observed_at, text)
        return symbol, health, alert
    except Exception as exc:  # External websites are expected to fail occasionally.
        return symbol, {
            "sourceName": source["name"],
            "officialUrl": source["url"],
            "checkedAt": observed_at,
            "ok": False,
            "markerFound": False,
            "error": _clean_text(exc, 180),
            "operationalState": None,
        }, None


def refresh_fund_status(path: Path, moment: dt.datetime | None = None) -> dict:
    """Automatically scan official sources and escalate only real exceptions.

    A detected keyword alert remains an explicit safety gate.  A successful
    source that contains the fund marker moves routine status to ``auto_clear``
    and needs no user confirmation.  Missing/opaque source pages remain
    ``auto_pending`` and retry automatically; they are a data-availability
    issue, not an instruction to enter data manually.
    """
    moment = moment or dt.datetime.now(tz=CST)
    observed_at = iso_cst(moment)
    state = load_fund_status(path)
    new_alerts = []
    health_by_symbol = {symbol: [] for symbol in FUND_SOURCES}
    jobs = [
        (symbol, source)
        for symbol, spec in FUND_SOURCES.items()
        for source in spec["officialSources"]
    ]
    with ThreadPoolExecutor(max_workers=len(jobs)) as executor:
        futures = [executor.submit(_scan_official_source, symbol, source, observed_at) for symbol, source in jobs]
        for future in as_completed(futures):
            symbol, health, alert = future.result()
            health_by_symbol[symbol].append(health)
            if alert:
                new_alerts.append(alert)

    for symbol in FUND_SOURCES:
        health = health_by_symbol[symbol]
        record = state["statuses"][symbol]
        record["sourceHealth"] = health
        hits = [alert for alert in new_alerts if alert["symbol"] == symbol]
        structured_states = [
            item for item in health
            if isinstance(item.get("operationalState"), dict)
        ]
        if structured_states:
            priority = {"auto_alert": 3, "auto_restricted": 2, "auto_clear": 1}
            selected_health = max(
                structured_states,
                key=lambda item: priority.get(item["operationalState"].get("reviewState"), 0),
            )
            selected = selected_health["operationalState"]
            record.update({
                "subscription": selected["subscription"],
                "redemption": selected["redemption"],
                "dailyLimit": None,
                "reviewState": selected["reviewState"],
                "state": selected["state"],
                "sourceName": selected_health["sourceName"],
                "officialUrl": selected_health["officialUrl"],
                "publishedAt": selected.get("publishedAt"),
                "announcement": selected["announcement"],
                "documentHash": selected_health.get("documentHash"),
                "lastDetectedAt": observed_at if selected["reviewState"] == "auto_alert" else None,
                "note": selected["note"],
            })
        elif hits:
            # A keyword match on an identifiable official source is a safety
            # alert, not a request for the user to re-key routine data.  It
            # automatically blocks concrete order advice and is replaced by a
            # later structured state or a clean rescan.
            record["lastDetectedAt"] = observed_at
            record["state"] = "自动风险提示"
            record["reviewState"] = "auto_alert"
            record["subscription"] = "公告关键词提示"
            record["redemption"] = "公告关键词提示"
            record["announcement"] = hits[0]["label"]
            record["officialUrl"] = hits[0]["officialUrl"]
            record["sourceName"] = hits[0]["sourceName"]
            record["documentHash"] = hits[0]["documentHash"]
            record["note"] = "自动扫描在可识别官方页面中匹配到风险关键词，已自动阻断具体下单限价与份额；后续巡检会自动复核并更新状态。"
        elif record.get("reviewState") in {"unverified", "auto_pending", "auto_clear", "auto_alert", "auto_restricted", "detected"}:
            verified_sources = [item for item in health if item.get("ok") and item.get("markerFound")]
            readable_sources = [item for item in health if item.get("ok")]
            if verified_sources:
                source = verified_sources[0]
                record.update({
                    "subscription": "未发现暂停",
                    "redemption": "未发现暂停",
                    "dailyLimit": None,
                    "reviewState": "auto_clear",
                    "state": "自动巡检完成",
                    "officialUrl": source["officialUrl"],
                    "sourceName": source["sourceName"],
                    "lastDetectedAt": None,
                    "note": "已自动扫描可识别的官方来源，未命中暂停申赎、限购、临时停牌或溢价风险关键词；来源页面改版或公告未被网页索引时仍可能漏报。",
                })
            elif readable_sources:
                record.update({
                    "subscription": "自动同步待重试",
                    "redemption": "自动同步待重试",
                    "reviewState": "auto_pending",
                    "state": "自动同步未确认",
                    "note": "官方页面可访问，但当前页面未包含可核对的基金标识；系统会自动重试，暂不生成具体下单限价。",
                })
            else:
                record.update({
                    "subscription": "来源暂不可用",
                    "redemption": "来源暂不可用",
                    "reviewState": "auto_pending",
                    "state": "自动同步失败",
                    "note": "官方来源暂时无法读取，系统将在下一次自动同步重试；无需手工录入普通状态。",
                })
    known = {alert.get("id") for alert in state.get("alerts", []) if isinstance(alert, dict)}
    state["alerts"] = (state.get("alerts", []) + [x for x in new_alerts if x["id"] not in known])[-50:]
    state["updatedAt"] = observed_at
    _write_json(path, state)
    return {"state": state, "newAlerts": new_alerts, "observedAt": observed_at}


def _percentile(values: list[float], point: float) -> float | None:
    if not values:
        return None
    values = sorted(values)
    if len(values) == 1:
        return values[0]
    index = (len(values) - 1) * point
    low = int(math.floor(index))
    high = int(math.ceil(index))
    if low == high:
        return values[low]
    return values[low] + (values[high] - values[low]) * (index - low)


def _premium_summary(rows: list[dict], *, usable_state: str, insufficient_state: str, reason_prefix: str) -> dict:
    """Summarize one explicitly labelled premium series without mixing bases."""
    if not rows:
        return {
            "state": "待接入",
            "count": 0,
            "basis": None,
            "latestDate": None,
            "p20": None,
            "median": None,
            "p80": None,
            "p95": None,
            "reason": reason_prefix + "无有效记录",
        }
    by_basis: dict[str, list[dict]] = {}
    for row in rows:
        by_basis.setdefault(row["basis"], []).append(row)
    selected_basis, selected = max(by_basis.items(), key=lambda pair: len(pair[1]))
    selected = sorted(selected, key=lambda item: item["date"])[-60:]
    values = [item["premiumPct"] for item in selected]
    usable = len(values) >= 60
    return {
        "state": usable_state if usable else insufficient_state,
        "count": len(values),
        "basis": selected_basis,
        "latestDate": selected[-1]["date"],
        "p20": _percentile(values, 0.20),
        "median": median(values),
        "p80": _percentile(values, 0.80),
        "p95": _percentile(values, 0.95),
        "reason": (
            reason_prefix + "最近60个有效样本"
            if usable else reason_prefix + "样本少于60个，不能替代同口径实时IOPV分位"
        ),
    }


def _read_official_nav_fallback(history_path: Path) -> dict[str, dict]:
    """Build a clearly separated EOD NAV reference series.

    ``qdii_nav_history.csv`` is intentionally opt-in.  Its ``market_date``
    is the domestic ETF trading day whose *closing price* is paired with an
    official NAV supplied by the user.  The result is useful for explaining a
    cold start, but it is not a real-time IOPV series and must never unlock a
    trade candidate.
    """
    result: dict[str, dict] = {}
    nav_path = history_path.with_name("qdii_nav_history.csv")
    nav_rows: dict[str, dict[str, dict]] = {symbol: {} for symbol in FUND_SOURCES}
    if not nav_path.exists():
        for symbol in FUND_SOURCES:
            result[symbol] = {
                "state": "待接入",
                "count": 0,
                "basis": "close/official_nav_eod",
                "latestDate": None,
                "p20": None,
                "median": None,
                "p80": None,
                "p95": None,
                "reason": "自动净值历史源尚未接入；等待可信同口径IOPV源接入",
                "canUnlockTrade": False,
            }
        return result

    try:
        with nav_path.open(encoding="utf-8-sig", newline="") as handle:
            for row in csv.DictReader(handle):
                symbol = str(row.get("symbol", "")).strip()
                market_date = str(row.get("market_date", "")).strip()
                nav_date = str(row.get("nav_date", "")).strip()
                source = str(row.get("source", "")).strip()
                if symbol not in nav_rows or not market_date or not nav_date or not source:
                    continue
                try:
                    nav = float(str(row.get("nav", "")).strip())
                except ValueError:
                    continue
                if nav > 0 and math.isfinite(nav):
                    # The last explicitly imported row for a date wins, making
                    # corrections deterministic while preserving a simple CSV.
                    nav_rows[symbol][market_date] = {
                        "nav": nav,
                        "navDate": nav_date,
                        "source": source,
                    }
    except OSError:
        for symbol in FUND_SOURCES:
            result[symbol] = {
                "state": "待接入",
                "count": 0,
                "basis": "close/official_nav_eod",
                "latestDate": None,
                "p20": None,
                "median": None,
                "p80": None,
                "p95": None,
                "reason": "官方历史NAV文件无法读取",
                "canUnlockTrade": False,
            }
        return result

    for symbol in FUND_SOURCES:
        close_path = history_path.parent / (symbol + ".csv")
        close_by_date: dict[str, float] = {}
        try:
            with close_path.open(encoding="utf-8-sig", newline="") as handle:
                for row in csv.DictReader(handle):
                    date = str(row.get("date", "")).strip()
                    try:
                        close = float(str(row.get("close", "")).strip())
                    except ValueError:
                        continue
                    if date and close > 0 and math.isfinite(close):
                        close_by_date[date] = close
        except OSError:
            close_by_date = {}

        derived_rows = []
        for market_date, nav_record in nav_rows[symbol].items():
            close = close_by_date.get(market_date)
            if close is None:
                continue
            derived_rows.append({
                "date": market_date,
                "premiumPct": (close / nav_record["nav"] - 1) * 100,
                "basis": "close/official_nav_eod",
            })
        summary = _premium_summary(
            derived_rows,
            usable_state="辅助可用",
            insufficient_state="样本不足",
            reason_prefix="历史日终收盘价/官方NAV辅助序列：",
        )
        summary["canUnlockTrade"] = False
        summary["warning"] = "历史日终NAV辅助参考，不能替代带独立时间戳的盘中IOPV或解锁买入条件。"
        result[symbol] = summary
    return result


def read_premium_history(path: Path) -> dict:
    """Read same-basis IOPV premium samples and a separate optional NAV fallback.

    Required same-basis CSV columns are ``date,symbol,premium_pct,basis``.
    A separate official-NAV end-of-day reference may be displayed during a
    cold start, but it remains incapable of satisfying the real-time gate.
    """
    grouped: dict[str, list[dict]] = {symbol: [] for symbol in FUND_SOURCES}
    read_error = ""
    if path.exists():
        try:
            with path.open(encoding="utf-8-sig", newline="") as handle:
                for row in csv.DictReader(handle):
                    symbol = str(row.get("symbol", "")).strip()
                    basis = str(row.get("basis", "")).strip()
                    date = str(row.get("date", "")).strip()
                    if symbol not in grouped or not basis or not date:
                        continue
                    try:
                        premium = float(str(row.get("premium_pct", "")).strip())
                    except ValueError:
                        continue
                    if math.isfinite(premium):
                        grouped[symbol].append({"date": date, "premiumPct": premium, "basis": basis})
        except OSError:
            read_error = "无法读取同口径溢价历史"
    else:
        read_error = "尚未导入同口径溢价历史"

    nav_fallback = _read_official_nav_fallback(path)
    result = {}
    for symbol, rows in grouped.items():
        summary = _premium_summary(
            rows,
            usable_state="可用",
            insufficient_state="样本不足",
            reason_prefix="同口径",
        )
        if not rows and read_error:
            summary["reason"] = read_error
        summary["historicalNavFallback"] = nav_fallback[symbol]
        result[symbol] = summary
    return result


def premium_gate(symbol: str, premium_pct: float | None, fund_state: dict, premium_stats: dict) -> dict:
    record = fund_state.get("statuses", {}).get(symbol, {})
    stats = premium_stats.get(symbol, {})
    blockers = []
    warnings = []
    review_state = record.get("reviewState", "unverified")
    if review_state == "auto_alert":
        blockers.append("官方来源提示溢价、停复牌或申赎风险")
    elif review_state not in {"confirmed", "auto_clear", "auto_restricted"}:
        blockers.append("申赎与公告状态自动同步未完成")
    if premium_pct is None:
        blockers.append("IOPV或同口径溢价不可核验")
    if stats.get("state") != "可用":
        blockers.append("60日同口径溢价分位不可用")
    if premium_pct is not None and stats.get("state") == "可用":
        if premium_pct >= float(stats["p95"]):
            blockers.append("溢价不低于60日P95")
        elif premium_pct > float(stats["p80"]):
            blockers.append("溢价高于60日P80")
    if record.get("subscription") == "暂停":
        # QDII 申购暂停不会自动禁止二级市场交易，但会削弱套利机制。
        # Keep it visible without making it the only hard stop.
        warnings.append("申购暂停：二级市场仍可交易，但套利机制受限并提高溢价风险")
    if record.get("redemption") == "暂停":
        blockers.append("赎回暂停，流动性与套利机制须复核")
    return {
        "eligibleForCandidate": not blockers,
        "state": "可进入后续条件" if not blockers else "交易条件未满足",
        "blockers": blockers,
        "warnings": warnings,
        "stats": stats,
        "status": record,
    }


def _yahoo_last(symbol: str) -> dict:
    url = "https://query1.finance.yahoo.com/v8/finance/chart/{}?interval=1m&range=1d&includePrePost=true".format(symbol)
    raw, _ = _http_get(url)
    data = json.loads(raw.decode("utf-8"))
    result = ((data.get("chart") or {}).get("result") or [None])[0]
    if not isinstance(result, dict):
        raise ValueError("公开参考行情无可用记录")
    timestamps = result.get("timestamp") or []
    closes = ((result.get("indicators") or {}).get("quote") or [{}])[0].get("close") or []
    pairs = [(stamp, close) for stamp, close in zip(timestamps, closes) if isinstance(close, (int, float)) and math.isfinite(close)]
    if not pairs:
        raise ValueError("公开参考行情无可用价格")
    stamp, price = pairs[-1]
    previous_close = ((result.get("meta") or {}).get("chartPreviousClose") or (result.get("meta") or {}).get("previousClose"))
    change_pct = None
    if isinstance(previous_close, (int, float)) and previous_close:
        change_pct = (price / previous_close - 1) * 100
    observed = dt.datetime.fromtimestamp(stamp, tz=dt.timezone.utc).astimezone(CST)
    return {"symbol": symbol, "price": price, "previousClose": previous_close, "changePct": change_pct, "marketTime": observed.isoformat(timespec="seconds"), "source": "Yahoo Finance公开参考"}


def _load_cross_state(path: Path) -> dict:
    return _read_json(path, {"version": 1, "sessionAnchors": {}, "lastSnapshot": None})


def build_cross_market_snapshot(state_path: Path, calendar: dict, moment: dt.datetime | None = None, refresh: bool = False) -> dict:
    """Return reference futures/FX data without emitting a theoretical price.

    A theory price is intentionally omitted unless an A-share session anchor is
    recorded in the explicit opening observation window and all references are
    current.  Futures and FX remain directional evidence only.
    """
    moment = moment or dt.datetime.now(tz=CST)
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=CST)
    state = _load_cross_state(state_path)
    sessions = market_sessions(moment, calendar)
    if not refresh:
        cached = state.get("lastSnapshot")
        if isinstance(cached, dict):
            cached["cached"] = True
            cached["sessions"] = sessions
            return cached
        return {"observedAt": iso_cst(moment), "cached": True, "sessions": sessions, "state": "尚未手动刷新跨市场参考", "pairs": []}

    refs = {}
    errors = {}
    for key in ("ES=F", "NQ=F", "USDCNH=X"):
        try:
            refs[key] = _yahoo_last(key)
        except Exception as exc:  # External public source failure cannot unlock a trade.
            errors[key] = _clean_text(exc, 180)

    local_date = moment.astimezone(CST).date().isoformat()
    local_time = moment.astimezone(CST).time()
    anchors = state.setdefault("sessionAnchors", {})
    if sessions["cn"]["marketDay"] and dt.time(9, 20) <= local_time <= dt.time(9, 45) and len(refs) == 3:
        anchors[local_date] = {"recordedAt": iso_cst(moment), "refs": refs}
    anchor = anchors.get(local_date)
    pair_specs = (("VOO", "513500", "ES=F"), ("QQQ", "159513", "NQ=F"))
    pairs = []
    for anchor_symbol, domestic_symbol, future_key in pair_specs:
        item = {
            "anchor": anchor_symbol,
            "domestic": domestic_symbol,
            "future": refs.get(future_key),
            "fx": refs.get("USDCNH=X"),
            "formula": "昨夜美股已完成日涨跌 × 夜间至当前USD/CNH变化 × ES/NQ期指自开盘锚点变化",
            "theoreticalPrice": None,
            "state": "同锚点不足，不给理论价格",
            "direction": "待复核",
        }
        if anchor and refs.get(future_key) and refs.get("USDCNH=X"):
            start_f = ((anchor.get("refs") or {}).get(future_key) or {}).get("price")
            start_fx = ((anchor.get("refs") or {}).get("USDCNH=X") or {}).get("price")
            now_f = refs[future_key].get("price")
            now_fx = refs["USDCNH=X"].get("price")
            if all(isinstance(x, (int, float)) and x > 0 for x in (start_f, start_fx, now_f, now_fx)):
                future_change = (now_f / start_f - 1) * 100
                fx_change = (now_fx / start_fx - 1) * 100
                item.update({
                    "anchorRecordedAt": anchor.get("recordedAt"),
                    "futureSinceAnchorPct": future_change,
                    "fxSinceAnchorPct": fx_change,
                    "direction": "偏强" if future_change + fx_change > 0.15 else "偏弱" if future_change + fx_change < -0.15 else "中性",
                    "state": "方向参考可用，仍不生成理论价格或订单",
                })
        pairs.append(item)
    snapshot = {
        "observedAt": iso_cst(moment),
        "cached": False,
        "sessions": sessions,
        "refs": refs,
        "errors": errors,
        "pairs": pairs,
        "state": "仅方向交叉验证；无法替代场内价格、IOPV、申赎状态和公告核验。",
    }
    state["lastSnapshot"] = snapshot
    _write_json(state_path, state)
    return snapshot
