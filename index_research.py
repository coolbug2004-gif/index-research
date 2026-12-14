#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Index Research V1.24: local-first cross-market research terminal & data governance."""
import csv
import datetime as dt
import html
import json
import math
import re
from concurrent.futures import ThreadPoolExecutor, as_completed
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import unquote, urlparse
from urllib.request import Request, urlopen
from zoneinfo import ZoneInfo

from cross_market import (
    build_cross_market_snapshot,
    confirm_fund_status,
    in_cn_continuous,
    in_us_premarket,
    load_fund_status,
    load_market_calendar,
    market_sessions,
    premium_gate,
    read_premium_history,
    refresh_fund_status,
)

ROOT = Path(__file__).resolve().parent
PORTFOLIO_STATE_PATH = ROOT / "portfolio_state.json"
RESEARCH_LOG_PATH = ROOT / "research_log.json"
RESEARCH_LAB_PATH = ROOT / "rotation_research.json"
EVIDENCE_LEDGER_PATH = ROOT / "evidence_ledger.json"
EVENT_LOG_PATH = ROOT / "market_events.json"
BACKTEST_RUNS_PATH = ROOT / "strategy_backtests.json"
DATA_REFRESH_STATE_PATH = ROOT / "data_refresh_state.json"
FUND_STATUS_PATH = ROOT / "fund_operational_status.json"
MARKET_CALENDAR_OVERRIDES_PATH = ROOT / "market_calendar_overrides.json"
CROSS_MARKET_STATE_PATH = ROOT / "cross_market_state.json"
PREMIUM_HISTORY_PATH = ROOT / "data" / "qdii_premium_history.csv"
REPORTS_DIR = ROOT / "reports"
POLICY_VERSION = "V1.24"

ASSETS = {
    "VOO": "VOO · 标普500ETF（美元）",
    "QQQ": "QQQ · 纳斯达克100ETF（美元）",
    "513500": "博时标普500ETF（513500）· 场内人民币",
    "159513": "大成纳斯达克100ETF（159513）· 场内人民币",
}

RESEARCH_POLICY = {
    "version": POLICY_VERSION,
    # 交易建议只允许四档。数据质量、公告及交易条件属于独立风控状态，
    # 不能伪装成第五种操作建议。
    "allowedActions": ["观察", "高度关注", "买入", "卖出"],
    "reviewStates": ["正常", "待复核", "交易阻断", "高溢价风险"],
    "execution": {
        "automaticTrading": False,
        "ledgerUpdatesOnlyAfterConfirmedFill": True,
        "domesticBuyLot": 100,
        "domesticSellLot": 100,
    },
    "cashPools": {
        "us": "美元和人民币余额分别由用户在本地记录。",
        "cn": "人民币余额初始为零，仅在用户确认后更新本地账本。",
    },
    "decisionGate": [
        "数据来源与时间戳有效",
        "标的专属验证集通过必要项",
        "交易与风险约束通过",
        "给出非零整数份额、限价条件与取消条件",
    ],
    "trend200": {
        "role": "200日均线仅用于趋势状态、灰区高度关注与离线策略验收。",
        "cannotOverride": "不能覆盖513500的IOPV、溢价、价差、公告和交易时段硬条件，也不能替代用户复核。",
        "neutralBand": "距200日均线±1.5%定义为灰区；只提升检查优先级，不生成订单。",
    },
}

ASSET_NOTES = {
    "513500": "上交所二级市场日线收盘价，非基金净值、盘中IOPV或可执行溢价。",
    "159513": "深交所二级市场日线收盘价，非基金净值、盘中IOPV或可执行溢价。",
}

REALTIME_FUNDS = {
    "513500": {"quote_code": "sh513500", "exchange": "上交所", "name": "博时标普500ETF"},
    "159513": {"quote_code": "sz159513", "exchange": "深交所", "name": "大成纳斯达克100ETF"},
}
REALTIME_ENDPOINT = "https://qt.gtimg.cn/q="
SINA_REALTIME_ENDPOINT = "https://hq.sinajs.cn/list="
QUOTE_MAX_AGE_SECONDS = 180
QUOTE_PRICE_AGREEMENT_BPS = 20

US_PREMARKET_PRIMARY_ENDPOINT = "https://api.nasdaq.com/api/quote/{symbol}/extended-trading?assetclass={asset_class}&markettype=pre"
US_PREMARKET_SECONDARY_ENDPOINT = (
    "https://query1.finance.yahoo.com/v8/finance/chart/{symbol}?interval=1m&range=1d&includePrePost=true"
)
US_PREMARKET_PRICE_AGREEMENT_BPS = 30
US_PREMARKET_ATTENTION_CHANGE_PCT = 1.0
US_PREMARKET_MAX_AGE_SECONDS = 20 * 60
US_PREMARKET_UNIVERSE = {
    "SPY": {"name": "SPDR 标普500 ETF", "assetClass": "etf", "role": "标普500盘前代理"},
    "QQQ": {"name": "Invesco QQQ Trust", "assetClass": "etf", "role": "纳斯达克100盘前代理"},
    "CRWV": {"name": "CoreWeave", "assetClass": "stocks", "theme": "ai_compute"},
    "NBIS": {"name": "Nebius Group", "assetClass": "stocks", "theme": "ai_compute"},
    "LITE": {"name": "Lumentum", "assetClass": "stocks", "theme": "optical"},
    "COHR": {"name": "Coherent", "assetClass": "stocks", "theme": "optical"},
    "GLW": {"name": "Corning", "assetClass": "stocks", "theme": "optical"},
    "STX": {"name": "Seagate", "assetClass": "stocks", "theme": "storage"},
    "SNDK": {"name": "SanDisk", "assetClass": "stocks", "theme": "storage"},
    "MU": {"name": "Micron", "assetClass": "stocks", "theme": "storage"},
    "MRVL": {"name": "Marvell", "assetClass": "stocks", "theme": "storage"},
}
US_PREMARKET_THEMES = (
    ("ai_compute", "AI算力", ("CRWV", "NBIS")),
    ("optical", "光通信", ("LITE", "COHR", "GLW")),
    ("storage", "存储与半导体", ("STX", "SNDK", "MU", "MRVL")),
)


def default_portfolio_state():
    return {
        "cash": {"us": 0.0, "cn": 0.0},
        "holdings": {symbol: 0.0 for symbol in ASSETS},
        "transactions": [],
        "updatedAt": None,
        "isDefault": True,
    }


def finite_non_negative(value, label):
    if isinstance(value, bool):
        raise ValueError(label + "无效")
    try:
        number = float(value)
    except (TypeError, ValueError):
        raise ValueError(label + "无效") from None
    if not math.isfinite(number) or number < 0:
        raise ValueError(label + "无效")
    return number


def non_negative_integer(value, label):
    number = finite_non_negative(value, label)
    if not number.is_integer():
        raise ValueError(label + "须为整数")
    return int(number)


def load_portfolio_state():
    state = default_portfolio_state()
    if not PORTFOLIO_STATE_PATH.exists():
        return state
    try:
        raw = json.loads(PORTFOLIO_STATE_PATH.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ValueError("本地成交账本无法读取：" + str(exc)) from exc
    if not isinstance(raw, dict):
        raise ValueError("本地成交账本格式无效")
    cash = raw.get("cash", {})
    holdings = raw.get("holdings", {})
    transactions = raw.get("transactions", [])
    if not isinstance(cash, dict) or not isinstance(holdings, dict) or not isinstance(transactions, list):
        raise ValueError("本地成交账本字段无效")
    for market in ("us", "cn"):
        state["cash"][market] = round(finite_non_negative(cash.get(market, state["cash"][market]), "弹药余额"), 2)
    for symbol, amount in holdings.items():
        if symbol in ASSETS:
            state["holdings"][symbol] = round(finite_non_negative(amount, "持仓份额"), 6)
    state["transactions"] = transactions[-200:]
    state["updatedAt"] = raw.get("updatedAt") if isinstance(raw.get("updatedAt"), str) else None
    state["isDefault"] = False
    return state


def save_portfolio_state(state):
    stored = {
        "cash": state["cash"],
        "holdings": state["holdings"],
        "transactions": state["transactions"][-200:],
        "updatedAt": state["updatedAt"],
    }
    temporary_path = PORTFOLIO_STATE_PATH.with_suffix(".tmp")
    temporary_path.write_text(json.dumps(stored, ensure_ascii=False, indent=2), encoding="utf-8")
    temporary_path.replace(PORTFOLIO_STATE_PATH)


def read_json_object(path, default, label):
    if not path.exists():
        return default
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ValueError(label + "无法读取：" + str(exc)) from exc
    if not isinstance(value, dict):
        raise ValueError(label + "格式无效")
    return value


def write_json_object(path, value):
    temporary_path = path.with_suffix(".tmp")
    temporary_path.write_text(json.dumps(value, ensure_ascii=False, indent=2), encoding="utf-8")
    temporary_path.replace(path)


def short_text(value, label, limit=480, required=False):
    if value is None and not required:
        return ""
    if not isinstance(value, str):
        raise ValueError(label + "格式无效")
    text = value.strip()
    if required and not text:
        raise ValueError(label + "不能为空")
    if len(text) > limit:
        raise ValueError(label + "过长")
    return text


def default_research_lab():
    return {
        "version": 1,
        "strategies": [{
            "id": "rotation-core-v01",
            "title": "行业ETF轮动基础研究 V0.1",
            "universe": "半导体、人工智能与算力、机器人、创新药、证券、军工、有色金属、新能源",
            "benchmark": "沪深300及各板块代表性指数",
            "entryRule": "待导入同口径日线、成交额、份额变化、相对强度、广度及交易质量数据后预注册。",
            "exitRule": "待回测后固定；纸面观察期间不影响实际持仓与弹药。",
            "sampleWindow": "至少覆盖完整上涨、震荡、回撤阶段；样本外区间单列。",
            "feeBps": None,
            "slippageBps": None,
            "stage": "待数据验收",
            "createdAt": None,
            "updatedAt": None,
            "notes": "当前没有行业ETF实时数据或完成回测，不能形成买卖建议。",
        }],
        "paperTrades": [],
        "updatedAt": None,
    }


def load_research_lab():
    lab = read_json_object(RESEARCH_LAB_PATH, default_research_lab(), "行业轮动研究库")
    strategies = lab.get("strategies", [])
    paper_trades = lab.get("paperTrades", [])
    if not isinstance(strategies, list) or not isinstance(paper_trades, list):
        raise ValueError("行业轮动研究库字段无效")
    lab["strategies"] = strategies[-100:]
    lab["paperTrades"] = paper_trades[-300:]
    return lab


def save_research_lab(lab):
    lab["updatedAt"] = china_now().isoformat()
    write_json_object(RESEARCH_LAB_PATH, lab)


def add_rotation_hypothesis(payload):
    if not isinstance(payload, dict):
        raise ValueError("研究假设格式无效")
    lab = load_research_lab()
    now = china_now().isoformat()
    title = short_text(payload.get("title"), "策略名称", 80, True)
    strategy = {
        "id": "rotation-" + china_now().strftime("%Y%m%d%H%M%S%f"),
        "title": title,
        "universe": short_text(payload.get("universe"), "标的池", 300, True),
        "benchmark": short_text(payload.get("benchmark"), "比较基准", 160, True),
        "entryRule": short_text(payload.get("entryRule"), "进入规则", 500, True),
        "exitRule": short_text(payload.get("exitRule"), "退出规则", 500, True),
        "sampleWindow": short_text(payload.get("sampleWindow"), "样本范围", 160, True),
        "feeBps": finite_non_negative(payload.get("feeBps", 0), "手续费") if payload.get("feeBps") not in (None, "") else None,
        "slippageBps": finite_non_negative(payload.get("slippageBps", 0), "滑点") if payload.get("slippageBps") not in (None, "") else None,
        "stage": "待数据验收",
        "createdAt": now,
        "updatedAt": now,
        "notes": short_text(payload.get("notes"), "备注", 500),
    }
    lab["strategies"].append(strategy)
    save_research_lab(lab)
    return lab


def record_rotation_paper_trade(payload):
    if not isinstance(payload, dict):
        raise ValueError("纸面记录格式无效")
    lab = load_research_lab()
    strategy_id = short_text(payload.get("strategyId"), "研究策略", 120, True)
    if not any(item.get("id") == strategy_id for item in lab["strategies"]):
        raise ValueError("未找到对应研究策略")
    side = payload.get("side")
    if side not in ("buy", "sell"):
        raise ValueError("纸面方向无效")
    symbol = short_text(payload.get("symbol"), "纸面标的", 40, True)
    quantity = finite_non_negative(payload.get("quantity"), "纸面份额")
    price = finite_non_negative(payload.get("price"), "纸面价格")
    if quantity <= 0 or price <= 0:
        raise ValueError("纸面份额与价格须大于零")
    record = {
        "id": "paper-" + china_now().strftime("%Y%m%d%H%M%S%f"),
        "at": china_now().isoformat(),
        "strategyId": strategy_id,
        "side": side,
        "symbol": symbol,
        "quantity": quantity,
        "price": price,
        "note": short_text(payload.get("note"), "纸面备注", 300),
    }
    lab["paperTrades"].append(record)
    save_research_lab(lab)
    return lab


EVIDENCE_CATEGORIES = ("technical", "macro", "valuation", "fund_status", "market_data", "news")
EVIDENCE_STATUSES = ("有效", "待复核", "阻断")
EVENT_CATEGORIES = ("公告", "停复牌", "申赎", "流动性", "宏观", "新闻", "财报")
EVENT_SEVERITIES = ("信息", "关注", "阻断")


def default_evidence_ledger():
    return {"version": 1, "entries": [], "updatedAt": None}


def load_evidence_ledger():
    state = read_json_object(EVIDENCE_LEDGER_PATH, default_evidence_ledger(), "证据台账")
    entries = state.get("entries", [])
    if not isinstance(entries, list):
        raise ValueError("证据台账字段无效")
    state["entries"] = entries[-300:]
    return state


def save_evidence_ledger(state):
    state["updatedAt"] = china_now().isoformat()
    state["entries"] = state.get("entries", [])[-300:]
    write_json_object(EVIDENCE_LEDGER_PATH, state)


def record_evidence(payload):
    if not isinstance(payload, dict):
        raise ValueError("证据记录格式无效")
    symbol = payload.get("symbol")
    category = payload.get("category")
    status = payload.get("status")
    if symbol not in tuple(ASSETS) + ("GLOBAL",):
        raise ValueError("证据标的无效")
    if category not in EVIDENCE_CATEGORIES or status not in EVIDENCE_STATUSES:
        raise ValueError("证据分类或状态无效")
    valid_minutes = finite_non_negative(payload.get("validForMinutes", 0), "有效分钟")
    if valid_minutes > 525600:
        raise ValueError("有效分钟超出允许范围")
    entry = {
        "id": "evidence-" + china_now().strftime("%Y%m%d%H%M%S%f"),
        "recordedAt": china_now().isoformat(),
        "symbol": symbol,
        "category": category,
        "status": status,
        "metric": short_text(payload.get("metric"), "指标名称", 80, True),
        "value": short_text(payload.get("value"), "指标数值", 160, True),
        "source": short_text(payload.get("source"), "来源", 240, True),
        "observedAt": short_text(payload.get("observedAt"), "观察时间", 80) or china_now().isoformat(),
        "validForMinutes": round(valid_minutes, 2),
        "note": short_text(payload.get("note"), "证据备注", 480),
    }
    state = load_evidence_ledger()
    state["entries"].append(entry)
    save_evidence_ledger(state)
    return state


def default_event_log():
    return {"version": 1, "events": [], "updatedAt": None}


def load_event_log():
    state = read_json_object(EVENT_LOG_PATH, default_event_log(), "市场事件日志")
    events = state.get("events", [])
    if not isinstance(events, list):
        raise ValueError("市场事件日志字段无效")
    state["events"] = events[-300:]
    return state


def save_event_log(state):
    state["updatedAt"] = china_now().isoformat()
    state["events"] = state.get("events", [])[-300:]
    write_json_object(EVENT_LOG_PATH, state)


def strict_boolean(value, label, default):
    if value is None:
        return default
    if not isinstance(value, bool):
        raise ValueError(label + "格式无效")
    return value


def record_market_event(payload):
    if not isinstance(payload, dict):
        raise ValueError("市场事件格式无效")
    symbol = payload.get("symbol")
    category = payload.get("category")
    severity = payload.get("severity")
    if symbol not in tuple(ASSETS) + ("GLOBAL",):
        raise ValueError("事件标的无效")
    if category not in EVENT_CATEGORIES or severity not in EVENT_SEVERITIES:
        raise ValueError("事件分类或严重级别无效")
    active = strict_boolean(payload.get("active"), "事件启用状态", True)
    block_trading = strict_boolean(payload.get("blockTrading"), "交易阻断状态", severity == "阻断")
    event = {
        "id": "event-" + china_now().strftime("%Y%m%d%H%M%S%f"),
        "recordedAt": china_now().isoformat(),
        "symbol": symbol,
        "category": category,
        "severity": severity,
        "active": active,
        "blockTrading": block_trading,
        "title": short_text(payload.get("title"), "事件标题", 120, True),
        "summary": short_text(payload.get("summary"), "事件摘要", 600, True),
        "source": short_text(payload.get("source"), "事件来源", 240, True),
        "publishedAt": short_text(payload.get("publishedAt"), "发布时间", 80) or china_now().isoformat(),
    }
    state = load_event_log()
    state["events"].append(event)
    save_event_log(state)
    return state


def set_market_event_status(payload):
    if not isinstance(payload, dict):
        raise ValueError("事件状态参数无效")
    event_id = short_text(payload.get("id"), "事件编号", 120, True)
    active = strict_boolean(payload.get("active"), "事件启用状态", None)
    if active is None:
        raise ValueError("事件启用状态不能为空")
    state = load_event_log()
    for event in state["events"]:
        if isinstance(event, dict) and event.get("id") == event_id:
            event["active"] = active
            event["updatedAt"] = china_now().isoformat()
            save_event_log(state)
            return state
    raise ValueError("未找到对应事件")


def default_backtests():
    return {"version": 3, "runs": [], "updatedAt": None}


def load_backtests():
    state = read_json_object(BACKTEST_RUNS_PATH, default_backtests(), "规则检验记录")
    runs = state.get("runs", [])
    if not isinstance(runs, list):
        raise ValueError("规则检验记录字段无效")
    state["runs"] = runs[-100:]
    return state


def save_backtests(state):
    state["updatedAt"] = china_now().isoformat()
    state["runs"] = state.get("runs", [])[-100:]
    write_json_object(BACKTEST_RUNS_PATH, state)


def rolling_average(values, end, window):
    return sum(values[end - window:end]) / window


def rounded(value, digits=2):
    return round(value, digits) if value is not None and math.isfinite(value) else None


def build_200dma_state(points, neutral_band_pct=1.5):
    closes = [point["close"] for point in points]
    if len(closes) < 220:
        return {
            "available": False,
            "state": "样本不足",
            "stateKey": "missing",
            "attention": False,
            "message": "至少需要220条完成日线，才能计算200日均线及20日斜率。",
        }

    ma200 = sum(closes[-200:]) / 200
    ma200_prior = sum(closes[-220:-20]) / 200
    latest = closes[-1]
    gap_pct = (latest / ma200 - 1) * 100
    slope20_pct = (ma200 / ma200_prior - 1) * 100 if ma200_prior else None
    band = abs(float(neutral_band_pct))

    if abs(gap_pct) <= band:
        state, state_key, attention = "均线灰区", "neutral", True
        message = "价格距200日均线在±%.1f%%内，容易出现来回穿越，仅提高检查频率。" % band
    elif slope20_pct is not None and slope20_pct > 0 and gap_pct > band:
        state, state_key, attention = "上行趋势", "uptrend", False
        message = "价格高于200日均线，且200日均线较20日前上行。"
    elif slope20_pct is not None and slope20_pct <= 0 and gap_pct < -band:
        state, state_key, attention = "下行趋势", "downtrend", False
        message = "价格低于200日均线，且200日均线20日斜率未转正。"
    else:
        state, state_key, attention = "转折观察", "transition", False
        message = "价格位置与200日均线斜率不一致，趋势尚未确认。"

    research_candidate = None
    shock_detail = None
    shock_window, volatility_window = 5, 252
    if len(closes) >= volatility_window + shock_window + 1:
        five_day_return = latest / closes[-1 - shock_window] - 1
        historical_five_day_returns = [
            closes[index] / closes[index - shock_window] - 1
            for index in range(len(closes) - volatility_window - 1, len(closes) - 1)
        ]
        mean_return = sum(historical_five_day_returns) / len(historical_five_day_returns)
        volatility = sample_standard_deviation(historical_five_day_returns)
        shock_threshold = mean_return - 2 * volatility
        shock_detail = {
            "fiveDayReturnPct": rounded(five_day_return * 100),
            "thresholdPct": rounded(shock_threshold * 100),
            "lookbackDays": volatility_window,
        }
        if slope20_pct is not None and slope20_pct > 0 and gap_pct > band and five_day_return <= shock_threshold:
            research_candidate = "上行趋势中的异常急跌候选"

    if slope20_pct is not None and slope20_pct > 0 and gap_pct <= -10:
        research_candidate = "上行均线下的深度偏离候选"

    return {
        "available": True,
        "asOf": points[-1]["date"],
        "price": rounded(latest, 6),
        "ma200": rounded(ma200, 6),
        "gapPct": rounded(gap_pct),
        "slope20Pct": rounded(slope20_pct),
        "neutralBandPct": band,
        "state": state,
        "stateKey": state_key,
        "attention": attention,
        "message": message,
        "researchCandidate": research_candidate,
        "shock": shock_detail,
        "scope": "基于本地已完成日线收盘价；不是盘中价格、基金净值或IOPV。",
    }


def profile_label(profile):
    return {
        "trend": "趋势基线",
        "pullback_trend": "趋势内回撤进入",
        "dip200": "200日牛市急跌与深偏离",
    }.get(profile, "未知规则")


def sample_standard_deviation(values):
    if len(values) < 2:
        return 0.0
    average = sum(values) / len(values)
    return math.sqrt(sum((value - average) ** 2 for value in values) / (len(values) - 1))


def maximum_drawdown(equity_curve):
    peak = equity_curve[0] if equity_curve else 1.0
    drawdown = 0.0
    for value in equity_curve:
        peak = max(peak, value)
        drawdown = min(drawdown, value / peak - 1)
    return drawdown


def performance_metrics(equity_curve, daily_returns, positions, trades, cost_rate):
    periods = len(daily_returns)
    final_value = equity_curve[-1] if equity_curve else 1.0
    total_return = final_value - 1
    years = periods / 252
    cagr = final_value ** (1 / years) - 1 if years > 0 and final_value > 0 else None
    average_daily_return = sum(daily_returns) / periods if periods else 0.0
    daily_volatility = sample_standard_deviation(daily_returns)
    annual_volatility = daily_volatility * math.sqrt(252) if daily_volatility else 0.0
    sharpe = average_daily_return / daily_volatility * math.sqrt(252) if daily_volatility else None
    downside_deviation = (
        math.sqrt(sum(min(value, 0.0) ** 2 for value in daily_returns) / periods) if periods else 0.0
    )
    sortino = average_daily_return / downside_deviation * math.sqrt(252) if downside_deviation else None
    max_drawdown = maximum_drawdown(equity_curve)
    calmar = cagr / abs(max_drawdown) if cagr is not None and max_drawdown < 0 else None
    positive_days = sum(1 for value in daily_returns if value > 0)
    exposure = sum(positions) / periods if periods else 0.0
    return {
        "totalReturnPct": rounded(total_return * 100),
        "cagrPct": rounded(cagr * 100),
        "annualVolatilityPct": rounded(annual_volatility * 100),
        "sharpe": rounded(sharpe),
        "sortino": rounded(sortino),
        "maxDrawdownPct": rounded(max_drawdown * 100),
        "calmar": rounded(calmar),
        "winRatePct": rounded(positive_days / periods * 100) if periods else None,
        "exposurePct": rounded(exposure * 100, 1),
        "tradeCount": trades,
        "estimatedCostPct": rounded(trades * cost_rate * 100),
        "periods": periods,
    }


def simulate_strategy_rule(signal_prices, valuation_prices, start, fast_window, slow_window, long_window, cost_rate, profile, drawdown_threshold):
    if len(signal_prices) != len(valuation_prices):
        raise ValueError("信号与回报序列长度不一致")
    if start <= long_window or start >= len(signal_prices):
        raise ValueError("规则检验起点无效")
    value = 1.0
    equity_curve = [value]
    daily_returns = []
    positions = []
    position = 0
    trades = 0
    for index in range(start, len(signal_prices)):
        fast = rolling_average(signal_prices, index, fast_window)
        slow = rolling_average(signal_prices, index, slow_window)
        long_average = rolling_average(signal_prices, index, long_window)
        prior_close = signal_prices[index - 1]
        trend_ok = fast > slow and prior_close > long_average
        if profile == "trend":
            next_position = 1 if trend_ok else 0
        else:
            recent_prices = signal_prices[max(0, index - 60):index]
            pullback = prior_close / max(recent_prices) - 1 if recent_prices else 0.0
            if position:
                next_position = 1 if trend_ok else 0
            else:
                next_position = 1 if trend_ok and pullback <= -drawdown_threshold else 0
        prior_value = value
        if next_position != position:
            value *= 1 - cost_rate
            trades += 1
            position = next_position
        market_return = valuation_prices[index] / valuation_prices[index - 1] - 1
        value *= 1 + position * market_return
        daily_returns.append(value / prior_value - 1)
        equity_curve.append(value)
        positions.append(position)
    if position:
        prior_value = equity_curve[-2] if len(equity_curve) > 1 else 1.0
        value *= 1 - cost_rate
        equity_curve[-1] = value
        daily_returns[-1] = value / prior_value - 1
        trades += 1
    return performance_metrics(equity_curve, daily_returns, positions, trades, cost_rate), equity_curve


def summarize_round_trips(completed_trades):
    returns = [item["return"] for item in completed_trades]
    gains = [value for value in returns if value > 0]
    losses = [value for value in returns if value < 0]
    average_gain = sum(gains) / len(gains) if gains else None
    average_loss = sum(losses) / len(losses) if losses else None
    payoff_ratio = average_gain / abs(average_loss) if average_gain is not None and average_loss not in (None, 0) else None
    holding_days = [item["holdingDays"] for item in completed_trades]
    return {
        "roundTripCount": len(completed_trades),
        "tradeWinRatePct": rounded(sum(value > 0 for value in returns) / len(returns) * 100) if returns else None,
        "averageGainPct": rounded(average_gain * 100) if average_gain is not None else None,
        "averageLossPct": rounded(average_loss * 100) if average_loss is not None else None,
        "payoffRatio": rounded(payoff_ratio),
        "averageHoldingDays": rounded(sum(holding_days) / len(holding_days), 1) if holding_days else None,
    }


def simulate_dip200_rule(signal_prices, valuation_prices, start, cost_rate):
    long_window, slope_days = 200, 20
    shock_window, volatility_window, shock_z = 5, 252, 2.0
    neutral_band, deep_deviation = 0.015, 0.10
    exit_ma_window, stop_loss, max_holding_days = 5, 0.15, 20
    minimum_start = max(long_window + slope_days, volatility_window + shock_window) + 1
    if len(signal_prices) != len(valuation_prices):
        raise ValueError("信号与回报序列长度不一致")
    if start < minimum_start or start >= len(signal_prices):
        raise ValueError("200日急跌策略的历史样本不足")

    value = 1.0
    equity_curve = [value]
    daily_returns, positions = [], []
    position, trade_actions = 0, 0
    current_trade = None
    completed_trades = []
    shock_entries, deep_entries = 0, 0

    for index in range(start, len(signal_prices)):
        signal_index = index - 1
        prior_close = signal_prices[signal_index]
        ma200 = rolling_average(signal_prices, signal_index + 1, long_window)
        ma200_prior = rolling_average(signal_prices, signal_index + 1 - slope_days, long_window)
        ma5 = rolling_average(signal_prices, signal_index + 1, exit_ma_window)
        gap = prior_close / ma200 - 1
        slope_positive = ma200 > ma200_prior
        next_position = position
        entry_reason = None
        exit_reason = None

        if position:
            unrealized_return = prior_close / current_trade["entryPrice"] - 1
            if unrealized_return <= -stop_loss:
                next_position, exit_reason = 0, "15%止损"
            elif prior_close > ma5:
                next_position, exit_reason = 0, "收盘回到5日均线上方"
            elif current_trade["holdingDays"] >= max_holding_days:
                next_position, exit_reason = 0, "持有满20个交易日"
        else:
            history = [
                signal_prices[item] / signal_prices[item - shock_window] - 1
                for item in range(signal_index - volatility_window, signal_index)
            ]
            mean_return = sum(history) / len(history)
            threshold = mean_return - shock_z * sample_standard_deviation(history)
            five_day_return = prior_close / signal_prices[signal_index - shock_window] - 1
            shock_entry = slope_positive and gap > neutral_band and five_day_return <= threshold
            deep_entry = slope_positive and gap <= -deep_deviation
            if shock_entry or deep_entry:
                next_position = 1
                entry_reason = "异常急跌" if shock_entry else "深度偏离"
                shock_entries += int(shock_entry)
                deep_entries += int(deep_entry)

        prior_value = value
        if next_position != position:
            value *= 1 - cost_rate
            trade_actions += 1
            if next_position:
                current_trade = {
                    "entryPrice": prior_close,
                    "entryEquity": value,
                    "holdingDays": 0,
                    "reason": entry_reason,
                }
            else:
                completed_trades.append({
                    "return": value / current_trade["entryEquity"] - 1,
                    "holdingDays": current_trade["holdingDays"],
                    "entryReason": current_trade["reason"],
                    "exitReason": exit_reason,
                })
                current_trade = None
            position = next_position

        market_return = valuation_prices[index] / valuation_prices[index - 1] - 1
        value *= 1 + position * market_return
        daily_returns.append(value / prior_value - 1)
        equity_curve.append(value)
        positions.append(position)
        if position:
            current_trade["holdingDays"] += 1

    if position:
        previous_equity = equity_curve[-2] if len(equity_curve) > 1 else 1.0
        value *= 1 - cost_rate
        equity_curve[-1] = value
        daily_returns[-1] = value / previous_equity - 1
        trade_actions += 1
        completed_trades.append({
            "return": value / current_trade["entryEquity"] - 1,
            "holdingDays": current_trade["holdingDays"],
            "entryReason": current_trade["reason"],
            "exitReason": "样本期结束平仓",
        })

    metrics = performance_metrics(equity_curve, daily_returns, positions, trade_actions, cost_rate)
    metrics.update(summarize_round_trips(completed_trades))
    metrics.update({
        "shockEntryCount": shock_entries,
        "deepDeviationEntryCount": deep_entries,
    })
    return metrics, equity_curve


def simulate_buy_hold(prices, start, cost_rate):
    value = 1.0
    equity_curve = [value]
    daily_returns = []
    positions = []
    for index in range(start, len(prices)):
        prior_value = value
        if index == start:
            value *= 1 - cost_rate
        value *= prices[index] / prices[index - 1]
        daily_returns.append(value / prior_value - 1)
        equity_curve.append(value)
        positions.append(1)
    if daily_returns:
        prior_value = equity_curve[-2]
        value *= 1 - cost_rate
        equity_curve[-1] = value
        daily_returns[-1] = value / prior_value - 1
    return performance_metrics(equity_curve, daily_returns, positions, 2, cost_rate), equity_curve


def compare_performance(strategy, benchmark):
    output = dict(strategy)
    output.update({
        "strategyReturnPct": strategy["totalReturnPct"],
        "buyHoldReturnPct": benchmark["totalReturnPct"],
        "buyHoldCagrPct": benchmark["cagrPct"],
        "buyHoldMaxDrawdownPct": benchmark["maxDrawdownPct"],
        "buyHoldSharpe": benchmark["sharpe"],
        "buyHoldSortino": benchmark["sortino"],
        "buyHoldAnnualVolatilityPct": benchmark["annualVolatilityPct"],
    })
    return output


def build_acceptance(full, holdout, total_records, holdout_days):
    required_records = 756
    drawdown_improvement = None
    if holdout.get("maxDrawdownPct") is not None and holdout.get("buyHoldMaxDrawdownPct") is not None:
        drawdown_improvement = holdout["maxDrawdownPct"] - holdout["buyHoldMaxDrawdownPct"]
    completed_trade_count = holdout.get("roundTripCount", holdout.get("tradeCount", 0))
    trade_check_name = "样本外至少发生两次完整往返" if "roundTripCount" in holdout else "样本外至少发生两次交易"
    checks = [
        {
            "name": "样本长度至少三年",
            "pass": total_records >= required_records,
            "detail": "%d / %d 个本地日线记录" % (total_records, required_records),
        },
        {
            "name": "样本外区间至少252日",
            "pass": holdout_days >= 252 and holdout.get("periods", 0) >= 252,
            "detail": "%d 个有效样本外交易日" % holdout.get("periods", 0),
        },
        {
            "name": "样本外扣成本收益不低于持有基准",
            "pass": holdout.get("strategyReturnPct") is not None
            and holdout.get("buyHoldReturnPct") is not None
            and holdout["strategyReturnPct"] >= holdout["buyHoldReturnPct"],
            "detail": "规则 %s%%，持有 %s%%" % (
                holdout.get("strategyReturnPct"), holdout.get("buyHoldReturnPct")
            ),
        },
        {
            "name": "样本外最大回撤至少改善5个百分点",
            "pass": drawdown_improvement is not None and drawdown_improvement >= 5,
            "detail": "改善 %s 个百分点" % (rounded(drawdown_improvement) if drawdown_improvement is not None else "—"),
        },
        {
            "name": trade_check_name,
            "pass": completed_trade_count >= 2,
            "detail": "%d 次%s" % (completed_trade_count, "完整往返" if "roundTripCount" in holdout else "交易"),
        },
        {
            "name": "无未来函数",
            "pass": True,
            "detail": "仅用此前收盘计算信号，于下一交易日计收益",
        },
    ]
    passed = all(item["pass"] for item in checks)
    return {
        "status": "候选通过，仍需纸面验证" if passed else "未通过验收",
        "passed": passed,
        "checks": checks,
        "note": "验收通过只允许进入纸面观察。它不能生成实时买卖建议、修改弹药或改变持仓。",
    }


def report_metric_rows(title, metrics):
    labels = [
        ("总收益", "totalReturnPct", "%"), ("年化收益", "cagrPct", "%"),
        ("年化波动", "annualVolatilityPct", "%"), ("夏普", "sharpe", ""),
        ("索提诺", "sortino", ""), ("最大回撤", "maxDrawdownPct", "%"),
        ("卡玛", "calmar", ""), ("胜率", "winRatePct", "%"),
        ("持仓暴露", "exposurePct", "%"), ("交易次数", "tradeCount", " 次"),
        ("估算成本", "estimatedCostPct", "%"),
    ]
    if "roundTripCount" in metrics:
        labels.extend([
            ("完整往返", "roundTripCount", " 笔"), ("交易胜率", "tradeWinRatePct", "%"),
            ("平均盈利", "averageGainPct", "%"), ("平均亏损", "averageLossPct", "%"),
            ("赔率", "payoffRatio", ""), ("平均持有", "averageHoldingDays", " 日"),
            ("异常急跌入场", "shockEntryCount", " 次"), ("深度偏离入场", "deepDeviationEntryCount", " 次"),
        ])
    rows = []
    for label, key, unit in labels:
        value = metrics.get(key)
        display = "—" if value is None else str(value) + unit
        rows.append("<tr><th>%s</th><td>%s</td></tr>" % (html.escape(label), html.escape(display)))
    return "<section><h2>%s</h2><table>%s</table></section>" % (html.escape(title), "".join(rows))


def equity_svg(values, color):
    if len(values) < 2:
        return "<p>曲线记录不足。</p>"
    width, height, padding = 760, 180, 14
    low, high = min(values), max(values)
    gap = (high - low or high * 0.04 or 1.0) * 0.08
    low -= gap
    high += gap
    points = []
    for index, value in enumerate(values):
        x = padding + index / (len(values) - 1) * (width - padding * 2)
        y = padding + (high - value) / (high - low) * (height - padding * 2)
        points.append("%.1f,%.1f" % (x, y))
    return '<svg viewBox="0 0 %d %d" role="img" aria-label="净值曲线"><polyline fill="none" stroke="%s" stroke-width="2.4" points="%s"/></svg>' % (width, height, color, " ".join(points))


def save_backtest_report(run, strategy_curve, benchmark_curve):
    REPORTS_DIR.mkdir(exist_ok=True)
    report_name = "strategy_acceptance_%s.html" % run["id"].replace("/", "_")
    report_path = REPORTS_DIR / report_name
    acceptance_items = "".join(
        "<li class=\"%s\"><b>%s</b>：%s</li>" % (
            "pass" if item["pass"] else "fail", html.escape(item["name"]), html.escape(item["detail"])
        )
        for item in run["acceptance"]["checks"]
    )
    parameters = run["parameters"]
    sample = run["sample"]
    method_note = (
        "固定200日规则：均线较20日前上行；上方异常急跌或下方偏离至少10%时研究入场；收盘回到5日均线上方、亏损15%或持有20日退出。"
        if parameters["profile"] == "dip200"
        else "均线窗口和回撤阈值仅用于离线研究，未经过参数搜索授权。"
    )
    document = """<!doctype html><html lang=\"zh-CN\"><meta charset=\"utf-8\"><title>策略验收报告</title>
<style>body{margin:0;background:#0b111a;color:#e2e8f0;font:14px/1.6 -apple-system,BlinkMacSystemFont,\"PingFang SC\",sans-serif}main{max-width:980px;margin:28px auto;padding:0 18px 38px}.hero,section{background:#131c29;border:1px solid #233044;border-radius:12px;padding:18px;margin:12px 0}.hero{background:linear-gradient(120deg,#11243e,#183a5c);color:#fff}.hero h1{margin:0;font-size:22px}.hero p{margin:6px 0 0;color:#94a3b8}.grid{display:grid;grid-template-columns:1fr 1fr;gap:12px}h2{font-size:15px;margin:0 0 9px;color:#f8fafc}table{width:100%%;border-collapse:collapse}th,td{text-align:left;padding:6px;border-bottom:1px solid #1e293b;font-size:13px}th{color:#94a3b8;width:48%%}svg{width:100%%;height:auto;background:#0f1722;border:1px solid #1e293b;border-radius:8px}.pass{color:#10b981}.fail{color:#ef4444}.note{font-size:12px;color:#94a3b8}@media(max-width:680px){.grid{grid-template-columns:1fr}}</style>
<main><header class=\"hero\"><h1>本地历史策略验收报告</h1><p>%s · %s · 生成于 %s</p></header>
<section><h2>方法与样本</h2><p>规则：%s。快/慢/长线：%s/%s/%s 日；样本外：%s 日；手续费 + 滑点 + 额外摩擦：%s + %s + %s bps/每次进出。</p><p>数据：%s 至 %s，%s 条；文件口径：%s；信号：%s；回报：%s；来源：%s。</p><p class=\"note\">%s</p></section>
<section><h2>验收结论：%s</h2><ul>%s</ul><p class=\"note\">%s</p></section>
<section><h2>规则净值曲线</h2>%s</section><section><h2>持有基准净值曲线</h2>%s</section>
<div class=\"grid\">%s%s%s%s</div></main>""" % (
        html.escape(run["symbol"]), html.escape(run["name"]), html.escape(run["at"]),
        html.escape(profile_label(parameters["profile"])), parameters["fastWindow"], parameters["slowWindow"],
        parameters["longWindow"], parameters["holdoutDays"], parameters["feeBps"], parameters["slippageBps"],
        parameters.get("extraFrictionBps", 0),
        html.escape(sample["fullStart"]), html.escape(sample["end"]), sample["records"],
        html.escape(sample["basis"]), html.escape(sample.get("signalSeries", "close列")),
        html.escape(sample.get("returnSeries", "close列同口径价格序列")), html.escape(sample["source"]),
        html.escape(method_note),
        html.escape(run["acceptance"]["status"]), acceptance_items, html.escape(run["acceptance"]["note"]),
        equity_svg(strategy_curve, "#38bdf8"), equity_svg(benchmark_curve, "#10b981"),
        report_metric_rows("全样本 · 规则", run["full"]), report_metric_rows("全样本 · 持有基准", run["fullBenchmark"]),
        report_metric_rows("样本外 · 规则", run["holdout"]), report_metric_rows("样本外 · 持有基准", run["holdoutBenchmark"]),
    )
    temporary_path = report_path.with_suffix(".tmp")
    temporary_path.write_text(document, encoding="utf-8")
    temporary_path.replace(report_path)
    return report_name


def run_trend_backtest(payload):
    if not isinstance(payload, dict):
        raise ValueError("规则检验参数无效")
    symbol = payload.get("symbol")
    if symbol not in ASSETS:
        raise ValueError("规则检验标的无效")
    profile = payload.get("profile", "trend")
    if profile not in ("trend", "pullback_trend", "dip200"):
        raise ValueError("规则类型无效")
    holdout_days = non_negative_integer(payload.get("holdoutDays", 252), "样本外天数")
    fee_bps = finite_non_negative(payload.get("feeBps", 5), "手续费")
    slippage_bps = finite_non_negative(payload.get("slippageBps", 5), "滑点")
    extra_friction_bps = finite_non_negative(payload.get("extraFrictionBps", 0), "额外摩擦")
    return_series = payload.get("returnSeries", "raw")
    if return_series not in ("raw", "total_return"):
        raise ValueError("回报序列口径无效")
    if profile == "dip200":
        fast_window, slow_window, long_window = 5, 20, 200
        drawdown_threshold_pct = 15.0
        full_start = max(200 + 20, 252 + 5) + 1
    else:
        fast_window = non_negative_integer(payload.get("fastWindow", 20), "快线窗口")
        slow_window = non_negative_integer(payload.get("slowWindow", 60), "慢线窗口")
        long_window = non_negative_integer(payload.get("longWindow", 200), "长线窗口")
        drawdown_threshold_pct = finite_non_negative(payload.get("drawdownThresholdPct", 5), "回撤阈值")
        if not 2 <= fast_window < slow_window < long_window <= 400:
            raise ValueError("均线窗口须满足 2 ≤ 快线 < 慢线 < 长线 ≤ 400")
        if not 1 <= drawdown_threshold_pct <= 20:
            raise ValueError("回撤阈值须在1%至20%之间")
        full_start = long_window + 1
    if not 60 <= holdout_days <= 1000:
        raise ValueError("样本外天数须在60至1000之间")
    if fee_bps + slippage_bps + extra_friction_bps > 600:
        raise ValueError("手续费、滑点与额外摩擦假设合计过高")
    asset = read_asset(symbol)
    if asset.get("error"):
        raise ValueError(asset["error"])
    points = asset["points"]
    if len(points) < full_start + holdout_days + 1:
        raise ValueError("历史样本不足，至少需要规则预热期加样本外天数再加1条记录")
    signal_prices = [point["close"] for point in points]
    if return_series == "total_return":
        if not asset.get("adjustedAvailable"):
            raise ValueError("该标的没有完整复权序列，不能运行总回报敏感性比较")
        return_prices = [point["adjusted"] for point in points]
        return_series_label = "供应商复权序列（只用于回报敏感性比较）"
    else:
        return_prices = list(signal_prices)
        return_series_label = "close列同口径价格序列"
    cost_rate = (fee_bps + slippage_bps + extra_friction_bps) / 10000
    holdout_start = max(full_start, len(signal_prices) - holdout_days)
    drawdown_threshold = drawdown_threshold_pct / 100
    if profile == "dip200":
        full_strategy, full_strategy_curve = simulate_dip200_rule(signal_prices, return_prices, full_start, cost_rate)
        holdout_strategy, holdout_strategy_curve = simulate_dip200_rule(signal_prices, return_prices, holdout_start, cost_rate)
    else:
        full_strategy, full_strategy_curve = simulate_strategy_rule(
            signal_prices, return_prices, full_start, fast_window, slow_window, long_window, cost_rate, profile, drawdown_threshold
        )
        holdout_strategy, holdout_strategy_curve = simulate_strategy_rule(
            signal_prices, return_prices, holdout_start, fast_window, slow_window, long_window, cost_rate, profile, drawdown_threshold
        )
    full_benchmark, full_benchmark_curve = simulate_buy_hold(return_prices, full_start, cost_rate)
    holdout_benchmark, holdout_benchmark_curve = simulate_buy_hold(return_prices, holdout_start, cost_rate)
    full = compare_performance(full_strategy, full_benchmark)
    holdout = compare_performance(holdout_strategy, holdout_benchmark)
    acceptance = build_acceptance(full, holdout, len(points), holdout_days)
    run = {
        "id": "backtest-" + china_now().strftime("%Y%m%d%H%M%S%f"),
        "at": china_now().isoformat(),
        "symbol": symbol,
        "name": ASSETS[symbol],
        "parameters": {
            "profile": profile,
            "fastWindow": fast_window, "slowWindow": slow_window, "longWindow": long_window,
            "holdoutDays": holdout_days, "feeBps": round(fee_bps, 2), "slippageBps": round(slippage_bps, 2),
            "extraFrictionBps": round(extra_friction_bps, 2), "returnSeries": return_series,
            "drawdownThresholdPct": round(drawdown_threshold_pct, 2),
        },
        "sample": {
            "fullStart": points[full_start - 1]["date"], "holdoutStart": points[holdout_start - 1]["date"],
            "end": points[-1]["date"], "records": len(points), "basis": asset["basis"],
            "source": "; ".join(asset["sources"]),
            "signalSeries": "close列（文件声明：%s）" % asset["basis"],
            "returnSeries": return_series_label,
        },
        "full": full,
        "holdout": holdout,
        "fullBenchmark": full_benchmark,
        "holdoutBenchmark": holdout_benchmark,
        "acceptance": acceptance,
        "limitations": "仅使用本地日线序列，不构成交易建议或预测概率。",
    }
    report_name = save_backtest_report(run, full_strategy_curve, full_benchmark_curve)
    run["reportPath"] = "/reports/" + report_name
    run["reportFile"] = report_name
    state = load_backtests()
    state["runs"].append(run)
    save_backtests(state)
    return {"saved": run, "runs": state["runs"]}


def append_research_snapshot(payload):
    if not isinstance(payload, dict):
        raise ValueError("研究快照格式无效")
    decisions = payload.get("decisions")
    if not isinstance(decisions, list) or len(decisions) != len(ASSETS):
        raise ValueError("研究快照必须包含四个标的")
    expected_symbols = set(ASSETS)
    cleaned = []
    seen = set()
    for item in decisions:
        if not isinstance(item, dict):
            raise ValueError("研究快照决策格式无效")
        symbol = item.get("symbol")
        action = item.get("action")
        if symbol not in ASSETS or symbol in seen or action not in RESEARCH_POLICY["allowedActions"]:
            raise ValueError("研究快照标的或动作无效")
        seen.add(symbol)
        quantity = item.get("quantity")
        if action in ("买入", "卖出"):
            quantity = finite_non_negative(quantity, "建议份额")
            if quantity <= 0:
                raise ValueError("买入或卖出建议必须为非零份额")
        elif quantity not in (None, "", 0):
            raise ValueError("观察或高度关注不得附带交易份额")
        review_state = short_text(item.get("reviewStatus"), "风控状态", 80) or "正常"
        cleaned.append({
            "symbol": symbol,
            "action": action,
            "reviewStatus": review_state,
            "quantity": quantity if action in ("买入", "卖出") else None,
            "summary": short_text(item.get("summary"), "建议摘要", 300, True),
            "blockers": short_text(item.get("blockers"), "阻断条件", 400),
            "evidence": short_text(item.get("evidence"), "证据摘要", 700),
            "validUntil": short_text(item.get("validUntil"), "有效期", 80),
        })
    if seen != expected_symbols:
        raise ValueError("研究快照标的不完整")
    state = read_json_object(RESEARCH_LOG_PATH, {"snapshots": []}, "研究快照日志")
    snapshots = state.get("snapshots", [])
    if not isinstance(snapshots, list):
        raise ValueError("研究快照日志字段无效")
    record = {
        "id": "research-" + china_now().strftime("%Y%m%d%H%M%S%f"),
        "at": china_now().isoformat(),
        "policyVersion": POLICY_VERSION,
        "decisions": cleaned,
        "note": short_text(payload.get("note"), "研究备注", 500),
    }
    snapshots.append(record)
    write_json_object(RESEARCH_LOG_PATH, {"snapshots": snapshots[-200:]})
    return {"saved": record, "snapshotCount": len(snapshots[-200:])}


def record_portfolio_transaction(payload):
    if not isinstance(payload, dict):
        raise ValueError("成交记录格式无效")
    action = payload.get("action")
    market = payload.get("market")
    if action not in ("buy", "sell", "cash_in", "cash_out") or market not in ("us", "cn"):
        raise ValueError("成交方向或市场无效")
    amount = finite_non_negative(payload.get("amount"), "成交净额")
    if amount <= 0 or amount > 1_000_000_000:
        raise ValueError("成交净额超出允许范围")
    fee = finite_non_negative(payload.get("fee", 0), "费用") if payload.get("fee") not in (None, "") else 0.0
    if fee > amount:
        raise ValueError("费用不能大于成交净额")
    execution_at = short_text(payload.get("executedAt"), "实际成交时间", 80)
    note = short_text(payload.get("note"), "成交备注", 300)
    state = load_portfolio_state()
    symbol = payload.get("symbol")
    quantity = None
    execution_price = None
    if action in ("buy", "sell"):
        expected_market = "us" if symbol in ("VOO", "QQQ") else "cn" if symbol in ("513500", "159513") else None
        if expected_market != market:
            raise ValueError("标的与市场不匹配")
        quantity = finite_non_negative(payload.get("quantity"), "成交份额")
        if quantity <= 0 or quantity > 1_000_000_000:
            raise ValueError("成交份额超出允许范围")
        execution_price = finite_non_negative(payload.get("price"), "成交均价") if payload.get("price") not in (None, "") else None
        if execution_price is not None and execution_price <= 0:
            raise ValueError("成交均价须大于零")
    elif symbol not in (None, ""):
        raise ValueError("资金变动不应填写标的")

    available_cash = state["cash"][market]
    if action in ("buy", "cash_out") and available_cash + 1e-9 < amount:
        raise ValueError("对应市场弹药不足，未写入记录")
    if action == "sell" and state["holdings"].get(symbol, 0.0) + 1e-9 < quantity:
        raise ValueError("可核实持仓不足，未写入记录")

    if action == "buy":
        state["cash"][market] = round(available_cash - amount, 2)
        state["holdings"][symbol] = round(state["holdings"].get(symbol, 0.0) + quantity, 6)
    elif action == "sell":
        state["cash"][market] = round(available_cash + amount, 2)
        state["holdings"][symbol] = round(state["holdings"].get(symbol, 0.0) - quantity, 6)
    elif action == "cash_in":
        state["cash"][market] = round(available_cash + amount, 2)
    else:
        state["cash"][market] = round(available_cash - amount, 2)

    record = {
        "at": china_now().isoformat(), "executedAt": execution_at or None,
        "action": action, "market": market, "symbol": symbol or None,
        "quantity": quantity, "price": execution_price,
        "amount": round(amount, 2), "fee": round(fee, 2), "note": note or None,
    }
    state["transactions"].append(record)
    state["updatedAt"] = record["at"]
    state["isDefault"] = False
    save_portfolio_state(state)
    return state


def china_now():
    return dt.datetime.now(dt.timezone(dt.timedelta(hours=8)))


def in_continuous_trading_window(now):
    return in_cn_continuous(now, load_market_calendar(MARKET_CALENDAR_OVERRIDES_PATH))


def quote_number(values, index):
    value = values[index] if len(values) > index else None
    if value in (None, "", "-"):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def parse_quote_time(value):
    try:
        return dt.datetime.strptime(value, "%Y%m%d%H%M%S").replace(
            tzinfo=dt.timezone(dt.timedelta(hours=8))
        )
    except (TypeError, ValueError):
        try:
            parsed = dt.datetime.fromisoformat(str(value))
            if parsed.tzinfo is None:
                return parsed.replace(tzinfo=dt.timezone(dt.timedelta(hours=8)))
            return parsed
        except (TypeError, ValueError):
            return None


def parse_quote_payload(raw):
    records = {}
    for part in raw.split(";"):
        if "=\"" not in part:
            continue
        label, text = part.split("=\"", 1)
        quote_code = label.strip().removeprefix("v_")
        records[quote_code] = text.rstrip("\"").split("~")
    return records


def parse_sina_quote_payload(raw):
    records = {}
    for match in re.finditer(r'var\s+hq_str_([^=]+)="([^"]*)"', raw):
        quote_code, values = match.groups()
        records[quote_code.strip()] = values.split(",") if values else []
    return records


def parse_sina_quote_time(day_text, time_text):
    try:
        return dt.datetime.strptime(
            str(day_text).strip() + " " + str(time_text).strip(), "%Y-%m-%d %H:%M:%S"
        ).replace(tzinfo=dt.timezone(dt.timedelta(hours=8)))
    except (TypeError, ValueError):
        return None


def parse_realtime_quote(symbol, fund, values, now):
    if len(values) < 82 or values[2] != symbol:
        raise ValueError("行情代码或字段长度校验失败")
    quote_time = parse_quote_time(values[30])
    age_seconds = (now - quote_time).total_seconds() if quote_time else None
    live = bool(
        in_continuous_trading_window(now)
        and age_seconds is not None
        and 0 <= age_seconds <= QUOTE_MAX_AGE_SECONDS
    )
    bids = []
    asks = []
    for level, price_index, volume_index in ((1, 9, 10), (2, 11, 12), (3, 13, 14), (4, 15, 16), (5, 17, 18)):
        price = quote_number(values, price_index)
        volume = quote_number(values, volume_index)
        if price is not None:
            bids.append({"level": level, "price": price, "volume": volume})
    for level, price_index, volume_index in ((1, 19, 20), (2, 21, 22), (3, 23, 24), (4, 25, 26), (5, 27, 28)):
        price = quote_number(values, price_index)
        volume = quote_number(values, volume_index)
        if price is not None:
            asks.append({"level": level, "price": price, "volume": volume})
    price = quote_number(values, 3)
    iopv = quote_number(values, 78)
    reported_premium = quote_number(values, 77)
    calculated_premium = (price / iopv - 1) * 100 if price and iopv else None
    # 公开行情字段可做算术核验，但该源没有随 IOPV 返回独立时间戳。
    # 绝不能把成交价时间戳冒充为 IOPV 更新时间，否则会让陈旧 IOPV
    # 被误判为可执行行情。
    iopv_arithmetic_valid = bool(
        iopv and reported_premium is not None and calculated_premium is not None
        and abs(reported_premium - calculated_premium) <= 0.10
    )
    if live:
        state = "近3分钟盘中快照"
    elif quote_time:
        state = "时间戳非近3分钟"
    elif in_continuous_trading_window(now):
        state = "无有效时间戳"
    else:
        state = "非连续交易时段（最近收盘快照）"
    return {
        "symbol": symbol,
        "name": fund["name"],
        "exchange": fund["exchange"],
        "price": price,
        "open": quote_number(values, 5),
        "high": quote_number(values, 33),
        "low": quote_number(values, 34),
        "previousClose": quote_number(values, 4),
        "change": quote_number(values, 31),
        "changePct": quote_number(values, 32),
        "volume": quote_number(values, 6),
        "turnover": quote_number(values, 37) * 10000 if quote_number(values, 37) is not None else None,
        "quoteTime": quote_time.isoformat() if quote_time else None,
        "ageSeconds": round(age_seconds) if age_seconds is not None else None,
        "live": live,
        "state": state,
        "bids": bids,
        "asks": asks,
        "iopv": iopv if iopv_arithmetic_valid else None,
        "premiumPct": calculated_premium if iopv_arithmetic_valid else None,
        "reportedPremiumPct": reported_premium if iopv_arithmetic_valid else None,
        "iopvObservedAt": None,
        "iopvArithmeticValid": iopv_arithmetic_valid,
        "iopvTimestampVerified": False,
        "iopvTradeReady": False,
        "iopvStatus": (
            "第三方参考IOPV已完成算术核验，但未提供独立更新时间，仅供风险观察"
            if iopv_arithmetic_valid else "IOPV算术校验未通过"
        ),
        "source": "腾讯财经公开接口",
    }


def parse_sina_realtime_quote(symbol, fund, values, now):
    if len(values) < 32 or not values[0].strip():
        raise ValueError("备用行情字段校验失败")
    quote_time = parse_sina_quote_time(values[30], values[31])
    age_seconds = (now - quote_time).total_seconds() if quote_time else None
    live = bool(
        in_continuous_trading_window(now)
        and age_seconds is not None
        and 0 <= age_seconds <= QUOTE_MAX_AGE_SECONDS
    )
    bids, asks = [], []
    for level, volume_index, price_index in ((1, 10, 11), (2, 12, 13), (3, 14, 15), (4, 16, 17), (5, 18, 19)):
        price = quote_number(values, price_index)
        if price is not None:
            bids.append({"level": level, "price": price, "volume": quote_number(values, volume_index)})
    for level, volume_index, price_index in ((1, 20, 21), (2, 22, 23), (3, 24, 25), (4, 26, 27), (5, 28, 29)):
        price = quote_number(values, price_index)
        if price is not None:
            asks.append({"level": level, "price": price, "volume": quote_number(values, volume_index)})
    return {
        "symbol": symbol,
        "name": fund["name"],
        "exchange": fund["exchange"],
        "price": quote_number(values, 3),
        "previousClose": quote_number(values, 2),
        "open": quote_number(values, 1),
        "high": quote_number(values, 4),
        "low": quote_number(values, 5),
        "volume": quote_number(values, 8),
        "turnover": quote_number(values, 9),
        "quoteTime": quote_time.isoformat() if quote_time else None,
        "ageSeconds": round(age_seconds) if age_seconds is not None else None,
        "live": live,
        "state": "近3分钟备用快照" if live else "备用非实时快照",
        "bids": bids,
        "asks": asks,
        "source": "新浪财经公开接口",
    }


def compact_quote_for_quality(quote, name):
    if not quote:
        return {"name": name, "available": False}
    return {
        "name": name,
        "available": not bool(quote.get("error")),
        "price": quote.get("price"),
        "timestamp": quote.get("quoteTime"),
        "ageSeconds": quote.get("ageSeconds"),
        "live": quote.get("live"),
        "state": quote.get("state") or quote.get("error"),
    }


def build_quote_data_quality(primary, secondary, primary_error="", secondary_error=""):
    blockers = []
    primary_ok = bool(primary and not primary.get("error"))
    secondary_ok = bool(secondary and not secondary.get("error"))
    primary_live = bool(primary_ok and primary.get("live"))
    secondary_live = bool(secondary_ok and secondary.get("live"))
    price_difference_bps = None
    price_agreement = None
    timestamp_agreement = None

    if not primary_ok:
        blockers.append("主行情源不可用" + ("：" + primary_error if primary_error else ""))
    elif not primary_live:
        blockers.append("主源非连续交易时段近3分钟快照")
    if not secondary_ok:
        blockers.append("备用行情源不可用" + ("：" + secondary_error if secondary_error else ""))
    elif not secondary_live:
        blockers.append("备源非连续交易时段近3分钟快照")

    if primary_ok and secondary_ok:
        primary_price, secondary_price = primary.get("price"), secondary.get("price")
        if primary_price and secondary_price:
            midpoint = (primary_price + secondary_price) / 2
            if midpoint > 0:
                price_difference_bps = abs(primary_price - secondary_price) / midpoint * 10000
                price_agreement = price_difference_bps <= QUOTE_PRICE_AGREEMENT_BPS
                if not price_agreement:
                    blockers.append(
                        "两源价格偏差 %.1f bps（限 %s bps）" % (price_difference_bps, QUOTE_PRICE_AGREEMENT_BPS)
                    )
        else:
            blockers.append("缺少有效成交价")
        primary_time = parse_quote_time(primary.get("quoteTime", ""))
        secondary_time = parse_quote_time(secondary.get("quoteTime", ""))
        if primary_time and secondary_time:
            timestamp_gap = abs((primary_time - secondary_time).total_seconds())
            timestamp_agreement = timestamp_gap <= QUOTE_MAX_AGE_SECONDS
            if not timestamp_agreement:
                blockers.append("两源时间戳相差 %.0f 秒" % timestamp_gap)
        else:
            blockers.append("缺少有效时间戳")

    iopv_arithmetic_valid = bool(primary_ok and primary.get("iopvArithmeticValid"))
    iopv_timestamp_verified = bool(primary_ok and primary.get("iopvTimestampVerified"))
    if not iopv_arithmetic_valid:
        blockers.append("主源IOPV与溢价算术校验未通过")
    elif not iopv_timestamp_verified:
        blockers.append("第三方IOPV未提供独立更新时间，不能用于生成下单限价")
    blockers.append("IOPV为第三方单源参考，下单前须券商与基金官方实时估值复核")

    if primary_live and secondary_live and price_agreement and timestamp_agreement and iopv_arithmetic_valid:
        status = "两源价格一致 · IOPV仅作风险参考"
    elif primary_ok and secondary_ok and price_agreement is False:
        status = "两源价格冲突"
    elif primary_ok and secondary_ok:
        status = "两源价差一致（非盘中实时）" if price_agreement else "交叉核验未完成"
    elif primary_ok:
        status = "仅主源可用"
    elif secondary_ok:
        status = "仅备用源可用"
    else:
        status = "两源均不可用"
    return {
        "status": status,
        "primary": compact_quote_for_quality(primary, "腾讯财经"),
        "secondary": compact_quote_for_quality(secondary, "新浪财经"),
        "priceDifferenceBps": round(price_difference_bps, 1) if price_difference_bps is not None else None,
        "priceAgreement": price_agreement,
        "timestampAgreement": timestamp_agreement,
        "iopvSource": "腾讯财经单源字段（无独立IOPV时间戳）",
        "iopvArithmeticValid": iopv_arithmetic_valid,
        "iopvTimestampVerified": iopv_timestamp_verified,
        "specificOrderPriceReady": False,
        "blockers": blockers,
    }


def unavailable_realtime_quote(symbol, fund, error, quality):
    return {
        "symbol": symbol,
        "name": fund["name"],
        "exchange": fund["exchange"],
        "error": "快照不可用：" + error,
        "iopv": None,
        "iopvStatus": "未接入",
        "source": "腾讯/新浪公开报价接口",
        "dataQuality": quality,
    }


def _fetch_tencent_quotes(query):
    with urlopen(REALTIME_ENDPOINT + query, timeout=5) as response:
        return parse_quote_payload(response.read().decode("gbk"))


def _fetch_sina_quotes(query):
    request = Request(
        SINA_REALTIME_ENDPOINT + query,
        headers={"User-Agent": "Mozilla/5.0", "Referer": "https://finance.sina.com.cn/"},
    )
    with urlopen(request, timeout=5) as response:
        return parse_sina_quote_payload(response.read().decode("gbk"))


def read_realtime_quotes():
    """Fetch primary & secondary quotes concurrently with strict 5s timeout to prevent UI blocking."""
    now = china_now()
    calendar = load_market_calendar(MARKET_CALENDAR_OVERRIDES_PATH)
    fund_state = load_fund_status(FUND_STATUS_PATH)
    premium_stats = read_premium_history(PREMIUM_HISTORY_PATH)
    query = ",".join(fund["quote_code"] for fund in REALTIME_FUNDS.values())
    primary_records, secondary_records = {}, {}
    primary_error, secondary_error = "", ""

    with ThreadPoolExecutor(max_workers=2) as executor:
        f_pri = executor.submit(_fetch_tencent_quotes, query)
        f_sec = executor.submit(_fetch_sina_quotes, query)
        try:
            primary_records = f_pri.result(timeout=6)
        except Exception as exc:
            primary_error = str(exc) or "超时或连接失败"
        try:
            secondary_records = f_sec.result(timeout=6)
        except Exception as exc:
            secondary_error = str(exc) or "超时或连接失败"

    quotes = []
    for symbol, fund in REALTIME_FUNDS.items():
        primary, secondary = None, None
        symbol_primary_error, symbol_secondary_error = primary_error, secondary_error
        try:
            primary = parse_realtime_quote(symbol, fund, primary_records[fund["quote_code"]], now)
        except (ValueError, KeyError, TypeError) as exc:
            if not symbol_primary_error:
                symbol_primary_error = str(exc)
        try:
            secondary = parse_sina_realtime_quote(symbol, fund, secondary_records[fund["quote_code"]], now)
        except (ValueError, KeyError, TypeError) as exc:
            if not symbol_secondary_error:
                symbol_secondary_error = str(exc)
        quality = build_quote_data_quality(primary, secondary, symbol_primary_error, symbol_secondary_error)
        if primary:
            status_record = fund_state.get("statuses", {}).get(symbol, {})
            premium = primary.get("premiumPct")
            gate = premium_gate(symbol, premium, fund_state, premium_stats)
            primary.update({
                "capturedAt": now.isoformat(),
                "priceMarketTime": primary.get("quoteTime"),
                # 成交价时间戳与 IOPV 更新时间不可混用。
                "iopvObservedAt": primary.get("iopvObservedAt"),
                "officialNavDate": status_record.get("officialNavDate"),
                "fundOperationalStatus": status_record,
                "premiumHistory": premium_stats.get(symbol),
                "premiumGate": gate,
            })
            primary["secondaryQuote"] = secondary
            quality["fundStatusGate"] = gate
            quality["blockers"] = quality.get("blockers", []) + gate.get("blockers", [])
            primary["dataQuality"] = quality
            quotes.append(primary)
        else:
            error = symbol_primary_error or "主行情源未返回记录"
            unavailable = unavailable_realtime_quote(symbol, fund, error, quality)
            unavailable.update({
                "capturedAt": now.isoformat(),
                "priceMarketTime": None,
                "iopvObservedAt": None,
                "officialNavDate": fund_state.get("statuses", {}).get(symbol, {}).get("officialNavDate"),
                "fundOperationalStatus": fund_state.get("statuses", {}).get(symbol, {}),
                "premiumHistory": premium_stats.get(symbol),
                "premiumGate": premium_gate(symbol, None, fund_state, premium_stats),
            })
            quality["fundStatusGate"] = unavailable["premiumGate"]
            quality["blockers"] = quality.get("blockers", []) + unavailable["premiumGate"].get("blockers", [])
            quotes.append(unavailable)
    return {
        "requestedAt": now.isoformat(),
        "marketWindow": in_cn_continuous(now, calendar),
        "marketSessions": market_sessions(now, calendar),
        "fundStatus": fund_state,
        "premiumStatistics": premium_stats,
        "quotes": quotes,
        "note": "双源并发核验价格与时戳；IOPV 须与券商终端或基金官方实时估值复核。",
    }


def parse_public_number(value):
    if isinstance(value, bool) or value in (None, "", "-", "N/A"):
        return None
    if isinstance(value, (int, float)):
        return float(value) if math.isfinite(float(value)) else None
    match = re.search(r"[-+]?\d[\d,]*(?:\.\d+)?", str(value))
    if not match:
        return None
    try:
        number = float(match.group(0).replace(",", ""))
    except ValueError:
        return None
    return number if math.isfinite(number) else None


def us_eastern_now():
    return dt.datetime.now(ZoneInfo("America/New_York"))


def in_us_premarket_window(now):
    return in_us_premarket(now, load_market_calendar(MARKET_CALENDAR_OVERRIDES_PATH))


def quote_period(timestamp, periods):
    for key, label in (("pre", "盘前"), ("regular", "常规时段"), ("post", "盘后")):
        period = periods.get(key) if isinstance(periods, dict) else None
        if not isinstance(period, dict):
            continue
        start, end = period.get("start"), period.get("end")
        if isinstance(start, (int, float)) and isinstance(end, (int, float)) and start <= timestamp <= end:
            return label
    return "最近时段"


def parse_yahoo_premarket_quote(symbol, spec, payload, requested_at):
    chart = payload.get("chart") if isinstance(payload, dict) else None
    results = chart.get("result") if isinstance(chart, dict) else None
    if not isinstance(results, list) or not results or not isinstance(results[0], dict):
        raise ValueError("公开盘前主源未返回图表记录")
    result = results[0]
    meta = result.get("meta") if isinstance(result.get("meta"), dict) else {}
    timestamps = result.get("timestamp") if isinstance(result.get("timestamp"), list) else []
    quote_sets = ((result.get("indicators") or {}).get("quote") or []) if isinstance(result.get("indicators"), dict) else []
    quote_set = quote_sets[0] if quote_sets and isinstance(quote_sets[0], dict) else {}
    closes = quote_set.get("close") if isinstance(quote_set.get("close"), list) else []
    volumes = quote_set.get("volume") if isinstance(quote_set.get("volume"), list) else []
    periods = meta.get("currentTradingPeriod") if isinstance(meta.get("currentTradingPeriod"), dict) else {}
    points = []
    for index, timestamp in enumerate(timestamps):
        if not isinstance(timestamp, (int, float)):
            continue
        price = parse_public_number(closes[index] if index < len(closes) else None)
        if price is None or price <= 0:
            continue
        points.append({
            "timestamp": int(timestamp),
            "price": price,
            "volume": parse_public_number(volumes[index] if index < len(volumes) else None),
            "phase": quote_period(timestamp, periods),
        })
    if not points:
        raise ValueError("公开盘前主源没有可用成交价")
    pre_points = [point for point in points if point["phase"] == "盘前"]
    chosen = pre_points[-1] if pre_points else points[-1]
    quote_time = dt.datetime.fromtimestamp(chosen["timestamp"], tz=dt.timezone.utc)
    age_seconds = max(0, round((requested_at.astimezone(dt.timezone.utc) - quote_time).total_seconds()))
    previous_close = parse_public_number(
        meta.get("chartPreviousClose") or meta.get("previousClose") or meta.get("regularMarketPreviousClose")
    )
    change_pct = ((chosen["price"] / previous_close - 1) * 100) if previous_close and previous_close > 0 else None
    return {
        "symbol": symbol,
        "name": spec["name"],
        "price": chosen["price"],
        "previousClose": previous_close,
        "changePct": round(change_pct, 3) if change_pct is not None else None,
        "volume": chosen["volume"],
        "quoteTime": quote_time.isoformat(),
        "ageSeconds": age_seconds,
        "phase": chosen["phase"],
        "source": "Yahoo Finance",
    }


def fetch_yahoo_premarket_quote(symbol, spec, requested_at):
    request = Request(
        US_PREMARKET_SECONDARY_ENDPOINT.format(symbol=symbol),
        headers={"User-Agent": "Mozilla/5.0", "Accept": "application/json"},
    )
    with urlopen(request, timeout=6) as response:
        payload = json.loads(response.read().decode("utf-8"))
    return parse_yahoo_premarket_quote(symbol, spec, payload, requested_at)


def parse_nasdaq_update_time(values):
    if not isinstance(values, list):
        return None
    for value in values:
        match = re.search(r"Data last updated\s+(.+?)\s+ET\.?$", str(value).strip())
        if not match:
            continue
        try:
            return dt.datetime.strptime(match.group(1), "%b %d, %Y %I:%M %p").replace(
                tzinfo=ZoneInfo("America/New_York")
            )
        except ValueError:
            continue
    return None


def parse_nasdaq_premarket_quote(symbol, spec, payload, requested_at):
    data = payload.get("data") if isinstance(payload, dict) else None
    if not isinstance(data, dict):
        raise ValueError("公开盘前备用源未返回数据")
    table = data.get("infoTable") if isinstance(data.get("infoTable"), dict) else {}
    rows = table.get("rows") if isinstance(table.get("rows"), list) else []
    row = rows[0] if rows and isinstance(rows[0], dict) else {}
    pre = data.get("preMarket") or data.get("premarket") or data.get("pre_market") or row
    if not isinstance(pre, dict):
        raise ValueError("公开盘前备用源未提供盘前字段")
    consolidated = pre.get("consolidated")
    price = parse_public_number(
        pre.get("lastSalePrice") or pre.get("lastSale") or pre.get("price") or pre.get("lastPrice") or consolidated
    )
    if price is None or price <= 0:
        raise ValueError("公开盘前备用源未提供有效价格")
    change_pct = parse_public_number(
        pre.get("percentageChange") or pre.get("percentChange") or pre.get("changePercent")
    )
    if change_pct is None and consolidated:
        match = re.search(r"\(([+-]?\d[\d,]*(?:\.\d+)?)%\)", str(consolidated))
        change_pct = parse_public_number(match.group(1)) if match else None
    previous_close = parse_public_number(data.get("previousInfo"))
    quote_time = parse_nasdaq_update_time(data.get("lastUpdateInfo"))
    age_seconds = (
        max(0, round((requested_at.astimezone(dt.timezone.utc) - quote_time.astimezone(dt.timezone.utc)).total_seconds()))
        if quote_time else None
    )
    return {
        "symbol": symbol,
        "name": spec["name"],
        "price": price,
        "previousClose": previous_close,
        "changePct": change_pct,
        "volume": parse_public_number(pre.get("volume") or pre.get("shareVolume") or row.get("volume")),
        "quoteTime": quote_time.isoformat() if quote_time else None,
        "ageSeconds": age_seconds,
        "phase": "盘前",
        "source": "Nasdaq",
    }


def fetch_nasdaq_premarket_quote(symbol, spec, requested_at):
    request = Request(
        US_PREMARKET_PRIMARY_ENDPOINT.format(symbol=symbol, asset_class=spec["assetClass"]),
        headers={"User-Agent": "Mozilla/5.0", "Accept": "application/json, text/plain, */*"},
    )
    with urlopen(request, timeout=6) as response:
        payload = json.loads(response.read().decode("utf-8"))
    return parse_nasdaq_premarket_quote(symbol, spec, payload, requested_at)


def premarket_quote_summary(quote, source):
    if not quote:
        return {"source": source, "available": False}
    return {
        "source": source,
        "available": not bool(quote.get("error")),
        "price": quote.get("price"),
        "timestamp": quote.get("quoteTime"),
        "phase": quote.get("phase"),
        "ageSeconds": quote.get("ageSeconds"),
    }


def build_us_premarket_quality(primary, secondary, primary_error="", secondary_error=""):
    blockers = []
    primary_ok = bool(primary and primary.get("price"))
    secondary_ok = bool(secondary and secondary.get("price"))
    price_difference_bps = None
    price_agreement = None
    primary_recent = False
    if not primary_ok:
        blockers.append("主源不可用" + ("：" + primary_error if primary_error else ""))
    else:
        primary_recent = (
            primary.get("phase") == "盘前"
            and isinstance(primary.get("ageSeconds"), (int, float))
            and primary["ageSeconds"] <= US_PREMARKET_MAX_AGE_SECONDS
        )
        if not primary_recent:
            blockers.append("主源不在近20分钟盘前样本内")
    if not secondary_ok:
        blockers.append("备用源不可用" + ("：" + secondary_error if secondary_error else ""))
    if primary_ok and secondary_ok:
        midpoint = (primary["price"] + secondary["price"]) / 2
        price_difference_bps = abs(primary["price"] - secondary["price"]) / midpoint * 10000 if midpoint else None
        price_agreement = bool(
            price_difference_bps is not None and price_difference_bps <= US_PREMARKET_PRICE_AGREEMENT_BPS
        )
        if not price_agreement:
            blockers.append("两源价格偏差 %.1f bps" % price_difference_bps)
    else:
        blockers.append("指数盘前双源交叉核验未完成")
    if primary_recent and price_agreement:
        status = "两源价格一致，盘前仅观察"
    elif primary_ok and secondary_ok:
        status = "两源偏差或时效不足"
    elif primary_ok:
        status = "仅主源公开参考"
    else:
        status = "盘前数据不可用"
    return {
        "status": status,
        "primary": premarket_quote_summary(primary, "Nasdaq"),
        "secondary": premarket_quote_summary(secondary, "Yahoo Finance"),
        "priceDifferenceBps": round(price_difference_bps, 1) if price_difference_bps is not None else None,
        "priceAgreement": price_agreement,
        "observationReady": bool(primary_recent and price_agreement),
        "specificOrderPriceReady": False,
        "blockers": blockers,
    }


def build_premarket_theme(title, symbols, quotes):
    members = []
    for symbol in symbols:
        quote = quotes.get(symbol)
        if not quote or quote.get("error") or quote.get("phase") != "盘前":
            continue
        if not isinstance(quote.get("changePct"), (int, float)):
            continue
        if not isinstance(quote.get("ageSeconds"), (int, float)) or quote["ageSeconds"] > US_PREMARKET_MAX_AGE_SECONDS:
            continue
        members.append(quote)
    rising = sum(1 for quote in members if quote["changePct"] > 0)
    falling = sum(1 for quote in members if quote["changePct"] < 0)
    average_change = sum(quote["changePct"] for quote in members) / len(members) if members else None
    if len(members) < 2:
        status = "样本不足"
    elif rising / len(members) >= 0.75 and average_change is not None and average_change >= 0.5:
        status = "样本一致上行"
    elif falling / len(members) >= 0.75 and average_change is not None and average_change <= -0.5:
        status = "样本一致走弱"
    else:
        status = "样本分化"
    leaders = sorted(members, key=lambda quote: abs(quote["changePct"]), reverse=True)[:3]
    return {
        "title": title,
        "symbols": list(symbols),
        "available": len(members),
        "total": len(symbols),
        "rising": rising,
        "falling": falling,
        "averageChangePct": round(average_change, 3) if average_change is not None else None,
        "status": status,
        "leaders": [{
            "symbol": quote["symbol"], "name": quote["name"], "changePct": quote["changePct"],
            "price": quote["price"], "quoteTime": quote["quoteTime"],
        } for quote in leaders],
    }


def build_premarket_conclusion(index_quotes, themes):
    qqq = next((item for item in index_quotes if item.get("symbol") == "QQQ"), None)
    spy = next((item for item in index_quotes if item.get("symbol") == "SPY"), None)
    strong_themes = [item for item in themes if item.get("status") in ("样本一致上行", "样本一致走弱")]
    core_moves = [item for item in (spy, qqq) if item and isinstance(item.get("changePct"), (int, float))]
    quality_ready = any(item.get("dataQuality", {}).get("observationReady") for item in (spy, qqq) if item)
    large_move = any(abs(item["changePct"]) >= US_PREMARKET_ATTENTION_CHANGE_PCT for item in core_moves)
    if quality_ready and large_move and strong_themes:
        direction = "上行" if sum(item["changePct"] for item in core_moves) >= 0 else "走弱"
        return {
            "action": "高度关注",
            "detail": "指数盘前与至少一个AI基础设施样本篮子同向%s；仅提高次日复核优先级。" % direction,
            "blockers": "公开盘前数据不生成订单或修改账本。",
        }
    return {
        "action": "观察",
        "detail": "尚未形成指数与样本篮子的有效同向确认，维持观察。",
        "blockers": "盘前公开报价可能延迟，不生成交易建议。",
    }


def read_us_premarket_snapshot():
    requested_at = china_now()
    eastern = us_eastern_now()
    if not in_us_premarket_window(eastern):
        return {
            "requestedAt": requested_at.isoformat(),
            "usTime": eastern.isoformat(),
            "marketWindow": False,
            "marketState": "当前非美股盘前时段",
            "indexQuotes": [],
            "themes": [],
            "conclusion": {
                "action": "观察",
                "detail": "仅在美东工作日 04:00–09:30（北京时间夏令时 16:00–21:30 / 冬令时 17:00–22:30）盘前时段读取。",
                "blockers": "美股盘前未开启，未访问外部盘前源。",
            },
        }

    primary_quotes, primary_errors = {}, {}
    with ThreadPoolExecutor(max_workers=6) as executor:
        futures = {
            executor.submit(fetch_nasdaq_premarket_quote, symbol, spec, requested_at): (symbol, spec)
            for symbol, spec in US_PREMARKET_UNIVERSE.items()
        }
        for future in as_completed(futures):
            symbol, spec = futures[future]
            try:
                primary_quotes[symbol] = future.result()
            except Exception as exc:
                primary_errors[symbol] = str(exc)
                primary_quotes[symbol] = {
                    "symbol": symbol, "name": spec["name"], "error": "主源不可用：" + str(exc),
                    "source": "Nasdaq",
                }

    secondary_quotes, secondary_errors = {}, {}
    with ThreadPoolExecutor(max_workers=2) as executor:
        futures = {
            executor.submit(fetch_yahoo_premarket_quote, symbol, US_PREMARKET_UNIVERSE[symbol], requested_at): symbol
            for symbol in ("SPY", "QQQ")
        }
        for future in as_completed(futures):
            symbol = futures[future]
            try:
                secondary_quotes[symbol] = future.result()
            except Exception as exc:
                secondary_errors[symbol] = str(exc)

    index_quotes = []
    for symbol in ("SPY", "QQQ"):
        primary = primary_quotes.get(symbol)
        secondary = secondary_quotes.get(symbol)
        record = dict(primary or {"symbol": symbol, "name": US_PREMARKET_UNIVERSE[symbol]["name"]})
        record["secondaryQuote"] = secondary
        record["dataQuality"] = build_us_premarket_quality(
            primary, secondary, primary_errors.get(symbol, ""), secondary_errors.get(symbol, "")
        )
        index_quotes.append(record)

    themes = [build_premarket_theme(title, symbols, primary_quotes) for _, title, symbols in US_PREMARKET_THEMES]
    conclusion = build_premarket_conclusion(index_quotes, themes)
    return {
        "requestedAt": requested_at.isoformat(),
        "usTime": eastern.isoformat(),
        "marketWindow": True,
        "marketState": "美股盘前观察窗口",
        "indexQuotes": index_quotes,
        "themes": themes,
        "conclusion": conclusion,
    }


def read_asset(symbol):
    path = ROOT / "data" / (symbol + ".csv")
    if not path.exists():
        return {"symbol": symbol, "name": ASSETS[symbol], "error": "尚未导入数据"}
    with path.open(encoding="utf-8-sig", newline="") as file:
        reader = csv.DictReader(file)
        required = {"date", "close", "source", "basis"}
        if not required <= set(reader.fieldnames or []):
            raise ValueError("缺少 date / close / source / basis 字段")
        rows = list(reader)
    if not rows:
        raise ValueError("文件为空")

    dates, bases, sources, points = [], set(), set(), []
    for row in rows:
        day = dt.date.fromisoformat(row["date"])
        if day > dt.datetime.now(dt.timezone.utc).date():
            raise ValueError("存在未来日期")
        close = float(row["close"])
        if not math.isfinite(close) or close <= 0:
            raise ValueError("收盘价无效")
        if row["basis"] not in ("raw", "adjusted") or not row["source"].strip():
            raise ValueError("价格口径或来源无效")
        adjusted_text = row.get("adjusted_close", "").strip()
        adjusted = float(adjusted_text) if adjusted_text else None
        if adjusted is not None and (not math.isfinite(adjusted) or adjusted <= 0):
            raise ValueError("复权价格无效")
        dates.append(day)
        bases.add(row["basis"])
        sources.add(row["source"])
        points.append({"date": day.isoformat(), "close": close, "adjusted": adjusted})
    if dates != sorted(set(dates)) or len(bases) != 1:
        raise ValueError("日期须严格升序且不重复，口径须一致")

    calendar_gaps = [(later - earlier).days for earlier, later in zip(dates, dates[1:])]
    stale = (dt.datetime.now(dt.timezone.utc).date() - dates[-1]).days > 4
    trend200 = build_200dma_state(points)
    trend200["dataFresh"] = not stale
    return {
        "symbol": symbol,
        "name": ASSETS[symbol],
        "note": ASSET_NOTES.get(symbol, ""),
        "points": points,
        "basis": next(iter(bases)),
        "sources": sorted(sources),
        "adjustedAvailable": all(point["adjusted"] is not None for point in points),
        "stale": stale,
        "recordCount": len(points),
        "start": points[0]["date"],
        "end": points[-1]["date"],
        "maxCalendarGap": max(calendar_gaps) if calendar_gaps else 0,
        "gapsOver7Days": sum(gap > 7 for gap in calendar_gaps),
        "trend200": trend200,
    }


def read_data_refresh_state():
    return read_json_object(
        DATA_REFRESH_STATE_PATH,
        {"updatedAt": None, "status": "尚未自动同步", "results": {}, "assetEnds": {}, "failures": []},
        "联网更新状态",
    )


def latest_asset_dates():
    output = {}
    for symbol in ASSETS:
        try:
            output[symbol] = read_asset(symbol)["end"]
        except (ValueError, KeyError, OSError, csv.Error) as exc:
            output[symbol] = "读取失败：" + str(exc)
    return output


def refresh_online_data(payload):
    if not isinstance(payload, dict):
        raise ValueError("联网更新请求格式无效")
    mode = payload.get("mode", "completed_daily")
    if mode != "completed_daily":
        raise ValueError("未知联网更新模式")

    results, failures = {}, []
    tasks = (
        ("美股已完成日线", "refresh_us_etf_history", "refresh_histories"),
        ("场内ETF已完成日线", "refresh_cn_etf_history", "refresh_histories"),
        ("宏观与验证指标", "refresh_macro_data", "refresh_online_tail"),
    )

    def run_refresh(module_name, function_name):
        module = __import__(module_name)
        return getattr(module, function_name)()

    with ThreadPoolExecutor(max_workers=len(tasks)) as executor:
        futures = {
            executor.submit(run_refresh, module_name, function_name): label
            for label, module_name, function_name in tasks
        }
        for future in as_completed(futures):
            label = futures[future]
            try:
                result = future.result()
                results[label] = result
                if isinstance(result, dict) and result.get("failures"):
                    failures.extend(
                        {"group": label + " / " + item.get("group", "未分类"), "error": item.get("error", "来源未说明")}
                        for item in result["failures"] if isinstance(item, dict)
                    )
            except Exception as exc:
                failures.append({"group": label, "error": str(exc)})

    state = {
        "updatedAt": china_now().isoformat(),
        "status": "部分完成，部分来源将在下次自动同步重试" if failures else "自动同步完成",
        "results": results,
        "assetEnds": latest_asset_dates(),
        "failures": failures,
    }
    write_json_object(DATA_REFRESH_STATE_PATH, state)
    return state


def fund_status_payload():
    return {
        "fundStatus": load_fund_status(FUND_STATUS_PATH),
        "premiumStatistics": read_premium_history(PREMIUM_HISTORY_PATH),
    }


def save_confirmed_fund_status(payload):
    if not isinstance(payload, dict):
        raise ValueError("基金状态确认格式无效")
    state = confirm_fund_status(FUND_STATUS_PATH, payload, china_now())
    return {
        "fundStatus": state,
        "premiumStatistics": read_premium_history(PREMIUM_HISTORY_PATH),
    }


def scan_fund_status(payload):
    if not isinstance(payload, dict):
        raise ValueError("公告扫描请求格式无效")
    result = refresh_fund_status(FUND_STATUS_PATH, china_now())
    return {
        "fundStatus": result["state"],
        "premiumStatistics": read_premium_history(PREMIUM_HISTORY_PATH),
        "newAlerts": result["newAlerts"],
        "observedAt": result["observedAt"],
    }


def cross_market_payload(refresh=False):
    calendar = load_market_calendar(MARKET_CALENDAR_OVERRIDES_PATH)
    return build_cross_market_snapshot(CROSS_MARKET_STATE_PATH, calendar, china_now(), refresh=refresh)


def refresh_cross_market(payload):
    if not isinstance(payload, dict):
        raise ValueError("跨市场刷新请求格式无效")
    return cross_market_payload(refresh=True)


RISK_METRICS = {
    "buffett_ratio": {"name": "巴菲特指标（日度估算）", "weight": 10, "unit": "%GDP", "direction": 1, "max_age": 4, "frequency": "日频估算", "score_mode": "percentile"},
    "cape": {"name": "席勒CAPE", "weight": 10, "unit": "倍", "direction": 1, "max_age": 45, "frequency": "月频", "score_mode": "percentile"},
    "hy_oas_pct": {"name": "高收益债信用利差", "weight": 25, "unit": "%", "direction": 1, "max_age": 14, "frequency": "日频", "score_mode": "percentile"},
    "curve_10y2y_pct": {"name": "10年-2年美债利差", "weight": 15, "unit": "百分点", "direction": -1, "max_age": 7, "frequency": "日频", "score_mode": "percentile"},
    "sp500_200dma_gap_pct": {"name": "标普500相对200日均线偏离", "weight": 25, "unit": "%", "direction": -1, "max_age": 4, "frequency": "日频", "score_mode": "percentile"},
    "fear_greed": {"name": "CNN恐惧与贪婪指数", "weight": 15, "unit": "/100", "direction": 1, "max_age": 4, "frequency": "日频", "score_mode": "fear_greed_band"},
    "nasdaq100_200dma_gap_pct": {"name": "纳斯达克100相对200日均线偏离", "weight": 0, "unit": "%", "direction": -1, "max_age": 4, "frequency": "日频", "score_mode": "percentile"},
    "vix": {"name": "VIX波动率指数", "weight": 0, "unit": "/100", "direction": 1, "max_age": 4, "frequency": "日频", "score_mode": "percentile"},
    "vxn": {"name": "VXN纳斯达克100波动率指数", "weight": 0, "unit": "/100", "direction": 1, "max_age": 4, "frequency": "日频", "score_mode": "percentile"},
    "us10y_yield_pct": {"name": "美国10年期国债收益率", "weight": 0, "unit": "%", "direction": 1, "max_age": 4, "frequency": "日频", "score_mode": "percentile"},
    "usdcny_spot": {"name": "美元兑人民币即期汇率", "weight": 0, "unit": "CNY/USD", "direction": 1, "max_age": 14, "frequency": "日频", "score_mode": "percentile"},
}

MACRO_COCKPIT_GROUPS = (
    {"key": "trend", "title": "基础趋势", "description": "标普500与纳指100相对200日均线位置", "metrics": ("sp500_200dma_gap_pct", "nasdaq100_200dma_gap_pct")},
    {"key": "volatility_credit", "title": "波动与信用", "description": "VIX、VXN 与高收益债信用利差", "metrics": ("vix", "vxn", "hy_oas_pct")},
    {"key": "rates_fx", "title": "利率与汇率", "description": "期限利差、10Y美债与人民币汇率", "metrics": ("curve_10y2y_pct", "us10y_yield_pct", "usdcny_spot")},
    {"key": "valuation_sentiment", "title": "估值与情绪", "description": "CAPE（月频）、巴菲特指标与恐惧贪婪", "metrics": ("cape", "buffett_ratio", "fear_greed")},
)


def build_macro_cockpit(metrics):
    by_key = {item.get("key"): item for item in metrics}
    groups = []
    for group in MACRO_COCKPIT_GROUPS:
        items = []
        for key in group["metrics"]:
            spec = RISK_METRICS[key]
            source_item = by_key.get(key)
            if source_item:
                items.append({
                    "key": key,
                    "name": source_item.get("name", spec["name"]),
                    "value": source_item.get("value"),
                    "unit": source_item.get("unit", spec["unit"]),
                    "date": source_item.get("date"),
                    "ageDays": source_item.get("ageDays"),
                    "frequency": source_item.get("frequency", spec.get("frequency", "未标注")),
                    "maxAgeDays": source_item.get("maxAgeDays", spec["max_age"]),
                    "status": source_item.get("status", "未导入"),
                    "source": source_item.get("source", "—"),
                })
            else:
                items.append({
                    "key": key, "name": spec["name"], "value": None, "unit": spec["unit"],
                    "date": None, "ageDays": None, "frequency": spec.get("frequency", "未标注"),
                    "maxAgeDays": spec["max_age"], "status": "未导入", "source": "—",
                })
        groups.append({
            "key": group["key"], "title": group["title"], "description": group["description"],
            "items": items,
        })
    available = sum(1 for group in groups for item in group["items"] if item["status"] == "有效")
    total = sum(len(group["items"]) for group in groups)
    return {
        "groups": groups,
        "available": available,
        "total": total,
        "status": "%s/%s 项处于有效期" % (available, total),
    }


def interpolate_score(value, anchors):
    if value <= anchors[0][0]:
        return anchors[0][1]
    if value >= anchors[-1][0]:
        return anchors[-1][1]
    for (left_x, left_y), (right_x, right_y) in zip(anchors, anchors[1:]):
        if left_x <= value <= right_x:
            return left_y + (right_y - left_y) * (value - left_x) / (right_x - left_x)
    raise ValueError("评分锚点无效")


def risk_subscore(observations, spec):
    latest_value = observations[-1]["value"]
    if spec["score_mode"] == "fear_greed_band":
        return interpolate_score(latest_value, [
            (0, 55), (20, 45), (40, 30), (60, 40), (80, 70), (100, 100),
        ]), "CNN情绪区间映射"
    transformed = [item["value"] * spec["direction"] for item in observations]
    current = latest_value * spec["direction"]
    return 100 * sum(value <= current for value in transformed) / len(transformed), "自身历史分位"


def read_macro_risk():
    path = ROOT / "data" / "macro_risk.csv"
    if not path.exists():
        return {
            "error": "尚未导入 macro_risk.csv", "metrics": [], "coverage": 0, "score": None,
            "cockpit": {"groups": [], "available": 0, "total": 0, "status": "未导入"},
        }
    with path.open(encoding="utf-8-sig", newline="") as file:
        reader = csv.DictReader(file)
        required = {"metric", "date", "value", "source"}
        if not required <= set(reader.fieldnames or []):
            raise ValueError("宏观风险数据缺少 metric / date / value / source 字段")
        rows = list(reader)
    grouped = {key: [] for key in RISK_METRICS}
    seen = set()
    for row in rows:
        metric = row["metric"].strip()
        if metric not in RISK_METRICS:
            raise ValueError("未知指标：" + metric)
        day = dt.date.fromisoformat(row["date"])
        if day > dt.datetime.now(dt.timezone.utc).date():
            raise ValueError("宏观风险数据存在未来日期")
        value = float(row["value"])
        if not math.isfinite(value) or not row["source"].strip():
            raise ValueError("宏观风险数值或来源无效")
        if metric == "fear_greed" and not 0 <= value <= 100:
            raise ValueError("恐惧与贪婪指数须在0至100之间")
        if metric == "hy_oas_pct" and value < 0:
            raise ValueError("信用利差不能为负")
        key = (metric, day)
        if key in seen:
            raise ValueError("同一指标存在重复日期：" + metric + " " + day.isoformat())
        seen.add(key)
        grouped[metric].append({"date": day.isoformat(), "day": day, "value": value, "source": row["source"].strip()})

    today = dt.datetime.now(dt.timezone.utc).date()
    result, weighted_score, coverage = [], 0.0, 0
    for key, spec in RISK_METRICS.items():
        observations = sorted(grouped[key], key=lambda item: item["day"])
        if not observations:
            result.append({"key": key, "name": spec["name"], "weight": spec["weight"], "status": "未导入"})
            continue
        latest = observations[-1]
        age = (today - latest["day"]).days
        minimum = 60
        status = "有效" if age <= spec["max_age"] and len(observations) >= minimum else (
            "数据过旧" if age > spec["max_age"] else "历史样本不足"
        )
        raw_score, score_method = risk_subscore(observations, spec)
        score = raw_score if status == "有效" else None
        if score is not None:
            coverage += spec["weight"]
            weighted_score += score * spec["weight"]
        prior_60 = observations[-61] if len(observations) >= 61 else None
        change_60 = (
            (latest["value"] / prior_60["value"] - 1) * 100
            if prior_60 is not None and prior_60["value"] != 0 else None
        )
        if key.endswith("_200dma_gap_pct"):
            change_60 = None
        result.append({
            "key": key, "name": spec["name"], "weight": spec["weight"], "unit": spec["unit"],
            "date": latest["date"], "value": latest["value"], "source": latest["source"],
            "observations": len(observations), "ageDays": age, "riskScore": score, "status": status,
            "frequency": spec.get("frequency", "未标注"), "maxAgeDays": spec["max_age"],
            "scoreMethod": score_method, "change60Pct": change_60,
        })
    score = round(weighted_score / coverage, 1) if coverage >= 80 else None
    band = "较低" if score is not None and score < 40 else "中性观察" if score is not None and score < 60 else (
        "偏高" if score is not None and score < 75 else "高" if score is not None else None
    )
    return {
        "metrics": result, "coverage": coverage, "score": score, "band": band,
        "cockpit": build_macro_cockpit(result),
        "status": "完整度达标" if score is not None and coverage == 100 else "部分评分" if score is None else "部分指标缺失",
    }


# ==============================================================================
# V1.24 UNIFIED PROFESSIONAL FINANCIAL TERMINAL UI
# ==============================================================================
PAGE = r'''<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>指数研究 V1.24 · 跨市场投研终端</title>
<style>
:root {
  --bg-canvas: #0b111a;
  --bg-panel: #131c29;
  --bg-card: #182334;
  --bg-sub: #0f1722;
  --border: #253449;
  --border-hi: #385070;
  --text-main: #f1f5f9;
  --text-sub: #94a3b8;
  --text-muted: #64748b;
  --accent-blue: #38bdf8;
  --accent-indigo: #818cf8;
  --good: #10b981;
  --good-bg: rgba(16, 185, 129, 0.14);
  --warn: #f59e0b;
  --warn-bg: rgba(245, 158, 11, 0.16);
  --risk: #ef4444;
  --risk-bg: rgba(239, 68, 68, 0.16);
  --info-bg: rgba(56, 189, 248, 0.14);
}
* { box-sizing: border-box; }
body {
  margin: 0;
  background: var(--bg-canvas);
  color: var(--text-main);
  font: 13.5px/1.5 -apple-system, BlinkMacSystemFont, "SF Pro Text", "PingFang SC", "Microsoft YaHei", sans-serif;
  font-variant-numeric: tabular-nums;
}
main { max-width: 1420px; margin: 0 auto; padding: 16px 20px 48px; }

/* Header & Command Bar */
.topbar {
  background: linear-gradient(135deg, #101f33 0%, #162b46 60%, #123338 100%);
  border: 1px solid #284160;
  border-radius: 14px;
  padding: 14px 20px;
  display: flex;
  justify-content: space-between;
  align-items: center;
  gap: 16px;
  flex-wrap: wrap;
}
.brand-group { display: flex; align-items: center; gap: 14px; }
.brand-badge {
  background: rgba(56, 189, 248, 0.15);
  border: 1px solid rgba(56, 189, 248, 0.4);
  color: var(--accent-blue);
  font-weight: 800;
  font-size: 11px;
  letter-spacing: .08em;
  padding: 3px 8px;
  border-radius: 6px;
}
.topbar h1 { margin: 0; font-size: 19px; font-weight: 700; letter-spacing: -0.02em; }
.topbar p { margin: 2px 0 0; font-size: 12px; color: var(--text-sub); }
.session-pills { display: flex; gap: 8px; flex-wrap: wrap; align-items: center; }
.pill {
  display: inline-flex; align-items: center; gap: 6px;
  padding: 5px 10px; border-radius: 999px; font-size: 11.5px; font-weight: 600;
  background: rgba(15, 23, 34, 0.75); border: 1px solid var(--border); color: var(--text-sub);
}
.pill .dot { width: 7px; height: 7px; border-radius: 50%; background: var(--text-muted); }
.pill.live .dot { background: var(--good); box-shadow: 0 0 8px var(--good); }
.pill.live { color: #a7f3d0; border-color: rgba(16, 185, 129, 0.35); }
.pill.warn .dot { background: var(--warn); }
.pill.warn { color: #fde68a; border-color: rgba(245, 158, 11, 0.35); }

.cmd-bar {
  display: flex; align-items: center; justify-content: space-between; flex-wrap: wrap; gap: 10px;
  margin: 12px 0; padding: 10px 14px;
  background: var(--bg-panel); border: 1px solid var(--border); border-radius: 12px;
}
.cmd-left, .cmd-right { display: flex; align-items: center; gap: 8px; flex-wrap: wrap; }
button, select, input, textarea { font: inherit; color: var(--text-main); }
.btn {
  padding: 6px 12px; border-radius: 8px; border: 1px solid var(--border-hi);
  background: var(--bg-card); cursor: pointer; font-weight: 600; font-size: 12.5px;
  transition: all .15s;
}
.btn:hover:not(:disabled) { border-color: var(--accent-blue); background: #1e2d42; }
.btn:disabled { opacity: 0.5; cursor: wait; }
.btn-primary {
  background: #0284c7; border-color: #38bdf8; color: #fff;
}
.btn-primary:hover:not(:disabled) { background: #0369a1; }
.btn-sm { padding: 4px 9px; font-size: 11.5px; border-radius: 6px; }
.chk-label { display: inline-flex; align-items: center; gap: 5px; font-size: 12px; color: var(--text-sub); cursor: pointer; }
.status-line { font-size: 11.5px; color: var(--text-sub); }

/* Section Layout */
.sec-title {
  display: flex; align-items: center; justify-content: space-between; flex-wrap: wrap; gap: 8px;
  margin: 18px 0 10px;
}
.sec-title h2 { margin: 0; font-size: 15.5px; font-weight: 700; display: flex; align-items: center; gap: 8px; }
.sec-title span { font-size: 12px; color: var(--text-sub); }

/* Cross-Market Paired Matrix (Core Feature) */
.pair-grid { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 14px; }
.pair-card {
  background: var(--bg-panel); border: 1px solid var(--border); border-radius: 14px;
  padding: 15px; display: flex; flex-direction: column; gap: 12px;
  box-shadow: 0 8px 24px rgba(0,0,0,0.25);
}
.pair-header {
  display: flex; justify-content: space-between; align-items: center; gap: 10px;
  padding-bottom: 10px; border-bottom: 1px solid var(--border);
}
.pair-actions { display: flex; gap: 6px; align-items: center; flex-wrap: wrap; justify-content: flex-end; }
.pair-title { display: flex; align-items: center; gap: 8px; }
.pair-title h3 { margin: 0; font-size: 16px; font-weight: 750; }
.pair-arrow { color: var(--accent-blue); font-weight: 800; }

/* Status Badges */
.badge {
  display: inline-flex; align-items: center; gap: 5px;
  padding: 4px 10px; border-radius: 6px; font-size: 12px; font-weight: 750; white-space: nowrap;
}
.badge-review { background: var(--warn-bg); color: #fbbf24; border: 1px solid rgba(245, 158, 11, 0.45); }
.badge-block { background: var(--risk-bg); color: #f87171; border: 1px solid rgba(239, 68, 68, 0.45); }
.badge-ok { background: var(--good-bg); color: #34d399; border: 1px solid rgba(16, 185, 129, 0.4); }
.badge-obs { background: var(--info-bg); color: #7dd3fc; border: 1px solid rgba(56, 189, 248, 0.35); }
.badge-muted { background: #1e293b; color: #94a3b8; border: 1px solid #334155; }

.pair-body { display: grid; grid-template-columns: 1fr 1.15fr; gap: 10px; }
.leg-box {
  background: var(--bg-sub); border: 1px solid var(--border); border-radius: 10px; padding: 10px 12px;
  display: flex; flex-direction: column; justify-content: space-between; gap: 8px;
}
.leg-top { display: flex; justify-content: space-between; align-items: flex-start; gap: 6px; }
.leg-sym { font-size: 14px; font-weight: 750; color: var(--text-main); }
.leg-sub { font-size: 11px; color: var(--text-sub); }
.leg-price { font-size: 17px; font-weight: 800; text-align: right; }
.leg-date { font-size: 10.5px; color: var(--text-muted); text-align: right; }
.kv-mini { display: grid; grid-template-columns: 1fr 1fr; gap: 6px; font-size: 11.5px; }
.kv-cell { background: rgba(24, 35, 52, 0.65); padding: 5px 7px; border-radius: 6px; }
.kv-cell label { display: block; font-size: 10px; color: var(--text-muted); }
.kv-cell strong { font-weight: 700; font-size: 12px; }
.premium-footnote { margin: 0; font-size: 10.5px; line-height: 1.45; color: var(--text-muted); }
.premium-footnote b { color: #fbbf24; font-weight: 700; }

/* Bridge Strip (Futures + FX) */
.bridge-strip {
  display: flex; justify-content: space-between; align-items: center; flex-wrap: wrap; gap: 8px;
  background: rgba(15, 23, 34, 0.9); border: 1px dashed var(--border-hi);
  border-radius: 8px; padding: 7px 11px; font-size: 11.5px; color: var(--text-sub);
}
.bridge-strip b { color: var(--text-main); }

/* Decision Footer in Pair Card */
.decision-box {
  border-radius: 9px; padding: 9px 12px; font-size: 12px; line-height: 1.45;
  background: var(--bg-card); border-left: 3px solid var(--accent-blue);
}
.decision-box.review { border-left-color: var(--warn); background: rgba(245, 158, 11, 0.08); }
.decision-box.block { border-left-color: var(--risk); background: rgba(239, 68, 68, 0.09); }
.decision-box.ok { border-left-color: var(--good); background: rgba(16, 185, 129, 0.08); }
.decision-reason { font-weight: 650; color: var(--text-main); }
.decision-blocker { font-size: 11px; color: #fbbf24; margin-top: 3px; }

/* Macro & Status Grid */
.macro-grid { display: grid; grid-template-columns: repeat(4, minmax(0, 1fr)); gap: 10px; }
.panel-card {
  background: var(--bg-panel); border: 1px solid var(--border); border-radius: 12px; padding: 12px;
}
.panel-card h4 { margin: 0 0 3px; font-size: 13px; color: var(--text-main); }
.panel-card .desc { margin: 0 0 8px; font-size: 11px; color: var(--text-muted); }
.macro-row {
  display: flex; justify-content: space-between; align-items: center; gap: 6px;
  padding: 5px 0; border-bottom: 1px solid rgba(37, 52, 73, 0.6); font-size: 11.5px;
}
.macro-row:last-child { border-bottom: none; }
.macro-val { font-weight: 700; text-align: right; }
.macro-meta { font-size: 10px; color: var(--text-muted); display: block; }

/* Charts Section */
.charts-grid { display: grid; grid-template-columns: repeat(4, minmax(0, 1fr)); gap: 10px; }
.chart-mini {
  background: var(--bg-panel); border: 1px solid var(--border); border-radius: 12px; padding: 11px;
  cursor: pointer; transition: border-color .15s, transform .15s;
}
.chart-mini:hover, .chart-mini.active { border-color: var(--accent-blue); transform: translateY(-2px); }
.chart-mini svg { width: 100%; height: 64px; display: block; margin: 6px 0; }

/* Detail Panel */
.detail-box {
  margin-top: 12px; background: var(--bg-panel); border: 1px solid var(--border-hi);
  border-radius: 12px; padding: 15px;
}
.detail-box[hidden] { display: none; }
.detail-grid { display: grid; grid-template-columns: 1.3fr 1fr; gap: 16px; margin-top: 10px; }
.stat-cards { display: grid; grid-template-columns: repeat(3, 1fr); gap: 8px; }
.stat-item { background: var(--bg-sub); border: 1px solid var(--border); border-radius: 8px; padding: 8px; }
.stat-item small { display: block; font-size: 10.5px; color: var(--text-muted); }
.stat-item b { font-size: 14px; display: block; margin-top: 2px; }

/* Collapsible Toolboxes */
details.toolbox {
  margin-top: 10px; background: var(--bg-panel); border: 1px solid var(--border);
  border-radius: 12px; padding: 0 14px;
}
details.toolbox summary {
  cursor: pointer; padding: 11px 0; font-weight: 700; font-size: 13px;
  display: flex; justify-content: space-between; align-items: center;
}
.toolbox-body { padding: 4px 0 14px; border-top: 1px solid var(--border); }
.form-grid { display: grid; grid-template-columns: repeat(4, minmax(0, 1fr)); gap: 8px; align-items: end; margin-top: 10px; }
.field { display: flex; flex-direction: column; gap: 4px; font-size: 11px; color: var(--text-sub); }
.field input, .field select, .field textarea {
  background: var(--bg-sub); border: 1px solid var(--border-hi); border-radius: 7px;
  padding: 6px 8px; font-size: 12px; width: 100%;
}
.span-2 { grid-column: span 2; }
.span-all { grid-column: 1 / -1; }
.list-cards { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 8px; margin-top: 8px; }
.item-card { background: var(--bg-sub); border: 1px solid var(--border); border-radius: 8px; padding: 9px 11px; font-size: 11.5px; }
.item-card.blocked { border-color: var(--risk); background: rgba(239, 68, 68, 0.08); }

.c-good { color: var(--good); }
.c-warn { color: var(--warn); }
.c-risk { color: var(--risk); }
.c-blue { color: var(--accent-blue); }

@media (max-width: 1100px) {
  .pair-grid { grid-template-columns: 1fr; }
  .macro-grid, .charts-grid { grid-template-columns: repeat(2, minmax(0, 1fr)); }
}
@media (max-width: 680px) {
  .pair-body, .macro-grid, .charts-grid, .detail-grid, .form-grid, .list-cards { grid-template-columns: 1fr; }
  .span-2 { grid-column: span 1; }
}
</style>
</head>
<body>
<main>
  <!-- Top Command Header -->
  <header class="topbar">
    <div class="brand-group">
      <span class="brand-badge">V1.24 TERMINAL</span>
      <div>
        <h1>指数研究 · 跨市场投研与风控终端</h1>
        <p>双市场主从映射 · 动态溢价分位门控 · 严格人工确认账本（无自动下单）</p>
      </div>
    </div>
    <div class="session-pills" id="sessionPills">
      <span class="pill"><span class="dot"></span>正在检测交易时段…</span>
    </div>
  </header>

  <!-- Primary Action Toolbar -->
  <div class="cmd-bar">
    <div class="cmd-left">
      <button id="btnRefreshAll" class="btn btn-primary">一键刷新盘中与跨市场快照</button>
      <button id="btnScanOfficial" class="btn">立即刷新官方状态</button>
      <button id="btnOnlineSync" class="btn">立即刷新日线与宏观</button>
      <button id="btnSaveSnapshot" class="btn">保存研究快照</button>
      <label class="chk-label"><input type="checkbox" id="chkAuto30s" checked> 自动轮询场内（连续交易时段每30秒；跨市场最多5分钟）</label>
    </div>
    <div class="cmd-right">
      <span id="globalStatus" class="status-line">初始化中…</span>
    </div>
  </div>

  <!-- Core Cross-Market Paired Matrix -->
  <div class="sec-title">
    <h2>核心跨市场联动矩阵 <span>左侧美股原版锚定趋势 · 中部期指与汇率传导 · 右侧场内QDII溢价与申赎门控</span></h2>
    <span id="ammoSummary" class="status-line">读取弹药余额…</span>
  </div>
  <div class="pair-grid" id="pairMatrix"></div>

  <!-- Automatically synchronized QDII status; manual override is exceptional. -->
  <div class="sec-title">
    <h2>QDII 官方申赎状态同步 <span>常规状态自动更新；仅异常公告、来源冲突或读取失败时提示处理</span></h2>
    <span id="fundConfirmSummary" class="status-line"></span>
  </div>
  <div class="pair-grid" id="qdiiStatusGrid"></div>

  <!-- Macro Risk Cockpit -->
  <div class="sec-title">
    <h2>宏观与风险交叉验证驾驶舱 <span>按日频/月频独立校验时效，仅作环境过滤，不单独触发买卖</span></h2>
    <span id="macroSummary" class="status-line"></span>
  </div>
  <div class="macro-grid" id="macroCockpitGrid"></div>

  <!-- Historical Charts & 200DMA -->
  <div class="sec-title">
    <h2>四标的已完成日线与 200 日均线状态 <span>点击任意卡片查看详细均线偏离与完整证据链</span></h2>
    <div class="cmd-left" id="rangeSelector">
      <button class="btn btn-sm" data-range="3m">近3月</button>
      <button class="btn btn-sm btn-primary" data-range="1y">近1年</button>
      <button class="btn btn-sm" data-range="3y">近3年</button>
    </div>
  </div>
  <div class="charts-grid" id="miniChartsGrid"></div>
  <div id="detailPanel" class="detail-box" hidden></div>

  <!-- Collapsible Research & Operations Toolboxes -->
  <details class="toolbox" id="boxPremarket">
    <summary><span>美股盘前与 AI 基础设施样本观察（手动触发）</span><span id="premarketBadge" class="status-line">未刷新</span></summary>
    <div class="toolbox-body">
      <div class="cmd-left" style="margin-bottom:8px;">
        <button id="btnPremarket" class="btn btn-sm btn-primary">刷新美股盘前观察</button>
        <span id="premarketNote" class="status-line">仅在美东工作日 04:00–09:30 盘前窗口有效</span>
      </div>
      <div id="premarketContent"></div>
    </div>
  </details>

  <details class="toolbox">
    <summary><span>已确认成交登记与双币种弹药账本</span><span id="ledgerBadge" class="status-line"></span></summary>
    <div class="toolbox-body">
      <div class="form-grid">
        <label class="field">动作<select id="txAction"><option value="buy">买入</option><option value="sell">卖出</option><option value="cash_in">资金转入</option><option value="cash_out">资金转出</option></select></label>
        <label class="field">市场<select id="txMarket"><option value="cn">场内基金人民币</option><option value="us">美股美元</option></select></label>
        <label class="field">标的<select id="txSymbol"><option value="513500">513500</option><option value="159513">159513</option><option value="VOO">VOO</option><option value="QQQ">QQQ</option></select></label>
        <label class="field">成交净额<input id="txAmount" type="number" step="0.01" placeholder="含费实际金额"></label>
        <label class="field">成交份额<input id="txQuantity" type="number" step="0.0001" placeholder="实际份额"></label>
        <label class="field">成交均价<input id="txPrice" type="number" step="0.0001" placeholder="可选"></label>
        <label class="field">费用<input id="txFee" type="number" step="0.01" placeholder="可选"></label>
        <label class="field">成交时间<input id="txExecutedAt" placeholder="如 2026-11-16 14:30"></label>
        <label class="field span-2">备注<input id="txNote" placeholder="券商成交编号或说明"></label>
        <button id="btnSaveTrade" class="btn btn-primary">写入确认账本</button>
      </div>
      <div id="ledgerMsg" class="status-line" style="margin-top:6px;"></div>
      <div id="ledgerHistory" class="list-cards"></div>
    </div>
  </details>

  <details class="toolbox">
    <summary><span>公告与人工事件阻断台账</span><span id="eventBadge" class="status-line"></span></summary>
    <div class="toolbox-body">
      <div class="form-grid">
        <label class="field">标的<select id="evSymbol"><option value="GLOBAL">全市场</option><option value="513500">513500</option><option value="159513">159513</option><option value="VOO">VOO</option><option value="QQQ">QQQ</option></select></label>
        <label class="field">分类<select id="evCat"><option value="申赎">申赎</option><option value="公告">公告</option><option value="停复牌">停复牌</option><option value="流动性">流动性</option><option value="宏观">宏观</option></select></label>
        <label class="field">级别<select id="evSev"><option value="阻断">阻断</option><option value="关注">关注</option><option value="信息">信息</option></select></label>
        <label class="field">发布时间<input id="evTime" placeholder="YYYY-MM-DD HH:MM"></label>
        <label class="field span-2">标题<input id="evTitle" placeholder="公告或事件标题"></label>
        <label class="field span-2">来源<input id="evSource" placeholder="交易所/基金公司链接"></label>
        <label class="field span-all">摘要<input id="evSummary" placeholder="说明对申赎、溢价或交易的影响"></label>
        <label class="chk-label"><input id="evBlock" type="checkbox" checked> 强制交易阻断</label>
        <button id="btnSaveEvent" class="btn btn-primary">保存事件</button>
      </div>
      <div id="eventList" class="list-cards"></div>
    </div>
  </details>

  <details class="toolbox">
    <summary><span>离线策略验收实验室（样本内/样本外防未来函数回测）</span><span id="btBadge" class="status-line"></span></summary>
    <div class="toolbox-body">
      <div class="form-grid">
        <label class="field">标的<select id="btSymbol"><option value="VOO">VOO</option><option value="QQQ">QQQ</option><option value="513500">513500</option><option value="159513">159513</option></select></label>
        <label class="field">规则类型<select id="btProfile"><option value="trend">趋势基线（均线多头）</option><option value="pullback_trend">趋势内回撤进入</option><option value="dip200">200日牛市急跌与深偏离</option></select></label>
        <label class="field">回报序列<select id="btReturnSeries"><option value="raw">同口径原始收盘价</option><option value="total_return">复权总回报敏感性</option></select></label>
        <label class="field">样本外天数<input id="btHoldout" type="number" value="252"></label>
        <label class="field">快/慢/长线<div style="display:flex;gap:4px;"><input id="btFast" type="number" value="20"><input id="btSlow" type="number" value="60"><input id="btLong" type="number" value="200"></div></label>
        <label class="field">回撤阈值 %<input id="btDrawdown" type="number" step="0.5" value="5"></label>
        <label class="field">费/滑点/额外摩擦 bps<div style="display:flex;gap:4px;"><input id="btFee" type="number" value="5"><input id="btSlip" type="number" value="5"><input id="btExtra" type="number" value="0"></div></label>
        <button id="btnRunBt" class="btn btn-primary">运行离线验收</button>
      </div>
      <div id="btStatus" class="status-line" style="margin-top:6px;"></div>
      <div id="btList" class="list-cards"></div>
    </div>
  </details>
</main>

<script>
const $ = id => document.getElementById(id);
const el = (tag, text, cls) => {
  const n = document.createElement(tag);
  if (text !== undefined && text !== null) n.textContent = String(text);
  if (cls) n.className = cls;
  return n;
};

let state = {
  assets: [],
  macro: null,
  realtime: null,
  crossMarket: null,
  fundStatus: { statuses: {}, alerts: [] },
  premiumStats: {},
  sessions: null,
  portfolio: { cash: { us: 0, cn: 0 }, holdings: {}, transactions: [] },
  events: [],
  backtests: [],
  range: '1y',
  selectedSymbol: null,
  timer: null,
  maintenanceTimer: null,
  refreshBusy: false,
  dailySyncBusy: false,
  fundStatusSyncBusy: false,
  autoMaintenanceBusy: false,
  onlineRefresh: null,
  lastCrossMarketRefreshAt: 0,
};

const CROSS_MARKET_AUTO_REFRESH_MS = 5 * 60 * 1000;
const COMPLETED_DAILY_REFRESH_MS = 6 * 60 * 60 * 1000;
const COMPLETED_DAILY_RETRY_MS = 15 * 60 * 1000;
const FUND_STATUS_REFRESH_MS = 60 * 60 * 1000;
const FUND_STATUS_RETRY_MS = 15 * 60 * 1000;
const MAINTENANCE_CHECK_MS = 15 * 60 * 1000;

const fmtPrice = (v, s) => Number.isFinite(v) ? ((s === 'VOO' || s === 'QQQ') ? `$${v.toFixed(2)}` : `¥${v.toFixed(3)}`) : '—';
const fmtPct = v => Number.isFinite(v) ? `${v >= 0 ? '+' : ''}${v.toFixed(2)}%` : '—';
const fmtMoney = (v, m) => Number.isFinite(v) ? (m === 'us' ? `$${v.toLocaleString('en-US',{minimumFractionDigits:2,maximumFractionDigits:2})}` : `¥${v.toLocaleString('zh-CN',{minimumFractionDigits:2,maximumFractionDigits:2})}`) : '—';
const fmtCnTime = iso => iso ? new Date(iso).toLocaleString('zh-CN', { timeZone: 'Asia/Shanghai', hour12: false }) : '—';

const getAsset = s => state.assets.find(x => x.symbol === s);
const getQuote = s => state.realtime?.quotes?.find(x => x.symbol === s);
const getFundSt = s => state.fundStatus?.statuses?.[s] || {};
const getPremSt = s => state.premiumStats?.[s] || {};

/* 交易建议与风控状态分离：前者仅四档，后者可以阻断任何建议。 */
function evaluateDecision(symbol) {
  const blocks = state.events.filter(e => e && e.active && e.blockTrading && (e.symbol === symbol || e.symbol === 'GLOBAL'));
  if (blocks.length) {
    return {
      action: '观察', badge: 'badge-obs', box: 'block',
      status: '交易阻断', statusBadge: 'badge-block',
      reason: `人工事件阻断：${blocks[0].title}`,
      blocker: `来源：${blocks[0].source}`
    };
  }
  const a = getAsset(symbol);
  const trend = a?.trend200;

  if (symbol === 'VOO' || symbol === 'QQQ') {
    const usCash = state.portfolio.cash?.us || 0;
    if (trend?.attention) {
      return { action: '高度关注', badge: 'badge-review', box: 'review', reason: `200日均线灰区（偏离 ${fmtPct(trend.gapPct)}），提高检查频率`, blocker: `美元弹药 ${fmtMoney(usCash, 'us')} · 美股实时盘口未接入` };
    }
    return { action: '观察', badge: 'badge-obs', box: '', reason: usCash <= 0 ? '美元弹药为 $0.00，当前无可执行买入份额' : '等待美股盘口与均线信号共振', blocker: '仅作跨市场原版锚点参考' };
  }

  // Domestic QDII ETFs: 513500 / 159513
  const q = getQuote(symbol);
  const fst = getFundSt(symbol);
  const gate = q?.premiumGate || {};
  const blockers = [];

  const statusReady = ['confirmed', 'auto_clear', 'auto_restricted'].includes(fst.reviewState);
  const automatedRisk = fst.reviewState === 'auto_alert';
  if (automatedRisk) blockers.push('官方最新公告提示溢价、停复牌或申赎风险');
  else if (!statusReady) blockers.push('官方申赎公告自动同步未完成');
  if (!q || q.error) blockers.push('场内盘中快照未获取');
  else if (!q.live) blockers.push('非连续交易时段近3分钟快照');
  if (!Number.isFinite(q?.premiumPct)) blockers.push('IOPV算术校验未通过');
  else if (!q?.iopvTradeReady) blockers.push('IOPV未获独立更新时间验证，仅供风险观察');
  if (gate.blockers && gate.blockers.length) blockers.push(...gate.blockers);

  // Check extreme premium warning even when unconfirmed
  const prem = q?.premiumPct;
  const premNote = Number.isFinite(prem) ? `当前场内溢价 ${fmtPct(prem)}` : '溢价待核验';

  if (blockers.length > 0) {
    const isHighPrem = Number.isFinite(prem) && prem > 5.0;
    const needsReview = fst.reviewState === 'detected';
    return {
      action: '观察', badge: 'badge-obs',
      status: automatedRisk ? '自动风险提示' : (needsReview ? '待复核 · 公告线索' : (isHighPrem ? '高溢价阻断' : '交易条件未满足')),
      statusBadge: (automatedRisk || needsReview || isHighPrem) ? 'badge-block' : 'badge-review',
      box: (automatedRisk || needsReview || isHighPrem) ? 'block' : 'review',
      reason: `${premNote}；关键风控门控未通过，禁止生成下单限价与份额。`,
      blocker: `阻断项：${[...new Set(blockers)].slice(0, 3).join('；')}`
    };
  }

  if (trend?.attention) {
    return { action: '高度关注', badge: 'badge-review', box: 'review', reason: `处于200日均线灰区（${fmtPct(trend.gapPct)}），${premNote}`, blocker: '灰区不触发机械交易' };
  }
  return { action: '观察', badge: 'badge-obs', box: '', reason: `${premNote}，未触发高确信度买卖阈值。`, blocker: '' };
}

function renderSessions() {
  const root = $('sessionPills');
  root.replaceChildren();
  const s = state.sessions;
  if (!s) return;
  const cnLive = s.cnContinuous;
  const usPre = s.usPremarket;
  const p1 = el('span', undefined, `pill ${cnLive ? 'live' : ''}`);
  p1.innerHTML = `<span class="dot"></span>A股场内：${cnLive ? '连续交易中' : '非连续交易时段'}`;
  const p2 = el('span', undefined, `pill ${usPre ? 'warn' : ''}`);
  p2.innerHTML = `<span class="dot"></span>美股时段：${usPre ? '美股盘前窗口' : '常规盘外/休市'}`;
  const p3 = el('span', `北京时间 ${fmtCnTime(s.beijingTime)}`, 'pill');
  root.append(p1, p2, p3);
}

function renderPairMatrix() {
  const root = $('pairMatrix');
  root.replaceChildren();
  const pairs = [
    { us: 'VOO', cn: '513500', title: '标普500 跨市场映射', futureKey: 'ES' },
    { us: 'QQQ', cn: '159513', title: '纳斯达克100 跨市场映射', futureKey: 'NQ' },
  ];
  const cmPairs = state.crossMarket?.pairs || [];

  pairs.forEach(p => {
    const usA = getAsset(p.us);
    const cnA = getAsset(p.cn);
    const cnQ = getQuote(p.cn);
    const fst = getFundSt(p.cn);
    const pst = getPremSt(p.cn);
    const dec = evaluateDecision(p.cn);
    const cm = cmPairs.find(x => x.anchor === p.us || x.domestic === p.cn) || {};

    const card = el('article', undefined, 'pair-card');

    // Header
    const head = el('div', undefined, 'pair-header');
    const title = el('div', undefined, 'pair-title');
    title.innerHTML = `<h3>${p.title}</h3><span class="badge badge-muted">${p.us}</span><span class="pair-arrow">➔</span><span class="badge badge-muted">${p.cn}</span>`;
    const actionBadge = el('span', dec.action, `badge ${dec.badge}`);
    const actionGroup = el('div', undefined, 'pair-actions');
    // 风控状态在视觉上优先显示，但建议动作始终保持在四档体系内。
    if (dec.status) actionGroup.append(el('span', dec.status, `badge ${dec.statusBadge || 'badge-review'}`));
    actionGroup.append(actionBadge);
    head.append(title, actionGroup);
    card.append(head);

    // Body: Left US Anchor, Right CN Execution
    const body = el('div', undefined, 'pair-body');

    // Left Box (US)
    const usLast = usA?.points?.at(-1);
    const usPrev = usA?.points?.at(-2);
    const usChg = (usLast && usPrev) ? (usLast.close / usPrev.close - 1) * 100 : null;
    const usTrend = usA?.trend200 || {};
    const leftBox = el('div', undefined, 'leg-box');
    leftBox.innerHTML = `
      <div class="leg-top">
        <div><div class="leg-sym">${p.us} · 美股原版锚</div><div class="leg-sub">已完成日线 · 美元计价</div></div>
        <div><div class="leg-price">${fmtPrice(usLast?.close, p.us)}</div><div class="leg-date">${usLast?.date || '—'} (${fmtPct(usChg)})</div></div>
      </div>
      <div class="kv-mini">
        <div class="kv-cell"><label>200日均线状态</label><strong class="${usTrend.stateKey==='uptrend'?'c-good':usTrend.stateKey==='downtrend'?'c-risk':'c-warn'}">${usTrend.state || '—'}</strong></div>
        <div class="kv-cell"><label>距200日线偏离</label><strong>${fmtPct(usTrend.gapPct)}</strong></div>
        <div class="kv-cell"><label>20日斜率</label><strong>${fmtPct(usTrend.slope20Pct)}</strong></div>
        <div class="kv-cell"><label>美元可用弹药</label><strong>${fmtMoney(state.portfolio.cash?.us || 0, 'us')}</strong></div>
      </div>
    `;

    // Right Box (CN QDII)
    const cnLast = cnA?.points?.at(-1);
    const dispPrice = cnQ?.price ?? cnLast?.close;
    const dispTime = cnQ?.quoteTime ? fmtCnTime(cnQ.quoteTime).slice(5) : (cnLast?.date || '—');
    const prem = cnQ?.premiumPct;
    const premCls = !Number.isFinite(prem) ? 'c-warn' : prem > 5 ? 'c-risk' : prem > 1.5 ? 'c-warn' : 'c-good';
    const statusReady = ['confirmed', 'auto_clear', 'auto_restricted'].includes(fst.reviewState);
    const isAutoRestricted = fst.reviewState === 'auto_restricted';
    const isAutoAlert = fst.reviewState === 'auto_alert';
    const isLegacyReview = fst.reviewState === 'detected';
    const statusAlert = isAutoAlert || isLegacyReview;
    let subText = fst.state || '自动同步中';
    if (fst.reviewState === 'confirmed') subText = `${fst.subscription || '—'} / ${fst.redemption || '—'}`;
    else if (fst.reviewState === 'auto_clear') subText = '自动巡检：未发现暂停';
    else if (isAutoRestricted) subText = fst.state || '自动确认：仅允许赎回';
    else if (isAutoAlert) subText = fst.state || '自动风险提示';
    else if (isLegacyReview) subText = '公告线索待处理';
    const subCls = statusAlert ? 'c-risk' : isAutoRestricted ? 'c-warn' : statusReady ? 'c-good' : 'c-warn';
    const sameBasisReady = pst.state === '可用';
    const p60Text = sameBasisReady ? `P20 ${fmtPct(pst.p20)} / P95 ${fmtPct(pst.p95)}` : `可信IOPV源待接入 ${pst.count || 0}/60`;
    const navRef = pst.historicalNavFallback || {};
    const navRefText = navRef.state === '辅助可用'
      ? `P20 ${fmtPct(navRef.p20)} / P95 ${fmtPct(navRef.p95)}`
      : (navRef.state === '样本不足' ? `样本 ${navRef.count || 0}/60` : '自动源未接入');
    const navRefReason = navRef.warning || navRef.reason || '历史日终NAV辅助参考待自动源接入';

    const rightBox = el('div', undefined, 'leg-box');
    rightBox.innerHTML = `
      <div class="leg-top">
        <div><div class="leg-sym">${p.cn} · 场内执行工具</div><div class="leg-sub">持仓 ${(state.portfolio.holdings?.[p.cn] || 0).toLocaleString()} 份</div></div>
        <div><div class="leg-price">${fmtPrice(dispPrice, p.cn)}</div><div class="leg-date">${dispTime}</div></div>
      </div>
      <div class="kv-mini">
        <div class="kv-cell"><label>实时估算溢价率</label><strong class="${premCls}">${Number.isFinite(prem) ? fmtPct(prem) : (cnQ ? '行情未含IOPV' : '场内快照待刷新')}</strong></div>
        <div class="kv-cell"><label>60日同口径IOPV分位</label><strong class="${sameBasisReady ? 'c-good' : 'c-warn'}">${p60Text}</strong></div>
        <div class="kv-cell"><label>官方申购/赎回</label><strong class="${subCls}">${subText}</strong></div>
        <div class="kv-cell"><label>可得净值日 / 弹药</label><strong>${fst.officialNavDate || '自动源未提供'} · ${fmtMoney(state.portfolio.cash?.cn || 0, 'cn')}</strong></div>
      </div>
      <p class="premium-footnote"><b>日终NAV辅助：</b>${navRefText}。${navRefReason}</p>
    `;
    body.append(leftBox, rightBox);
    card.append(body);

    // Bridge Strip
    const futChg = cm.future?.changePct;
    const fxChg = cm.fx?.changePct;
    const bridge = el('div', undefined, 'bridge-strip');
    bridge.innerHTML = `
      <span>跨市场传导：<b>${p.futureKey}期指 ${fmtPct(futChg)}</b> · <b>USD/CNH ${fmtPct(fxChg)}</b></span>
      <span>方向判断：<b>${cm.direction || '待刷新'}</b> · 双源核验：<b>${cnQ?.dataQuality?.status || '待刷新'}</b></span>
    `;
    card.append(bridge);

    // Decision Box
    const dBox = el('div', undefined, `decision-box ${dec.box}`);
    dBox.innerHTML = `<div class="decision-reason">研究结论：${dec.reason}</div>${dec.blocker ? `<div class="decision-blocker">${dec.blocker}</div>` : ''}`;
    card.append(dBox);

    root.append(card);
  });

  $('ammoSummary').textContent = `美股弹药：${fmtMoney(state.portfolio.cash?.us || 0, 'us')} ｜ 场内基金弹药：${fmtMoney(state.portfolio.cash?.cn || 0, 'cn')}`;
}

function renderQdiiStatusGrid() {
  const root = $('qdiiStatusGrid');
  root.replaceChildren();
  let autoReadyCount = 0;
  let alertCount = 0;

  ['513500', '159513'].forEach(sym => {
    const rec = getFundSt(sym);
    const isManual = rec.reviewState === 'confirmed';
    const isAuto = rec.reviewState === 'auto_clear';
    const isRestricted = rec.reviewState === 'auto_restricted';
    const isAutomatedAlert = rec.reviewState === 'auto_alert';
    const isLegacyReview = rec.reviewState === 'detected';
    const isAlert = isAutomatedAlert || isLegacyReview;
    if (isManual || isAuto || isRestricted) autoReadyCount++;
    if (isAlert) alertCount++;
    const badgeText = isManual ? '已人工覆盖'
      : isAuto ? '自动巡检完成'
      : isRestricted ? '自动确认：仅允许赎回'
      : isAutomatedAlert ? '自动风险提示'
      : isLegacyReview ? '公告线索待处理'
      : '自动同步中';
    const badgeCls = isAlert ? 'badge-block' : (isManual || isAuto) ? 'badge-ok' : 'badge-review';
    const card = el('div', undefined, 'panel-card');
    card.innerHTML = `
      <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:6px;">
        <h4>${sym} · ${sym === '513500' ? '博时标普500ETF' : '大成纳斯达克100ETF'}</h4>
        <span class="badge ${badgeCls}">${badgeText}</span>
      </div>
      <div class="desc">${rec.note || '正在自动检查基金公司与交易所公开来源。'}</div>
    `;
    if (rec.announcement) {
      const detail = document.createElement('div');
      detail.className = 'status-line';
      detail.style.marginTop = '8px';
      detail.textContent = `自动依据：${rec.announcement}${rec.publishedAt ? ` · ${rec.publishedAt}` : ''}`;
      card.append(detail);
    }

    const manualSubscription = ['正常', '限大额', '暂停', '待核验'].includes(rec.subscription) ? rec.subscription : '待核验';
    const manualRedemption = ['正常', '限大额', '暂停', '待核验'].includes(rec.redemption) ? rec.redemption : '待核验';
    const form = document.createElement('form');
    form.className = 'form-grid';
    form.style.gridTemplateColumns = 'repeat(3, 1fr)';
    form.innerHTML = `
      <label class="field">申购状态<select name="subscription">
        ${['正常', '限大额', '暂停', '待核验'].map(v => `<option value="${v}" ${manualSubscription===v?'selected':''}>${v}</option>`).join('')}
      </select></label>
      <label class="field">赎回状态<select name="redemption">
        ${['正常', '限大额', '暂停', '待核验'].map(v => `<option value="${v}" ${manualRedemption===v?'selected':''}>${v}</option>`).join('')}
      </select></label>
      <label class="field">官方净值日期<input name="officialNavDate" placeholder="YYYY-MM-DD" value="${rec.officialNavDate || ''}"></label>
      <label class="field">官方来源<input name="sourceName" placeholder="如 博时基金官网" value="${rec.sourceName || ''}"></label>
      <label class="field span-2">公告标题/摘要<input name="announcement" placeholder="如 限制100元以上大额申购" value="${rec.announcement || ''}"></label>
      <input type="hidden" name="symbol" value="${sym}">
      <button type="submit" class="btn btn-sm btn-primary span-all">保存 ${sym} 手工覆盖状态</button>
    `;
    form.onsubmit = async e => {
      e.preventDefault();
      const btn = form.querySelector('button');
      btn.disabled = true;
      try {
        const payload = Object.fromEntries(new FormData(form).entries());
        const res = await postJson('/api/fund-status', payload);
        state.fundStatus = res.fundStatus;
        state.premiumStats = res.premiumStatistics || state.premiumStats;
        renderAll();
      } catch (err) {
        alert('保存失败：' + err.message);
      } finally {
        btn.disabled = false;
      }
    };
    const details = document.createElement('details');
    details.style.marginTop = '10px';
    const summary = document.createElement('summary');
    summary.textContent = '手工覆盖（仅来源冲突或自动源连续不可读时使用）';
    summary.className = 'status-line';
    details.append(summary, form);
    card.append(details);
    root.append(card);
  });

  $('fundConfirmSummary').textContent = `自动状态就绪 ${autoReadyCount}/2 · 自动风险提示 ${alertCount}/2`;
}

function renderMacroCockpit() {
  const root = $('macroCockpitGrid');
  root.replaceChildren();
  const cockpit = state.macro?.cockpit;
  if (!cockpit || !cockpit.groups?.length) {
    $('macroSummary').textContent = '宏观数据未载入';
    return;
  }
  $('macroSummary').textContent = `${cockpit.status} ｜ 综合风险评分：${state.macro.score !== null ? state.macro.score + '/100 (' + state.macro.band + ')' : '部分覆盖'}`;

  cockpit.groups.forEach(g => {
    const card = el('div', undefined, 'panel-card');
    card.innerHTML = `<h4>${g.title}</h4><div class="desc">${g.description}</div>`;
    g.items.forEach(item => {
      const cls = item.status === '有效' ? 'c-good' : item.status === '未导入' ? 'c-risk' : 'c-warn';
      const valStr = Number.isFinite(item.value) ? `${item.value} ${item.unit}` : '—';
      const row = el('div', undefined, 'macro-row');
      row.innerHTML = `
        <div><span>${item.name}</span><span class="macro-meta">${item.frequency} · ${item.date || '无日期'}</span></div>
        <div class="macro-val ${cls}">${valStr}<span class="macro-meta">${item.status}</span></div>
      `;
      card.append(row);
    });
    root.append(card);
  });
}

function drawSparkline(points, color) {
  if (!points || points.length < 2) return '<svg></svg>';
  const w = 300, h = 64, pad = 4;
  const vals = points.map(p => p.close);
  const lo = Math.min(...vals), hi = Math.max(...vals);
  const span = (hi - lo) || 1;
  const pts = vals.map((v, i) => {
    const x = pad + (i / (vals.length - 1)) * (w - pad * 2);
    const y = pad + ((hi - v) / span) * (h - pad * 2);
    return `${x.toFixed(1)},${y.toFixed(1)}`;
  }).join(' ');
  return `<svg viewBox="0 0 ${w} ${h}" preserveAspectRatio="none"><polyline fill="none" stroke="${color}" stroke-width="2" points="${pts}"/></svg>`;
}

function filterRange(points, range) {
  if (!points?.length) return [];
  const lastDate = points.at(-1).date;
  const d = new Date(lastDate + 'T00:00:00Z');
  if (range === '3m') d.setUTCMonth(d.getUTCMonth() - 3);
  else if (range === '1y') d.setUTCFullYear(d.getUTCFullYear() - 1);
  else if (range === '3y') d.setUTCFullYear(d.getUTCFullYear() - 3);
  const cut = d.toISOString().slice(0, 10);
  return points.filter(p => p.date >= cut);
}

function renderMiniCharts() {
  const root = $('miniChartsGrid');
  root.replaceChildren();
  ['VOO', 'QQQ', '513500', '159513'].forEach(sym => {
    const a = getAsset(sym);
    const card = el('div', undefined, `chart-mini ${state.selectedSymbol === sym ? 'active' : ''}`);
    if (!a || a.error) {
      card.innerHTML = `<b>${sym}</b><p class="c-warn">自动同步待补齐：${a?.error || '暂无本地数据'}</p>`;
      root.append(card);
      return;
    }
    const rows = filterRange(a.points, state.range);
    const first = rows[0]?.close, last = rows.at(-1)?.close;
    const ret = (first && last) ? (last / first - 1) * 100 : 0;
    const t200 = a.trend200 || {};
    const color = (sym === 'VOO' || sym === 'QQQ') ? '#38bdf8' : '#10b981';

    card.innerHTML = `
      <div style="display:flex;justify-content:space-between;align-items:baseline;">
        <b style="font-size:14px;">${sym}</b>
        <span class="${ret >= 0 ? 'c-good' : 'c-risk'}" style="font-weight:750;">${fmtPct(ret)}</span>
      </div>
      <div style="font-size:11px;color:var(--text-muted);">${a.name.split('·')[0]}</div>
      ${drawSparkline(rows, color)}
      <div style="display:flex;justify-content:space-between;font-size:11px;color:var(--text-sub);">
        <span>200日线：<b>${t200.state || '—'}</b></span>
        <span>偏离 ${fmtPct(t200.gapPct)}</span>
      </div>
    `;
    card.onclick = () => {
      state.selectedSymbol = state.selectedSymbol === sym ? null : sym;
      renderMiniCharts();
      renderDetailPanel();
    };
    root.append(card);
  });
}

function renderDetailPanel() {
  const box = $('detailPanel');
  if (!state.selectedSymbol) { box.hidden = true; return; }
  const a = getAsset(state.selectedSymbol);
  if (!a || a.error) { box.hidden = true; return; }
  box.hidden = false;
  const t = a.trend200 || {};
  const dec = evaluateDecision(a.symbol);
  box.innerHTML = `
    <div style="display:flex;justify-content:space-between;align-items:center;">
      <h3 style="margin:0;">${a.symbol} · 深度趋势与规则证据链</h3>
      <button class="btn btn-sm" onclick="state.selectedSymbol=null;renderMiniCharts();renderDetailPanel();">关闭详情</button>
    </div>
    <p style="margin:4px 0 10px;font-size:12px;color:var(--text-sub);">${t.message || ''}（数据区间：${a.start} 至 ${a.end}，共 ${a.recordCount} 条）</p>
    <div class="stat-cards">
      <div class="stat-item"><small>最新收盘价</small><b>${fmtPrice(a.points.at(-1)?.close, a.symbol)}</b></div>
      <div class="stat-item"><small>200日均线值</small><b>${fmtPrice(t.ma200, a.symbol)}</b></div>
      <div class="stat-item"><small>相对200日线偏离</small><b>${fmtPct(t.gapPct)}</b></div>
      <div class="stat-item"><small>20日斜率变化</small><b>${fmtPct(t.slope20Pct)}</b></div>
      <div class="stat-item"><small>当前研究判定</small><b>${dec.action}</b></div>
      <div class="stat-item"><small>阻断条件</small><b>${dec.blocker || '无'}</b></div>
    </div>
  `;
}

function renderLedgerAndEvents() {
  // Ledger
  const txs = (state.portfolio.transactions || []).slice(-6).reverse();
  $('ledgerBadge').textContent = `美元 ${fmtMoney(state.portfolio.cash?.us || 0, 'us')} · 人民币 ${fmtMoney(state.portfolio.cash?.cn || 0, 'cn')}`;
  const lRoot = $('ledgerHistory');
  lRoot.replaceChildren();
  txs.forEach(t => {
    const c = el('div', `${t.action.toUpperCase()} ${t.symbol || t.market} · 净额 ${fmtMoney(t.amount, t.market)} ${t.quantity ? '· ' + t.quantity + '份' : ''} (${t.executedAt || fmtCnTime(t.at)})`, 'item-card');
    lRoot.append(c);
  });

  // Events
  const activeBlocks = state.events.filter(e => e.active && e.blockTrading);
  $('eventBadge').textContent = `${state.events.length} 条记录 · ${activeBlocks.length} 项阻断中`;
  const eRoot = $('eventList');
  eRoot.replaceChildren();
  state.events.slice(-6).reverse().forEach(ev => {
    const c = el('div', undefined, `item-card ${ev.active && ev.blockTrading ? 'blocked' : ''}`);
    c.innerHTML = `<b>[${ev.symbol}] ${ev.title}</b> (${ev.category} · ${ev.active ? '启用中' : '已停用'})<br><span style="color:var(--text-sub)">${ev.summary}</span>`;
    const btn = el('button', ev.active ? '停用阻断' : '重新启用', 'btn btn-sm');
    btn.style.marginTop = '6px';
    btn.onclick = async () => {
      const res = await postJson('/api/events/status', { id: ev.id, active: !ev.active });
      state.events = res.events || [];
      renderAll();
    };
    c.append(document.createElement('br'), btn);
    eRoot.append(c);
  });

  // Backtests
  $('btBadge').textContent = `${state.backtests.length} 次本地验收记录`;
  const bRoot = $('btList');
  bRoot.replaceChildren();
  state.backtests.slice(-4).reverse().forEach(run => {
    const h = run.holdout || {}, acc = run.acceptance || {};
    const c = el('div', undefined, 'item-card');
    c.innerHTML = `
      <b>${run.symbol} · ${run.parameters?.profile}</b> · <span class="${acc.passed ? 'c-good' : 'c-risk'}">${acc.status || '—'}</span><br>
      样本外收益：<b>${h.strategyReturnPct}%</b> (持有基准 ${h.buyHoldReturnPct}%) · 最大回撤：<b>${h.maxDrawdownPct}%</b> · 夏普：${h.sharpe ?? '—'}<br>
      ${run.reportPath ? `<a href="${run.reportPath}" target="_blank" style="color:var(--accent-blue);text-decoration:none;font-weight:700;">打开完整 HTML 绩效验收报告 ↗</a>` : ''}
    `;
    bRoot.append(c);
  });
}

function renderAll() {
  renderSessions();
  renderPairMatrix();
  renderQdiiStatusGrid();
  renderMacroCockpit();
  renderMiniCharts();
  renderDetailPanel();
  renderLedgerAndEvents();
}

async function postJson(url, payload) {
  const r = await fetch(url, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(payload) });
  const data = await r.json();
  if (!r.ok) throw new Error(data.error || '请求失败');
  return data;
}

function applyRealtimeSnapshot(realtime, sessions) {
  state.realtime = realtime;
  state.sessions = sessions;
  if (realtime.fundStatus) state.fundStatus = realtime.fundStatus;
  if (realtime.premiumStatistics) state.premiumStats = realtime.premiumStatistics;
}

function applyCrossMarketSnapshot(snapshot, refreshedNow = false) {
  if (!snapshot) return;
  state.crossMarket = snapshot;
  const observedAt = Date.parse(snapshot.observedAt || '');
  const hasValidCache = snapshot.state !== '尚未手动刷新跨市场参考' && Number.isFinite(observedAt);
  if (refreshedNow || hasValidCache) {
    state.lastCrossMarketRefreshAt = refreshedNow ? Date.now() : observedAt;
  }
}

function crossMarketRefreshDue() {
  return !state.lastCrossMarketRefreshAt
    || Date.now() - state.lastCrossMarketRefreshAt >= CROSS_MARKET_AUTO_REFRESH_MS;
}

function stateAgeMs(timestamp) {
  const parsed = Date.parse(timestamp || '');
  return Number.isFinite(parsed) ? Math.max(0, Date.now() - parsed) : Number.POSITIVE_INFINITY;
}

function completedDailySyncDue() {
  const refresh = state.onlineRefresh || {};
  const missingAsset = state.assets.length < 4 || state.assets.some(item => !item || item.error);
  const hadFailure = Array.isArray(refresh.failures) && refresh.failures.length > 0;
  const interval = (missingAsset || hadFailure) ? COMPLETED_DAILY_RETRY_MS : COMPLETED_DAILY_REFRESH_MS;
  return stateAgeMs(refresh.updatedAt) >= interval;
}

function fundStatusSyncDue() {
  const statuses = state.fundStatus?.statuses || {};
  const incomplete = ['513500', '159513'].some(symbol => !['confirmed', 'auto_clear', 'auto_restricted', 'auto_alert'].includes(statuses[symbol]?.reviewState));
  const interval = incomplete ? FUND_STATUS_RETRY_MS : FUND_STATUS_REFRESH_MS;
  return stateAgeMs(state.fundStatus?.updatedAt) >= interval;
}

async function syncCompletedDaily({ automatic = false } = {}) {
  if (state.dailySyncBusy) return false;
  state.dailySyncBusy = true;
  if (automatic) $('globalStatus').textContent = '正在自动更新已完成日线与宏观数据…';
  try {
    const res = await postJson('/api/data-refresh', { mode: 'completed_daily', trigger: automatic ? 'automatic' : 'manual' });
    const [hist, macro] = await Promise.all([
      fetch('/api/history', { cache: 'no-store' }).then(r => r.json()),
      fetch('/api/macro-risk', { cache: 'no-store' }).then(r => r.json()),
    ]);
    state.assets = hist.assets || state.assets;
    state.macro = macro;
    state.onlineRefresh = hist.onlineRefresh || res;
    renderAll();
    $('globalStatus').textContent = `${res.status || '日线与宏观同步完成'}（${fmtCnTime(res.updatedAt)}）`;
    return true;
  } catch (e) {
    $('globalStatus').textContent = `${automatic ? '自动' : '手动'}日线同步失败，将按计划重试：${e.message}`;
    return false;
  } finally {
    state.dailySyncBusy = false;
  }
}

async function syncFundStatus({ automatic = false } = {}) {
  if (state.fundStatusSyncBusy) return false;
  state.fundStatusSyncBusy = true;
  if (automatic) $('globalStatus').textContent = '正在自动扫描交易所与基金公司公开状态…';
  try {
    const res = await postJson('/api/fund-status/refresh', { trigger: automatic ? 'automatic' : 'manual' });
    state.fundStatus = res.fundStatus || state.fundStatus;
    state.premiumStats = res.premiumStatistics || state.premiumStats;
    renderAll();
    const suffix = (res.newAlerts || []).length ? `，发现 ${(res.newAlerts || []).length} 条异常提醒` : '';
    $('globalStatus').textContent = `官方状态${automatic ? '自动' : '手动'}同步完成${suffix}`;
    return true;
  } catch (e) {
    $('globalStatus').textContent = `${automatic ? '自动' : '手动'}官方状态同步失败，将按计划重试：${e.message}`;
    return false;
  } finally {
    state.fundStatusSyncBusy = false;
  }
}

async function runAutomaticMaintenance() {
  if (state.autoMaintenanceBusy) return;
  const dailyDue = completedDailySyncDue();
  const statusDue = fundStatusSyncDue();
  if (!dailyDue && !statusDue) return;
  state.autoMaintenanceBusy = true;
  try {
    const tasks = [];
    if (dailyDue) tasks.push(syncCompletedDaily({ automatic: true }));
    if (statusDue) tasks.push(syncFundStatus({ automatic: true }));
    await Promise.allSettled(tasks);
  } finally {
    state.autoMaintenanceBusy = false;
  }
}

function startAutomaticMaintenance() {
  if (!state.maintenanceTimer) {
    state.maintenanceTimer = setInterval(runAutomaticMaintenance, MAINTENANCE_CHECK_MS);
  }
  window.setTimeout(runAutomaticMaintenance, 50);
}

async function requestRealtimeAndSessions() {
  const [realtime, sessions] = await Promise.all([
    fetch('/api/realtime', { cache: 'no-store' }).then(r => r.json()),
    fetch('/api/market-sessions', { cache: 'no-store' }).then(r => r.json()),
  ]);
  return { realtime, sessions };
}

async function refreshLiveAndCross() {
  if (state.refreshBusy) {
    $('globalStatus').textContent = '已有刷新任务进行中，请稍候。';
    return;
  }
  const btn = $('btnRefreshAll');
  state.refreshBusy = true;
  btn.disabled = true;
  $('globalStatus').textContent = '正在并发拉取场内双源快照与跨市场期指…';
  try {
    const [market, cm] = await Promise.all([
      requestRealtimeAndSessions(),
      postJson('/api/cross-market/refresh', {}),
    ]);
    applyRealtimeSnapshot(market.realtime, market.sessions);
    applyCrossMarketSnapshot(cm, true);
    $('globalStatus').textContent = `全量快照已更新：${fmtCnTime(market.realtime.requestedAt)}`;
    renderAll();
  } catch (e) {
    $('globalStatus').textContent = '刷新异常：' + e.message;
  } finally {
    state.refreshBusy = false;
    btn.disabled = false;
  }
}

async function refreshAutoSnapshot({ allowClosed = false } = {}) {
  if (state.refreshBusy) return;
  state.refreshBusy = true;
  try {
    const sessions = await fetch('/api/market-sessions', { cache: 'no-store' }).then(r => r.json());
    state.sessions = sessions;
    if (!sessions.cnContinuous && !allowClosed) {
      $('globalStatus').textContent = '自动盘中轮询等待下一连续交易时段；已保留最近一次可得快照。';
      renderAll();
      return;
    }

    const realtime = await fetch('/api/realtime', { cache: 'no-store' }).then(r => r.json());
    applyRealtimeSnapshot(realtime, sessions);
    let status = sessions.cnContinuous
      ? `场内快照已更新：${fmtCnTime(realtime.requestedAt)}`
      : `已读取最近可得场内报价：${fmtCnTime(realtime.requestedAt)}（非连续交易时段，仅作状态参考）`;

    if (sessions.cnContinuous && crossMarketRefreshDue()) {
      try {
        const crossMarket = await postJson('/api/cross-market/refresh', {});
        applyCrossMarketSnapshot(crossMarket, true);
        status += '；跨市场参考已更新。';
      } catch (e) {
        status += '；跨市场参考保留上次缓存（本次更新失败）。';
      }
    } else if (sessions.cnContinuous) {
      status += '；跨市场参考沿用5分钟缓存。';
    } else {
      status += '；跨市场参考沿用缓存。';
    }
    $('globalStatus').textContent = status;
    renderAll();
  } catch (e) {
    $('globalStatus').textContent = '自动场内快照失败：' + e.message;
  } finally {
    state.refreshBusy = false;
  }
}

function startAutomaticMarketPolling() {
  if (state.timer) {
    clearInterval(state.timer);
    state.timer = null;
  }
  if (!$('chkAuto30s').checked) return;
  // 首次读取最近可得报价，消除页面首次打开时的空快照；盘中随后每30秒自动更新。
  refreshAutoSnapshot({ allowClosed: true });
  state.timer = setInterval(() => refreshAutoSnapshot(), 30000);
}

async function bootLoad() {
  $('globalStatus').textContent = '正在载入本地数据库与缓存参考…';
  try {
    const [hist, macro, port, fstat, cm, sess, evs, bts] = await Promise.all([
      fetch('/api/history', { cache: 'no-store' }).then(r => r.json()),
      fetch('/api/macro-risk', { cache: 'no-store' }).then(r => r.json()),
      fetch('/api/portfolio', { cache: 'no-store' }).then(r => r.json()),
      fetch('/api/fund-status', { cache: 'no-store' }).then(r => r.json()),
      fetch('/api/cross-market', { cache: 'no-store' }).then(r => r.json()),
      fetch('/api/market-sessions', { cache: 'no-store' }).then(r => r.json()),
      fetch('/api/events', { cache: 'no-store' }).then(r => r.json()),
      fetch('/api/backtests', { cache: 'no-store' }).then(r => r.json()),
    ]);
    state.assets = hist.assets || [];
    state.onlineRefresh = hist.onlineRefresh || state.onlineRefresh;
    state.macro = macro;
    state.portfolio = port;
    state.fundStatus = fstat.fundStatus || state.fundStatus;
    state.premiumStats = fstat.premiumStatistics || {};
    applyCrossMarketSnapshot(cm);
    state.sessions = sess;
    state.events = evs.events || [];
    state.backtests = bts.runs || [];
    renderAll();
    // 常规数据自动维护；首次读取最近可得场内报价，连续交易时段每30秒更新。
    $('globalStatus').textContent = '本地数据已载入；正在自动检查日线、宏观、官方状态与场内快照。';
    startAutomaticMaintenance();
    startAutomaticMarketPolling();
  } catch (e) {
    $('globalStatus').textContent = '初始化失败：' + e.message;
  }
}

/* Bindings */
$('btnRefreshAll').onclick = refreshLiveAndCross;

$('btnScanOfficial').onclick = async () => {
  const btn = $('btnScanOfficial');
  btn.disabled = true;
  try {
    await syncFundStatus({ automatic: false });
  } finally {
    btn.disabled = false;
  }
};

$('btnOnlineSync').onclick = async () => {
  const btn = $('btnOnlineSync');
  btn.disabled = true;
  try {
    await syncCompletedDaily({ automatic: false });
  } finally {
    btn.disabled = false;
  }
};

$('btnSaveSnapshot').onclick = async () => {
  const decisions = ['VOO', 'QQQ', '513500', '159513'].map(s => {
    const d = evaluateDecision(s);
    return { symbol: s, action: d.action, reviewStatus: d.status || '正常', summary: d.reason, blockers: d.blocker, evidence: '', validUntil: '' };
  });
  try {
    const res = await postJson('/api/research-snapshot', { decisions, note: 'V1.24 终端快照' });
    $('globalStatus').textContent = `研究快照已保存（累计 ${res.snapshotCount} 条）`;
  } catch (e) {
    $('globalStatus').textContent = '快照保存失败：' + e.message;
  }
};

$('chkAuto30s').onchange = e => {
  if (e.target.checked) startAutomaticMarketPolling();
  else {
    if (state.timer) { clearInterval(state.timer); state.timer = null; }
    $('globalStatus').textContent = '自动场内轮询已关闭；可使用顶部按钮随时手动刷新。';
  }
};

document.querySelectorAll('#rangeSelector button').forEach(btn => {
  btn.onclick = () => {
    state.range = btn.dataset.range;
    document.querySelectorAll('#rangeSelector button').forEach(b => b.classList.toggle('btn-primary', b === btn));
    renderMiniCharts();
  };
});

$('btnPremarket').onclick = async () => {
  const btn = $('btnPremarket');
  btn.disabled = true;
  $('premarketBadge').textContent = '读取中…';
  try {
    const data = await fetch('/api/premarket', { cache: 'no-store' }).then(r => r.json());
    $('premarketBadge').textContent = `${data.marketState} · ${data.conclusion?.action || '观察'}`;
    const box = $('premarketContent');
    if (!data.marketWindow) {
      box.innerHTML = `<p class="status-line">${data.conclusion?.detail || ''}</p>`;
    } else {
      const idxHtml = (data.indexQuotes || []).map(q => `<div class="item-card"><b>${q.symbol}</b>：${fmtPrice(q.price, q.symbol)} (${fmtPct(q.changePct)}) · ${q.dataQuality?.status || ''}</div>`).join('');
      const thHtml = (data.themes || []).map(t => `<div class="item-card"><b>${t.title}</b>：${t.status} (${fmtPct(t.averageChangePct)})</div>`).join('');
      box.innerHTML = `<div class="list-cards">${idxHtml}${thHtml}</div>`;
    }
  } catch (e) {
    $('premarketBadge').textContent = '读取失败：' + e.message;
  } finally {
    btn.disabled = false;
  }
};

$('btnSaveTrade').onclick = async () => {
  const action = $('txAction').value, symbol = $('txSymbol').value;
  const isCash = action === 'cash_in' || action === 'cash_out';
  const market = isCash ? $('txMarket').value : (symbol === 'VOO' || symbol === 'QQQ' ? 'us' : 'cn');
  const amount = Number($('txAmount').value), quantity = Number($('txQuantity').value);
  if (!window.confirm('确认已实际成交并写入本机资金账本？')) return;
  try {
    state.portfolio = await postJson('/api/portfolio', {
      action, market, symbol: isCash ? null : symbol, amount,
      quantity: isCash ? null : quantity,
      price: $('txPrice').value ? Number($('txPrice').value) : null,
      fee: $('txFee').value ? Number($('txFee').value) : 0,
      executedAt: $('txExecutedAt').value, note: $('txNote').value
    });
    $('ledgerMsg').textContent = '已更新本机持仓与弹药账本。';
    renderAll();
  } catch (e) {
    $('ledgerMsg').textContent = '写入失败：' + e.message;
  }
};

$('btnSaveEvent').onclick = async () => {
  try {
    const res = await postJson('/api/events', {
      symbol: $('evSymbol').value, category: $('evCat').value, severity: $('evSev').value,
      publishedAt: $('evTime').value, title: $('evTitle').value, source: $('evSource').value,
      summary: $('evSummary').value, active: true, blockTrading: $('evBlock').checked
    });
    state.events = res.events || [];
    renderAll();
  } catch (e) {
    alert('事件保存失败：' + e.message);
  }
};

$('btnRunBt').onclick = async () => {
  const btn = $('btnRunBt');
  btn.disabled = true;
  $('btStatus').textContent = '正在运行样本内与样本外规则验收…';
  try {
    const res = await postJson('/api/backtests/run', {
      symbol: $('btSymbol').value, profile: $('btProfile').value, returnSeries: $('btReturnSeries').value,
      holdoutDays: Number($('btHoldout').value), fastWindow: Number($('btFast').value),
      slowWindow: Number($('btSlow').value), longWindow: Number($('btLong').value),
      drawdownThresholdPct: Number($('btDrawdown').value), feeBps: Number($('btFee').value),
      slippageBps: Number($('btSlip').value), extraFrictionBps: Number($('btExtra').value)
    });
    state.backtests = res.runs || [];
    $('btStatus').textContent = `验收完成：${res.saved?.acceptance?.status || ''}`;
    renderLedgerAndEvents();
  } catch (e) {
    $('btStatus').textContent = '验收失败：' + e.message;
  } finally {
    btn.disabled = false;
  }
};

bootLoad();
</script>
</body>
</html>
'''


class Handler(BaseHTTPRequestHandler):
    def send_json(self, status, data):
        body = json.dumps(data, ensure_ascii=False, allow_nan=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format, *args):
        # Keep console output clean; only log errors or key actions
        if args and len(args) >= 2 and str(args[1]).startswith(("4", "5")):
            super().log_message(format, *args)

    def do_GET(self):
        if self.path == "/":
            body, kind = PAGE.encode("utf-8"), "text/html; charset=utf-8"
        elif self.path.startswith("/reports/"):
            requested = unquote(urlparse(self.path).path.removeprefix("/reports/"))
            candidate = (REPORTS_DIR / requested).resolve()
            reports_root = REPORTS_DIR.resolve()
            if candidate.parent != reports_root or candidate.suffix != ".html" or not candidate.is_file():
                self.send_error(404)
                return
            body, kind = candidate.read_bytes(), "text/html; charset=utf-8"
        elif self.path == "/api/history":
            assets = []
            for symbol in ASSETS:
                try:
                    assets.append(read_asset(symbol))
                except (ValueError, KeyError, OSError, csv.Error) as exc:
                    assets.append({"symbol": symbol, "name": ASSETS[symbol], "error": "数据校验失败：" + str(exc)})
            try:
                refresh_state = read_data_refresh_state()
            except ValueError as exc:
                refresh_state = {"status": "更新状态无法读取", "error": str(exc)}
            body = json.dumps({"assets": assets, "onlineRefresh": refresh_state}, ensure_ascii=False, allow_nan=False).encode("utf-8")
            kind = "application/json; charset=utf-8"
        elif self.path == "/api/data-refresh":
            try:
                data = read_data_refresh_state()
            except ValueError as exc:
                data = {"status": "更新状态无法读取", "error": str(exc)}
            body = json.dumps(data, ensure_ascii=False, allow_nan=False).encode("utf-8")
            kind = "application/json; charset=utf-8"
        elif self.path == "/api/macro-risk":
            try:
                data = read_macro_risk()
            except (ValueError, KeyError, OSError, csv.Error) as exc:
                data = {
                    "error": "宏观风险数据校验失败：" + str(exc), "metrics": [], "coverage": 0,
                    "score": None, "cockpit": {"groups": [], "available": 0, "total": 0, "status": "读取失败"},
                }
            body = json.dumps(data, ensure_ascii=False, allow_nan=False).encode("utf-8")
            kind = "application/json; charset=utf-8"
        elif self.path == "/api/realtime":
            data = read_realtime_quotes()
            body = json.dumps(data, ensure_ascii=False, allow_nan=False).encode("utf-8")
            kind = "application/json; charset=utf-8"
        elif self.path == "/api/fund-status":
            data = fund_status_payload()
            body = json.dumps(data, ensure_ascii=False, allow_nan=False).encode("utf-8")
            kind = "application/json; charset=utf-8"
        elif self.path == "/api/cross-market":
            data = cross_market_payload(refresh=False)
            body = json.dumps(data, ensure_ascii=False, allow_nan=False).encode("utf-8")
            kind = "application/json; charset=utf-8"
        elif self.path == "/api/market-sessions":
            data = market_sessions(china_now(), load_market_calendar(MARKET_CALENDAR_OVERRIDES_PATH))
            body = json.dumps(data, ensure_ascii=False, allow_nan=False).encode("utf-8")
            kind = "application/json; charset=utf-8"
        elif self.path == "/api/premarket":
            try:
                data = read_us_premarket_snapshot()
            except Exception as exc:
                data = {
                    "error": "盘前观察读取失败：" + str(exc),
                    "marketWindow": False,
                    "indexQuotes": [],
                    "themes": [],
                    "conclusion": {"action": "观察", "detail": "盘前数据读取失败，维持观察。", "blockers": "公开行情源不可用。"},
                }
            body = json.dumps(data, ensure_ascii=False, allow_nan=False).encode("utf-8")
            kind = "application/json; charset=utf-8"
        elif self.path == "/api/portfolio":
            try:
                data = load_portfolio_state()
            except ValueError as exc:
                data = {"error": str(exc)}
            body = json.dumps(data, ensure_ascii=False, allow_nan=False).encode("utf-8")
            kind = "application/json; charset=utf-8"
        elif self.path == "/api/policy":
            body = json.dumps(RESEARCH_POLICY, ensure_ascii=False, allow_nan=False).encode("utf-8")
            kind = "application/json; charset=utf-8"
        elif self.path == "/api/research-log":
            try:
                data = read_json_object(RESEARCH_LOG_PATH, {"snapshots": []}, "研究快照日志")
                snapshots = data.get("snapshots", [])
                if not isinstance(snapshots, list):
                    raise ValueError("研究快照日志字段无效")
                data = {"snapshots": snapshots[-20:]}
            except ValueError as exc:
                data = {"error": str(exc), "snapshots": []}
            body = json.dumps(data, ensure_ascii=False, allow_nan=False).encode("utf-8")
            kind = "application/json; charset=utf-8"
        elif self.path == "/api/rotation-lab":
            try:
                data = load_research_lab()
            except ValueError as exc:
                data = {"error": str(exc), "strategies": [], "paperTrades": []}
            body = json.dumps(data, ensure_ascii=False, allow_nan=False).encode("utf-8")
            kind = "application/json; charset=utf-8"
        elif self.path == "/api/evidence-ledger":
            try:
                data = load_evidence_ledger()
            except ValueError as exc:
                data = {"error": str(exc), "entries": []}
            body = json.dumps(data, ensure_ascii=False, allow_nan=False).encode("utf-8")
            kind = "application/json; charset=utf-8"
        elif self.path == "/api/events":
            try:
                data = load_event_log()
            except ValueError as exc:
                data = {"error": str(exc), "events": []}
            body = json.dumps(data, ensure_ascii=False, allow_nan=False).encode("utf-8")
            kind = "application/json; charset=utf-8"
        elif self.path == "/api/backtests":
            try:
                data = load_backtests()
            except ValueError as exc:
                data = {"error": str(exc), "runs": []}
            body = json.dumps(data, ensure_ascii=False, allow_nan=False).encode("utf-8")
            kind = "application/json; charset=utf-8"
        else:
            self.send_error(404)
            return
        self.send_response(200)
        self.send_header("Content-Type", kind)
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        handlers = {
            "/api/portfolio": record_portfolio_transaction,
            "/api/research-snapshot": append_research_snapshot,
            "/api/rotation-hypothesis": add_rotation_hypothesis,
            "/api/rotation-paper-trade": record_rotation_paper_trade,
            "/api/evidence": record_evidence,
            "/api/events": record_market_event,
            "/api/events/status": set_market_event_status,
            "/api/backtests/run": run_trend_backtest,
            "/api/data-refresh": refresh_online_data,
            "/api/fund-status": save_confirmed_fund_status,
            "/api/fund-status/refresh": scan_fund_status,
            "/api/cross-market/refresh": refresh_cross_market,
        }
        handler = handlers.get(self.path)
        if handler is None:
            self.send_error(404)
            return
        try:
            content_length = int(self.headers.get("Content-Length", "0"))
            if not 2 <= content_length <= 10_000:
                raise ValueError("请求长度无效")
            payload = json.loads(self.rfile.read(content_length).decode("utf-8"))
            state = handler(payload)
        except (ValueError, OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            self.send_json(400, {"error": str(exc)})
            return
        self.send_json(200, state)


if __name__ == "__main__":
    print("指数研究 V1.24 投研终端已启动：http://127.0.0.1:8765 （按 Control+C 停止）", flush=True)
    try:
        ThreadingHTTPServer(("127.0.0.1", 8765), Handler).serve_forever()
    except KeyboardInterrupt:
        pass
    except OSError as exc:
        print("启动失败，请先停止旧版程序。详细原因：" + str(exc))
