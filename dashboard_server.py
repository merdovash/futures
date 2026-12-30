"""Локальный сервер дашборда: график, фильтры плана и ручные сделки Walt.

Рынок читается локально. Открытие и закрытие идут через Walt MCP после
подтверждения превью на странице.
"""

from __future__ import annotations

import json
import os
import shutil
import signal
import socket
import ssl
import subprocess
import sys
import threading
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import FrameType
from typing import Callable
from urllib.parse import parse_qs, urlparse

import app_log as log
from check_plan_filters import (
    WATCHLIST,
    AssetAnalysis,
    Candle,
    ChartPoint,
    CheckRow,
    StrategyGroup,
    TrendSnapshot,
    analyze_symbol,
    build_snapshot,
    find_market,
    indicators_settings_payload,
    load_analysis_settings,
    load_indicator_reliability,
    load_mark_candles,
    load_markets,
    price_fetched_at,
    save_indicator_settings,
    save_risk_override,
    summary_payload,
    watch_group_name,
)
from trade_ledger import (
    history_stats,
    keep_trade_stats_fresh,
    ledger_payload,
    refresh_trade_stats,
    request_stats_refresh,
    sync_if_connected,
)
from futures_db import DatabaseError
from futures_store import (
    FeeRecord,
    PositionsState,
    StoredPosition,
    StoredTrade,
    TradeStatsRecord,
    as_datetime,
    as_decimal,
    iso_text,
    json_number,
    load_fee_history,
    load_positions_state,
    load_trade_stats as load_trade_stats_row,
    normalize_iso,
    save_fee_history,
    save_positions_state,
    save_trade_stats as save_trade_stats_row,
)
from migrate_db import migrate
from portal_auth import (
    PortalAuthError,
    auth_me_payload,
    auth_required,
    load_env_file,
    logout_via_portal,
    user_from_cookie,
)
from walt_mcp import (
    WaltMcpError,
    execute_preview,
    finish_oauth,
    live_positions_snapshot,
    load_tokens,
    normalize_auto_close,
    preview_close,
    preview_open,
    start_oauth,
    walt_status,
)


HOST = "0.0.0.0"
PORT = 8765
HTTPS_PORT = 8766
ROOT = Path(__file__).resolve().parent
DASHBOARD_FILE = ROOT / "dashboard.html"
PWA_TLS_DIR = ROOT / "cache" / "pwa-tls"
OPENSSL_CANDIDATES = (
    Path(r"C:\Program Files\Git\usr\bin\openssl.exe"),
    Path(r"C:\Program Files\OpenSSL-Win64\bin\openssl.exe"),
)
PWA_CONTENT_TYPES: dict[str, str] = {
    "/manifest.webmanifest": "application/manifest+json; charset=utf-8",
    "/sw.js": "application/javascript; charset=utf-8",
    "/icon-192.png": "image/png",
    "/icon-512.png": "image/png",
    "/icon-maskable-512.png": "image/png",
    "/favicon.ico": "image/png",
}
POSITION_SIDES = frozenset({"long", "short"})
PUBLIC_GET_PATHS = frozenset(
    {
        "/",
        "/index.html",
        "/api/auth/me",
        "/pwa-ca.crt",
        "/manifest.webmanifest",
        "/sw.js",
        "/icon-192.png",
        "/icon-512.png",
        "/icon-maskable-512.png",
        "/favicon.ico",
    }
)
LOGGED_ROUTES = PUBLIC_GET_PATHS | {
    "/api/asset",
    "/api/auth/logout",
    "/api/indicators",
    "/api/ledger",
    "/api/position",
    "/api/positions",
    "/api/risk",
    "/api/settings",
    "/api/summary",
    "/api/trade-stats",
    "/api/trade/execute",
    "/api/trade/preview",
    "/api/walt/status",
    "/api/watchlist",
    "/oauth/callback",
    "/oauth/start",
}
MSK = timezone(timedelta(hours=3))
POSITIONS_REFRESH_TTL = timedelta(seconds=15)
LIGHTER_PRICE_TTL = timedelta(seconds=60)
_positions_refreshed_at: datetime | None = None
_positions_refresh_lock = threading.Lock()
DEFAULT_FEE_PERCENT = 0.07
DEFAULT_FEE_FROM = "2026-09-29T00:00:00+03:00"
MAX_FEE_PERCENT = 5.0


def chart_point_payload(point: ChartPoint) -> dict[str, object]:
    return {
        "time": point.time_iso,
        "open": point.open_price,
        "high": point.high_price,
        "low": point.low_price,
        "close": point.close_price,
        "sma_fast": point.sma_fast,
        "sma_slow": point.sma_slow,
        "forming": point.forming,
    }


def check_payload(row: CheckRow) -> dict[str, object]:
    return {
        "name": row.name,
        "group": row.group,
        "long_ok": row.long_ok,
        "short_ok": row.short_ok,
        "detail": row.detail,
        "long_for": 1 if row.long_ok else 0,
        "long_against": 0 if row.long_ok else 1,
        "short_for": 1 if row.short_ok else 0,
        "short_against": 0 if row.short_ok else 1,
    }


def exclusive_vote_counts(checks: list[CheckRow]) -> tuple[int, int, int]:
    long_votes = 0
    short_votes = 0
    abstain_votes = 0
    for row in checks:
        if row.long_ok and not row.short_ok:
            long_votes += 1
        elif row.short_ok and not row.long_ok:
            short_votes += 1
        else:
            abstain_votes += 1
    return long_votes, short_votes, abstain_votes


def group_payload(group: StrategyGroup) -> dict[str, object]:
    long_votes, short_votes, abstain_votes = exclusive_vote_counts(group.checks)
    return {
        "name": group.name,
        "long_for": group.long_for,
        "long_against": group.long_against,
        "short_for": group.short_for,
        "short_against": group.short_against,
        "long_votes": long_votes,
        "short_votes": short_votes,
        "abstain_votes": abstain_votes,
        "strategy_count": group.strategy_count,
        "checks": [check_payload(row) for row in group.checks],
    }


def analysis_payload(analysis: AssetAnalysis) -> dict[str, object]:
    long_votes, short_votes, abstain_votes = exclusive_vote_counts(analysis.checks)
    return {
        "symbol": analysis.symbol,
        "checked_at_msk": analysis.checked_at_msk,
        "last_price": analysis.last_price,
        "change_24h_pct": analysis.change_24h_pct,
        "range_24h_pct": analysis.range_24h_pct,
        "high_24h": analysis.high_24h,
        "low_24h": analysis.low_24h,
        "sma_fast": analysis.sma_fast,
        "sma_slow": analysis.sma_slow,
        "last_three_dirs": analysis.last_three_dirs,
        "closed_candle_msk": analysis.closed_candle_msk,
        "long_ready": analysis.long_ready,
        "short_ready": analysis.short_ready,
        "long_for": analysis.long_for,
        "long_against": analysis.long_against,
        "short_for": analysis.short_for,
        "short_against": analysis.short_against,
        "long_votes": long_votes,
        "short_votes": short_votes,
        "abstain_votes": abstain_votes,
        "strategy_count": analysis.strategy_count,
        "leverage": analysis.leverage,
        "take_profit_pct": analysis.take_profit_pct,
        "stop_pct": analysis.stop_pct,
        "risk_source": analysis.risk_source,
        "candles": [chart_point_payload(point) for point in analysis.candles],
        "checks": [check_payload(row) for row in analysis.checks],
        "groups": [group_payload(group) for group in analysis.groups],
        "notes": analysis.notes,
    }


def as_text(value: object) -> str:
    if isinstance(value, str):
        return value
    if isinstance(value, bool) or value is None:
        return ""
    if isinstance(value, (int, float)):
        return str(value)
    return ""


def as_optional_number(value: object) -> float | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str) and value != "":
        try:
            return float(value)
        except ValueError:
            return None
    return None


def nested_close_fields(auto_close: dict[str, object], key: str) -> dict[str, object]:
    raw = auto_close.get(key)
    if not isinstance(raw, dict):
        return {}
    result: dict[str, object] = {}
    for field, value in raw.items():
        if isinstance(field, str):
            result[field] = value
    return result


def as_optional_int(value: object) -> int | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float) and value.is_integer():
        return int(value)
    return None


def stored_position_from_payload(item: object) -> StoredPosition | None:
    if not isinstance(item, dict):
        return None
    symbol_raw = item.get("symbol")
    side_raw = item.get("side")
    if not isinstance(symbol_raw, str) or symbol_raw == "":
        return None
    if not isinstance(side_raw, str) or side_raw not in POSITION_SIDES:
        return None
    contract_id = item.get("contract_id")
    if isinstance(contract_id, bool) or not isinstance(contract_id, int):
        return None
    auto_close = normalize_auto_close(item.get("auto_close"))
    take: dict[str, object] = {}
    stop: dict[str, object] = {}
    take_price = None
    stop_price = None
    if auto_close is not None:
        take_price = as_decimal(auto_close.get("take_profit_price"))
        stop_price = as_decimal(auto_close.get("stop_loss_price"))
        take = nested_close_fields(auto_close, "take_profit")
        stop = nested_close_fields(auto_close, "stop_loss")
    take_trigger = as_decimal(take.get("trigger_price_quote"))
    stop_trigger = as_decimal(stop.get("trigger_price_quote"))
    return StoredPosition(
        symbol=symbol_raw.upper(),
        contract_id=contract_id,
        side=side_raw,
        status=as_text(item.get("status")) or "open",
        leverage=as_decimal(item.get("leverage")),
        value_base=as_decimal(item.get("value_base")),
        margin_quote=as_decimal(item.get("margin_quote")),
        avg_entry_price=as_decimal(item.get("avg_entry_price")),
        liquidation_price=as_decimal(item.get("liquidation_price")),
        funding_paid_quote=as_decimal(item.get("funding_paid_quote")),
        auto_close_take_profit_price=take_price,
        auto_close_stop_loss_price=stop_price,
        auto_close_tp_price_quote=as_decimal(take.get("price_quote")),
        auto_close_tp_trigger_price_quote=take_trigger if take_trigger is not None else take_price,
        auto_close_tp_valid_to=as_datetime(take.get("valid_to")),
        auto_close_tp_order_type=as_text(take.get("order_type")),
        auto_close_sl_price_quote=as_decimal(stop.get("price_quote")),
        auto_close_sl_trigger_price_quote=stop_trigger if stop_trigger is not None else stop_price,
        auto_close_sl_valid_to=as_datetime(stop.get("valid_to")),
        auto_close_sl_order_type=as_text(stop.get("order_type")),
    )


def close_leg_payload(
    price_quote: Decimal | None,
    trigger_price_quote: Decimal | None,
    valid_to: datetime | None,
    order_type: str,
) -> dict[str, object] | None:
    if (
        price_quote is None
        and trigger_price_quote is None
        and valid_to is None
        and order_type == ""
    ):
        return None
    return {
        "price_quote": json_number(price_quote),
        "trigger_price_quote": json_number(trigger_price_quote),
        "valid_to": iso_text(valid_to) or None,
        "order_type": order_type,
    }


def position_payload(position: StoredPosition) -> dict[str, object]:
    take = close_leg_payload(
        position.auto_close_tp_price_quote,
        position.auto_close_tp_trigger_price_quote,
        position.auto_close_tp_valid_to,
        position.auto_close_tp_order_type,
    )
    stop = close_leg_payload(
        position.auto_close_sl_price_quote,
        position.auto_close_sl_trigger_price_quote,
        position.auto_close_sl_valid_to,
        position.auto_close_sl_order_type,
    )
    auto_close: dict[str, object] | None = None
    if (
        position.auto_close_take_profit_price is not None
        or position.auto_close_stop_loss_price is not None
        or take is not None
        or stop is not None
    ):
        auto_close = {
            "take_profit_price": json_number(position.auto_close_take_profit_price),
            "stop_loss_price": json_number(position.auto_close_stop_loss_price),
            "take_profit": take,
            "stop_loss": stop,
        }
    return {
        "symbol": position.symbol,
        "contract_id": position.contract_id,
        "side": position.side,
        "status": position.status,
        "leverage": json_number(position.leverage),
        "value_base": json_number(position.value_base),
        "margin_quote": json_number(position.margin_quote),
        "avg_entry_price": json_number(position.avg_entry_price),
        "liquidation_price": json_number(position.liquidation_price),
        "funding_paid_quote": json_number(position.funding_paid_quote),
        "auto_close": auto_close,
    }


def position_from_payload(item: object) -> dict[str, object] | None:
    stored = stored_position_from_payload(item)
    if stored is None:
        return None
    return position_payload(stored)


def parse_msk_stamp(text: str) -> datetime | None:
    for stamp_format in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M"):
        try:
            naive = datetime.strptime(text, stamp_format)
        except ValueError:
            continue
        return naive.replace(tzinfo=MSK)
    return None


def unix_seconds(value: datetime | None) -> int | None:
    if value is None:
        return None
    return int(value.timestamp())


def load_agent_positions() -> dict[str, object]:
    state = load_positions_state()
    positions: list[dict[str, object]] = []
    for item in state.positions:
        positions.append(position_payload(item))
    return {
        "updated_at": iso_text(state.updated_at),
        "updated_at_unix": unix_seconds(state.updated_at),
        "positions": positions,
    }


def positions_by_symbol(snapshot: dict[str, object]) -> dict[str, dict[str, object]]:
    raw_positions = snapshot.get("positions")
    mapped: dict[str, dict[str, object]] = {}
    if not isinstance(raw_positions, list):
        return mapped
    for item in raw_positions:
        if isinstance(item, dict):
            symbol = item.get("symbol")
            if isinstance(symbol, str) and symbol not in mapped:
                mapped[symbol] = item
    return mapped


def save_agent_positions(payload: object) -> dict[str, object]:
    if not isinstance(payload, dict):
        raise RuntimeError("Нужен объект с полем positions.")
    raw_positions = payload.get("positions")
    if not isinstance(raw_positions, list):
        raise RuntimeError("Поле positions должно быть списком.")
    positions: list[StoredPosition] = []
    payload_positions: list[dict[str, object]] = []
    for item in raw_positions:
        position = stored_position_from_payload(item)
        if position is None:
            raise RuntimeError("В списке есть позиция без symbol, side или contract_id.")
        positions.append(position)
        payload_positions.append(position_payload(position))
    now_utc = datetime.now(tz=timezone.utc)
    snapshot = {
        "updated_at": iso_text(now_utc),
        "updated_at_unix": int(now_utc.timestamp()),
        "positions": payload_positions,
    }
    save_positions_state(
        PositionsState(
            updated_at=now_utc,
            positions=positions,
        )
    )
    return snapshot


def current_fee_percent() -> float:
    settings = load_fee_settings()
    fee = as_optional_number(settings.get("fee_percent"))
    if fee is None:
        return DEFAULT_FEE_PERCENT
    return fee


def position_with_pnl(
    position: dict[str, object],
    last_price: float,
    fee_percent: float,
) -> dict[str, object]:
    enriched = dict(position)
    entry = as_optional_number(position.get("avg_entry_price"))
    size = as_optional_number(position.get("value_base"))
    side = position.get("side")
    enriched["mark_price"] = last_price
    enriched["fee_percent"] = fee_percent
    if entry is None or size is None or not isinstance(side, str) or entry == 0.0:
        enriched["pnl_quote"] = None
        enriched["pnl_margin_pct"] = None
        enriched["growth_pct"] = None
        enriched["break_even_price"] = None
        enriched["open_fee_quote"] = None
        enriched["close_fee_quote"] = None
        enriched["pnl_after_fee"] = None
        return enriched
    if side == "long":
        pnl = (last_price - entry) * size
        growth_pct = (last_price - entry) / entry * 100.0
    else:
        pnl = (entry - last_price) * size
        growth_pct = (entry - last_price) / entry * 100.0
    margin = as_optional_number(position.get("margin_quote"))
    fee_rate = fee_percent / 100.0
    open_fee = size * entry * fee_rate
    close_fee = size * last_price * fee_rate
    enriched["pnl_quote"] = pnl
    enriched["growth_pct"] = growth_pct
    enriched["open_fee_quote"] = open_fee
    enriched["close_fee_quote"] = close_fee
    enriched["pnl_after_fee"] = pnl - open_fee - close_fee
    if fee_rate >= 1.0:
        enriched["break_even_price"] = None
    elif side == "long":
        enriched["break_even_price"] = entry * (1.0 + fee_rate) / (1.0 - fee_rate)
    else:
        enriched["break_even_price"] = entry * (1.0 - fee_rate) / (1.0 + fee_rate)
    if margin is None or margin == 0.0:
        enriched["pnl_margin_pct"] = None
    else:
        enriched["pnl_margin_pct"] = pnl / margin * 100.0
    return enriched


def empty_trade_stats() -> dict[str, object]:
    return {
        "updated_at": "",
        "period": {},
        "currency": "USDT",
        "totals": {},
        "trades": [],
    }


def trade_from_payload(item: object) -> dict[str, object] | None:
    if not isinstance(item, dict):
        return None
    ticker = as_text(item.get("ticker"))
    side = as_text(item.get("side"))
    if ticker == "":
        return None
    return {
        "ticker": ticker.upper(),
        "side": side,
        "closed_by": as_text(item.get("closed_by")),
        "closed_at": as_text(item.get("closed_at")),
        "result_before_fee": as_text(item.get("result_before_fee")),
        "close_fee": as_text(item.get("close_fee")),
        "result_after_close_fee": as_text(item.get("result_after_close_fee")),
    }


def trade_payload(trade: StoredTrade) -> dict[str, object]:
    return {
        "ticker": trade.ticker,
        "side": trade.side,
        "closed_by": trade.closed_by,
        "closed_at": iso_text(trade.closed_at),
        "result_before_fee": json_number(trade.result_before_fee),
        "close_fee": json_number(trade.close_fee),
        "result_after_close_fee": json_number(trade.result_after_close_fee),
    }


def trade_stats_from_record(record: TradeStatsRecord) -> dict[str, object]:
    if record.updated_at is None:
        return empty_trade_stats()
    trades: list[dict[str, object]] = []
    for trade in record.trades:
        trades.append(trade_payload(trade))
    return {
        "updated_at": iso_text(record.updated_at),
        "period": {
            "from": iso_text(record.period_from),
            "to": iso_text(record.period_to),
            "requested_days": record.period_requested_days,
        },
        "currency": record.currency,
        "totals": {
            "closed_trades": record.closed_trades,
            "in_profit_after_close_fee": record.in_profit_after_close_fee,
            "at_loss_after_close_fee": record.at_loss_after_close_fee,
            "result_before_fees": json_number(record.result_before_fees),
            "fees": json_number(record.fees),
            "result_after_fees": json_number(record.result_after_fees),
            "funding": json_number(record.funding),
            "result_after_fees_and_funding": json_number(record.result_after_fees_and_funding),
        },
        "trades": trades,
    }


def load_trade_stats() -> dict[str, object]:
    return trade_stats_from_record(load_trade_stats_row())


def parse_when(value: str) -> datetime | None:
    text = value.strip()
    if text == "":
        return None
    text = normalize_iso(text)
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        try:
            parsed = datetime.strptime(value.strip(), "%Y-%m-%d %H:%M")
        except ValueError:
            try:
                parsed = datetime.strptime(value.strip(), "%Y-%m-%d")
            except ValueError:
                return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=MSK)
    return parsed


def default_fee_history() -> list[dict[str, object]]:
    return [
        {
            "fee_percent": DEFAULT_FEE_PERCENT,
            "effective_from": DEFAULT_FEE_FROM,
            "saved_at": "2026-09-28T21:00:00Z",
        }
    ]


def fee_record_from_payload(item: object) -> dict[str, object] | None:
    if not isinstance(item, dict):
        return None
    fee = as_optional_number(item.get("fee_percent"))
    effective_from = as_text(item.get("effective_from"))
    if fee is None or fee <= 0.0 or effective_from == "":
        return None
    if parse_when(effective_from) is None:
        return None
    return {
        "fee_percent": fee,
        "effective_from": effective_from,
        "saved_at": as_text(item.get("saved_at")),
    }


def sorted_fee_history(history: list[dict[str, object]]) -> list[dict[str, object]]:
    def sort_key(record: dict[str, object]) -> datetime:
        parsed = parse_when(as_text(record.get("effective_from")))
        if parsed is None:
            return datetime.min.replace(tzinfo=timezone.utc)
        return parsed

    return sorted(history, key=sort_key)


def fee_settings_payload(history: list[dict[str, object]]) -> dict[str, object]:
    ordered = sorted_fee_history(history)
    current = ordered[-1]
    return {
        "fee_percent": current.get("fee_percent"),
        "effective_from": current.get("effective_from"),
        "history": ordered,
    }


def fee_records_from_history(history: list[dict[str, object]]) -> list[FeeRecord]:
    records: list[FeeRecord] = []
    for item in history:
        fee = as_optional_number(item.get("fee_percent"))
        effective_from = as_datetime(item.get("effective_from"))
        if fee is None or effective_from is None:
            continue
        records.append(
            FeeRecord(
                fee_percent=as_decimal(fee),
                effective_from=effective_from,
                saved_at=as_datetime(item.get("saved_at")) or effective_from,
            )
        )
    return records


def load_fee_settings() -> dict[str, object]:
    loaded = load_fee_history()
    history: list[dict[str, object]] = []
    for record in loaded:
        history.append(
            {
                "fee_percent": float(record.fee_percent),
                "effective_from": iso_text(record.effective_from),
                "saved_at": iso_text(record.saved_at),
            }
        )
    if not history:
        history = default_fee_history()
        save_fee_history(fee_records_from_history(history))
    return fee_settings_payload(history)


def fee_at(when: datetime, history: list[dict[str, object]]) -> float | None:
    chosen: float | None = None
    chosen_from: datetime | None = None
    for record in history:
        fee = as_optional_number(record.get("fee_percent"))
        start = parse_when(as_text(record.get("effective_from")))
        if fee is None or start is None:
            continue
        if start <= when and (chosen_from is None or start >= chosen_from):
            chosen = fee
            chosen_from = start
    return chosen


def save_fee_percent(payload: object) -> dict[str, object]:
    if not isinstance(payload, dict):
        raise RuntimeError("Нужен объект с полем fee_percent.")
    raw_fee = payload.get("fee_percent")
    if isinstance(raw_fee, str):
        raw_fee = raw_fee.replace(",", ".")
    fee = as_optional_number(raw_fee)
    if fee is None:
        raise RuntimeError("Укажите комиссию в процентах за одну сторону.")
    if fee <= 0.0 or fee > MAX_FEE_PERCENT:
        raise RuntimeError("Комиссия должна быть больше 0 и не больше 5%.")
    current = load_fee_settings()
    current_fee = as_optional_number(current.get("fee_percent"))
    history_raw = current.get("history")
    history: list[dict[str, object]] = []
    if isinstance(history_raw, list):
        for item in history_raw:
            record = fee_record_from_payload(item)
            if record is not None:
                history.append(record)
    if current_fee is not None and abs(current_fee - fee) < 1e-12:
        return fee_settings_payload(history)
    now = datetime.now(tz=timezone.utc).astimezone(MSK)
    history.append(
        {
            "fee_percent": fee,
            "effective_from": now.isoformat(timespec="seconds"),
            "saved_at": iso_text(now),
        }
    )
    snapshot = fee_settings_payload(history)
    save_fee_history(fee_records_from_history(history))
    return snapshot


def dashboard_settings_payload() -> dict[str, object]:
    payload = load_fee_settings()
    try:
        indicators = indicators_settings_payload()
    except (RuntimeError, TimeoutError, OSError) as error:
        log.error(error)
        indicators = {
            "disabled": [],
            "inverted": [],
            "indicators": [],
        }
    payload["disabled_indicators"] = indicators.get("disabled")
    payload["inverted_indicators"] = indicators.get("inverted")
    payload["indicators"] = indicators.get("indicators")
    return payload


def trade_stats_payload() -> dict[str, object]:
    refresh_trade_stats()
    snapshot = load_trade_stats()
    settings = load_fee_settings()
    history_raw = settings.get("history")
    history: list[dict[str, object]] = []
    if isinstance(history_raw, list):
        for item in history_raw:
            record = fee_record_from_payload(item)
            if record is not None:
                history.append(record)
    add_trade_fees(snapshot, history)
    calculated: list[dict[str, object]] = []
    for record in history_stats():
        item = trade_stats_from_record(record)
        add_trade_fees(item, history)
        calculated.append(item)
    snapshot["history"] = calculated
    snapshot["current_fee_percent"] = settings.get("fee_percent")
    return snapshot


def add_trade_fees(snapshot: dict[str, object], history: list[dict[str, object]]) -> None:
    raw_trades = snapshot.get("trades")
    trades: list[dict[str, object]] = []
    if isinstance(raw_trades, list):
        for item in raw_trades:
            if not isinstance(item, dict):
                continue
            trade = dict(item)
            when = parse_when(as_text(trade.get("closed_at")))
            trade["fee_percent"] = fee_at(when, history) if when is not None else None
            trades.append(trade)
    snapshot["trades"] = trades


def save_trade_stats(payload: object) -> dict[str, object]:
    if not isinstance(payload, dict):
        raise RuntimeError("Нужен объект статистики операций.")
    totals = payload.get("totals")
    if not isinstance(totals, dict):
        raise RuntimeError("В статистике нет totals из perps_trade_results.")
    raw_trades = payload.get("trades")
    if raw_trades is None:
        raw_trades = []
    if not isinstance(raw_trades, list):
        raise RuntimeError("Поле trades должно быть списком.")
    trades: list[dict[str, object]] = []
    for item in raw_trades:
        trade = trade_from_payload(item)
        if trade is None:
            raise RuntimeError("В списке сделок есть запись без ticker.")
        trades.append(trade)
    period = payload.get("period")
    period_data = period if isinstance(period, dict) else {}
    currency = payload.get("currency")
    stored_trades: list[StoredTrade] = []
    for trade in trades:
        stored_trades.append(
            StoredTrade(
                ticker=as_text(trade.get("ticker")),
                side=as_text(trade.get("side")),
                closed_by=as_text(trade.get("closed_by")),
                closed_at=as_datetime(trade.get("closed_at")),
                result_before_fee=as_decimal(trade.get("result_before_fee")),
                close_fee=as_decimal(trade.get("close_fee")),
                result_after_close_fee=as_decimal(trade.get("result_after_close_fee")),
            )
        )
    record = TradeStatsRecord(
        updated_at=datetime.now(tz=timezone.utc),
        currency=currency if isinstance(currency, str) and currency != "" else "USDT",
        period_requested_days=as_optional_int(period_data.get("requested_days")),
        period_from=as_datetime(period_data.get("from")),
        period_to=as_datetime(period_data.get("to")),
        closed_trades=as_optional_int(totals.get("closed_trades")),
        in_profit_after_close_fee=as_optional_int(totals.get("in_profit_after_close_fee")),
        at_loss_after_close_fee=as_optional_int(totals.get("at_loss_after_close_fee")),
        result_before_fees=as_decimal(totals.get("result_before_fees")),
        fees=as_decimal(totals.get("fees")),
        result_after_fees=as_decimal(totals.get("result_after_fees")),
        funding=as_decimal(totals.get("funding")),
        result_after_fees_and_funding=as_decimal(totals.get("result_after_fees_and_funding")),
        trades=stored_trades,
    )
    save_trade_stats_row(record)
    return trade_stats_from_record(record)


def remember_positions_refresh(moment: datetime) -> None:
    global _positions_refreshed_at
    _positions_refreshed_at = moment


def positions_refreshed_at() -> datetime | None:
    if _positions_refreshed_at is not None:
        return _positions_refreshed_at
    return snapshot_refreshed_at(load_agent_positions())


def snapshot_refreshed_at(snapshot: dict[str, object]) -> datetime | None:
    if _positions_refreshed_at is not None:
        return _positions_refreshed_at
    unix_raw = snapshot.get("updated_at_unix")
    if isinstance(unix_raw, int):
        return datetime.fromtimestamp(unix_raw, tz=timezone.utc)
    return None


def refresh_live_positions(force: bool = False) -> None:
    if load_tokens() is None:
        return
    now_utc = datetime.now(tz=timezone.utc)
    with _positions_refresh_lock:
        last_refresh = positions_refreshed_at()
        if (
            not force
            and last_refresh is not None
            and now_utc - last_refresh < POSITIONS_REFRESH_TTL
        ):
            return
        try:
            before = positions_signature(load_positions_state().positions)
            save_agent_positions(live_positions_snapshot())
        except WaltMcpError as error:
            log.error(error)
            log.error(error)
            return
        remember_positions_refresh(datetime.now(tz=timezone.utc))
        if positions_signature(load_positions_state().positions) != before:
            request_stats_refresh()


def positions_signature(positions: list[StoredPosition]) -> set[tuple[int, str, Decimal | None]]:
    return {(item.contract_id, item.side, item.value_base) for item in positions}


def data_at_unix_for_market(market_id: int, positions_at: datetime | None) -> int | None:
    times: list[datetime] = []
    price_at = price_fetched_at(market_id)
    if price_at is not None:
        times.append(price_at)
    if positions_at is not None:
        times.append(positions_at)
    if not times:
        return None
    return int(min(times).timestamp())


def lag_seconds_from(data_at_unix: int | None, now_utc: datetime) -> int | None:
    if data_at_unix is None:
        return None
    lag = int(now_utc.timestamp()) - data_at_unix
    if lag < 0:
        return 0
    return lag


def enrich_open_position(
    open_positions: dict[str, dict[str, object]],
    symbol: str,
    last_price: float,
    fee_percent: float,
    data_at_unix: int | None,
    now_utc: datetime,
) -> dict[str, object] | None:
    if symbol not in open_positions:
        return None
    enriched = position_with_pnl(open_positions[symbol], last_price, fee_percent)
    enriched["data_at_unix"] = data_at_unix
    enriched["lag_seconds"] = lag_seconds_from(data_at_unix, now_utc)
    return enriched


def position_card_payload(symbol: str) -> dict[str, object]:
    wanted = symbol.upper()
    if wanted not in WATCHLIST:
        raise RuntimeError(f"Тикер {wanted} не входит в список наблюдения.")
    refresh_live_positions()
    now_utc = datetime.now(tz=timezone.utc)
    market = find_market(load_markets(), wanted)
    last_price = build_snapshot(wanted, load_mark_candles(market), now_utc).last_price
    positions_snapshot = load_agent_positions()
    data_at_unix = data_at_unix_for_market(
        market.market_id, snapshot_refreshed_at(positions_snapshot)
    )
    position = enrich_open_position(
        positions_by_symbol(positions_snapshot),
        wanted,
        last_price,
        current_fee_percent(),
        data_at_unix,
        now_utc,
    )
    return {
        "symbol": wanted,
        "last_price": last_price,
        "position": position,
        "data_at_unix": data_at_unix,
        "lag_seconds": lag_seconds_from(data_at_unix, now_utc),
        "price_ttl_seconds": int(LIGHTER_PRICE_TTL.total_seconds()),
        "positions_ttl_seconds": int(POSITIONS_REFRESH_TTL.total_seconds()),
        "server_time_unix": int(now_utc.timestamp()),
    }


def watchlist_payload() -> dict[str, object]:
    refresh_live_positions()
    now_utc = datetime.now(tz=timezone.utc)
    markets = load_markets()
    candle_cache: dict[int, list[Candle]] = {}
    snapshot_cache: dict[str, TrendSnapshot] = {}
    items: list[dict[str, object]] = []
    selected: dict[str, object] | None = None
    positions_snapshot = load_agent_positions()
    open_positions = positions_by_symbol(positions_snapshot)
    positions_at = snapshot_refreshed_at(positions_snapshot)
    fee_percent = current_fee_percent()
    settings = load_analysis_settings()
    for symbol in WATCHLIST:
        analysis = analyze_symbol(
            symbol,
            markets,
            candle_cache,
            snapshot_cache,
            now_utc,
            settings,
        )
        market = find_market(markets, analysis.symbol)
        data_at_unix = data_at_unix_for_market(market.market_id, positions_at)
        items.append(
            {
                "symbol": analysis.symbol,
                "group": watch_group_name(analysis.symbol),
                "last_price": analysis.last_price,
                "change_24h_pct": analysis.change_24h_pct,
                "long_ready": analysis.long_ready,
                "short_ready": analysis.short_ready,
                "long_for": analysis.long_for,
                "long_against": analysis.long_against,
                "short_for": analysis.short_for,
                "short_against": analysis.short_against,
                "long_votes": exclusive_vote_counts(analysis.checks)[0],
                "short_votes": exclusive_vote_counts(analysis.checks)[1],
                "abstain_votes": exclusive_vote_counts(analysis.checks)[2],
                "strategy_count": analysis.strategy_count,
                "position": (
                    enrich_open_position(
                        open_positions,
                        analysis.symbol,
                        analysis.last_price,
                        fee_percent,
                        data_at_unix,
                        now_utc,
                    )
                    if analysis.symbol in open_positions
                    else None
                ),
            }
        )
        if selected is None:
            selected = analysis_payload(analysis)
    return {
        "checked_at_msk": datetime.now(tz=timezone.utc).astimezone().strftime("%Y-%m-%d %H:%M"),
        "items": items,
        "selected": selected,
        "positions_updated_at": positions_snapshot.get("updated_at"),
    }


def asset_payload(symbol: str) -> dict[str, object]:
    now_utc = datetime.now(tz=timezone.utc)
    markets = load_markets()
    analysis = analyze_symbol(symbol.upper(), markets, {}, {}, now_utc, load_analysis_settings())
    return analysis_payload(analysis)


def trade_preview(payload: object) -> dict[str, object]:
    if not isinstance(payload, dict):
        raise WaltMcpError("Нужен объект с symbol и action.")
    symbol_raw = payload.get("symbol")
    action_raw = payload.get("action")
    if not isinstance(symbol_raw, str) or symbol_raw.strip() == "":
        raise WaltMcpError("Нужен тикер инструмента.")
    if not isinstance(action_raw, str):
        raise WaltMcpError("Нужно действие open или close.")
    symbol = symbol_raw.strip().upper()
    if action_raw == "close":
        return preview_close(symbol)
    if action_raw != "open":
        raise WaltMcpError("Нужно действие open или close.")
    side_raw = payload.get("side")
    if not isinstance(side_raw, str):
        raise WaltMcpError("Для открытия нужна сторона long или short.")
    return preview_open(symbol, side_raw)


def trade_execute(payload: object) -> dict[str, object]:
    if not isinstance(payload, dict):
        raise WaltMcpError("Нужен объект с preview_id.")
    preview_id = payload.get("preview_id")
    if not isinstance(preview_id, str) or preview_id == "":
        raise WaltMcpError("Нужен preview_id подтверждённого превью.")
    snapshot = execute_preview(preview_id)
    positions = snapshot.get("positions")
    save_agent_positions(
        {
            "positions": positions if isinstance(positions, list) else [],
        }
    )
    sync_if_connected()
    request_stats_refresh()
    return snapshot


class DashboardHandler(BaseHTTPRequestHandler):
    log_context: log.LogContext | None = None
    headers_sent = False

    def log_message(self, format: str, *args: object) -> None:
        # Итог запроса пишет app_log, без query-строки.
        return

    def parse_request(self) -> bool:
        self.log_context = None
        self.headers_sent = False
        return super().parse_request()

    def send_response(self, code: int, message: str | None = None) -> None:
        super().send_response(code, message)
        self.headers_sent = True
        if self.log_context is not None:
            self.log_context.status = code
            self.send_header(log.REQUEST_ID_HEADER, self.log_context.request_id)

    def logged_dispatch(self, method: str, handler: Callable[[], None]) -> None:
        path = urlparse(self.path).path
        route = path if path in LOGGED_ROUTES else "(unknown)"
        quiet = path in PUBLIC_GET_PATHS and not path.startswith("/api/")
        incoming = self.headers.get(log.REQUEST_ID_HEADER)
        try:
            with log.request_context(method, route, incoming, quiet) as context:
                self.log_context = context
                handler()
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
            self.close_connection = True
        except Exception:
            self.close_connection = True
            if self.log_context is not None and not self.headers_sent:
                self.send_json(500, {"error": "Внутренняя ошибка сервера."})

    def do_GET(self) -> None:
        self.logged_dispatch("GET", self.handle_get)

    def do_POST(self) -> None:
        self.logged_dispatch("POST", self.handle_post)

    def send_bytes(self, status: int, content_type: str, body: bytes) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def send_json(self, status: int, payload: dict[str, object]) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_bytes(status, "application/json; charset=utf-8", body)

    def cookie_header(self) -> str:
        value = self.headers.get("Cookie")
        if value is None:
            return ""
        return value

    def require_portal_user(self) -> bool:
        if not auth_required():
            return True
        try:
            user = user_from_cookie(self.cookie_header())
        except PortalAuthError as error:
            log.error(error)
            self.send_json(502, {"error": str(error)})
            return False
        if user is None:
            self.send_json(401, {"error": "Требуется вход"})
            return False
        return True

    def handle_get(self) -> None:
        parsed = urlparse(self.path)
        if parsed.path == "/api/auth/me":
            try:
                self.send_json(200, auth_me_payload(self.cookie_header()))
            except PortalAuthError as error:
                log.error(error)
                self.send_json(502, {"error": str(error)})
            return
        if parsed.path not in PUBLIC_GET_PATHS and not self.require_portal_user():
            return
        if parsed.path in {"/", "/index.html"}:
            if not DASHBOARD_FILE.exists():
                self.send_json(500, {"error": "Файл dashboard.html не найден."})
                return
            body = DASHBOARD_FILE.read_bytes()
            self.send_bytes(200, "text/html; charset=utf-8", body)
            return
        if parsed.path == "/pwa-ca.crt":
            ca_file = PWA_TLS_DIR / "ca.crt"
            if not ca_file.is_file():
                self.send_json(404, {"error": "Сертификат ещё не создан."})
                return
            self.send_bytes(200, "application/x-x509-ca-cert", ca_file.read_bytes())
            return
        pwa = pwa_file(parsed.path)
        if pwa is not None:
            file_path, content_type = pwa
            if parsed.path == "/favicon.ico":
                file_path = ROOT / "icon-192.png"
            if not file_path.is_file():
                self.send_json(404, {"error": "Страница не найдена."})
                return
            self.send_bytes(200, content_type, file_path.read_bytes())
            return
        try:
            if parsed.path == "/api/watchlist":
                self.send_json(200, watchlist_payload())
                return
            if parsed.path == "/api/summary":
                payload = summary_payload(datetime.now(tz=timezone.utc))
                payload["positions"] = load_agent_positions()
                self.send_json(200, payload)
                return
            if parsed.path == "/api/positions":
                refresh_live_positions()
                self.send_json(200, load_agent_positions())
                return
            if parsed.path == "/api/walt/status":
                self.send_json(200, walt_status())
                return
            if parsed.path == "/api/ledger":
                query = parse_qs(parsed.query)
                symbols = query.get("symbol", [])
                symbol = symbols[0] if symbols else ""
                sync_if_connected()
                self.send_json(200, ledger_payload(symbol))
                return
            if parsed.path == "/oauth/start":
                location = start_oauth()
                self.send_response(302)
                self.send_header("Location", location)
                self.send_header("Cache-Control", "no-store")
                self.end_headers()
                return
            if parsed.path == "/oauth/callback":
                query = parse_qs(parsed.query)
                try:
                    finish_oauth(query)
                except WaltMcpError as error:
                    log.error(error)
                    body = (
                        "<!DOCTYPE html><html lang=\"ru\"><body>"
                        f"<p>{str(error)}</p>"
                        "<p><a href=\"/\">Вернуться на дашборд</a></p>"
                        "</body></html>"
                    ).encode("utf-8")
                    self.send_bytes(400, "text/html; charset=utf-8", body)
                    return
                self.send_response(302)
                self.send_header("Location", "/?walt=connected")
                self.send_header("Cache-Control", "no-store")
                self.end_headers()
                return
            if parsed.path == "/api/trade-stats":
                self.send_json(200, trade_stats_payload())
                return
            if parsed.path == "/api/settings":
                self.send_json(200, dashboard_settings_payload())
                return
            if parsed.path == "/api/asset":
                query = parse_qs(parsed.query)
                symbols = query.get("symbol", [])
                if not symbols:
                    self.send_json(400, {"error": "Нужен параметр symbol."})
                    return
                self.send_json(200, asset_payload(symbols[0]))
                return
            if parsed.path == "/api/position":
                query = parse_qs(parsed.query)
                symbols = query.get("symbol", [])
                if not symbols:
                    self.send_json(400, {"error": "Нужен параметр symbol."})
                    return
                self.send_json(200, position_card_payload(symbols[0]))
                return
        except WaltMcpError as error:
            log.error(error)
            self.send_json(502, {"error": str(error)})
            return
        except RuntimeError as error:
            log.error(error)
            self.send_json(502, {"error": str(error)})
            return
        except (TimeoutError, OSError) as error:
            log.error(error)
            self.send_json(502, {"error": str(error)})
            return
        except Exception as error:
            log.error(error)
            self.send_json(500, {"error": "Внутренняя ошибка сервера."})
            return
        self.send_json(404, {"error": "Страница не найдена."})

    def handle_post(self) -> None:
        parsed = urlparse(self.path)
        if parsed.path == "/api/auth/logout":
            try:
                set_cookies = logout_via_portal(self.cookie_header())
            except PortalAuthError as error:
                log.error(error)
                self.send_json(502, {"error": str(error)})
                return
            body = json.dumps({"ok": True}, ensure_ascii=False).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            for cookie in set_cookies:
                self.send_header("Set-Cookie", cookie)
            self.end_headers()
            self.wfile.write(body)
            return
        if not self.require_portal_user():
            return
        if parsed.path not in {
            "/api/positions",
            "/api/trade-stats",
            "/api/settings",
            "/api/indicators",
            "/api/risk",
            "/api/trade/preview",
            "/api/trade/execute",
        }:
            self.send_json(404, {"error": "Страница не найдена."})
            return
        length_raw = self.headers.get("Content-Length", "0")
        try:
            length = int(length_raw)
        except ValueError as error:
            log.error(error)
            self.send_json(400, {"error": "Некорректный Content-Length."})
            return
        raw_body = self.rfile.read(length)
        try:
            payload = json.loads(raw_body.decode("utf-8"))
            if parsed.path == "/api/positions":
                snapshot = save_agent_positions(payload)
                remember_positions_refresh(datetime.now(tz=timezone.utc))
            elif parsed.path == "/api/settings":
                save_fee_percent(payload)
                snapshot = dashboard_settings_payload()
            elif parsed.path == "/api/indicators":
                save_indicator_settings(payload)
                snapshot = dashboard_settings_payload()
            elif parsed.path == "/api/risk":
                snapshot = save_risk_override(payload)
            elif parsed.path == "/api/trade/preview":
                snapshot = trade_preview(payload)
            elif parsed.path == "/api/trade/execute":
                snapshot = trade_execute(payload)
            else:
                snapshot = save_trade_stats(payload)
        except (UnicodeDecodeError, json.JSONDecodeError) as error:
            log.error(error)
            self.send_json(400, {"error": "Тело запроса должно быть JSON."})
            return
        except WaltMcpError as error:
            log.error(error)
            self.send_json(400, {"error": str(error)})
            return
        except RuntimeError as error:
            log.error(error)
            self.send_json(400, {"error": str(error)})
            return
        except (TimeoutError, OSError) as error:
            log.error(error)
            self.send_json(502, {"error": str(error)})
            return
        except Exception as error:
            log.error(error)
            self.send_json(500, {"error": "Внутренняя ошибка сервера."})
            return
        self.send_json(200, snapshot)


def pwa_file(path: str) -> tuple[Path, str] | None:
    content_type = PWA_CONTENT_TYPES.get(path)
    if content_type is None:
        return None
    return ROOT / path.lstrip("/"), content_type


def openssl_bin() -> str:
    found = shutil.which("openssl")
    if isinstance(found, str) and found != "":
        return found
    for path in OPENSSL_CANDIDATES:
        if path.is_file():
            return str(path)
    raise RuntimeError("Не найден openssl для HTTPS.")


def run_openssl(args: list[str]) -> None:
    command = [openssl_bin(), *args]
    completed = subprocess.run(command, check=False, capture_output=True, text=True)
    if completed.returncode != 0:
        detail = completed.stderr.strip() or completed.stdout.strip() or "ошибка openssl"
        raise RuntimeError(detail)


def ensure_pwa_tls(lan_ip: str) -> tuple[Path, Path]:
    PWA_TLS_DIR.mkdir(parents=True, exist_ok=True)
    ca_key = PWA_TLS_DIR / "ca.key"
    ca_crt = PWA_TLS_DIR / "ca.crt"
    ca_cnf = PWA_TLS_DIR / "ca.cnf"
    server_key = PWA_TLS_DIR / "server.key"
    server_csr = PWA_TLS_DIR / "server.csr"
    server_crt = PWA_TLS_DIR / "server.crt"
    san_file = PWA_TLS_DIR / "san.cnf"
    issued_for = PWA_TLS_DIR / "issued-for.txt"
    ca_cnf.write_text(
        "\n".join(
            [
                "[req]",
                "distinguished_name = req_distinguished_name",
                "x509_extensions = v3_ca",
                "prompt = no",
                "[req_distinguished_name]",
                "CN = Futures Dashboard Local CA",
                "[v3_ca]",
                "basicConstraints = critical, CA:TRUE",
                "keyUsage = critical, keyCertSign, cRLSign",
                "subjectKeyIdentifier = hash",
                "",
            ]
        ),
        encoding="utf-8",
    )
    if not ca_key.is_file() or not ca_crt.is_file():
        run_openssl(["genrsa", "-out", str(ca_key), "2048"])
        run_openssl(
            [
                "req",
                "-x509",
                "-new",
                "-nodes",
                "-key",
                str(ca_key),
                "-sha256",
                "-days",
                "3650",
                "-out",
                str(ca_crt),
                "-config",
                str(ca_cnf),
            ]
        )
    if not server_key.is_file():
        run_openssl(["genrsa", "-out", str(server_key), "2048"])
    current_issue = issued_for.read_text(encoding="utf-8").strip() if issued_for.is_file() else ""
    if server_crt.is_file() and current_issue == lan_ip:
        return server_crt, server_key
    san_file.write_text(
        "\n".join(
            [
                "[req]",
                "distinguished_name = req_distinguished_name",
                "[req_distinguished_name]",
                "[v3_req]",
                "basicConstraints = CA:FALSE",
                "keyUsage = digitalSignature, keyEncipherment",
                "extendedKeyUsage = serverAuth",
                "subjectAltName = @alt_names",
                "[alt_names]",
                "DNS.1 = localhost",
                "IP.1 = 127.0.0.1",
                f"IP.2 = {lan_ip}",
                "",
            ]
        ),
        encoding="utf-8",
    )
    run_openssl(
        [
            "req",
            "-new",
            "-key",
            str(server_key),
            "-out",
            str(server_csr),
            "-subj",
            "/CN=futures-dashboard",
        ]
    )
    run_openssl(
        [
            "x509",
            "-req",
            "-in",
            str(server_csr),
            "-CA",
            str(ca_crt),
            "-CAkey",
            str(ca_key),
            "-CAcreateserial",
            "-out",
            str(server_crt),
            "-days",
            "825",
            "-sha256",
            "-extfile",
            str(san_file),
            "-extensions",
            "v3_req",
        ]
    )
    issued_for.write_text(lan_ip, encoding="utf-8")
    return server_crt, server_key


def start_https_server() -> ThreadingHTTPServer | None:
    try:
        cert_file, key_file = ensure_pwa_tls(lan_address())
        server = ThreadingHTTPServer((HOST, HTTPS_PORT), DashboardHandler)
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(certfile=str(cert_file), keyfile=str(key_file))
        server.socket = context.wrap_socket(server.socket, server_side=True)
    except (OSError, RuntimeError, ssl.SSLError) as error:
        print(f"HTTPS для PWA не запущен: {error}")
        return None
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server


def lan_address() -> str:
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        sock.connect(("192.168.0.1", 80))
        address = sock.getsockname()[0]
    except OSError:
        address = "192.168.0.103"
    finally:
        sock.close()
    if isinstance(address, str) and address != "":
        return address
    return "192.168.0.103"


def parse_listen_args(argv: list[str]) -> tuple[str, int, bool]:
    load_env_file()
    host = os.environ.get("HOST", HOST).strip() or HOST
    port_raw = os.environ.get("PORT", str(PORT)).strip() or str(PORT)
    try:
        port = int(port_raw)
    except ValueError:
        port = PORT
    enable_https = True
    index = 0
    while index < len(argv):
        arg = argv[index]
        if arg == "--host" and index + 1 < len(argv):
            host = argv[index + 1]
            index += 2
            continue
        if arg == "--port" and index + 1 < len(argv):
            try:
                port = int(argv[index + 1])
            except ValueError as error:
                raise RuntimeError("Параметр --port должен быть числом.") from error
            enable_https = False
            index += 2
            continue
        index += 1
    if os.environ.get("PORTAL_URL", "").strip() != "":
        enable_https = False
    disable_https = os.environ.get("DISABLE_PWA_HTTPS", "").strip().lower()
    if disable_https in {"1", "true", "yes"}:
        enable_https = False
    os.environ["HOST"] = host
    os.environ["PORT"] = str(port)
    return host, port, enable_https


def warm_up_reliability() -> None:
    with log.job_context("indicator_reliability"):
        load_indicator_reliability()


def stop_on_signal(_signum: int, _frame: FrameType | None) -> None:
    raise KeyboardInterrupt


def main() -> int:
    load_env_file()
    log.configure("futures")
    try:
        migrate()
    except (DatabaseError, OSError) as error:
        log.error(error)
        return 1
    host, port, enable_https = parse_listen_args(sys.argv[1:])
    lan_ip = lan_address()
    threading.Thread(target=warm_up_reliability, daemon=True).start()
    threading.Thread(target=keep_trade_stats_fresh, daemon=True).start()
    server = ThreadingHTTPServer((host, port), DashboardHandler)
    https_server = start_https_server() if enable_https else None
    print(f"Дашборд: http://127.0.0.1:{port}")
    if host not in {"127.0.0.1", "localhost"}:
        print(f"В локальной сети: http://{lan_ip}:{port}")
    if https_server is not None:
        print(f"PWA: https://127.0.0.1:{HTTPS_PORT}")
        print(f"PWA в локальной сети: https://{lan_ip}:{HTTPS_PORT}")
        print(f"Сертификат для телефона: http://{lan_ip}:{port}/pwa-ca.crt")
    if auth_required():
        print("Вход через portal включён.")
    print("Остановка: Ctrl+C")
    signal.signal(signal.SIGTERM, stop_on_signal)
    log.info("Сервер запущен")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nСервер остановлен.")
    finally:
        server.server_close()
        if https_server is not None:
            https_server.shutdown()
            https_server.server_close()
        log.shutdown()
    return 0


if __name__ == "__main__":
    sys.exit(main())
