"""Постоянные данные futures в PostgreSQL portal."""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation

from futures_db import db_cursor, fetch_all, fetch_one

MSK = timezone(timedelta(hours=3))
ISO_FRACTION = re.compile(r"(:\d{2})\.(\d+)")


@dataclass
class FeeRecord:
    fee_percent: Decimal
    effective_from: datetime
    saved_at: datetime


@dataclass
class IndicatorSettings:
    disabled: list[str]
    inverted: list[str]


@dataclass
class RiskOverride:
    symbol: str
    leverage: int
    take_profit_pct: Decimal
    stop_pct: Decimal


@dataclass
class StoredPosition:
    symbol: str
    contract_id: int
    side: str
    status: str
    leverage: Decimal | None
    value_base: Decimal | None
    margin_quote: Decimal | None
    avg_entry_price: Decimal | None
    liquidation_price: Decimal | None
    funding_paid_quote: Decimal | None
    auto_close_take_profit_price: Decimal | None
    auto_close_stop_loss_price: Decimal | None
    auto_close_tp_price_quote: Decimal | None
    auto_close_tp_trigger_price_quote: Decimal | None
    auto_close_tp_valid_to: datetime | None
    auto_close_tp_order_type: str
    auto_close_sl_price_quote: Decimal | None
    auto_close_sl_trigger_price_quote: Decimal | None
    auto_close_sl_valid_to: datetime | None
    auto_close_sl_order_type: str


@dataclass
class PositionsState:
    updated_at: datetime | None
    positions: list[StoredPosition]


@dataclass
class StoredTrade:
    ticker: str
    side: str
    closed_by: str
    closed_at: datetime | None
    result_before_fee: Decimal | None
    close_fee: Decimal | None
    result_after_close_fee: Decimal | None


@dataclass
class TradeStatsRecord:
    updated_at: datetime | None
    currency: str
    period_requested_days: int | None
    period_from: datetime | None
    period_to: datetime | None
    closed_trades: int | None
    in_profit_after_close_fee: int | None
    at_loss_after_close_fee: int | None
    result_before_fees: Decimal | None
    fees: Decimal | None
    result_after_fees: Decimal | None
    funding: Decimal | None
    result_after_fees_and_funding: Decimal | None
    trades: list[StoredTrade]


@dataclass
class WaltTokensRecord:
    client_id: str
    access_token: str
    refresh_token: str
    expires_at: datetime
    scope: str
    redirect_uri: str


@dataclass
class PendingOAuthRecord:
    state: str
    code_verifier: str
    client_id: str
    redirect_uri: str


@dataclass
class OrderRecord:
    order_id: str
    position_id: str
    contract_id: int
    symbol: str
    side: str
    category: str
    status: str
    leverage: Decimal | None
    filled_at: datetime | None
    filled_price: Decimal | None
    filled_quote: Decimal | None
    margin_quote: Decimal | None
    margin_returned: Decimal | None
    pnl_quote: Decimal | None
    fee_percent: Decimal | None
    expected_fee: Decimal | None
    actual_fee: Decimal | None
    fee_delta: Decimal | None
    matched: bool | None
    synced_at: datetime | None


def as_text(value: object) -> str:
    if isinstance(value, str):
        return value
    if value is None:
        return ""
    return str(value)


def as_decimal(value: object) -> Decimal | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, Decimal):
        return value
    if isinstance(value, int):
        return Decimal(value)
    if isinstance(value, float):
        return Decimal(str(value))
    if isinstance(value, str) and value.strip() != "":
        try:
            return Decimal(value.strip().replace(",", "."))
        except InvalidOperation:
            return None
    return None


def json_number(value: Decimal | None) -> float | None:
    if value is None:
        return None
    return float(value)


def as_float(value: object) -> float | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, (int, float)):
        return float(value)
    return None


def as_int(value: object) -> int | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, Decimal) and value == value.to_integral_value():
        return int(value)
    if isinstance(value, float) and value.is_integer():
        return int(value)
    return None


def load_fee_history() -> list[FeeRecord]:
    rows = fetch_all(
        """
        SELECT fee_percent, effective_from, saved_at
        FROM futures_fee_history
        ORDER BY id
        """
    )
    history: list[FeeRecord] = []
    for row in rows:
        fee = as_decimal(row[0])
        effective_from = as_datetime(row[1])
        saved_at = as_datetime(row[2])
        if fee is None or effective_from is None or saved_at is None:
            continue
        history.append(
            FeeRecord(
                fee_percent=fee,
                effective_from=effective_from,
                saved_at=saved_at,
            )
        )
    return history


def save_fee_history(history: list[FeeRecord]) -> None:
    with db_cursor() as cursor:
        cursor.execute("DELETE FROM futures_fee_history")
        for record in history:
            cursor.execute(
                """
                INSERT INTO futures_fee_history (fee_percent, effective_from, saved_at)
                VALUES (%s, %s, %s)
                """,
                (record.fee_percent, record.effective_from, record.saved_at),
            )


def load_indicator_settings() -> IndicatorSettings:
    row = fetch_one(
        "SELECT disabled, inverted FROM futures_indicator_settings WHERE id = 1"
    )
    if row is None:
        return IndicatorSettings(disabled=[], inverted=[])
    disabled_raw = row[0]
    inverted_raw = row[1]
    disabled: list[str] = []
    inverted: list[str] = []
    if isinstance(disabled_raw, list):
        for item in disabled_raw:
            if isinstance(item, str) and item != "":
                disabled.append(item)
    if isinstance(inverted_raw, list):
        for item in inverted_raw:
            if isinstance(item, str) and item != "":
                inverted.append(item)
    return IndicatorSettings(disabled=disabled, inverted=inverted)


def save_indicator_settings(disabled: list[str], inverted: list[str]) -> None:
    with db_cursor() as cursor:
        cursor.execute(
            """
            INSERT INTO futures_indicator_settings (id, disabled, inverted)
            VALUES (1, %s, %s)
            ON CONFLICT (id) DO UPDATE SET
              disabled = EXCLUDED.disabled,
              inverted = EXCLUDED.inverted
            """,
            (disabled, inverted),
        )


def load_risk_overrides() -> list[RiskOverride]:
    rows = fetch_all(
        """
        SELECT symbol, leverage, take_profit_pct, stop_pct
        FROM futures_risk_overrides
        ORDER BY symbol
        """
    )
    overrides: list[RiskOverride] = []
    for row in rows:
        symbol = as_text(row[0]).upper()
        leverage = as_int(row[1])
        take_profit = as_decimal(row[2])
        stop = as_decimal(row[3])
        if symbol == "" or leverage is None or take_profit is None or stop is None:
            continue
        overrides.append(
            RiskOverride(
                symbol=symbol,
                leverage=leverage,
                take_profit_pct=take_profit,
                stop_pct=stop,
            )
        )
    return overrides


def save_risk_overrides(overrides: list[RiskOverride]) -> None:
    with db_cursor() as cursor:
        cursor.execute("DELETE FROM futures_risk_overrides")
        for item in overrides:
            cursor.execute(
                """
                INSERT INTO futures_risk_overrides (
                  symbol, leverage, take_profit_pct, stop_pct
                ) VALUES (%s, %s, %s, %s)
                """,
                (item.symbol, item.leverage, item.take_profit_pct, item.stop_pct),
            )


POSITION_COLUMNS = """
  symbol, contract_id, side, status, leverage, value_base, margin_quote,
  avg_entry_price, liquidation_price, funding_paid_quote,
  auto_close_take_profit_price, auto_close_stop_loss_price,
  auto_close_tp_price_quote, auto_close_tp_trigger_price_quote,
  auto_close_tp_valid_to, auto_close_tp_order_type,
  auto_close_sl_price_quote, auto_close_sl_trigger_price_quote,
  auto_close_sl_valid_to, auto_close_sl_order_type
"""


def position_from_row(row: tuple[object, ...]) -> StoredPosition | None:
    contract_id = as_int(row[1])
    if contract_id is None:
        return None
    return StoredPosition(
        symbol=as_text(row[0]).upper(),
        contract_id=contract_id,
        side=as_text(row[2]),
        status=as_text(row[3]) or "open",
        leverage=as_decimal(row[4]),
        value_base=as_decimal(row[5]),
        margin_quote=as_decimal(row[6]),
        avg_entry_price=as_decimal(row[7]),
        liquidation_price=as_decimal(row[8]),
        funding_paid_quote=as_decimal(row[9]),
        auto_close_take_profit_price=as_decimal(row[10]),
        auto_close_stop_loss_price=as_decimal(row[11]),
        auto_close_tp_price_quote=as_decimal(row[12]),
        auto_close_tp_trigger_price_quote=as_decimal(row[13]),
        auto_close_tp_valid_to=as_datetime(row[14]),
        auto_close_tp_order_type=as_text(row[15]),
        auto_close_sl_price_quote=as_decimal(row[16]),
        auto_close_sl_trigger_price_quote=as_decimal(row[17]),
        auto_close_sl_valid_to=as_datetime(row[18]),
        auto_close_sl_order_type=as_text(row[19]),
    )


def load_positions_state() -> PositionsState:
    state = fetch_one(
        "SELECT updated_at FROM futures_positions_state WHERE id = 1"
    )
    rows = fetch_all(f"SELECT {POSITION_COLUMNS} FROM futures_positions ORDER BY symbol")
    positions: list[StoredPosition] = []
    for row in rows:
        position = position_from_row(row)
        if position is not None:
            positions.append(position)
    if state is None:
        return PositionsState(updated_at=None, positions=positions)
    return PositionsState(
        updated_at=as_datetime(state[0]),
        positions=positions,
    )


def save_positions_state(state: PositionsState) -> None:
    with db_cursor() as cursor:
        cursor.execute("DELETE FROM futures_positions")
        for item in state.positions:
            cursor.execute(
                f"""
                INSERT INTO futures_positions ({POSITION_COLUMNS})
                VALUES (
                  %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                  %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
                )
                """,
                (
                    item.symbol,
                    item.contract_id,
                    item.side,
                    item.status,
                    item.leverage,
                    item.value_base,
                    item.margin_quote,
                    item.avg_entry_price,
                    item.liquidation_price,
                    item.funding_paid_quote,
                    item.auto_close_take_profit_price,
                    item.auto_close_stop_loss_price,
                    item.auto_close_tp_price_quote,
                    item.auto_close_tp_trigger_price_quote,
                    item.auto_close_tp_valid_to,
                    item.auto_close_tp_order_type,
                    item.auto_close_sl_price_quote,
                    item.auto_close_sl_trigger_price_quote,
                    item.auto_close_sl_valid_to,
                    item.auto_close_sl_order_type,
                ),
            )
        cursor.execute(
            """
            INSERT INTO futures_positions_state (id, updated_at)
            VALUES (1, %s)
            ON CONFLICT (id) DO UPDATE SET
              updated_at = EXCLUDED.updated_at
            """,
            (state.updated_at,),
        )


def empty_trade_stats() -> TradeStatsRecord:
    return TradeStatsRecord(
        updated_at=None,
        currency="USDT",
        period_requested_days=None,
        period_from=None,
        period_to=None,
        closed_trades=None,
        in_profit_after_close_fee=None,
        at_loss_after_close_fee=None,
        result_before_fees=None,
        fees=None,
        result_after_fees=None,
        funding=None,
        result_after_fees_and_funding=None,
        trades=[],
    )


def load_trade_stats() -> TradeStatsRecord:
    row = fetch_one(
        """
        SELECT updated_at, currency, period_requested_days, period_from, period_to,
               closed_trades, in_profit_after_close_fee, at_loss_after_close_fee,
               result_before_fees, fees, result_after_fees, funding,
               result_after_fees_and_funding
        FROM futures_trade_stats
        WHERE id = 1
        """
    )
    if row is None:
        return empty_trade_stats()
    trade_rows = fetch_all(
        """
        SELECT ticker, side, closed_by, closed_at, result_before_fee, close_fee,
               result_after_close_fee
        FROM futures_trade_stats_trades
        ORDER BY id
        """
    )
    trades: list[StoredTrade] = []
    for trade_row in trade_rows:
        trades.append(
            StoredTrade(
                ticker=as_text(trade_row[0]),
                side=as_text(trade_row[1]),
                closed_by=as_text(trade_row[2]),
                closed_at=as_datetime(trade_row[3]),
                result_before_fee=as_decimal(trade_row[4]),
                close_fee=as_decimal(trade_row[5]),
                result_after_close_fee=as_decimal(trade_row[6]),
            )
        )
    return TradeStatsRecord(
        updated_at=as_datetime(row[0]),
        currency=as_text(row[1]) or "USDT",
        period_requested_days=as_int(row[2]),
        period_from=as_datetime(row[3]),
        period_to=as_datetime(row[4]),
        closed_trades=as_int(row[5]),
        in_profit_after_close_fee=as_int(row[6]),
        at_loss_after_close_fee=as_int(row[7]),
        result_before_fees=as_decimal(row[8]),
        fees=as_decimal(row[9]),
        result_after_fees=as_decimal(row[10]),
        funding=as_decimal(row[11]),
        result_after_fees_and_funding=as_decimal(row[12]),
        trades=trades,
    )


def save_trade_stats(record: TradeStatsRecord) -> None:
    with db_cursor() as cursor:
        cursor.execute(
            """
            INSERT INTO futures_trade_stats (
              id, updated_at, currency, period_requested_days, period_from, period_to,
              closed_trades, in_profit_after_close_fee, at_loss_after_close_fee,
              result_before_fees, fees, result_after_fees, funding,
              result_after_fees_and_funding
            ) VALUES (1, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (id) DO UPDATE SET
              updated_at = EXCLUDED.updated_at,
              currency = EXCLUDED.currency,
              period_requested_days = EXCLUDED.period_requested_days,
              period_from = EXCLUDED.period_from,
              period_to = EXCLUDED.period_to,
              closed_trades = EXCLUDED.closed_trades,
              in_profit_after_close_fee = EXCLUDED.in_profit_after_close_fee,
              at_loss_after_close_fee = EXCLUDED.at_loss_after_close_fee,
              result_before_fees = EXCLUDED.result_before_fees,
              fees = EXCLUDED.fees,
              result_after_fees = EXCLUDED.result_after_fees,
              funding = EXCLUDED.funding,
              result_after_fees_and_funding = EXCLUDED.result_after_fees_and_funding
            """,
            (
                record.updated_at,
                record.currency,
                record.period_requested_days,
                record.period_from,
                record.period_to,
                record.closed_trades,
                record.in_profit_after_close_fee,
                record.at_loss_after_close_fee,
                record.result_before_fees,
                record.fees,
                record.result_after_fees,
                record.funding,
                record.result_after_fees_and_funding,
            ),
        )
        cursor.execute("DELETE FROM futures_trade_stats_trades")
        for trade in record.trades:
            cursor.execute(
                """
                INSERT INTO futures_trade_stats_trades (
                  ticker, side, closed_by, closed_at, result_before_fee, close_fee,
                  result_after_close_fee
                ) VALUES (%s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    trade.ticker,
                    trade.side,
                    trade.closed_by,
                    trade.closed_at,
                    trade.result_before_fee,
                    trade.close_fee,
                    trade.result_after_close_fee,
                ),
            )


def load_walt_tokens() -> WaltTokensRecord | None:
    row = fetch_one(
        """
        SELECT client_id, access_token, refresh_token, expires_at, scope, redirect_uri
        FROM futures_walt_tokens
        WHERE id = 1
        """
    )
    if row is None:
        return None
    expires_at = as_datetime(row[3])
    client_id = as_text(row[0])
    access_token = as_text(row[1])
    if client_id == "" or access_token == "" or expires_at is None:
        return None
    return WaltTokensRecord(
        client_id=client_id,
        access_token=access_token,
        refresh_token=as_text(row[2]),
        expires_at=expires_at,
        scope=as_text(row[4]),
        redirect_uri=as_text(row[5]),
    )


def save_walt_tokens(tokens: WaltTokensRecord) -> None:
    with db_cursor() as cursor:
        cursor.execute(
            """
            INSERT INTO futures_walt_tokens (
              id, client_id, access_token, refresh_token, expires_at, scope, redirect_uri
            ) VALUES (1, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (id) DO UPDATE SET
              client_id = EXCLUDED.client_id,
              access_token = EXCLUDED.access_token,
              refresh_token = EXCLUDED.refresh_token,
              expires_at = EXCLUDED.expires_at,
              scope = EXCLUDED.scope,
              redirect_uri = EXCLUDED.redirect_uri
            """,
            (
                tokens.client_id,
                tokens.access_token,
                tokens.refresh_token,
                tokens.expires_at,
                tokens.scope,
                tokens.redirect_uri,
            ),
        )


def load_pending_oauth() -> PendingOAuthRecord | None:
    row = fetch_one(
        """
        SELECT state, code_verifier, client_id, redirect_uri
        FROM futures_walt_oauth_pending
        WHERE id = 1
        """
    )
    if row is None:
        return None
    state = as_text(row[0])
    verifier = as_text(row[1])
    client_id = as_text(row[2])
    if state == "" or verifier == "" or client_id == "":
        return None
    return PendingOAuthRecord(
        state=state,
        code_verifier=verifier,
        client_id=client_id,
        redirect_uri=as_text(row[3]),
    )


def save_pending_oauth(pending: PendingOAuthRecord) -> None:
    with db_cursor() as cursor:
        cursor.execute(
            """
            INSERT INTO futures_walt_oauth_pending (
              id, state, code_verifier, client_id, redirect_uri
            ) VALUES (1, %s, %s, %s, %s)
            ON CONFLICT (id) DO UPDATE SET
              state = EXCLUDED.state,
              code_verifier = EXCLUDED.code_verifier,
              client_id = EXCLUDED.client_id,
              redirect_uri = EXCLUDED.redirect_uri
            """,
            (
                pending.state,
                pending.code_verifier,
                pending.client_id,
                pending.redirect_uri,
            ),
        )


def clear_pending_oauth() -> None:
    with db_cursor() as cursor:
        cursor.execute("DELETE FROM futures_walt_oauth_pending WHERE id = 1")


def order_from_row(row: tuple[object, ...]) -> OrderRecord:
    contract_id = as_int(row[2])
    return OrderRecord(
        order_id=as_text(row[0]),
        position_id=as_text(row[1]),
        contract_id=0 if contract_id is None else contract_id,
        symbol=as_text(row[3]),
        side=as_text(row[4]),
        category=as_text(row[5]),
        status=as_text(row[6]),
        leverage=as_decimal(row[7]),
        filled_at=as_datetime(row[8]),
        filled_price=as_decimal(row[9]),
        filled_quote=as_decimal(row[10]),
        margin_quote=as_decimal(row[11]),
        margin_returned=as_decimal(row[12]),
        pnl_quote=as_decimal(row[13]),
        fee_percent=as_decimal(row[14]),
        expected_fee=as_decimal(row[15]),
        actual_fee=as_decimal(row[16]),
        fee_delta=as_decimal(row[17]),
        matched=as_bool(row[18]),
        synced_at=as_datetime(row[19]),
    )


ORDER_COLUMNS = """
  order_id, position_id, contract_id, symbol, side, category, status,
  leverage, filled_at, filled_price, filled_quote, margin_quote,
  margin_returned, pnl_quote, fee_percent, expected_fee, actual_fee,
  fee_delta, matched, synced_at
"""


def save_order(order: OrderRecord) -> None:
    with db_cursor() as cursor:
        cursor.execute(
            f"""
            INSERT INTO futures_orders ({ORDER_COLUMNS})
            VALUES (
              %s, %s, %s, %s, %s, %s, %s,
              %s, %s, %s, %s, %s,
              %s, %s, %s, %s, %s,
              %s, %s, %s
            )
            ON CONFLICT (order_id) DO UPDATE SET
              position_id = EXCLUDED.position_id,
              contract_id = EXCLUDED.contract_id,
              symbol = EXCLUDED.symbol,
              side = EXCLUDED.side,
              category = EXCLUDED.category,
              status = EXCLUDED.status,
              leverage = EXCLUDED.leverage,
              filled_at = EXCLUDED.filled_at,
              filled_price = EXCLUDED.filled_price,
              filled_quote = EXCLUDED.filled_quote,
              margin_quote = EXCLUDED.margin_quote,
              margin_returned = EXCLUDED.margin_returned,
              pnl_quote = EXCLUDED.pnl_quote,
              fee_percent = EXCLUDED.fee_percent,
              expected_fee = EXCLUDED.expected_fee,
              actual_fee = EXCLUDED.actual_fee,
              fee_delta = EXCLUDED.fee_delta,
              matched = EXCLUDED.matched,
              synced_at = EXCLUDED.synced_at
            """,
            (
                order.order_id,
                order.position_id,
                order.contract_id,
                order.symbol,
                order.side,
                order.category,
                order.status,
                order.leverage,
                order.filled_at,
                order.filled_price,
                order.filled_quote,
                order.margin_quote,
                order.margin_returned,
                order.pnl_quote,
                order.fee_percent,
                order.expected_fee,
                order.actual_fee,
                order.fee_delta,
                order.matched,
                order.synced_at,
            ),
        )


def list_orders(symbol: str) -> list[OrderRecord]:
    if symbol == "":
        rows = fetch_all(
            f"SELECT {ORDER_COLUMNS} FROM futures_orders ORDER BY filled_at DESC"
        )
    else:
        rows = fetch_all(
            f"""
            SELECT {ORDER_COLUMNS}
            FROM futures_orders
            WHERE symbol = %s
            ORDER BY filled_at DESC
            """,
            (symbol.upper(),),
        )
    orders: list[OrderRecord] = []
    for row in rows:
        orders.append(order_from_row(row))
    return orders


def orders_count() -> int:
    row = fetch_one("SELECT COUNT(*) FROM futures_orders")
    if row is None:
        return 0
    count = as_int(row[0])
    return 0 if count is None else count


@dataclass
class IndicatorPeriodScore:
    symbol: str
    candle_open_time: datetime
    indicator_name: str
    long_ok: bool
    short_ok: bool
    change_pct: Decimal
    horizon_candles: int


@dataclass
class IndicatorScoreRun:
    checked_at: datetime
    horizon_candles: int


def as_bool(value: object) -> bool | None:
    if isinstance(value, bool):
        return value
    return None


def pad_iso_fraction(match: re.Match[str]) -> str:
    return match.group(1) + "." + match.group(2)[:6].ljust(6, "0")


def normalize_iso(text: str) -> str:
    """Привести ISO-время к виду, который понимает fromisoformat в Python 3.8."""
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    return ISO_FRACTION.sub(pad_iso_fraction, text, count=1)


def as_datetime(value: object) -> datetime | None:
    if isinstance(value, datetime):
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, Decimal):
        return as_datetime(float(value))
    if isinstance(value, (int, float)):
        seconds = float(value)
        if seconds > 1_000_000_000_000:
            seconds = seconds / 1000.0
        return datetime.fromtimestamp(seconds, tz=timezone.utc)
    if not isinstance(value, str):
        return None
    text = value.strip()
    if text == "":
        return None
    text = normalize_iso(text)
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        parsed = None
        for stamp_format in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M"):
            try:
                parsed = datetime.strptime(text, stamp_format)
                break
            except ValueError:
                continue
        if parsed is None:
            return None
        return parsed.replace(tzinfo=MSK)
    if parsed.tzinfo is None:
        if "T" in text:
            return parsed.replace(tzinfo=timezone.utc)
        return parsed.replace(tzinfo=MSK)
    return parsed


def iso_text(value: datetime | None) -> str:
    if value is None:
        return ""
    utc = value.astimezone(timezone.utc)
    text = utc.isoformat()
    if text.endswith("+00:00"):
        return text[:-6] + "Z"
    return text


def load_scored_period_keys(horizon_candles: int) -> set[tuple[str, datetime]]:
    rows = fetch_all(
        """
        SELECT symbol, candle_open_time
        FROM futures_indicator_period_scores
        WHERE horizon_candles = %s
        GROUP BY symbol, candle_open_time
        """,
        (horizon_candles,),
    )
    keys: set[tuple[str, datetime]] = set()
    for row in rows:
        moment = as_datetime(row[1])
        symbol = as_text(row[0]).upper()
        if symbol == "" or moment is None:
            continue
        keys.add((symbol, moment))
    return keys


def latest_indicator_periods(horizon_candles: int) -> dict[str, datetime]:
    rows = fetch_all(
        """
        SELECT symbol, MAX(candle_open_time)
        FROM futures_indicator_period_scores
        WHERE horizon_candles = %s
        GROUP BY symbol
        """,
        (horizon_candles,),
    )
    latest: dict[str, datetime] = {}
    for row in rows:
        moment = as_datetime(row[1])
        symbol = as_text(row[0]).upper()
        if symbol == "" or moment is None:
            continue
        latest[symbol] = moment
    return latest


def save_indicator_period_scores(scores: list[IndicatorPeriodScore]) -> None:
    if not scores:
        return
    with db_cursor() as cursor:
        cursor.executemany(
            """
            INSERT INTO futures_indicator_period_scores (
              symbol, candle_open_time, indicator_name, long_ok, short_ok,
              change_pct, horizon_candles
            ) VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (symbol, candle_open_time, indicator_name) DO UPDATE SET
              long_ok = EXCLUDED.long_ok,
              short_ok = EXCLUDED.short_ok,
              change_pct = EXCLUDED.change_pct,
              horizon_candles = EXCLUDED.horizon_candles
            """,
            [
                (
                    item.symbol,
                    item.candle_open_time,
                    item.indicator_name,
                    item.long_ok,
                    item.short_ok,
                    item.change_pct,
                    item.horizon_candles,
                )
                for item in scores
            ],
        )


def delete_indicator_period_scores_before(symbol: str, oldest: datetime) -> None:
    with db_cursor() as cursor:
        cursor.execute(
            """
            DELETE FROM futures_indicator_period_scores
            WHERE symbol = %s AND candle_open_time < %s
            """,
            (symbol, oldest),
        )


def delete_other_indicator_horizons(horizon_candles: int) -> None:
    with db_cursor() as cursor:
        cursor.execute(
            """
            DELETE FROM futures_indicator_period_scores
            WHERE horizon_candles <> %s
            """,
            (horizon_candles,),
        )


def load_indicator_period_scores(horizon_candles: int) -> list[IndicatorPeriodScore]:
    rows = fetch_all(
        """
        SELECT symbol, candle_open_time, indicator_name, long_ok, short_ok,
               change_pct, horizon_candles
        FROM futures_indicator_period_scores
        WHERE horizon_candles = %s
        """,
        (horizon_candles,),
    )
    scores: list[IndicatorPeriodScore] = []
    for row in rows:
        moment = as_datetime(row[1])
        long_ok = as_bool(row[3])
        short_ok = as_bool(row[4])
        change_pct = as_decimal(row[5])
        horizon = as_int(row[6])
        symbol = as_text(row[0]).upper()
        name = as_text(row[2])
        if (
            symbol == ""
            or name == ""
            or moment is None
            or long_ok is None
            or short_ok is None
            or change_pct is None
            or horizon is None
        ):
            continue
        scores.append(
            IndicatorPeriodScore(
                symbol=symbol,
                candle_open_time=moment,
                indicator_name=name,
                long_ok=long_ok,
                short_ok=short_ok,
                change_pct=change_pct,
                horizon_candles=horizon,
            )
        )
    return scores


def load_indicator_score_run() -> IndicatorScoreRun | None:
    row = fetch_one(
        """
        SELECT checked_at, horizon_candles
        FROM futures_indicator_score_runs
        WHERE id = 1
        """
    )
    if row is None:
        return None
    checked_at = as_datetime(row[0])
    horizon = as_int(row[1])
    if checked_at is None or horizon is None:
        return None
    return IndicatorScoreRun(checked_at=checked_at, horizon_candles=horizon)


def save_indicator_score_run(run: IndicatorScoreRun) -> None:
    with db_cursor() as cursor:
        cursor.execute(
            """
            INSERT INTO futures_indicator_score_runs (id, checked_at, horizon_candles)
            VALUES (1, %s, %s)
            ON CONFLICT (id) DO UPDATE SET
              checked_at = EXCLUDED.checked_at,
              horizon_candles = EXCLUDED.horizon_candles
            """,
            (run.checked_at, run.horizon_candles),
        )


def fee_history_count() -> int:
    row = fetch_one("SELECT COUNT(*) FROM futures_fee_history")
    if row is None:
        return 0
    count = as_int(row[0])
    return 0 if count is None else count
