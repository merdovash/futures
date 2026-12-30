"""Миграции PostgreSQL для futures и разовый импорт старых файлов."""

from __future__ import annotations

import json
import sqlite3
import sys
from decimal import Decimal
from pathlib import Path

from futures_db import DatabaseError, db_cursor, fetch_all, fetch_one
from futures_store import (
    FeeRecord,
    OrderRecord,
    PendingOAuthRecord,
    PositionsState,
    RiskOverride,
    StoredPosition,
    StoredTrade,
    TradeStatsRecord,
    WaltTokensRecord,
    as_datetime,
    as_decimal,
    fee_history_count,
    load_indicator_settings,
    orders_count,
    save_fee_history,
    save_indicator_settings,
    save_order,
    save_pending_oauth,
    save_positions_state,
    save_risk_overrides,
    save_trade_stats,
    save_walt_tokens,
)

ROOT = Path(__file__).resolve().parent
MIGRATIONS_DIR = ROOT / "migrations"
CACHE_DIR = ROOT / "cache"


def applied_ids() -> set[str]:
    rows = fetch_all("SELECT id FROM futures_schema_migrations")
    ids: set[str] = set()
    for row in rows:
        if isinstance(row[0], str):
            ids.add(row[0])
    return ids


def apply_migrations() -> list[str]:
    with db_cursor() as cursor:
        cursor.execute(
            """
            CREATE TABLE IF NOT EXISTS futures_schema_migrations (
              id TEXT PRIMARY KEY,
              applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
            )
            """
        )
    done = applied_ids()
    files = sorted(path.name for path in MIGRATIONS_DIR.glob("*.sql"))
    applied: list[str] = []
    for name in files:
        if name in done:
            continue
        sql = (MIGRATIONS_DIR / name).read_text(encoding="utf-8")
        with db_cursor() as cursor:
            cursor.execute(sql)
            cursor.execute(
                "INSERT INTO futures_schema_migrations (id) VALUES (%s)",
                (name,),
            )
        applied.append(name)
        print(f"Applied {name}")
    if not applied:
        print("No new migrations")
    return applied


def json_object(value: object) -> dict[str, object]:
    if not isinstance(value, dict):
        return {}
    result: dict[str, object] = {}
    for key, item in value.items():
        if isinstance(key, str):
            result[key] = item
    return result


def as_text(value: object) -> str:
    if isinstance(value, str):
        return value
    if value is None or isinstance(value, bool):
        return ""
    if isinstance(value, (int, float)):
        return str(value)
    return ""


def as_int(value: object) -> int | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float) and value.is_integer():
        return int(value)
    if isinstance(value, str) and value != "":
        try:
            return int(value)
        except ValueError:
            return None
    return None


def as_float(value: object) -> float | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str) and value != "":
        try:
            return float(value)
        except ValueError:
            return None
    return None


def nested_auto_close(auto_close: dict[str, object], key: str) -> dict[str, object]:
    return json_object(auto_close.get(key))


def position_from_import(item: object) -> StoredPosition | None:
    record = json_object(item)
    symbol = as_text(record.get("symbol")).upper()
    side = as_text(record.get("side"))
    contract_id = as_int(record.get("contract_id"))
    if symbol == "" or side not in {"long", "short"} or contract_id is None:
        return None
    auto_close = json_object(record.get("auto_close"))
    take = nested_auto_close(auto_close, "take_profit")
    stop = nested_auto_close(auto_close, "stop_loss")
    take_price = as_decimal(auto_close.get("take_profit_price"))
    if take_price is None:
        take_price = as_decimal(take.get("trigger_price_quote"))
    stop_price = as_decimal(auto_close.get("stop_loss_price"))
    if stop_price is None:
        stop_price = as_decimal(stop.get("trigger_price_quote"))
    take_trigger = as_decimal(take.get("trigger_price_quote"))
    stop_trigger = as_decimal(stop.get("trigger_price_quote"))
    return StoredPosition(
        symbol=symbol,
        contract_id=contract_id,
        side=side,
        status=as_text(record.get("status")) or "open",
        leverage=as_decimal(record.get("leverage")),
        value_base=as_decimal(record.get("value_base")),
        margin_quote=as_decimal(record.get("margin_quote")),
        avg_entry_price=as_decimal(record.get("avg_entry_price")),
        liquidation_price=as_decimal(record.get("liquidation_price")),
        funding_paid_quote=as_decimal(record.get("funding_paid_quote")),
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


def money_or_none(value: object) -> Decimal | None:
    return as_decimal(value)


def matched_from_import(value: object) -> bool | None:
    if isinstance(value, bool):
        return value
    if value == "совпало":
        return True
    if value == "расхождение":
        return False
    return None


def read_json_file(path: Path) -> object | None:
    if not path.is_file():
        return None
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None


def import_fee_history() -> None:
    if fee_history_count() > 0:
        return
    payload = read_json_file(ROOT / "platform_fee.json")
    data = json_object(payload)
    raw_history = data.get("history")
    history: list[FeeRecord] = []
    if isinstance(raw_history, list):
        for item in raw_history:
            record = json_object(item)
            fee = record.get("fee_percent")
            effective_from = as_datetime(record.get("effective_from"))
            fee_value = as_decimal(fee)
            if fee_value is not None and effective_from is not None:
                saved = as_datetime(record.get("saved_at")) or as_datetime(record.get("saved_at_msk"))
                history.append(
                    FeeRecord(
                        fee_percent=fee_value,
                        effective_from=effective_from,
                        saved_at=saved if saved is not None else effective_from,
                    )
                )
    if history:
        save_fee_history(history)
        print("Imported platform_fee.json")


def import_indicator_settings() -> None:
    current = load_indicator_settings()
    if current.disabled or current.inverted:
        return
    row = fetch_one("SELECT id FROM futures_indicator_settings WHERE id = 1")
    if row is not None:
        return
    payload = read_json_file(ROOT / "disabled_indicators.json")
    data = json_object(payload)
    disabled: list[str] = []
    inverted: list[str] = []
    raw_disabled = data.get("disabled")
    raw_inverted = data.get("inverted")
    if isinstance(raw_disabled, list):
        for item in raw_disabled:
            if isinstance(item, str) and item != "":
                disabled.append(item)
    if isinstance(raw_inverted, list):
        for item in raw_inverted:
            if isinstance(item, str) and item != "":
                inverted.append(item)
    if disabled or inverted or payload is not None:
        save_indicator_settings(disabled, inverted)
        print("Imported disabled_indicators.json")


def import_risk_overrides() -> None:
    row = fetch_one("SELECT COUNT(*) FROM futures_risk_overrides")
    if row is not None and isinstance(row[0], int) and row[0] > 0:
        return
    payload = read_json_file(ROOT / "risk_overrides.json")
    data = json_object(payload)
    overrides: list[RiskOverride] = []
    for symbol, item in data.items():
        record = json_object(item)
        leverage = record.get("leverage")
        take_profit = record.get("take_profit_pct")
        stop = record.get("stop_pct")
        take_profit_value = as_decimal(take_profit)
        stop_value = as_decimal(stop)
        if (
            symbol != ""
            and isinstance(leverage, int)
            and take_profit_value is not None
            and stop_value is not None
        ):
            overrides.append(
                RiskOverride(
                    symbol=symbol.upper(),
                    leverage=leverage,
                    take_profit_pct=take_profit_value,
                    stop_pct=stop_value,
                )
            )
    if overrides:
        save_risk_overrides(overrides)
        print("Imported risk_overrides.json")


def import_positions() -> None:
    row = fetch_one("SELECT id FROM futures_positions_state WHERE id = 1")
    if row is not None:
        return
    payload = read_json_file(CACHE_DIR / "agent_positions.json")
    data = json_object(payload)
    raw_positions = data.get("positions")
    positions: list[StoredPosition] = []
    if isinstance(raw_positions, list):
        for item in raw_positions:
            position = position_from_import(item)
            if position is not None:
                positions.append(position)
    updated = as_datetime(data.get("updated_at")) or as_datetime(data.get("updated_at_unix"))
    if updated is None:
        updated = as_datetime(data.get("updated_at_msk"))
    if payload is None:
        return
    save_positions_state(
        PositionsState(
            updated_at=updated,
            positions=positions,
        )
    )
    print("Imported agent_positions.json")


def import_trade_stats() -> None:
    row = fetch_one("SELECT id FROM futures_trade_stats WHERE id = 1")
    if row is not None:
        return
    payload = read_json_file(CACHE_DIR / "agent_trade_stats.json")
    data = json_object(payload)
    if not data:
        return
    period = json_object(data.get("period"))
    totals = json_object(data.get("totals"))
    raw_trades = data.get("trades")
    trades: list[StoredTrade] = []
    if isinstance(raw_trades, list):
        for item in raw_trades:
            record = json_object(item)
            ticker = as_text(record.get("ticker")).upper()
            if ticker == "":
                continue
            trades.append(
                StoredTrade(
                    ticker=ticker,
                    side=as_text(record.get("side")),
                    closed_by=as_text(record.get("closed_by")),
                    closed_at=as_datetime(record.get("closed_at")),
                    result_before_fee=as_decimal(record.get("result_before_fee")),
                    close_fee=as_decimal(record.get("close_fee")),
                    result_after_close_fee=as_decimal(record.get("result_after_close_fee")),
                )
            )
    currency = data.get("currency")
    save_trade_stats(
        TradeStatsRecord(
            updated_at=as_datetime(data.get("updated_at")) or as_datetime(data.get("updated_at_msk")),
            currency=currency if isinstance(currency, str) and currency != "" else "USDT",
            period_requested_days=as_int(period.get("requested_days")),
            period_from=as_datetime(period.get("from")),
            period_to=as_datetime(period.get("to")),
            closed_trades=as_int(totals.get("closed_trades")),
            in_profit_after_close_fee=as_int(totals.get("in_profit_after_close_fee")),
            at_loss_after_close_fee=as_int(totals.get("at_loss_after_close_fee")),
            result_before_fees=as_decimal(totals.get("result_before_fees")),
            fees=as_decimal(totals.get("fees")),
            result_after_fees=as_decimal(totals.get("result_after_fees")),
            funding=money_or_none(totals.get("funding")),
            result_after_fees_and_funding=money_or_none(totals.get("result_after_fees_and_funding")),
            trades=trades,
        )
    )
    print("Imported agent_trade_stats.json")


def import_walt_tokens() -> None:
    row = fetch_one("SELECT id FROM futures_walt_tokens WHERE id = 1")
    if row is not None:
        return
    payload = read_json_file(CACHE_DIR / "walt_oauth.json")
    data = json_object(payload)
    client_id = data.get("client_id")
    access_token = data.get("access_token")
    expires_at = data.get("expires_at")
    if not isinstance(client_id, str) or not isinstance(access_token, str):
        return
    expires_moment = as_datetime(expires_at)
    if expires_moment is None:
        return
    refresh = data.get("refresh_token")
    scope = data.get("scope")
    redirect = data.get("redirect_uri")
    save_walt_tokens(
        WaltTokensRecord(
            client_id=client_id,
            access_token=access_token,
            refresh_token=refresh if isinstance(refresh, str) else "",
            expires_at=expires_moment,
            scope=scope if isinstance(scope, str) else "",
            redirect_uri=redirect if isinstance(redirect, str) else "",
        )
    )
    print("Imported walt_oauth.json")


def import_pending_oauth() -> None:
    row = fetch_one("SELECT id FROM futures_walt_oauth_pending WHERE id = 1")
    if row is not None:
        return
    payload = read_json_file(CACHE_DIR / "walt_oauth_pending.json")
    data = json_object(payload)
    state = data.get("state")
    verifier = data.get("code_verifier")
    client_id = data.get("client_id")
    if not isinstance(state, str) or not isinstance(verifier, str) or not isinstance(client_id, str):
        return
    redirect = data.get("redirect_uri")
    save_pending_oauth(
        PendingOAuthRecord(
            state=state,
            code_verifier=verifier,
            client_id=client_id,
            redirect_uri=redirect if isinstance(redirect, str) else "",
        )
    )
    print("Imported walt_oauth_pending.json")


def import_orders() -> None:
    if orders_count() > 0:
        return
    db_file = CACHE_DIR / "trades.sqlite"
    if not db_file.is_file():
        return
    connection = sqlite3.connect(db_file)
    try:
        cursor = connection.execute(
            """
            SELECT order_id, position_id, contract_id, symbol, side, category, status,
                   leverage, filled_at, filled_price, filled_quote, margin_quote,
                   margin_returned, pnl_quote, fee_percent, expected_fee, actual_fee,
                   fee_delta, matched, synced_at
            FROM orders
            """
        )
        rows = cursor.fetchall()
    except sqlite3.Error:
        return
    finally:
        connection.close()
    imported = 0
    for row in rows:
        contract_id = row[2] if isinstance(row[2], int) else 0
        save_order(
            OrderRecord(
                order_id=str(row[0]),
                position_id=str(row[1]),
                contract_id=contract_id,
                symbol=str(row[3]),
                side=str(row[4]),
                category=str(row[5]),
                status=str(row[6]),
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
                matched=matched_from_import(row[18]),
                synced_at=as_datetime(row[19]),
            )
        )
        imported += 1
    if imported:
        print(f"Imported {imported} orders from trades.sqlite")


def migrate() -> None:
    apply_migrations()
    import_fee_history()
    import_indicator_settings()
    import_risk_overrides()
    import_positions()
    import_trade_stats()
    import_walt_tokens()
    import_pending_oauth()
    import_orders()


def main() -> int:
    try:
        migrate()
    except (DatabaseError, OSError) as error:
        print(str(error), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
