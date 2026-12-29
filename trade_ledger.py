"""Локальная база сделок Walt и сверка комиссии.

Каждый ордер дублируется в SQLite. Комиссия считается сразу по ставке
на дату ордера и сверяется с фактическим списанием или пополнением.
"""

from __future__ import annotations

import json
import sqlite3
import threading
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from pathlib import Path

from walt_mcp import WaltMcpError, as_optional_int, as_text, call_tool, json_list, json_object, load_tokens


ROOT = Path(__file__).resolve().parent
CACHE_DIR = ROOT / "cache"
DB_FILE = CACHE_DIR / "trades.sqlite"
FEE_FILE = ROOT / "platform_fee.json"
MSK = timezone(timedelta(hours=3))
FEE_TOLERANCE = Decimal("0.00001")
PAGE_LIMIT = 20
MAX_PAGES = 40
DB_LOCK = threading.Lock()


@dataclass
class FeeCheck:
    fee_percent: Decimal
    expected_fee: Decimal
    actual_fee: Decimal | None
    fee_delta: Decimal | None
    movement: str
    matched: bool | None


@dataclass
class LedgerRow:
    order_id: str
    position_id: str
    contract_id: int
    symbol: str
    side: str
    category: str
    status: str
    leverage: str
    filled_at: str
    filled_price: str
    filled_quote: str
    margin_quote: str
    margin_returned: str
    pnl_quote: str
    fee_percent: str
    expected_fee: str
    actual_fee: str
    fee_delta: str
    movement: str
    matched: str
    synced_at: str


def as_decimal(value: object) -> Decimal | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, Decimal):
        return value
    if isinstance(value, int):
        return Decimal(value)
    if isinstance(value, float):
        return Decimal(str(value))
    if isinstance(value, str) and value != "":
        try:
            return Decimal(value.replace(",", "."))
        except InvalidOperation:
            return None
    return None


def money_text(value: Decimal | None) -> str:
    if value is None:
        return ""
    return format(value.quantize(Decimal("0.000001"), rounding=ROUND_HALF_UP), "f")


def connect() -> sqlite3.Connection:
    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(DB_FILE)
    connection.row_factory = sqlite3.Row
    return connection


def ensure_schema(connection: sqlite3.Connection) -> None:
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS orders (
            order_id TEXT PRIMARY KEY,
            position_id TEXT NOT NULL,
            contract_id INTEGER NOT NULL,
            symbol TEXT NOT NULL,
            side TEXT NOT NULL,
            category TEXT NOT NULL,
            status TEXT NOT NULL,
            leverage TEXT NOT NULL,
            filled_at TEXT NOT NULL,
            filled_price TEXT NOT NULL,
            filled_quote TEXT NOT NULL,
            margin_quote TEXT NOT NULL,
            margin_returned TEXT NOT NULL,
            pnl_quote TEXT NOT NULL,
            fee_percent TEXT NOT NULL,
            expected_fee TEXT NOT NULL,
            actual_fee TEXT NOT NULL,
            fee_delta TEXT NOT NULL,
            movement TEXT NOT NULL,
            matched TEXT NOT NULL,
            synced_at TEXT NOT NULL
        )
        """
    )
    connection.commit()


def parse_when(value: str) -> datetime | None:
    text = value.strip()
    if text == "":
        return None
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=MSK)
    return parsed


def fee_history() -> list[tuple[datetime, Decimal]]:
    history: list[tuple[datetime, Decimal]] = []
    if FEE_FILE.exists():
        try:
            payload = json.loads(FEE_FILE.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            payload = None
        if isinstance(payload, dict):
            raw_history = payload.get("history")
            if isinstance(raw_history, list):
                for item in raw_history:
                    if not isinstance(item, dict):
                        continue
                    fee = as_decimal(item.get("fee_percent"))
                    start = parse_when(as_text(item.get("effective_from")))
                    if fee is None or start is None:
                        continue
                    history.append((start, fee))
    if not history:
        history.append((datetime(2026, 9, 29, tzinfo=MSK), Decimal("0.07")))
    history.sort(key=lambda item: item[0])
    return history


def fee_at(when: datetime, history: list[tuple[datetime, Decimal]]) -> Decimal:
    chosen = history[0][1]
    for start, fee in history:
        if start <= when:
            chosen = fee
    return chosen


def check_fee(notional: Decimal, when: datetime, actual: Decimal | None) -> FeeCheck:
    percent = fee_at(when, fee_history())
    expected = (notional * percent / Decimal(100)).quantize(
        Decimal("0.000001"),
        rounding=ROUND_HALF_UP,
    )
    if actual is None:
        return FeeCheck(percent, expected, None, None, "нет движения", None)
    delta = actual - expected
    if actual > 0:
        movement = "списание"
    elif actual < 0:
        movement = "пополнение"
    else:
        movement = "нет движения"
    matched = abs(delta) <= FEE_TOLERANCE
    return FeeCheck(percent, expected, actual, delta, movement, matched)


def row_from_order(item: object, synced_at: str) -> LedgerRow | None:
    data = json_object(item)
    order_id = as_text(data.get("order_id"))
    symbol = as_text(data.get("contract_base_asset")).upper()
    contract_id = as_optional_int(data.get("contract_id"))
    if order_id == "" or symbol == "" or contract_id is None:
        return None
    position = json_object(data.get("position"))
    filled_at = as_text(data.get("filled_at")) or as_text(data.get("created_at"))
    when = parse_when(filled_at) or datetime.now(tz=timezone.utc)
    notional = as_decimal(data.get("filled_quote_amount"))
    if notional is None:
        price = as_decimal(data.get("filled_price"))
        size = as_decimal(data.get("filled_base_amount"))
        if price is not None and size is not None:
            notional = price * size
    if notional is None:
        notional = Decimal(0)
    actual = as_decimal(data.get("total_fee_charged"))
    if actual is None:
        actual = as_decimal(data.get("total_fee"))
    check = check_fee(notional, when, actual)
    matched = ""
    if check.matched is True:
        matched = "совпало"
    elif check.matched is False:
        matched = "расхождение"
    else:
        matched = "ждёт факт"
    return LedgerRow(
        order_id=order_id,
        position_id=as_text(position.get("id")),
        contract_id=contract_id,
        symbol=symbol,
        side=as_text(data.get("side")),
        category=as_text(data.get("category")),
        status=as_text(data.get("status")),
        leverage=as_text(data.get("leverage")),
        filled_at=filled_at,
        filled_price=as_text(data.get("filled_price")),
        filled_quote=money_text(notional),
        margin_quote=as_text(data.get("accounting_quote_amount")),
        margin_returned=as_text(data.get("margin_returned_amount")),
        pnl_quote=as_text(data.get("pnl_quote_charged")) or as_text(data.get("pnl_quote")),
        fee_percent=format(check.fee_percent, "f"),
        expected_fee=money_text(check.expected_fee),
        actual_fee=money_text(check.actual_fee),
        fee_delta=money_text(check.fee_delta),
        movement=check.movement,
        matched=matched,
        synced_at=synced_at,
    )


def save_row(connection: sqlite3.Connection, row: LedgerRow) -> None:
    connection.execute(
        """
        INSERT INTO orders (
            order_id, position_id, contract_id, symbol, side, category, status,
            leverage, filled_at, filled_price, filled_quote, margin_quote,
            margin_returned, pnl_quote, fee_percent, expected_fee, actual_fee,
            fee_delta, movement, matched, synced_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(order_id) DO UPDATE SET
            position_id=excluded.position_id,
            contract_id=excluded.contract_id,
            symbol=excluded.symbol,
            side=excluded.side,
            category=excluded.category,
            status=excluded.status,
            leverage=excluded.leverage,
            filled_at=excluded.filled_at,
            filled_price=excluded.filled_price,
            filled_quote=excluded.filled_quote,
            margin_quote=excluded.margin_quote,
            margin_returned=excluded.margin_returned,
            pnl_quote=excluded.pnl_quote,
            fee_percent=excluded.fee_percent,
            expected_fee=excluded.expected_fee,
            actual_fee=excluded.actual_fee,
            fee_delta=excluded.fee_delta,
            movement=excluded.movement,
            matched=excluded.matched,
            synced_at=excluded.synced_at
        """,
        (
            row.order_id,
            row.position_id,
            row.contract_id,
            row.symbol,
            row.side,
            row.category,
            row.status,
            row.leverage,
            row.filled_at,
            row.filled_price,
            row.filled_quote,
            row.margin_quote,
            row.margin_returned,
            row.pnl_quote,
            row.fee_percent,
            row.expected_fee,
            row.actual_fee,
            row.fee_delta,
            row.movement,
            row.matched,
            row.synced_at,
        ),
    )


def fetch_all_orders() -> list[object]:
    collected: list[object] = []
    cursor = ""
    for _page in range(MAX_PAGES):
        arguments: dict[str, object] = {"limit": PAGE_LIMIT}
        if cursor != "":
            arguments["cursor"] = cursor
        payload = json_object(call_tool("perps_list_orders", arguments))
        for item in json_list(payload.get("orders")):
            collected.append(item)
        next_cursor = as_text(payload.get("next_cursor"))
        if next_cursor == "" or next_cursor == cursor:
            break
        cursor = next_cursor
    return collected


def sync_orders() -> int:
    if load_tokens() is None:
        return 0
    synced_at = datetime.now(tz=timezone.utc).astimezone(MSK).strftime("%Y-%m-%d %H:%M")
    rows: list[LedgerRow] = []
    for item in fetch_all_orders():
        row = row_from_order(item, synced_at)
        if row is not None:
            rows.append(row)
    with DB_LOCK:
        connection = connect()
        try:
            ensure_schema(connection)
            for row in rows:
                save_row(connection, row)
            connection.commit()
        finally:
            connection.close()
    return len(rows)


def row_payload(row: sqlite3.Row) -> dict[str, object]:
    return {
        "order_id": row["order_id"],
        "position_id": row["position_id"],
        "symbol": row["symbol"],
        "side": row["side"],
        "category": row["category"],
        "status": row["status"],
        "leverage": row["leverage"],
        "filled_at": row["filled_at"],
        "filled_price": row["filled_price"],
        "filled_quote": row["filled_quote"],
        "margin_quote": row["margin_quote"],
        "margin_returned": row["margin_returned"],
        "pnl_quote": row["pnl_quote"],
        "fee_percent": row["fee_percent"],
        "expected_fee": row["expected_fee"],
        "actual_fee": row["actual_fee"],
        "fee_delta": row["fee_delta"],
        "movement": row["movement"],
        "matched": row["matched"],
        "synced_at": row["synced_at"],
    }


def ledger_payload(symbol: str) -> dict[str, object]:
    with DB_LOCK:
        connection = connect()
        try:
            ensure_schema(connection)
            if symbol == "":
                cursor = connection.execute(
                    "SELECT * FROM orders ORDER BY filled_at DESC"
                )
            else:
                cursor = connection.execute(
                    "SELECT * FROM orders WHERE symbol = ? ORDER BY filled_at DESC",
                    (symbol.upper(),),
                )
            rows = [row_payload(item) for item in cursor.fetchall()]
        finally:
            connection.close()
    matched = 0
    mismatched = 0
    pending = 0
    charged = Decimal(0)
    credited = Decimal(0)
    expected = Decimal(0)
    for item in rows:
        status = as_text(item.get("matched"))
        if status == "совпало":
            matched += 1
        elif status == "расхождение":
            mismatched += 1
        else:
            pending += 1
        actual = as_decimal(item.get("actual_fee"))
        plan = as_decimal(item.get("expected_fee"))
        if plan is not None:
            expected += plan
        if actual is None:
            continue
        if actual > 0:
            charged += actual
        elif actual < 0:
            credited += abs(actual)
    return {
        "symbol": symbol.upper(),
        "orders": rows,
        "count": len(rows),
        "matched": matched,
        "mismatched": mismatched,
        "pending": pending,
        "expected_fee": money_text(expected),
        "charged_fee": money_text(charged),
        "credited_fee": money_text(credited),
    }


def sync_if_connected() -> None:
    if load_tokens() is None:
        return
    try:
        sync_orders()
    except WaltMcpError:
        return
