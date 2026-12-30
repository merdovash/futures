"""База сделок Walt и сверка комиссии.

Каждый ордер дублируется в PostgreSQL portal. Комиссия считается сразу по ставке
на дату ордера и сверяется с фактическим списанием или пополнением.
"""

from __future__ import annotations

import threading
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP

from futures_store import (
    OrderRecord,
    as_datetime,
    as_decimal,
    iso_text,
    json_number,
    list_orders,
    load_fee_history,
    save_order,
)
from walt_mcp import WaltMcpError, as_optional_int, as_text, call_tool, json_list, json_object, load_tokens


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
    leverage: Decimal | None
    filled_at: datetime | None
    filled_price: Decimal | None
    filled_quote: Decimal | None
    margin_quote: Decimal | None
    margin_returned: Decimal | None
    pnl_quote: Decimal | None
    fee_percent: Decimal
    expected_fee: Decimal
    actual_fee: Decimal | None
    fee_delta: Decimal | None
    matched: bool | None
    synced_at: datetime


def fee_history() -> list[tuple[datetime, Decimal]]:
    history: list[tuple[datetime, Decimal]] = []
    for record in load_fee_history():
        fee = as_decimal(record.fee_percent)
        start = record.effective_from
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
        return FeeCheck(percent, expected, None, None, None)
    delta = actual - expected
    matched = abs(delta) <= FEE_TOLERANCE
    return FeeCheck(percent, expected, actual, delta, matched)


def row_from_order(item: object, synced_at: datetime) -> LedgerRow | None:
    data = json_object(item)
    order_id = as_text(data.get("order_id"))
    symbol = as_text(data.get("contract_base_asset")).upper()
    contract_id = as_optional_int(data.get("contract_id"))
    if order_id == "" or symbol == "" or contract_id is None:
        return None
    position = json_object(data.get("position"))
    filled_at = as_datetime(data.get("filled_at")) or as_datetime(data.get("created_at"))
    when = filled_at or datetime.now(tz=timezone.utc)
    notional = as_decimal(data.get("filled_quote_amount"))
    price = as_decimal(data.get("filled_price"))
    if notional is None:
        size = as_decimal(data.get("filled_base_amount"))
        if price is not None and size is not None:
            notional = price * size
    if notional is None:
        notional = Decimal(0)
    actual = as_decimal(data.get("total_fee_charged"))
    if actual is None:
        actual = as_decimal(data.get("total_fee"))
    check = check_fee(notional, when, actual)
    pnl = as_decimal(data.get("pnl_quote_charged"))
    if pnl is None:
        pnl = as_decimal(data.get("pnl_quote"))
    return LedgerRow(
        order_id=order_id,
        position_id=as_text(position.get("id")),
        contract_id=contract_id,
        symbol=symbol,
        side=as_text(data.get("side")),
        category=as_text(data.get("category")),
        status=as_text(data.get("status")),
        leverage=as_decimal(data.get("leverage")),
        filled_at=filled_at,
        filled_price=price,
        filled_quote=notional,
        margin_quote=as_decimal(data.get("accounting_quote_amount")),
        margin_returned=as_decimal(data.get("margin_returned_amount")),
        pnl_quote=pnl,
        fee_percent=check.fee_percent,
        expected_fee=check.expected_fee,
        actual_fee=check.actual_fee,
        fee_delta=check.fee_delta,
        matched=check.matched,
        synced_at=synced_at,
    )


def save_row(row: LedgerRow) -> None:
    save_order(
        OrderRecord(
            order_id=row.order_id,
            position_id=row.position_id,
            contract_id=row.contract_id,
            symbol=row.symbol,
            side=row.side,
            category=row.category,
            status=row.status,
            leverage=row.leverage,
            filled_at=row.filled_at,
            filled_price=row.filled_price,
            filled_quote=row.filled_quote,
            margin_quote=row.margin_quote,
            margin_returned=row.margin_returned,
            pnl_quote=row.pnl_quote,
            fee_percent=row.fee_percent,
            expected_fee=row.expected_fee,
            actual_fee=row.actual_fee,
            fee_delta=row.fee_delta,
            matched=row.matched,
            synced_at=row.synced_at,
        )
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
    synced_at = datetime.now(tz=timezone.utc)
    rows: list[LedgerRow] = []
    for item in fetch_all_orders():
        row = row_from_order(item, synced_at)
        if row is not None:
            rows.append(row)
    with DB_LOCK:
        for row in rows:
            save_row(row)
    return len(rows)


def row_payload(row: OrderRecord) -> dict[str, object]:
    return {
        "order_id": row.order_id,
        "position_id": row.position_id,
        "symbol": row.symbol,
        "side": row.side,
        "category": row.category,
        "status": row.status,
        "leverage": json_number(row.leverage),
        "filled_at": iso_text(row.filled_at),
        "filled_price": json_number(row.filled_price),
        "filled_quote": json_number(row.filled_quote),
        "margin_quote": json_number(row.margin_quote),
        "margin_returned": json_number(row.margin_returned),
        "pnl_quote": json_number(row.pnl_quote),
        "fee_percent": json_number(row.fee_percent),
        "expected_fee": json_number(row.expected_fee),
        "actual_fee": json_number(row.actual_fee),
        "fee_delta": json_number(row.fee_delta),
        "matched": row.matched,
        "synced_at": iso_text(row.synced_at),
    }


def ledger_payload(symbol: str) -> dict[str, object]:
    with DB_LOCK:
        rows = [row_payload(item) for item in list_orders(symbol)]
    matched = 0
    mismatched = 0
    pending = 0
    charged = Decimal(0)
    credited = Decimal(0)
    expected = Decimal(0)
    for item in rows:
        status = item.get("matched")
        if status is True:
            matched += 1
        elif status is False:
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
        "expected_fee": json_number(expected),
        "charged_fee": json_number(charged),
        "credited_fee": json_number(credited),
    }


def sync_if_connected() -> None:
    if load_tokens() is None:
        return
    try:
        sync_orders()
    except WaltMcpError:
        return
