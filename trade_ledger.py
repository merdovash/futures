"""База сделок Walt и сверка комиссии.

Каждый ордер дублируется в PostgreSQL portal. Комиссия считается сразу по ставке
на дату ордера и сверяется с фактическим списанием или пополнением.
Завершённые ордера повторно не запрашиваются. Здесь же копятся закрытые сделки
и позиции и обновляется статистика операций.
"""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP

import app_log as log
from futures_store import (
    ClosedPosition,
    HistorySyncState,
    OrderRecord,
    StoredTrade,
    TradeStatsRecord,
    as_datetime,
    as_decimal,
    iso_text,
    json_number,
    list_orders,
    load_closed_positions,
    load_closed_trades,
    load_fee_history,
    load_history_sync,
    load_positions_state,
    mark_order_checked,
    replace_closed_trades,
    save_closed_positions,
    save_orders,
    save_orders_sync,
    save_stats_sync,
    save_trade_stats,
    settled_order_ids,
    unsettled_order_ids,
)
from walt_mcp import WaltMcpError, as_optional_int, as_text, call_tool, json_list, json_object, load_tokens


MSK = timezone(timedelta(hours=3))
FEE_TOLERANCE = Decimal("0.00001")
PAGE_LIMIT = 20
MAX_PAGES = 200
RECHECK_LIMIT = 10
SYNC_OVERLAP = timedelta(minutes=10)
SETTLEMENT_WAIT = timedelta(hours=1)
FILLED_STATUSES = frozenset({"filled", "partially_filled"})
FINAL_STATUSES = FILLED_STATUSES | frozenset({"failed", "canceled"})
STATS_DAYS = 7
BACKFILL_DAYS = 30
TRADES_LIMIT = 100
STATS_TTL = timedelta(hours=1)
STATS_RETRY = timedelta(minutes=5)
STATS_RECHECK = timedelta(minutes=1)
STATS_LOOP_SECONDS = 30
HISTORY_PERIODS = (30, 90, None)
DB_LOCK = threading.Lock()
SYNC_LOCK = threading.Lock()
STATS_LOCK = threading.Lock()
_stats_due = False
_stats_failed_at: datetime | None = None
_stats_recheck_at: datetime | None = None


@dataclass
class FeeCheck:
    fee_percent: Decimal
    expected_fee: Decimal
    actual_fee: Decimal | None
    fee_delta: Decimal | None
    matched: bool | None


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


def check_fee(
    notional: Decimal,
    when: datetime,
    actual: Decimal | None,
    history: list[tuple[datetime, Decimal]],
) -> FeeCheck:
    percent = fee_at(when, history)
    expected = (notional * percent / Decimal(100)).quantize(
        Decimal("0.000001"),
        rounding=ROUND_HALF_UP,
    )
    if actual is None:
        return FeeCheck(percent, expected, None, None, None)
    delta = actual - expected
    matched = abs(delta) <= FEE_TOLERANCE
    return FeeCheck(percent, expected, actual, delta, matched)


def charged_or_planned(data: dict[str, object], name: str) -> Decimal | None:
    charged = as_decimal(data.get(name + "_charged"))
    if charged is not None:
        return charged
    return as_decimal(data.get(name))


def order_settled(data: dict[str, object], when: datetime, now: datetime) -> bool:
    status = as_text(data.get("status"))
    if status not in FINAL_STATUSES:
        return False
    if status not in FILLED_STATUSES or now - when >= SETTLEMENT_WAIT:
        return True
    if as_decimal(data.get("total_fee_charged")) is None:
        return False
    pnl_pending = (
        as_decimal(data.get("pnl_quote")) is not None
        and as_decimal(data.get("pnl_quote_charged")) is None
    )
    return not pnl_pending


def row_from_order(
    item: object,
    synced_at: datetime,
    history: list[tuple[datetime, Decimal]],
) -> OrderRecord | None:
    data = json_object(item)
    order_id = as_text(data.get("order_id"))
    symbol = as_text(data.get("contract_base_asset")).upper()
    contract_id = as_optional_int(data.get("contract_id"))
    if order_id == "" or symbol == "" or contract_id is None:
        return None
    position = json_object(data.get("position"))
    created_at = as_datetime(data.get("created_at"))
    filled_at = as_datetime(data.get("filled_at")) or created_at
    when = filled_at or synced_at
    notional = as_decimal(data.get("filled_quote_amount"))
    price = as_decimal(data.get("filled_price"))
    size = as_decimal(data.get("filled_base_amount"))
    if notional is None:
        if price is not None and size is not None:
            notional = price * size
    if notional is None:
        notional = Decimal(0)
    actual = charged_or_planned(data, "total_fee")
    check = check_fee(notional, when, actual, history)
    return OrderRecord(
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
        pnl_quote=charged_or_planned(data, "pnl_quote"),
        fee_percent=check.fee_percent,
        expected_fee=check.expected_fee,
        actual_fee=actual,
        fee_delta=check.fee_delta,
        matched=check.matched,
        synced_at=synced_at,
        order_type=as_text(data.get("type")),
        requested_size=as_decimal(data.get("base_size")),
        requested_price=as_decimal(data.get("base_price")),
        accounting_base=as_decimal(data.get("accounting_base_amount")),
        filled_base=size,
        trigger_price=as_decimal(data.get("trigger_price_quote")),
        limit_price=as_decimal(data.get("limit_price_quote")),
        valid_to=as_datetime(data.get("valid_to")),
        roi=as_decimal(data.get("roi")),
        venue_fee=charged_or_planned(data, "venue_fee"),
        integrator_fee=charged_or_planned(data, "integrator_fee"),
        liquidation_fee=charged_or_planned(data, "liquidation_fee"),
        created_at=created_at,
        updated_at=as_datetime(data.get("updated_at")),
        canceled_at=as_datetime(data.get("canceled_at")),
        sort_at=as_datetime(data.get("sort_ts")) or filled_at,
        settled=order_settled(data, when, synced_at),
    )


def closed_position_from_payload(item: object, synced_at: datetime) -> ClosedPosition | None:
    data = json_object(item)
    position_id = as_text(data.get("id"))
    contract_id = as_optional_int(data.get("contract_id"))
    symbol = as_text(data.get("contract_base_asset")).upper()
    if as_text(data.get("status")) != "closed":
        return None
    if position_id == "" or contract_id is None or symbol == "":
        return None
    return ClosedPosition(
        position_id=position_id,
        contract_id=contract_id,
        symbol=symbol,
        side=as_text(data.get("side")),
        leverage=as_decimal(data.get("leverage")),
        value_base=as_decimal(data.get("value_base")),
        margin_quote=as_decimal(data.get("margin_quote")),
        avg_entry_price=as_decimal(data.get("avg_entry_price")),
        close_price=as_decimal(data.get("close_price")),
        liquidation_price=as_decimal(data.get("liquidation_price")),
        funding_paid_quote=as_decimal(data.get("funding_paid_quote")),
        fee_quote=as_decimal(data.get("fee_quote")),
        opened_at=as_datetime(data.get("created_at")),
        closed_at=as_datetime(data.get("closed_at")) or as_datetime(data.get("updated_at")),
        synced_at=synced_at,
    )


def order_sort_time(item: object) -> datetime | None:
    data = json_object(item)
    return (
        as_datetime(data.get("sort_ts"))
        or as_datetime(data.get("filled_at"))
        or as_datetime(data.get("created_at"))
    )


def fetch_new_orders(state: HistorySyncState) -> list[object]:
    """Листать ордера от новых к старым, пока не дойдём до уже сохранённых."""
    collected: list[object] = []
    cursor = ""
    stop_before: datetime | None = None
    if state.orders_backfilled and state.orders_synced_until is not None:
        stop_before = state.orders_synced_until - SYNC_OVERLAP
    for _page in range(MAX_PAGES):
        arguments: dict[str, object] = {"limit": PAGE_LIMIT}
        if cursor != "":
            arguments["cursor"] = cursor
        payload = json_object(call_tool("perps_list_orders", arguments))
        page = json_list(payload.get("orders"))
        collected.extend(page)
        next_cursor = as_text(payload.get("next_cursor"))
        if next_cursor == "" or next_cursor == cursor:
            break
        if stop_before is not None and page:
            oldest = order_sort_time(page[-1])
            if oldest is not None and oldest < stop_before:
                break
        cursor = next_cursor
    return collected


def is_closing_order(order: OrderRecord) -> bool:
    return order.status in FILLED_STATUSES and order.pnl_quote is not None


def add_listed_closed_positions(positions: dict[str, ClosedPosition], synced_at: datetime) -> None:
    try:
        payload = json_object(call_tool("perps_list_positions", {"statuses": ["closed"]}))
    except WaltMcpError as error:
        log.error(error)
        return
    for item in json_list(payload.get("positions")):
        position = closed_position_from_payload(item, synced_at)
        if position is not None and position.position_id not in positions:
            positions[position.position_id] = position


def sync_orders() -> int:
    if load_tokens() is None:
        return 0
    with SYNC_LOCK:
        return sync_orders_locked()


def sync_orders_locked() -> int:
    synced_at = datetime.now(tz=timezone.utc)
    state = load_history_sync()
    items = fetch_new_orders(state)
    seen = {as_text(json_object(item).get("order_id")) for item in items}
    newest: datetime | None = None
    for item in items:
        moment = order_sort_time(item)
        if moment is not None and (newest is None or moment > newest):
            newest = moment

    if state.orders_backfilled:
        pending = unsettled_order_ids(RECHECK_LIMIT + len(seen))
        missing = [order_id for order_id in pending if order_id not in seen]
        for order_id in missing[:RECHECK_LIMIT]:
            try:
                payload = json_object(call_tool("perps_get_order", {"orderId": order_id}))
            except WaltMcpError as error:
                log.error(error)
                mark_order_checked(order_id, synced_at)
                continue
            items.append(payload.get("order"))

    known = settled_order_ids(list(seen))
    history = fee_history()
    rows: dict[str, OrderRecord] = {}
    positions: dict[str, ClosedPosition] = {}
    for item in items:
        row = row_from_order(item, synced_at, history)
        if row is None or row.order_id in known:
            continue
        rows[row.order_id] = row
        position = closed_position_from_payload(json_object(item).get("position"), synced_at)
        if position is not None and position.position_id not in positions:
            positions[position.position_id] = position

    executed = [row for row in rows.values() if row.status in FILLED_STATUSES]
    if not state.orders_backfilled or any(is_closing_order(row) for row in executed):
        add_listed_closed_positions(positions, synced_at)

    with DB_LOCK:
        save_closed_positions(list(positions.values()))
        save_orders(list(rows.values()))
        save_orders_sync(newest)
    if executed:
        request_stats_refresh()
    return len(rows)


def request_stats_refresh() -> None:
    global _stats_due
    _stats_due = True


def trade_from_result(item: object) -> StoredTrade | None:
    data = json_object(item)
    ticker = as_text(data.get("ticker")).upper()
    closed_at = as_datetime(data.get("closed_at"))
    if ticker == "" or closed_at is None:
        return None
    return StoredTrade(
        ticker=ticker,
        side=as_text(data.get("side")),
        closed_by=as_text(data.get("closed_by")),
        closed_at=closed_at,
        result_before_fee=as_decimal(data.get("result_before_fee")),
        close_fee=as_decimal(data.get("close_fee")),
        result_after_close_fee=as_decimal(data.get("result_after_close_fee")),
    )


def fetch_trade_results(days: int, synced_at: datetime) -> TradeStatsRecord:
    payload = json_object(
        call_tool("perps_trade_results", {"days": days, "tradesLimit": TRADES_LIMIT})
    )
    totals = json_object(payload.get("totals"))
    period = json_object(payload.get("period"))
    if not totals:
        raise WaltMcpError("Walt не вернул итоги периода.")
    trades: list[StoredTrade] = []
    for item in json_list(payload.get("trades")):
        trade = trade_from_result(item)
        if trade is not None:
            trades.append(trade)
    return TradeStatsRecord(
        updated_at=synced_at,
        currency=as_text(payload.get("currency")) or "USDT",
        period_requested_days=as_optional_int(period.get("requested_days")) or days,
        period_from=as_datetime(period.get("from")) or synced_at - timedelta(days=days),
        period_to=as_datetime(period.get("to")) or synced_at,
        closed_trades=as_optional_int(totals.get("closed_trades")),
        in_profit_after_close_fee=as_optional_int(totals.get("in_profit_after_close_fee")),
        at_loss_after_close_fee=as_optional_int(totals.get("at_loss_after_close_fee")),
        result_before_fees=as_decimal(totals.get("result_before_fees")),
        fees=as_decimal(totals.get("fees")),
        result_after_fees=as_decimal(totals.get("result_after_fees")),
        funding=as_decimal(totals.get("funding")),
        result_after_fees_and_funding=as_decimal(totals.get("result_after_fees_and_funding")),
        trades=trades,
    )


def archive_trades(record: TradeStatsRecord, last_sync: datetime | None) -> None:
    since = record.period_from
    if since is None:
        return
    total = record.closed_trades or 0
    if total > len(record.trades):
        # Walt отдал только последние сделки, более ранние не трогаем.
        moments = [trade.closed_at for trade in record.trades if trade.closed_at is not None]
        if not moments:
            return
        since = min(moments)
    continuous = last_sync is not None and last_sync >= since
    replace_closed_trades(since, record.trades, continuous)


def stats_refresh_needed(state: HistorySyncState, now: datetime) -> bool:
    if _stats_failed_at is not None and now - _stats_failed_at < STATS_RETRY:
        return False
    if _stats_due or state.stats_synced_at is None:
        return True
    if _stats_recheck_at is not None and now >= _stats_recheck_at:
        return True
    return now - state.stats_synced_at >= STATS_TTL


def refresh_trade_stats() -> None:
    """Обновить итоги за 7 дней и накопить закрытые сделки, если пора."""
    global _stats_due, _stats_failed_at, _stats_recheck_at
    now = datetime.now(tz=timezone.utc)
    if not stats_refresh_needed(load_history_sync(), now):
        return
    if load_tokens() is None:
        return
    first_sync = load_history_sync().stats_synced_at is None
    if not STATS_LOCK.acquire(blocking=first_sync):
        return
    try:
        state = load_history_sync()
        if not stats_refresh_needed(state, now):
            return
        after_trade = _stats_due
        recheck = _stats_recheck_at is not None
        _stats_due = False
        _stats_recheck_at = None
        try:
            with SYNC_LOCK:
                sync_orders_locked()
                if recheck:
                    late: dict[str, ClosedPosition] = {}
                    add_listed_closed_positions(late, now)
                    save_closed_positions(list(late.values()))
            after_trade = after_trade or _stats_due
            _stats_due = False
            last = state.stats_synced_at
            backfill: TradeStatsRecord | None = None
            if last is None or now - last > timedelta(days=STATS_DAYS - 1):
                backfill = fetch_trade_results(BACKFILL_DAYS, now)
            record = fetch_trade_results(STATS_DAYS, now)
        except (WaltMcpError, OSError) as error:
            log.error(error)
            _stats_failed_at = now
            _stats_due = _stats_due or after_trade
            return
        if backfill is not None:
            archive_trades(backfill, last)
            last = now
        archive_trades(record, last)
        save_trade_stats(record)
        save_stats_sync(now)
        _stats_failed_at = None
        if after_trade:
            _stats_recheck_at = now + STATS_RECHECK
    finally:
        STATS_LOCK.release()


def keep_trade_stats_fresh() -> None:
    """Фоновый цикл: копит историю, даже когда дашборд закрыт."""
    while True:
        try:
            with log.job_context("trade_stats_refresh", only_active=True):
                refresh_trade_stats()
        except Exception:
            pass  # Ошибку уже записал контекст задачи.
        time.sleep(STATS_LOOP_SECONDS)


def trade_from_order(order: OrderRecord, positions: dict[str, ClosedPosition]) -> StoredTrade:
    position = positions.get(order.position_id)
    before = order.pnl_quote or Decimal(0)
    fee = order.actual_fee or Decimal(0)
    return StoredTrade(
        ticker=order.symbol,
        side=position.side if position is not None else order.side,
        closed_by=order.category,
        closed_at=order.filled_at,
        result_before_fee=before,
        close_fee=fee,
        result_after_close_fee=before - fee,
    )


def calculated_stats(
    days: int | None,
    now: datetime,
    orders: list[OrderRecord],
    positions: dict[str, ClosedPosition],
    open_funding: Decimal,
    archived: list[StoredTrade],
    archive_from: datetime | None,
) -> TradeStatsRecord:
    """Расчётный итог по накопленным ордерам и позициям."""
    executed = [
        order for order in orders
        if order.status in FILLED_STATUSES and order.filled_at is not None
    ]
    if days is None:
        moments = [order.filled_at for order in executed if order.filled_at is not None]
        since = min(moments) if moments else now
    else:
        since = now - timedelta(days=days)
    chosen = [
        order for order in executed
        if order.filled_at is not None and order.filled_at >= since
    ]
    # За период, покрытый сделками Walt, берём их. Более ранние восстанавливаем из ордеров.
    trades = [
        trade for trade in archived
        if trade.closed_at is not None and trade.closed_at >= since
    ]
    for order in chosen:
        if not is_closing_order(order) or order.filled_at is None:
            continue
        if archive_from is None or order.filled_at < archive_from:
            trades.append(trade_from_order(order, positions))
    before = sum((trade.result_before_fee or Decimal(0) for trade in trades), Decimal(0))
    fees = sum((order.actual_fee or Decimal(0) for order in chosen), Decimal(0))
    funding = open_funding
    for position in positions.values():
        if position.funding_paid_quote is None:
            continue
        if days is None or (position.closed_at is not None and position.closed_at >= since):
            funding += position.funding_paid_quote
    results = [trade.result_after_close_fee or Decimal(0) for trade in trades]
    after = before - fees
    return TradeStatsRecord(
        updated_at=now,
        currency="USDT",
        period_requested_days=days,
        period_from=since,
        period_to=now,
        closed_trades=len(trades),
        in_profit_after_close_fee=sum(1 for value in results if value > 0),
        at_loss_after_close_fee=sum(1 for value in results if value < 0),
        result_before_fees=before,
        fees=fees,
        result_after_fees=after,
        funding=funding,
        result_after_fees_and_funding=after + funding,
        trades=trades,
    )


def history_stats() -> list[TradeStatsRecord]:
    state = load_history_sync()
    if state.stats_synced_at is None:
        return []
    with DB_LOCK:
        orders = list_orders("")
    positions = {item.position_id: item for item in load_closed_positions()}
    open_funding = sum(
        (item.funding_paid_quote or Decimal(0) for item in load_positions_state().positions),
        Decimal(0),
    )
    now = state.stats_synced_at
    archived = load_closed_trades(None)
    return [
        calculated_stats(days, now, orders, positions, open_funding, archived, state.archive_from)
        for days in HISTORY_PERIODS
    ]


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
    except WaltMcpError as error:
        log.error(error)
        return
