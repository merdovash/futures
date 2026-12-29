"""Сверка графика актива с фильтрами недельного плана.

Скрипт только читает публичные рыночные данные Lighter и печатает таблицу.
Сделки не открывает.
"""

from __future__ import annotations

import argparse
import json
import sys
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Iterable


LIGHTER_BASE_URL = "https://mainnet.zklighter.elliot.ai"
MOSCOW_TZ = timezone(timedelta(hours=3))
FOUR_HOURS = timedelta(hours=4)
SMA_FAST_PERIOD = 6
SMA_SLOW_PERIOD = 18
CANDLE_LIMIT = 40
USUAL_FUNDING_PCT = 0.0032
GRAM_THIN_VOLUME_USD = 2_000_000.0

STOCK_SYMBOLS = frozenset({"NVDA", "TSLA", "AMD", "INTC", "ANT", "SPCX", "AMZN", "AAPL"})
INDEX_SYMBOLS = frozenset({"US100", "SPY"})
CRYPTO_SYMBOLS = frozenset({"BTC", "GRAM", "ETH"})
METAL_SYMBOLS = frozenset({"XAU", "XAG", "PAXG", "XPT"})
COMMODITY_SYMBOLS = frozenset({"WTI", "BRENTOIL", "NATGAS", "XCU"})
FX_SYMBOLS = frozenset({"EURUSD"})
KNOWN_SYMBOLS = (
    STOCK_SYMBOLS
    | INDEX_SYMBOLS
    | CRYPTO_SYMBOLS
    | METAL_SYMBOLS
    | COMMODITY_SYMBOLS
    | FX_SYMBOLS
)
WATCHLIST_GROUPS = (
    ("Индексы", ("US100", "SPY")),
    ("Текущие акции", ("NVDA", "AMD", "INTC", "TSLA", "ANT", "SPCX")),
    ("Другие акции", ("AAPL", "AMZN")),
    ("Крипто", ("BTC", "ETH", "GRAM")),
    ("Металлы", ("XAU", "XAG", "PAXG", "XPT")),
    ("Энергия и сырьё", ("WTI", "BRENTOIL", "NATGAS", "XCU")),
    ("Валюты", ("EURUSD",)),
)
WATCHLIST = tuple(
    symbol
    for _, symbols in WATCHLIST_GROUPS
    for symbol in symbols
)
GROUP_DIRECTION = "Направление актива"
GROUP_MARKET = "Рынок"
GROUP_RISK = "Риск хода"
GROUP_CALENDAR = "Календарь"
STRATEGY_GROUP_ORDER = (
    GROUP_DIRECTION,
    GROUP_MARKET,
    GROUP_RISK,
    GROUP_CALENDAR,
)


@dataclass(frozen=True)
class Candle:
    open_time: datetime
    open_price: float
    high_price: float
    low_price: float
    close_price: float


@dataclass(frozen=True)
class MarketInfo:
    symbol: str
    market_id: int
    status: str
    mark_price: float
    daily_quote_volume: float


@dataclass(frozen=True)
class FundingInfo:
    rate_pct: float
    direction: str
    paid_at: datetime


@dataclass(frozen=True)
class TrendSnapshot:
    symbol: str
    last_price: float
    closed_candle: Candle
    sma_fast: float
    sma_slow: float
    change_24h_pct: float
    range_24h_pct: float
    high_24h: float
    low_24h: float
    last_three_dirs: str


@dataclass(frozen=True)
class CheckRow:
    name: str
    group: str
    long_ok: bool
    short_ok: bool
    detail: str


@dataclass(frozen=True)
class StrategyGroup:
    name: str
    long_for: int
    long_against: int
    short_for: int
    short_against: int
    strategy_count: int
    checks: list[CheckRow]


@dataclass(frozen=True)
class CalendarBlock:
    blocked: bool
    reason: str


@dataclass(frozen=True)
class ChartPoint:
    time_iso: str
    open_price: float
    high_price: float
    low_price: float
    close_price: float
    sma_fast: float | None
    sma_slow: float | None
    forming: bool


@dataclass(frozen=True)
class AssetAnalysis:
    symbol: str
    checked_at_msk: str
    last_price: float
    change_24h_pct: float
    range_24h_pct: float
    high_24h: float
    low_24h: float
    sma_fast: float
    sma_slow: float
    last_three_dirs: str
    closed_candle_msk: str
    long_ready: bool
    short_ready: bool
    long_for: int
    long_against: int
    short_for: int
    short_against: int
    strategy_count: int
    candles: list[ChartPoint]
    checks: list[CheckRow]
    groups: list[StrategyGroup]
    notes: list[str]


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Сверить график актива с фильтрами недельного плана."
    )
    parser.add_argument("symbol", help="Тикер, например NVDA, BTC, US100, GRAM")
    return parser.parse_args(argv)


def fetch_json(path: str, query: dict[str, str]) -> dict[str, object]:
    url = LIGHTER_BASE_URL + path
    if query:
        url = url + "?" + urllib.parse.urlencode(query)
    request = urllib.request.Request(url, headers={"Accept": "application/json"})
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            payload = json.loads(response.read().decode("utf-8"))
    except urllib.error.URLError as error:
        raise RuntimeError(f"Не удалось получить данные Lighter: {error}") from error
    if not isinstance(payload, dict):
        raise RuntimeError("Lighter вернул неожиданный ответ.")
    return payload


def as_float(value: object, field_name: str) -> float:
    if isinstance(value, bool) or value is None:
        raise RuntimeError(f"Поле {field_name} пустое.")
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str) and value != "":
        return float(value)
    raise RuntimeError(f"Поле {field_name} имеет неверный тип.")


def as_int(value: object, field_name: str) -> int:
    if isinstance(value, bool) or value is None:
        raise RuntimeError(f"Поле {field_name} пустое.")
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value)
    if isinstance(value, str) and value != "":
        return int(value)
    raise RuntimeError(f"Поле {field_name} имеет неверный тип.")


def as_str(value: object, field_name: str) -> str:
    if isinstance(value, str) and value != "":
        return value
    raise RuntimeError(f"Поле {field_name} имеет неверный тип.")


def load_markets() -> list[MarketInfo]:
    payload = fetch_json("/api/v1/orderBookDetails", {"filter": "perp"})
    raw_markets = payload.get("order_book_details")
    if not isinstance(raw_markets, list):
        raise RuntimeError("В ответе Lighter нет списка контрактов.")
    markets: list[MarketInfo] = []
    for item in raw_markets:
        if not isinstance(item, dict):
            continue
        symbol_raw = item.get("symbol")
        if not isinstance(symbol_raw, str):
            continue
        markets.append(
            MarketInfo(
                symbol=symbol_raw.upper(),
                market_id=as_int(item.get("market_id"), "market_id"),
                status=as_str(item.get("status"), "status") if isinstance(item.get("status"), str) else "",
                mark_price=as_float(item.get("mark_price"), "mark_price"),
                daily_quote_volume=as_float(
                    item.get("daily_quote_token_volume"), "daily_quote_token_volume"
                ),
            )
        )
    return markets


def find_market(markets: list[MarketInfo], symbol: str) -> MarketInfo:
    wanted = symbol.upper()
    for market in markets:
        if market.symbol == wanted:
            if market.status != "active":
                raise RuntimeError(f"Контракт {wanted} сейчас неактивен.")
            return market
    known = ", ".join(sorted(KNOWN_SYMBOLS))
    raise RuntimeError(f"Тикер {wanted} не найден. Доступные тикеры плана: {known}")


def parse_candle_time(raw_time: object) -> datetime:
    timestamp = as_int(raw_time, "t")
    if timestamp > 10_000_000_000:
        timestamp = timestamp // 1000
    return datetime.fromtimestamp(timestamp, tz=timezone.utc)


def load_mark_candles(market_id: int) -> list[Candle]:
    end_ts = int(datetime.now(tz=timezone.utc).timestamp())
    start_ts = end_ts - CANDLE_LIMIT * 4 * 3600
    payload = fetch_json(
        "/api/v1/markPriceCandles",
        {
            "market_id": str(market_id),
            "resolution": "4h",
            "start_timestamp": str(start_ts),
            "end_timestamp": str(end_ts),
            "count_back": str(CANDLE_LIMIT),
        },
    )
    raw_candles = payload.get("c")
    if not isinstance(raw_candles, list) or not raw_candles:
        raise RuntimeError(f"Нет 4-часовых свечей для market_id={market_id}.")
    candles: list[Candle] = []
    for item in raw_candles:
        if not isinstance(item, dict):
            continue
        candles.append(
            Candle(
                open_time=parse_candle_time(item.get("t")),
                open_price=as_float(item.get("o"), "o"),
                high_price=as_float(item.get("h"), "h"),
                low_price=as_float(item.get("l"), "l"),
                close_price=as_float(item.get("c"), "c"),
            )
        )
    candles.sort(key=lambda candle: candle.open_time)
    return candles


def load_funding(market_id: int) -> FundingInfo | None:
    end_ts = int(datetime.now(tz=timezone.utc).timestamp())
    start_ts = end_ts - 6 * 3600
    payload = fetch_json(
        "/api/v1/fundings",
        {
            "market_id": str(market_id),
            "resolution": "1h",
            "start_timestamp": str(start_ts),
            "end_timestamp": str(end_ts),
            "count_back": "6",
        },
    )
    raw_fundings = payload.get("fundings")
    if not isinstance(raw_fundings, list) or not raw_fundings:
        return None
    last_item = raw_fundings[-1]
    if not isinstance(last_item, dict):
        return None
    timestamp = as_int(last_item.get("timestamp"), "timestamp")
    if timestamp > 10_000_000_000:
        timestamp = timestamp // 1000
    direction = last_item.get("direction")
    direction_text = direction if isinstance(direction, str) else ""
    return FundingInfo(
        rate_pct=as_float(last_item.get("rate"), "rate"),
        direction=direction_text,
        paid_at=datetime.fromtimestamp(timestamp, tz=timezone.utc),
    )


def split_closed_and_forming(
    candles: list[Candle], now_utc: datetime
) -> tuple[list[Candle], Candle | None]:
    if not candles:
        raise RuntimeError("Список свечей пуст.")
    last_candle = candles[-1]
    if now_utc < last_candle.open_time + FOUR_HOURS:
        return candles[:-1], last_candle
    return candles, None


def sma(values: list[float], period: int) -> float:
    if len(values) < period:
        raise RuntimeError(f"Недостаточно свечей для SMA{period}.")
    window = values[-period:]
    return sum(window) / float(period)


def sma_at(values: list[float], period: int, end_index: int) -> float | None:
    start_index = end_index - period + 1
    if start_index < 0:
        return None
    window = values[start_index : end_index + 1]
    return sum(window) / float(period)


def candle_direction(candle: Candle) -> str:
    if candle.close_price > candle.open_price:
        return "бычья"
    if candle.close_price < candle.open_price:
        return "медвежья"
    return "доджи"


def last_three_directions(closed: list[Candle]) -> str:
    parts: list[str] = []
    for candle in closed[-3:]:
        direction = candle_direction(candle)
        if direction == "бычья":
            parts.append("+")
        elif direction == "медвежья":
            parts.append("-")
        else:
            parts.append("0")
    return "".join(parts)


def build_snapshot(symbol: str, candles: list[Candle], now_utc: datetime) -> TrendSnapshot:
    closed, forming = split_closed_and_forming(candles, now_utc)
    if len(closed) < SMA_SLOW_PERIOD:
        raise RuntimeError(
            f"Для {symbol} мало закрытых 4-часовых свечей: {len(closed)}."
        )
    last_price = forming.close_price if forming is not None else closed[-1].close_price
    closes = [candle.close_price for candle in closed]
    window_24h = closed[-6:]
    high_24h = max(candle.high_price for candle in window_24h)
    low_24h = min(candle.low_price for candle in window_24h)
    if forming is not None:
        high_24h = max(high_24h, forming.high_price)
        low_24h = min(low_24h, forming.low_price)
    open_24h = window_24h[0].open_price
    change_24h_pct = (last_price / open_24h - 1.0) * 100.0
    range_24h_pct = (high_24h / low_24h - 1.0) * 100.0
    return TrendSnapshot(
        symbol=symbol,
        last_price=last_price,
        closed_candle=closed[-1],
        sma_fast=sma(closes, SMA_FAST_PERIOD),
        sma_slow=sma(closes, SMA_SLOW_PERIOD),
        change_24h_pct=change_24h_pct,
        range_24h_pct=range_24h_pct,
        high_24h=high_24h,
        low_24h=low_24h,
        last_three_dirs=last_three_directions(closed),
    )


def take_profit_pct(symbol: str) -> float:
    return 6.0 if symbol == "GRAM" else 4.0


def stop_pct(symbol: str) -> float:
    return 3.0 if symbol == "GRAM" else 2.0


def is_stock_like(symbol: str) -> bool:
    return symbol in STOCK_SYMBOLS or symbol in INDEX_SYMBOLS


def watch_group_name(symbol: str) -> str:
    for group_name, symbols in WATCHLIST_GROUPS:
        if symbol in symbols:
            return group_name
    return "Прочее"


def moscow_now(now_utc: datetime) -> datetime:
    return now_utc.astimezone(MOSCOW_TZ)


def event_windows() -> list[tuple[datetime, datetime, str]]:
    events = [
        (datetime(2026, 12, 29, 17, 0, tzinfo=MOSCOW_TZ), "Case-Shiller / FHFA"),
        (datetime(2026, 12, 29, 21, 0, tzinfo=MOSCOW_TZ), "аукцион 7-летних облигаций"),
        (datetime(2026, 12, 30, 17, 45, tzinfo=MOSCOW_TZ), "Chicago PMI"),
        (datetime(2026, 12, 30, 22, 0, tzinfo=MOSCOW_TZ), "протоколы ФРС"),
        (datetime(2026, 12, 31, 16, 30, tzinfo=MOSCOW_TZ), "заявки по безработице"),
        (datetime(2027, 1, 4, 18, 0, tzinfo=MOSCOW_TZ), "расходы на строительство"),
    ]
    windows: list[tuple[datetime, datetime, str]] = []
    for event_time, title in events:
        windows.append(
            (
                event_time - timedelta(minutes=30),
                event_time + timedelta(minutes=30),
                title,
            )
        )
    return windows


def calendar_block(symbol: str, now_utc: datetime) -> CalendarBlock:
    now_msk = moscow_now(now_utc)
    weekday = now_msk.weekday()
    stock_like = is_stock_like(symbol)

    if stock_like and now_msk.date() == datetime(2027, 1, 1, tzinfo=MOSCOW_TZ).date():
        return CalendarBlock(True, "1 января США закрыты: акционные и индексные входы запрещены.")
    if stock_like and weekday >= 5:
        return CalendarBlock(True, "Выходные: новые сделки по акциям и индексам не открываются.")

    if stock_like:
        session_open = now_msk.replace(hour=17, minute=30, second=0, microsecond=0)
        session_wait_end = now_msk.replace(hour=18, minute=0, second=0, microsecond=0)
        if weekday < 5 and session_open <= now_msk < session_wait_end:
            return CalendarBlock(
                True,
                "Первые 30 минут после открытия США: новые акционные и индексные сделки не открываются.",
            )

    for start, end, title in event_windows():
        if start <= now_msk <= end:
            return CalendarBlock(
                True,
                f"Календарный запрет вокруг события «{title}».",
            )
    return CalendarBlock(False, "Календарного запрета сейчас нет.")


def yes_no(value: bool) -> str:
    return "да" if value else "нет"


def evaluate_checks(
    snapshot: TrendSnapshot,
    us100: TrendSnapshot,
    spy: TrendSnapshot,
    btc: TrendSnapshot,
    calendar: CalendarBlock,
) -> list[CheckRow]:
    symbol = snapshot.symbol
    closed_dir = candle_direction(snapshot.closed_candle)
    long_candle = closed_dir == "бычья"
    short_candle = closed_dir == "медвежья"
    rows: list[CheckRow] = [
        CheckRow(
            name="4ч свеча актива",
            group=GROUP_DIRECTION,
            long_ok=long_candle,
            short_ok=short_candle,
            detail=(
                f"последняя закрытая свеча {closed_dir}: "
                f"O {snapshot.closed_candle.open_price} / C {snapshot.closed_candle.close_price}"
            ),
        )
    ]

    long_sma = snapshot.last_price > snapshot.sma_fast and snapshot.sma_fast >= snapshot.sma_slow
    short_sma = snapshot.last_price < snapshot.sma_fast and snapshot.sma_fast <= snapshot.sma_slow
    rows.append(
        CheckRow(
            name="SMA6 / SMA18",
            group=GROUP_DIRECTION,
            long_ok=long_sma,
            short_ok=short_sma,
            detail=(
                f"цена {snapshot.last_price:.6g}, SMA6 {snapshot.sma_fast:.6g}, "
                f"SMA18 {snapshot.sma_slow:.6g}"
            ),
        )
    )

    us100_dir = candle_direction(us100.closed_candle)
    spy_dir = candle_direction(spy.closed_candle)
    indices_disagree = (
        us100_dir != "доджи"
        and spy_dir != "доджи"
        and us100_dir != spy_dir
    )
    if symbol in CRYPTO_SYMBOLS:
        btc_dir = candle_direction(btc.closed_candle)
        long_market = btc_dir != "медвежья"
        short_market = btc_dir != "бычья"
        market_detail = f"фильтр BTC: последняя закрытая 4ч свеча {btc_dir}"
        if symbol == "BTC":
            long_market = True
            short_market = True
            market_detail = "для самого BTC отдельный индексный фильтр не ставится"
    elif is_stock_like(symbol):
        long_market = us100_dir != "медвежья" and not indices_disagree
        short_market = us100_dir != "бычья" and not indices_disagree
        market_detail = f"US100 {us100_dir}, SPY {spy_dir}"
        if indices_disagree:
            market_detail += "; индексы смотрят в разные стороны"
    else:
        long_market = True
        short_market = True
        market_detail = "для этого актива отдельный индексный фильтр не ставится"
    rows.append(
        CheckRow(
            name="Фильтр рынка",
            group=GROUP_MARKET,
            long_ok=long_market,
            short_ok=short_market,
            detail=market_detail,
        )
    )

    tp = take_profit_pct(symbol)
    long_chase = snapshot.change_24h_pct <= tp
    short_chase = snapshot.change_24h_pct >= -tp
    rows.append(
        CheckRow(
            name="Не догонять ход",
            group=GROUP_RISK,
            long_ok=long_chase,
            short_ok=short_chase,
            detail=f"изменение за 24ч {snapshot.change_24h_pct:.2f}%, порог тейка {tp:.1f}%",
        )
    )

    max_range = stop_pct(symbol) * 2.0
    range_ok = snapshot.range_24h_pct <= max_range
    rows.append(
        CheckRow(
            name="Диапазон vs стоп",
            group=GROUP_RISK,
            long_ok=range_ok,
            short_ok=range_ok,
            detail=(
                f"диапазон 24ч {snapshot.range_24h_pct:.2f}%, "
                f"два стопа = {max_range:.1f}%"
            ),
        )
    )

    calendar_ok = not calendar.blocked
    rows.append(
        CheckRow(
            name="Календарь",
            group=GROUP_CALENDAR,
            long_ok=calendar_ok,
            short_ok=calendar_ok,
            detail=calendar.reason,
        )
    )
    return rows


def build_chart_points(candles: list[Candle], now_utc: datetime) -> list[ChartPoint]:
    closed, forming = split_closed_and_forming(candles, now_utc)
    closed_closes = [candle.close_price for candle in closed]
    points: list[ChartPoint] = []
    for index, candle in enumerate(closed):
        points.append(
            ChartPoint(
                time_iso=candle.open_time.astimezone(MOSCOW_TZ).isoformat(),
                open_price=candle.open_price,
                high_price=candle.high_price,
                low_price=candle.low_price,
                close_price=candle.close_price,
                sma_fast=sma_at(closed_closes, SMA_FAST_PERIOD, index),
                sma_slow=sma_at(closed_closes, SMA_SLOW_PERIOD, index),
                forming=False,
            )
        )
    if forming is not None:
        points.append(
            ChartPoint(
                time_iso=forming.open_time.astimezone(MOSCOW_TZ).isoformat(),
                open_price=forming.open_price,
                high_price=forming.high_price,
                low_price=forming.low_price,
                close_price=forming.close_price,
                sma_fast=None,
                sma_slow=None,
                forming=True,
            )
        )
    return points


def analyze_symbol(
    symbol: str,
    markets: list[MarketInfo],
    candle_cache: dict[int, list[Candle]],
    snapshot_cache: dict[str, TrendSnapshot],
    now_utc: datetime,
) -> AssetAnalysis:
    market = find_market(markets, symbol)
    if market.market_id not in candle_cache:
        candle_cache[market.market_id] = load_mark_candles(market.market_id)
    candles = candle_cache[market.market_id]
    if symbol not in snapshot_cache:
        snapshot_cache[symbol] = build_snapshot(symbol, candles, now_utc)
    snapshot = snapshot_cache[symbol]

    for filter_symbol in ("US100", "SPY", "BTC"):
        if filter_symbol not in snapshot_cache:
            filter_market = find_market(markets, filter_symbol)
            if filter_market.market_id not in candle_cache:
                candle_cache[filter_market.market_id] = load_mark_candles(filter_market.market_id)
            snapshot_cache[filter_symbol] = build_snapshot(
                filter_symbol,
                candle_cache[filter_market.market_id],
                now_utc,
            )

    funding = load_funding(market.market_id)
    calendar = calendar_block(symbol, now_utc)
    checks = evaluate_checks(
        snapshot,
        snapshot_cache["US100"],
        snapshot_cache["SPY"],
        snapshot_cache["BTC"],
        calendar,
    )
    return AssetAnalysis(
        symbol=symbol,
        checked_at_msk=moscow_now(now_utc).strftime("%Y-%m-%d %H:%M"),
        last_price=snapshot.last_price,
        change_24h_pct=snapshot.change_24h_pct,
        range_24h_pct=snapshot.range_24h_pct,
        high_24h=snapshot.high_24h,
        low_24h=snapshot.low_24h,
        sma_fast=snapshot.sma_fast,
        sma_slow=snapshot.sma_slow,
        last_three_dirs=snapshot.last_three_dirs,
        closed_candle_msk=snapshot.closed_candle.open_time.astimezone(MOSCOW_TZ).strftime(
            "%Y-%m-%d %H:%M"
        ),
        long_ready=all_ok(checks, "long"),
        short_ready=all_ok(checks, "short"),
        long_for=count_votes(checks, "long")[0],
        long_against=count_votes(checks, "long")[1],
        short_for=count_votes(checks, "short")[0],
        short_against=count_votes(checks, "short")[1],
        strategy_count=len(checks),
        candles=build_chart_points(candles, now_utc),
        checks=checks,
        groups=group_checks(checks),
        notes=extra_notes(symbol, market, funding),
    )


def extra_notes(symbol: str, market: MarketInfo, funding: FundingInfo | None) -> list[str]:
    notes: list[str] = []
    if funding is None:
        notes.append("Фандинг: данных нет.")
    else:
        note = (
            f"Фандинг: последняя ставка {funding.rate_pct:.4f}%, "
            f"направление {funding.direction or 'н/д'}."
        )
        if abs(funding.rate_pct) > USUAL_FUNDING_PCT:
            note += f" Ставка выше обычного ориентира {USUAL_FUNDING_PCT:.4f}%."
        notes.append(note)
    volume_note = f"Суточный оборот: {market.daily_quote_volume:.0f} USD."
    if market.daily_quote_volume < GRAM_THIN_VOLUME_USD:
        volume_note += " Рынок тонкий, стоп может исполниться с проскальзыванием."
    notes.append(volume_note)
    if symbol != "GRAM":
        notes.append(
            "Тейк и стоп для фильтров пока общие: +4% / −2%, кроме GRAM."
        )
    return notes


def all_ok(rows: Iterable[CheckRow], side: str) -> bool:
    for row in rows:
        if side == "long" and not row.long_ok:
            return False
        if side == "short" and not row.short_ok:
            return False
    return True


def group_checks(rows: list[CheckRow]) -> list[StrategyGroup]:
    groups: list[StrategyGroup] = []
    for group_name in STRATEGY_GROUP_ORDER:
        group_rows = [row for row in rows if row.group == group_name]
        if not group_rows:
            continue
        long_for, long_against = count_votes(group_rows, "long")
        short_for, short_against = count_votes(group_rows, "short")
        groups.append(
            StrategyGroup(
                name=group_name,
                long_for=long_for,
                long_against=long_against,
                short_for=short_for,
                short_against=short_against,
                strategy_count=len(group_rows),
                checks=group_rows,
            )
        )
    return groups


def count_votes(rows: list[CheckRow], side: str) -> tuple[int, int]:
    votes_for = 0
    votes_against = 0
    for row in rows:
        is_for = row.long_ok if side == "long" else row.short_ok
        if is_for:
            votes_for += 1
        else:
            votes_against += 1
    return votes_for, votes_against


def print_report(
    snapshot: TrendSnapshot,
    rows: list[CheckRow],
    notes: list[str],
    now_utc: datetime,
) -> None:
    now_msk = moscow_now(now_utc)
    print(f"Актив: {snapshot.symbol}")
    print(f"Время проверки: {now_msk.strftime('%Y-%m-%d %H:%M')} МСК")
    print(f"Цена: {snapshot.last_price}")
    print(
        f"Закрытая 4ч свеча: {snapshot.closed_candle.open_time.astimezone(MOSCOW_TZ).strftime('%Y-%m-%d %H:%M')} МСК"
    )
    print(f"Последние 3 закрытые 4ч свечи: {snapshot.last_three_dirs}")
    print(
        f"Максимум/минимум 24ч: {snapshot.high_24h} / {snapshot.low_24h}"
    )
    print()
    print(f"{'Фильтр':<22} {'Лонг':<6} {'Шорт':<6} Деталь")
    print("-" * 88)
    for row in rows:
        print(
            f"{row.name:<22} {yes_no(row.long_ok):<6} {yes_no(row.short_ok):<6} {row.detail}"
        )
    print("-" * 88)
    long_ready = all_ok(rows, "long")
    short_ready = all_ok(rows, "short")
    long_for, long_against = count_votes(rows, "long")
    short_for, short_against = count_votes(rows, "short")
    print(f"Лонг по плану: {'разрешён' if long_ready else 'пропуск'}; за {long_for}, против {long_against}")
    print(f"Шорт по плану: {'разрешён' if short_ready else 'пропуск'}; за {short_for}, против {short_against}")
    print()
    for note in notes:
        print(note)
    print("Портфельные лимиты скрипт не проверяет: открытые позиции нужно смотреть отдельно.")
    print("Это сверка фильтров, а не команда открывать сделку.")


def main(argv: list[str]) -> int:
    args = parse_args(argv)
    symbol = str(args.symbol).upper()
    now_utc = datetime.now(tz=timezone.utc)
    try:
        markets = load_markets()
        market = find_market(markets, symbol)
        snapshot = build_snapshot(symbol, load_mark_candles(market.market_id), now_utc)
        us100_market = find_market(markets, "US100")
        spy_market = find_market(markets, "SPY")
        btc_market = find_market(markets, "BTC")
        us100 = build_snapshot("US100", load_mark_candles(us100_market.market_id), now_utc)
        spy = build_snapshot("SPY", load_mark_candles(spy_market.market_id), now_utc)
        btc = build_snapshot("BTC", load_mark_candles(btc_market.market_id), now_utc)
        funding = load_funding(market.market_id)
        calendar = calendar_block(symbol, now_utc)
        rows = evaluate_checks(snapshot, us100, spy, btc, calendar)
        notes = extra_notes(symbol, market, funding)
        print_report(snapshot, rows, notes, now_utc)
    except RuntimeError as error:
        print(str(error), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
