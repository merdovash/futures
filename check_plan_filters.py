"""Сверка графика актива с фильтрами недельного плана.

Скрипт только читает публичные рыночные данные Lighter и печатает таблицу.
Сделки не открывает.
"""

from __future__ import annotations

import argparse
import json
import sys
import threading
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Iterable

import app_log as log
from futures_store import (
    IndicatorPeriodScore,
    IndicatorScoreRun,
    RiskOverride as StoredRiskOverride,
    delete_indicator_period_scores_before,
    delete_other_indicator_horizons,
    latest_indicator_periods,
    load_indicator_period_scores,
    load_indicator_score_run,
    load_indicator_settings as load_stored_indicator_settings,
    load_risk_overrides as load_stored_risk_overrides,
    load_scored_period_keys,
    save_indicator_period_scores,
    save_indicator_score_run,
    save_indicator_settings as save_stored_indicator_settings,
    save_risk_overrides as save_stored_risk_overrides,
)


LIGHTER_BASE_URL = "https://mainnet.zklighter.elliot.ai"
MOSCOW_TZ = timezone(timedelta(hours=3))
FOUR_HOURS = timedelta(hours=4)
SMA_FAST_PERIOD = 6
SMA_SLOW_PERIOD = 18
CANDLE_LIMIT = 40
RECENT_CANDLE_COUNT = 4
CANDLE_MEMORY_TTL = timedelta(seconds=60)
CANDLE_SYNC_SECONDS = 600
CANDLE_SYNC_MIN_AGE = timedelta(minutes=5)
MARKET_MEMORY_TTL = timedelta(seconds=60)
ONE_HOUR = timedelta(hours=1)
FUNDING_RETRY_TTL = timedelta(minutes=15)
USUAL_FUNDING_PCT = 0.0032
GRAM_THIN_VOLUME_USD = 2_000_000.0
CACHE_DIR = Path(__file__).resolve().parent / "cache"
CACHE_LOCK = threading.Lock()
RISK_LOCK = threading.Lock()
INDICATOR_LOCK = threading.Lock()
RELIABILITY_LOCK = threading.Lock()
RELIABILITY_CANDLES = 180
RELIABILITY_HORIZON = 6
RELIABILITY_TTL = timedelta(minutes=30)
RELIABILITY_COMPUTE_LOCK = threading.Lock()
_reliability_cache: dict[str, dict[str, object]] | None = None
_reliability_cache_at: datetime | None = None
MAX_LEVERAGE = 50
MAX_RISK_PCT = 50.0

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
GROUP_CONTEXT = "Контекст контракта"
GROUP_CALENDAR = "Календарь"
CHIP_SYMBOLS = frozenset({"NVDA", "AMD", "INTC"})
DECISION_PRIORITY = (
    "US100",
    "SPY",
    "NVDA",
    "BTC",
    "TSLA",
    "AMD",
    "INTC",
    "ANT",
    "SPCX",
    "GRAM",
)
STRATEGY_GROUP_ORDER = (
    GROUP_DIRECTION,
    GROUP_MARKET,
    GROUP_RISK,
    GROUP_CONTEXT,
    GROUP_CALENDAR,
)
INDICATOR_CATALOG: tuple[tuple[str, str], ...] = (
    ("4ч свеча актива", GROUP_DIRECTION),
    ("SMA6 / SMA18", GROUP_DIRECTION),
    ("Три 4ч свечи", GROUP_DIRECTION),
    ("Фильтр рынка", GROUP_MARKET),
    ("Не догонять ход", GROUP_RISK),
    ("Диапазон vs стоп", GROUP_RISK),
    ("Край диапазона", GROUP_RISK),
    ("Фандинг", GROUP_CONTEXT),
    ("Объём контракта", GROUP_CONTEXT),
    ("Календарь", GROUP_CALENDAR),
)
INDICATOR_NAMES = frozenset(name for name, _group in INDICATOR_CATALOG)
INVERTIBLE_INDICATORS = frozenset({"SMA6 / SMA18", "Календарь"})
RANGE_EDGE_SHARE = 0.20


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
class RiskPlan:
    leverage: int
    take_profit_pct: float
    stop_pct: float
    source: str


@dataclass(frozen=True)
class AnalysisSettings:
    """Настройки риска и индикаторов, прочитанные один раз на расчёт."""

    risk_overrides: dict[str, RiskPlan]
    disabled: frozenset[str]
    inverted: frozenset[str]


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
    leverage: int
    take_profit_pct: float
    stop_pct: float
    risk_source: str
    candles: list[ChartPoint]
    checks: list[CheckRow]
    groups: list[StrategyGroup]
    notes: list[str]


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Сверить график актива с фильтрами недельного плана."
    )
    parser.add_argument(
        "symbol",
        nargs="?",
        default="",
        help="Тикер, например NVDA, BTC, US100, GRAM",
    )
    parser.add_argument(
        "--summary",
        action="store_true",
        help="Сводка по всем инструментам и решение, что план разрешает открыть",
    )
    args = parser.parse_args(argv)
    if not bool(args.summary) and str(args.symbol) == "":
        parser.error("Нужен тикер или флаг --summary.")
    return args


_api_call_count = 0
_market_cache: list[MarketInfo] | None = None
_market_cache_at: datetime | None = None
_candle_memory: dict[int, list[Candle]] = {}
_candle_memory_at: dict[int, datetime] = {}
_price_memory_at: dict[int, datetime] = {}
_funding_memory: dict[int, FundingInfo | None] = {}
_funding_memory_at: dict[int, datetime] = {}
_funding_disk_loaded = False


def api_call_count() -> int:
    return _api_call_count


def fetch_json(path: str, query: dict[str, str]) -> dict[str, object]:
    global _api_call_count
    _api_call_count += 1
    url = LIGHTER_BASE_URL + path
    if query:
        url = url + "?" + urllib.parse.urlencode(query)
    request = urllib.request.Request(url, headers={"Accept": "application/json"})
    with log.span("call", url):
        try:
            with urllib.request.urlopen(request, timeout=30) as response:
                payload = json.loads(response.read().decode("utf-8"))
        except (urllib.error.URLError, TimeoutError, OSError) as error:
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


def cache_fresh(saved_at: datetime | None, ttl: timedelta, now_utc: datetime) -> bool:
    return saved_at is not None and now_utc - saved_at <= ttl


def candle_bucket_start(moment: datetime) -> datetime:
    epoch = int(moment.timestamp())
    bucket = epoch - (epoch % int(FOUR_HOURS.total_seconds()))
    return datetime.fromtimestamp(bucket, tz=timezone.utc)


def candle_cache_path(market_id: int) -> Path:
    return CACHE_DIR / f"candles_4h_{market_id}.json"


def candle_to_payload(candle: Candle) -> dict[str, object]:
    return {
        "open_time": candle.open_time.isoformat(),
        "open": candle.open_price,
        "high": candle.high_price,
        "low": candle.low_price,
        "close": candle.close_price,
    }


def candle_from_payload(payload: object) -> Candle | None:
    if not isinstance(payload, dict):
        return None
    open_time_raw = payload.get("open_time")
    if not isinstance(open_time_raw, str):
        return None
    try:
        open_time = datetime.fromisoformat(open_time_raw)
        return Candle(
            open_time=open_time,
            open_price=as_float(payload.get("open"), "open"),
            high_price=as_float(payload.get("high"), "high"),
            low_price=as_float(payload.get("low"), "low"),
            close_price=as_float(payload.get("close"), "close"),
        )
    except (RuntimeError, ValueError):
        return None


def cache_time_from_payload(value: object) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        moment = datetime.fromisoformat(value)
    except ValueError:
        return None
    if moment.tzinfo is None:
        return None
    return moment


def read_candle_disk_cache(market_id: int) -> tuple[list[Candle], datetime | None]:
    path = candle_cache_path(market_id)
    if not path.exists():
        return [], None
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return [], None
    if not isinstance(payload, dict):
        return [], None
    raw_candles = payload.get("candles")
    if not isinstance(raw_candles, list):
        return [], None
    candles: list[Candle] = []
    for item in raw_candles:
        candle = candle_from_payload(item)
        if candle is not None:
            candles.append(candle)
    candles.sort(key=lambda candle: candle.open_time)
    return candles, cache_time_from_payload(payload.get("fetched_at"))


def write_candle_disk_cache(market_id: int, candles: list[Candle], fetched_at: datetime) -> None:
    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    path = candle_cache_path(market_id)
    tmp_path = path.with_suffix(".tmp")
    payload = {
        "market_id": market_id,
        "resolution": "4h",
        "fetched_at": fetched_at.isoformat(),
        "candles": [candle_to_payload(candle) for candle in candles],
    }
    tmp_path.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
    tmp_path.replace(path)


def merge_candles(old: list[Candle], new: list[Candle]) -> list[Candle]:
    by_time: dict[datetime, Candle] = {}
    for candle in old:
        by_time[candle.open_time] = candle
    for candle in new:
        by_time[candle.open_time] = candle
    merged = list(by_time.values())
    merged.sort(key=lambda candle: candle.open_time)
    return merged[-CANDLE_LIMIT:]


def candle_cache_has_gap(candles: list[Candle], now_utc: datetime) -> bool:
    if len(candles) < SMA_SLOW_PERIOD + 1:
        return True
    last_open = candles[-1].open_time
    current_open = candle_bucket_start(now_utc)
    return last_open < current_open - FOUR_HOURS


def fetch_mark_candles(market_id: int, count_back: int) -> list[Candle]:
    end_ts = int(datetime.now(tz=timezone.utc).timestamp())
    start_ts = end_ts - count_back * 4 * 3600
    payload = fetch_json(
        "/api/v1/markPriceCandles",
        {
            "market_id": str(market_id),
            "resolution": "4h",
            "start_timestamp": str(start_ts),
            "end_timestamp": str(end_ts),
            "count_back": str(count_back),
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


def markets_fetched_at() -> datetime | None:
    with CACHE_LOCK:
        return _market_cache_at


def price_fetched_at(market_id: int) -> datetime | None:
    with CACHE_LOCK:
        return _price_memory_at.get(market_id)


def load_markets() -> list[MarketInfo]:
    global _market_cache
    global _market_cache_at
    now_utc = datetime.now(tz=timezone.utc)
    with CACHE_LOCK:
        if _market_cache is not None and cache_fresh(_market_cache_at, MARKET_MEMORY_TTL, now_utc):
            return list(_market_cache)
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
    with CACHE_LOCK:
        _market_cache = markets
        _market_cache_at = now_utc
    return list(markets)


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


def next_candle_sync(symbol: str, fetched_at: datetime) -> datetime:
    """Ближайшая сверка свечей. У каждого инструмента свой сдвиг внутри периода."""
    slot = WATCHLIST.index(symbol) if symbol in WATCHLIST else 0
    offset = slot * CANDLE_SYNC_SECONDS / len(WATCHLIST)
    earliest = (fetched_at + CANDLE_SYNC_MIN_AGE).timestamp()
    cycle_start = (earliest - offset) // CANDLE_SYNC_SECONDS * CANDLE_SYNC_SECONDS
    return datetime.fromtimestamp(
        cycle_start + CANDLE_SYNC_SECONDS + offset, tz=timezone.utc
    )


def candles_reusable(
    market: MarketInfo,
    candles: list[Candle],
    fetched_at: datetime,
    now_utc: datetime,
) -> bool:
    bucket = candle_bucket_start(now_utc)
    if candle_bucket_start(fetched_at) != bucket or fetched_at > now_utc:
        return False
    if market.mark_price <= 0.0 or not candles or candles[-1].open_time != bucket:
        return cache_fresh(fetched_at, CANDLE_MEMORY_TTL, now_utc)
    return now_utc < next_candle_sync(market.symbol, fetched_at)


def with_mark_price(candles: list[Candle], mark_price: float) -> list[Candle]:
    forming = candles[-1]
    updated = Candle(
        open_time=forming.open_time,
        open_price=forming.open_price,
        high_price=max(forming.high_price, mark_price),
        low_price=min(forming.low_price, mark_price),
        close_price=mark_price,
    )
    return candles[:-1] + [updated]


def load_mark_candles(market: MarketInfo) -> list[Candle]:
    """Свечи рынка, у которых текущая свеча обновлена по mark_price."""
    market_id = market.market_id
    now_utc = datetime.now(tz=timezone.utc)
    with CACHE_LOCK:
        cached = _candle_memory.get(market_id)
        cached_at = _candle_memory_at.get(market_id)
        if cached is None:
            cached, cached_at = read_candle_disk_cache(market_id)
            if cached and cached_at is not None:
                _candle_memory[market_id] = cached
                _candle_memory_at[market_id] = cached_at
                _price_memory_at[market_id] = cached_at
        if cached_at is not None and candles_reusable(market, cached, cached_at, now_utc):
            price_at = _price_memory_at.get(market_id, cached_at)
            if (
                _market_cache_at is not None
                and _market_cache_at > price_at
                and market.mark_price > 0.0
                and cached
                and cached[-1].open_time == candle_bucket_start(_market_cache_at)
            ):
                cached = with_mark_price(cached, market.mark_price)
                _candle_memory[market_id] = cached
                _price_memory_at[market_id] = _market_cache_at
            return list(cached)

    if candle_cache_has_gap(cached, now_utc):
        candles = fetch_mark_candles(market_id, CANDLE_LIMIT)
    else:
        recent = fetch_mark_candles(market_id, RECENT_CANDLE_COUNT)
        candles = merge_candles(cached, recent)

    with CACHE_LOCK:
        write_candle_disk_cache(market_id, candles, now_utc)
        _candle_memory[market_id] = candles
        _candle_memory_at[market_id] = now_utc
        _price_memory_at[market_id] = now_utc
    return list(candles)


def funding_cache_path() -> Path:
    return CACHE_DIR / "funding_1h.json"


def funding_fresh(
    funding: FundingInfo | None, fetched_at: datetime | None, now_utc: datetime
) -> bool:
    if funding is None:
        return cache_fresh(fetched_at, FUNDING_RETRY_TTL, now_utc)
    hour_start = now_utc.replace(minute=0, second=0, microsecond=0)
    if funding.paid_at >= hour_start:
        return True
    if fetched_at is None or fetched_at < funding.paid_at + ONE_HOUR:
        return False
    return cache_fresh(fetched_at, FUNDING_RETRY_TTL, now_utc)


def read_funding_disk_cache() -> None:
    try:
        payload = json.loads(funding_cache_path().read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return
    if not isinstance(payload, dict):
        return
    for key, item in payload.items():
        if not isinstance(key, str) or not key.isdigit() or not isinstance(item, dict):
            continue
        fetched_at = cache_time_from_payload(item.get("fetched_at"))
        if fetched_at is None:
            continue
        funding: FundingInfo | None = None
        if item.get("paid_at") is not None:
            paid_at = cache_time_from_payload(item.get("paid_at"))
            direction = item.get("direction")
            if paid_at is None or not isinstance(direction, str):
                continue
            try:
                rate_pct = as_float(item.get("rate_pct"), "rate_pct")
            except (RuntimeError, ValueError):
                continue
            funding = FundingInfo(rate_pct=rate_pct, direction=direction, paid_at=paid_at)
        _funding_memory[int(key)] = funding
        _funding_memory_at[int(key)] = fetched_at


def write_funding_disk_cache() -> None:
    payload: dict[str, dict[str, object]] = {}
    for market_id, funding in _funding_memory.items():
        item: dict[str, object] = {"fetched_at": _funding_memory_at[market_id].isoformat()}
        if funding is not None:
            item["rate_pct"] = funding.rate_pct
            item["direction"] = funding.direction
            item["paid_at"] = funding.paid_at.isoformat()
        payload[str(market_id)] = item
    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    path = funding_cache_path()
    tmp_path = path.with_suffix(".tmp")
    tmp_path.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
    tmp_path.replace(path)


def load_funding(market_id: int) -> FundingInfo | None:
    global _funding_disk_loaded
    now_utc = datetime.now(tz=timezone.utc)
    with CACHE_LOCK:
        if not _funding_disk_loaded:
            read_funding_disk_cache()
            _funding_disk_loaded = True
        if market_id in _funding_memory and funding_fresh(
            _funding_memory[market_id], _funding_memory_at.get(market_id), now_utc
        ):
            return _funding_memory[market_id]
    funding = fetch_funding(market_id)
    with CACHE_LOCK:
        _funding_memory[market_id] = funding
        _funding_memory_at[market_id] = now_utc
        write_funding_disk_cache()
    return funding


def fetch_funding(market_id: int) -> FundingInfo | None:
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


APPROVED_RISK = {
    "US100": RiskPlan(16, 4.0, 2.0, "утверждено"),
    "SPY": RiskPlan(16, 4.0, 2.0, "утверждено"),
    "NVDA": RiskPlan(4, 4.0, 2.0, "утверждено"),
    "AMD": RiskPlan(4, 4.0, 2.0, "утверждено"),
    "INTC": RiskPlan(4, 4.0, 2.0, "утверждено"),
    "TSLA": RiskPlan(4, 4.0, 2.0, "утверждено"),
    "ANT": RiskPlan(4, 4.0, 2.0, "утверждено"),
    "SPCX": RiskPlan(4, 4.0, 2.0, "утверждено"),
    "BTC": RiskPlan(4, 4.0, 2.0, "утверждено"),
    "GRAM": RiskPlan(4, 6.0, 3.0, "утверждено"),
}
# Стоп = max(половина медианы диапазона 24ч, 1.5 × ATR 4ч) по свечам на 29.12.2026.
# Тейк = 2 × стоп. Плечо 4×, как рабочее правило недели для неиндексных активов.
CALCULATED_RISK = {
    "AAPL": RiskPlan(4, 1.0, 0.5, "рассчитано"),
    "AMZN": RiskPlan(4, 1.2, 0.6, "рассчитано"),
    "ETH": RiskPlan(4, 4.8, 2.4, "рассчитано"),
    "XAU": RiskPlan(4, 1.4, 0.7, "рассчитано"),
    "XAG": RiskPlan(4, 2.8, 1.4, "рассчитано"),
    "PAXG": RiskPlan(4, 1.4, 0.7, "рассчитано"),
    "XPT": RiskPlan(4, 3.0, 1.5, "рассчитано"),
    "WTI": RiskPlan(4, 2.6, 1.3, "рассчитано"),
    "BRENTOIL": RiskPlan(4, 2.6, 1.3, "рассчитано"),
    "NATGAS": RiskPlan(4, 4.8, 2.4, "рассчитано"),
    "XCU": RiskPlan(4, 2.4, 1.2, "рассчитано"),
    "EURUSD": RiskPlan(4, 0.4, 0.2, "рассчитано"),
}


def default_risk_plan(symbol: str) -> RiskPlan:
    if symbol in APPROVED_RISK:
        return APPROVED_RISK[symbol]
    if symbol in CALCULATED_RISK:
        return CALCULATED_RISK[symbol]
    raise RuntimeError(f"Для {symbol} нет утверждённого или рассчитанного риск-плана.")


def as_override_number(value: object) -> float | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str) and value != "":
        try:
            return float(value.replace(",", "."))
        except ValueError:
            return None
    return None


def risk_plan_from_override(item: object) -> RiskPlan | None:
    if not isinstance(item, dict):
        return None
    leverage_raw = as_override_number(item.get("leverage"))
    take_profit = as_override_number(item.get("take_profit_pct"))
    stop = as_override_number(item.get("stop_pct"))
    if leverage_raw is None or take_profit is None or stop is None:
        return None
    leverage = int(leverage_raw)
    if leverage_raw != float(leverage):
        return None
    if leverage < 1 or leverage > MAX_LEVERAGE:
        return None
    if take_profit <= 0.0 or take_profit > MAX_RISK_PCT:
        return None
    if stop <= 0.0 or stop > MAX_RISK_PCT:
        return None
    return RiskPlan(leverage, take_profit, stop, "задано")


def load_risk_overrides() -> dict[str, RiskPlan]:
    overrides: dict[str, RiskPlan] = {}
    for item in load_stored_risk_overrides():
        plan = risk_plan_from_override(
            {
                "leverage": item.leverage,
                "take_profit_pct": item.take_profit_pct,
                "stop_pct": item.stop_pct,
            }
        )
        if plan is not None:
            overrides[item.symbol] = plan
    return overrides


def save_risk_overrides(overrides: dict[str, RiskPlan]) -> None:
    stored: list[StoredRiskOverride] = []
    for symbol, plan in overrides.items():
        stored.append(
            StoredRiskOverride(
                symbol=symbol,
                leverage=plan.leverage,
                take_profit_pct=Decimal(str(plan.take_profit_pct)),
                stop_pct=Decimal(str(plan.stop_pct)),
            )
        )
    save_stored_risk_overrides(stored)


def parse_risk_override(payload: object) -> tuple[str, RiskPlan]:
    if not isinstance(payload, dict):
        raise RuntimeError("Нужен объект с symbol, leverage, take_profit_pct и stop_pct.")
    symbol_raw = payload.get("symbol")
    if not isinstance(symbol_raw, str) or symbol_raw.strip() == "":
        raise RuntimeError("Нужен тикер инструмента.")
    symbol = symbol_raw.strip().upper()
    default_risk_plan(symbol)
    plan = risk_plan_from_override(payload)
    if plan is None:
        raise RuntimeError(
            "Плечо должно быть целым от 1 до 50, тейк и стоп — больше 0 и не больше 50%."
        )
    return symbol, plan


def save_risk_override(payload: object) -> dict[str, object]:
    symbol, plan = parse_risk_override(payload)
    with RISK_LOCK:
        overrides = load_risk_overrides()
        default_plan = default_risk_plan(symbol)
        if (
            plan.leverage == default_plan.leverage
            and plan.take_profit_pct == default_plan.take_profit_pct
            and plan.stop_pct == default_plan.stop_pct
        ):
            overrides.pop(symbol, None)
            current = default_plan
        else:
            overrides[symbol] = plan
            current = plan
        save_risk_overrides(overrides)
    return {
        "symbol": symbol,
        "leverage": current.leverage,
        "take_profit_pct": current.take_profit_pct,
        "stop_pct": current.stop_pct,
        "risk_source": current.source,
    }


def risk_plan(symbol: str) -> RiskPlan:
    return resolve_risk_plan(symbol, load_risk_overrides())


def resolve_risk_plan(symbol: str, overrides: dict[str, RiskPlan]) -> RiskPlan:
    if symbol in overrides:
        return overrides[symbol]
    return default_risk_plan(symbol)


def read_indicator_settings_file() -> dict[str, object]:
    settings = load_stored_indicator_settings()
    return {
        "disabled": settings.disabled,
        "inverted": settings.inverted,
    }


def names_from_settings_list(raw: object, allowed: frozenset[str]) -> frozenset[str]:
    if not isinstance(raw, list):
        return frozenset()
    names: set[str] = set()
    for item in raw:
        if isinstance(item, str) and item in allowed:
            names.add(item)
    return frozenset(names)


def disabled_from_settings(payload: dict[str, object]) -> frozenset[str]:
    disabled = names_from_settings_list(payload.get("disabled"), INDICATOR_NAMES)
    if len(disabled) >= len(INDICATOR_CATALOG):
        return frozenset()
    return disabled


def inverted_from_settings(payload: dict[str, object]) -> frozenset[str]:
    return names_from_settings_list(payload.get("inverted"), INVERTIBLE_INDICATORS)


def load_inverted_indicators() -> frozenset[str]:
    return inverted_from_settings(read_indicator_settings_file())


def load_analysis_settings() -> AnalysisSettings:
    payload = read_indicator_settings_file()
    return AnalysisSettings(
        risk_overrides=load_risk_overrides(),
        disabled=disabled_from_settings(payload),
        inverted=inverted_from_settings(payload),
    )


def save_indicator_settings_file(disabled: frozenset[str], inverted: frozenset[str]) -> None:
    save_stored_indicator_settings(
        [name for name, _group in INDICATOR_CATALOG if name in disabled],
        [name for name, _group in INDICATOR_CATALOG if name in inverted],
    )


@dataclass
class ReliabilityScore:
    hits: int
    samples: int


def fetch_funding_history(market_id: int, hours: int) -> list[FundingInfo]:
    end_ts = int(datetime.now(tz=timezone.utc).timestamp())
    start_ts = end_ts - hours * 3600
    payload = fetch_json(
        "/api/v1/fundings",
        {
            "market_id": str(market_id),
            "resolution": "1h",
            "start_timestamp": str(start_ts),
            "end_timestamp": str(end_ts),
            "count_back": str(hours),
        },
    )
    raw_fundings = payload.get("fundings")
    history: list[FundingInfo] = []
    if not isinstance(raw_fundings, list):
        return history
    for item in raw_fundings:
        if not isinstance(item, dict):
            continue
        timestamp = as_int(item.get("timestamp"), "timestamp")
        if timestamp > 10_000_000_000:
            timestamp = timestamp // 1000
        direction = item.get("direction")
        direction_text = direction if isinstance(direction, str) else ""
        history.append(
            FundingInfo(
                rate_pct=as_float(item.get("rate"), "rate"),
                direction=direction_text,
                paid_at=datetime.fromtimestamp(timestamp, tz=timezone.utc),
            )
        )
    history.sort(key=lambda item: item.paid_at)
    return history


def funding_at(history: list[FundingInfo], when: datetime) -> FundingInfo | None:
    chosen: FundingInfo | None = None
    for item in history:
        if item.paid_at <= when:
            chosen = item
        else:
            break
    return chosen


def candle_index_by_time(candles: list[Candle]) -> dict[datetime, int]:
    indexed: dict[datetime, int] = {}
    for index, candle in enumerate(candles):
        indexed[candle.open_time] = index
    return indexed


def add_reliability_sample(
    score: ReliabilityScore,
    long_ok: bool,
    short_ok: bool,
    change_pct: float,
    stop_pct_value: float,
) -> None:
    if long_ok and not short_ok:
        score.samples += 1
        if change_pct > 0.0:
            score.hits += 1
        return
    if short_ok and not long_ok:
        score.samples += 1
        if change_pct < 0.0:
            score.hits += 1
        return
    if not long_ok and not short_ok:
        score.samples += 1
        if abs(change_pct) >= stop_pct_value:
            score.hits += 1


def reliability_payload(
    score: ReliabilityScore,
    inverted_score: ReliabilityScore | None = None,
) -> dict[str, object]:
    if score.samples <= 0:
        payload: dict[str, object] = {
            "reliability_pct": None,
            "reliability_samples": 0,
        }
    else:
        payload = {
            "reliability_pct": round(100.0 * score.hits / float(score.samples), 1),
            "reliability_samples": score.samples,
        }
    if inverted_score is None:
        return payload
    inverted_payload = reliability_payload(inverted_score)
    payload["inverted_reliability_pct"] = inverted_payload.get("reliability_pct")
    payload["inverted_reliability_samples"] = inverted_payload.get("reliability_samples")
    return payload


def latest_scorable_open(now_utc: datetime) -> datetime:
    last_closed = candle_bucket_start(now_utc) - FOUR_HOURS
    return last_closed - FOUR_HOURS * RELIABILITY_HORIZON


def periods_cover_horizon(now_utc: datetime) -> bool:
    latest = latest_indicator_periods(RELIABILITY_HORIZON)
    needed = latest_scorable_open(now_utc)
    for symbol in WATCHLIST:
        stored = latest.get(symbol)
        if stored is None or stored < needed:
            return False
    return True


def fill_indicator_period_scores() -> None:
    delete_other_indicator_horizons(RELIABILITY_HORIZON)
    known = load_scored_period_keys(RELIABILITY_HORIZON)
    overrides = load_risk_overrides()
    now_utc = datetime.now(tz=timezone.utc)
    markets = load_markets()
    candle_history: dict[str, list[Candle]] = {}
    funding_history: dict[str, list[FundingInfo]] = {}
    needed = list(WATCHLIST)
    for symbol in ("US100", "SPY", "BTC"):
        if symbol not in needed:
            needed.append(symbol)
    for symbol in needed:
        try:
            market = find_market(markets, symbol)
            candles = fetch_mark_candles(market.market_id, RELIABILITY_CANDLES)
            closed, _forming = split_closed_and_forming(candles, now_utc)
        except RuntimeError as error:
            log.error(error)
            continue
        candle_history[symbol] = closed
        if symbol in WATCHLIST:
            try:
                funding_history[symbol] = fetch_funding_history(
                    market.market_id,
                    RELIABILITY_CANDLES * 4,
                )
            except RuntimeError as error:
                log.error(error)
                funding_history[symbol] = []
    for symbol in WATCHLIST:
        asset_candles = candle_history.get(symbol)
        us100_candles = candle_history.get("US100")
        spy_candles = candle_history.get("SPY")
        btc_candles = candle_history.get("BTC")
        if (
            asset_candles is None
            or us100_candles is None
            or spy_candles is None
            or btc_candles is None
        ):
            continue
        us100_index = candle_index_by_time(us100_candles)
        spy_index = candle_index_by_time(spy_candles)
        btc_index = candle_index_by_time(btc_candles)
        market = find_market(markets, symbol)
        plan = resolve_risk_plan(symbol, overrides)
        last_index = len(asset_candles) - RELIABILITY_HORIZON - 1
        if last_index < SMA_SLOW_PERIOD - 1:
            continue
        new_rows: list[IndicatorPeriodScore] = []
        for index in range(SMA_SLOW_PERIOD - 1, last_index + 1):
            candle = asset_candles[index]
            if (symbol, candle.open_time) in known:
                continue
            us100_pos = us100_index.get(candle.open_time)
            spy_pos = spy_index.get(candle.open_time)
            btc_pos = btc_index.get(candle.open_time)
            if us100_pos is None or spy_pos is None or btc_pos is None:
                continue
            if us100_pos < SMA_SLOW_PERIOD - 1 or spy_pos < SMA_SLOW_PERIOD - 1:
                continue
            if btc_pos < SMA_SLOW_PERIOD - 1:
                continue
            decision_at = candle.open_time + FOUR_HOURS
            try:
                snapshot = build_snapshot(symbol, asset_candles[: index + 1], decision_at)
                us100 = build_snapshot("US100", us100_candles[: us100_pos + 1], decision_at)
                spy = build_snapshot("SPY", spy_candles[: spy_pos + 1], decision_at)
                btc = build_snapshot("BTC", btc_candles[: btc_pos + 1], decision_at)
            except RuntimeError:
                continue
            future = asset_candles[index + RELIABILITY_HORIZON]
            if candle.close_price == 0:
                continue
            change_pct = (future.close_price / candle.close_price - 1.0) * 100.0
            calendar = calendar_block(symbol, decision_at)
            funding = funding_at(funding_history.get(symbol, []), decision_at)
            rows = evaluate_checks(snapshot, us100, spy, btc, calendar, market, funding, plan)
            for row in rows:
                if row.name == "Объём контракта":
                    continue
                new_rows.append(
                    IndicatorPeriodScore(
                        symbol=symbol,
                        candle_open_time=candle.open_time,
                        indicator_name=row.name,
                        long_ok=row.long_ok,
                        short_ok=row.short_ok,
                        change_pct=Decimal(str(change_pct)),
                        horizon_candles=RELIABILITY_HORIZON,
                    )
                )
            known.add((symbol, candle.open_time))
        if new_rows:
            save_indicator_period_scores(new_rows)
        delete_indicator_period_scores_before(
            symbol,
            asset_candles[SMA_SLOW_PERIOD - 1].open_time,
        )


def aggregate_indicator_reliability() -> dict[str, dict[str, object]]:
    scores: dict[str, ReliabilityScore] = {}
    for name, _group in INDICATOR_CATALOG:
        scores[name] = ReliabilityScore(0, 0)
    inverted_sma_score = ReliabilityScore(0, 0)
    inverted_calendar_score = ReliabilityScore(0, 0)
    overrides = load_risk_overrides()
    stops: dict[str, float] = {}
    for item in load_indicator_period_scores(RELIABILITY_HORIZON):
        score = scores.get(item.indicator_name)
        if score is None:
            continue
        stop_value = stops.get(item.symbol)
        if stop_value is None:
            stop_value = resolve_risk_plan(item.symbol, overrides).stop_pct
            stops[item.symbol] = stop_value
        change_pct = float(item.change_pct)
        add_reliability_sample(score, item.long_ok, item.short_ok, change_pct, stop_value)
        if item.indicator_name == "SMA6 / SMA18":
            add_reliability_sample(
                inverted_sma_score,
                item.short_ok,
                item.long_ok,
                change_pct,
                stop_value,
            )
        if item.indicator_name == "Календарь":
            add_reliability_sample(
                inverted_calendar_score,
                not item.long_ok,
                not item.short_ok,
                change_pct,
                stop_value,
            )
    payload: dict[str, dict[str, object]] = {}
    for name, score in scores.items():
        inverted_score: ReliabilityScore | None = None
        if name == "SMA6 / SMA18":
            inverted_score = inverted_sma_score
        elif name == "Календарь":
            inverted_score = inverted_calendar_score
        payload[name] = reliability_payload(score, inverted_score)
    return payload


def reliability_has_samples(payload: dict[str, dict[str, object]]) -> bool:
    for score in payload.values():
        samples = score.get("reliability_samples")
        if isinstance(samples, int) and samples > 0:
            return True
    return False


def remember_reliability(
    scores: dict[str, dict[str, object]],
    saved_at: datetime,
) -> dict[str, dict[str, object]]:
    global _reliability_cache
    global _reliability_cache_at
    with RELIABILITY_LOCK:
        _reliability_cache = scores
        _reliability_cache_at = saved_at
        return dict(scores)


def load_indicator_reliability() -> dict[str, dict[str, object]]:
    now_utc = datetime.now(tz=timezone.utc)
    with RELIABILITY_LOCK:
        if (
            _reliability_cache is not None
            and cache_fresh(_reliability_cache_at, RELIABILITY_TTL, now_utc)
        ):
            return dict(_reliability_cache)
    with RELIABILITY_COMPUTE_LOCK:
        now_utc = datetime.now(tz=timezone.utc)
        with RELIABILITY_LOCK:
            if (
                _reliability_cache is not None
                and cache_fresh(_reliability_cache_at, RELIABILITY_TTL, now_utc)
            ):
                return dict(_reliability_cache)
        run = load_indicator_score_run()
        if (
            run is not None
            and run.horizon_candles == RELIABILITY_HORIZON
            and cache_fresh(run.checked_at, RELIABILITY_TTL, now_utc)
            and periods_cover_horizon(now_utc)
        ):
            return remember_reliability(aggregate_indicator_reliability(), run.checked_at)
        try:
            if not periods_cover_horizon(now_utc):
                fill_indicator_period_scores()
            computed = aggregate_indicator_reliability()
        except (RuntimeError, TimeoutError, OSError) as error:
            log.error(error)
            return {}
        if not reliability_has_samples(computed):
            return computed
        saved_at = datetime.now(tz=timezone.utc)
        save_indicator_score_run(
            IndicatorScoreRun(checked_at=saved_at, horizon_candles=RELIABILITY_HORIZON)
        )
        return remember_reliability(computed, saved_at)


def indicators_settings_payload() -> dict[str, object]:
    stored = read_indicator_settings_file()
    disabled = disabled_from_settings(stored)
    inverted = inverted_from_settings(stored)
    try:
        reliability = load_indicator_reliability()
    except (RuntimeError, TimeoutError, OSError) as error:
        log.error(error)
        reliability = {}
    indicators: list[dict[str, object]] = []
    for name, group in INDICATOR_CATALOG:
        inverted_on = name in inverted
        item: dict[str, object] = {
            "name": name,
            "group": group,
            "enabled": name not in disabled,
            "invertible": name in INVERTIBLE_INDICATORS,
            "inverted": inverted_on,
            "reliability_pct": None,
            "reliability_samples": 0,
            "inverted_reliability_pct": None,
            "inverted_reliability_samples": 0,
        }
        score = reliability.get(name)
        if isinstance(score, dict):
            item["reliability_pct"] = score.get("reliability_pct")
            item["reliability_samples"] = score.get("reliability_samples")
            if name in INVERTIBLE_INDICATORS:
                item["inverted_reliability_pct"] = score.get("inverted_reliability_pct")
                item["inverted_reliability_samples"] = score.get("inverted_reliability_samples")
        indicators.append(item)
    return {
        "disabled": [name for name, _group in INDICATOR_CATALOG if name in disabled],
        "inverted": [name for name, _group in INDICATOR_CATALOG if name in inverted],
        "indicators": indicators,
    }


def save_indicator_settings(payload: object) -> dict[str, object]:
    if not isinstance(payload, dict):
        raise RuntimeError("Нужен объект со списком disabled.")
    raw = payload.get("disabled")
    if not isinstance(raw, list):
        raise RuntimeError("Нужен список disabled.")
    disabled: set[str] = set()
    for item in raw:
        if not isinstance(item, str) or item.strip() == "":
            raise RuntimeError("Имя индикатора должно быть строкой.")
        name = item.strip()
        if name not in INDICATOR_NAMES:
            raise RuntimeError(f"Неизвестный индикатор: {name}")
        disabled.add(name)
    if len(disabled) >= len(INDICATOR_CATALOG):
        raise RuntimeError("Нужно оставить хотя бы один индикатор.")
    raw_inverted = payload.get("inverted")
    inverted: set[str]
    if raw_inverted is None:
        inverted = set(load_inverted_indicators())
    else:
        if not isinstance(raw_inverted, list):
            raise RuntimeError("Нужен список inverted.")
        inverted = set()
        for item in raw_inverted:
            if not isinstance(item, str) or item.strip() == "":
                raise RuntimeError("Имя индикатора должно быть строкой.")
            name = item.strip()
            if name not in INVERTIBLE_INDICATORS:
                raise RuntimeError(f"Индикатор нельзя развернуть: {name}")
            inverted.add(name)
    with INDICATOR_LOCK:
        save_indicator_settings_file(frozenset(disabled), frozenset(inverted))
        return indicators_settings_payload()


def invert_check_row(row: CheckRow) -> CheckRow:
    if row.name == "Календарь":
        inverted_ok = not row.long_ok
        detail = (
            "Календарный запрет наоборот: вход разрешён только в закрытое окном время."
            if inverted_ok
            else f"{row.detail} Запрет наоборот: обычное окно сейчас закрыто."
        )
        return CheckRow(
            name=row.name,
            group=row.group,
            long_ok=inverted_ok,
            short_ok=inverted_ok,
            detail=detail,
        )
    return CheckRow(
        name=row.name,
        group=row.group,
        long_ok=row.short_ok,
        short_ok=row.long_ok,
        detail=f"{row.detail}, голос наоборот",
    )


def apply_indicator_inversion(rows: list[CheckRow], inverted: frozenset[str]) -> list[CheckRow]:
    if not inverted:
        return rows
    result: list[CheckRow] = []
    for row in rows:
        if row.name in inverted:
            result.append(invert_check_row(row))
        else:
            result.append(row)
    return result


def enabled_checks(rows: list[CheckRow], disabled: frozenset[str]) -> list[CheckRow]:
    return [row for row in rows if row.name not in disabled]


def live_checks(rows: list[CheckRow], settings: AnalysisSettings) -> list[CheckRow]:
    return enabled_checks(apply_indicator_inversion(rows, settings.inverted), settings.disabled)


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


def three_candle_votes(last_three_dirs: str) -> tuple[bool, bool]:
    if len(last_three_dirs) < 3:
        return False, False
    bull_count = last_three_dirs.count("+")
    bear_count = last_three_dirs.count("-")
    last_dir = last_three_dirs[-1]
    long_ok = bull_count >= 2 and last_dir == "+"
    short_ok = bear_count >= 2 and last_dir == "-"
    return long_ok, short_ok


def range_position(snapshot: TrendSnapshot) -> float:
    span = snapshot.high_24h - snapshot.low_24h
    if span <= 0:
        return 0.5
    return (snapshot.last_price - snapshot.low_24h) / span


def funding_votes(funding: FundingInfo | None) -> tuple[bool, bool, str]:
    if funding is None:
        return True, True, "фандинг: данных нет, фильтр не запрещает вход"
    rate = funding.rate_pct
    direction = funding.direction
    longs_pay = direction == "long" or (direction == "" and rate > 0)
    shorts_pay = direction == "short" or (direction == "" and rate < 0)
    expensive = abs(rate) > USUAL_FUNDING_PCT
    long_ok = not (expensive and longs_pay)
    short_ok = not (expensive and shorts_pay)
    detail = (
        f"ставка {rate:.4f}%, направление {direction or 'н/д'}, "
        f"обычный ориентир {USUAL_FUNDING_PCT:.4f}%"
    )
    return long_ok, short_ok, detail


def evaluate_checks(
    snapshot: TrendSnapshot,
    us100: TrendSnapshot,
    spy: TrendSnapshot,
    btc: TrendSnapshot,
    calendar: CalendarBlock,
    market: MarketInfo,
    funding: FundingInfo | None,
    plan: RiskPlan,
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

    long_three, short_three = three_candle_votes(snapshot.last_three_dirs)
    rows.append(
        CheckRow(
            name="Три 4ч свечи",
            group=GROUP_DIRECTION,
            long_ok=long_three,
            short_ok=short_three,
            detail=f"последние закрытые свечи: {snapshot.last_three_dirs}",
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

    tp = plan.take_profit_pct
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

    max_range = plan.stop_pct * 2.0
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

    position = range_position(snapshot)
    long_edge = position <= 1.0 - RANGE_EDGE_SHARE
    short_edge = position >= RANGE_EDGE_SHARE
    rows.append(
        CheckRow(
            name="Край диапазона",
            group=GROUP_RISK,
            long_ok=long_edge,
            short_ok=short_edge,
            detail=(
                f"цена в диапазоне 24ч: {position * 100:.0f}% от минимума "
                f"{snapshot.low_24h:.6g} к максимуму {snapshot.high_24h:.6g}"
            ),
        )
    )

    long_funding, short_funding, funding_detail = funding_votes(funding)
    rows.append(
        CheckRow(
            name="Фандинг",
            group=GROUP_CONTEXT,
            long_ok=long_funding,
            short_ok=short_funding,
            detail=funding_detail,
        )
    )

    volume_ok = market.daily_quote_volume >= GRAM_THIN_VOLUME_USD
    rows.append(
        CheckRow(
            name="Объём контракта",
            group=GROUP_CONTEXT,
            long_ok=volume_ok,
            short_ok=volume_ok,
            detail=(
                f"суточный оборот {market.daily_quote_volume:.0f} USD, "
                f"порог тонкого рынка {GRAM_THIN_VOLUME_USD:.0f} USD"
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
    settings: AnalysisSettings,
) -> AssetAnalysis:
    market = find_market(markets, symbol)
    if market.market_id not in candle_cache:
        candle_cache[market.market_id] = load_mark_candles(market)
    candles = candle_cache[market.market_id]
    if symbol not in snapshot_cache:
        snapshot_cache[symbol] = build_snapshot(symbol, candles, now_utc)
    snapshot = snapshot_cache[symbol]

    for filter_symbol in ("US100", "SPY", "BTC"):
        if filter_symbol not in snapshot_cache:
            filter_market = find_market(markets, filter_symbol)
            if filter_market.market_id not in candle_cache:
                candle_cache[filter_market.market_id] = load_mark_candles(filter_market)
            snapshot_cache[filter_symbol] = build_snapshot(
                filter_symbol,
                candle_cache[filter_market.market_id],
                now_utc,
            )

    funding = load_funding(market.market_id)
    calendar = calendar_block(symbol, now_utc)
    plan = resolve_risk_plan(symbol, settings.risk_overrides)
    checks = live_checks(
        evaluate_checks(
            snapshot,
            snapshot_cache["US100"],
            snapshot_cache["SPY"],
            snapshot_cache["BTC"],
            calendar,
            market,
            funding,
            plan,
        ),
        settings,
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
        leverage=plan.leverage,
        take_profit_pct=plan.take_profit_pct,
        stop_pct=plan.stop_pct,
        risk_source=plan.source,
        candles=build_chart_points(candles, now_utc),
        checks=checks,
        groups=group_checks(checks),
        notes=extra_notes(market, funding, plan),
    )


def extra_notes(market: MarketInfo, funding: FundingInfo | None, plan: RiskPlan) -> list[str]:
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
    notes.append(
        f"Риск-план ({plan.source}): плечо {plan.leverage}×, "
        f"тейк +{plan.take_profit_pct:.1f}%, стоп −{plan.stop_pct:.1f}%."
    )
    return notes


def all_ok(rows: Iterable[CheckRow], side: str) -> bool:
    seen = False
    for row in rows:
        seen = True
        if side == "long" and not row.long_ok:
            return False
        if side == "short" and not row.short_ok:
            return False
    return seen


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


@dataclass(frozen=True)
class OpenCandidate:
    symbol: str
    side: str
    leverage: int
    take_profit_pct: float
    stop_pct: float
    risk_source: str
    votes_for: int
    votes_against: int
    reason: str


@dataclass(frozen=True)
class OpenDecision:
    action: str
    candidates: list[OpenCandidate]
    deferred: list[OpenCandidate]
    reason: str


def analyze_watchlist(now_utc: datetime) -> list[AssetAnalysis]:
    markets = load_markets()
    candle_cache: dict[int, list[Candle]] = {}
    snapshot_cache: dict[str, TrendSnapshot] = {}
    settings = load_analysis_settings()
    analyses: list[AssetAnalysis] = []
    for symbol in WATCHLIST:
        analyses.append(
            analyze_symbol(symbol, markets, candle_cache, snapshot_cache, now_utc, settings)
        )
    return analyses


def decision_rank(symbol: str) -> int:
    if symbol in DECISION_PRIORITY:
        return DECISION_PRIORITY.index(symbol)
    return len(DECISION_PRIORITY) + WATCHLIST.index(symbol)


def same_direction_conflict(left: OpenCandidate, right: OpenCandidate) -> bool:
    if left.side != right.side:
        return False
    left_chip = left.symbol in CHIP_SYMBOLS
    right_chip = right.symbol in CHIP_SYMBOLS
    if left_chip and right_chip:
        return True
    crypto_pair = frozenset({left.symbol, right.symbol})
    if crypto_pair == frozenset({"BTC", "GRAM"}):
        return True
    left_index = left.symbol in INDEX_SYMBOLS
    right_index = right.symbol in INDEX_SYMBOLS
    if left_index and right_index:
        return True
    left_stock = left.symbol in STOCK_SYMBOLS
    right_stock = right.symbol in STOCK_SYMBOLS
    return (left_index and right_stock) or (right_index and left_stock)


def side_candidates(analysis: AssetAnalysis) -> list[OpenCandidate]:
    candidates: list[OpenCandidate] = []
    if analysis.long_ready and analysis.short_ready:
        return candidates
    if analysis.long_ready:
        candidates.append(
            OpenCandidate(
                symbol=analysis.symbol,
                side="long",
                leverage=analysis.leverage,
                take_profit_pct=analysis.take_profit_pct,
                stop_pct=analysis.stop_pct,
                risk_source=analysis.risk_source,
                votes_for=analysis.long_for,
                votes_against=analysis.long_against,
                reason="все индикаторы за лонг",
            )
        )
    if analysis.short_ready:
        candidates.append(
            OpenCandidate(
                symbol=analysis.symbol,
                side="short",
                leverage=analysis.leverage,
                take_profit_pct=analysis.take_profit_pct,
                stop_pct=analysis.stop_pct,
                risk_source=analysis.risk_source,
                votes_for=analysis.short_for,
                votes_against=analysis.short_against,
                reason="все индикаторы за шорт",
            )
        )
    return candidates


def choose_open(analyses: list[AssetAnalysis]) -> OpenDecision:
    ready: list[OpenCandidate] = []
    for analysis in analyses:
        ready.extend(side_candidates(analysis))
    ready.sort(key=lambda candidate: decision_rank(candidate.symbol))
    if not ready:
        return OpenDecision(
            action="skip",
            candidates=[],
            deferred=[],
            reason="Ни один инструмент не собрал все индикаторы в одну сторону. Сейчас ничего не открывать.",
        )
    chosen: list[OpenCandidate] = []
    deferred: list[OpenCandidate] = []
    for candidate in ready:
        blocked = False
        for selected in chosen:
            if same_direction_conflict(selected, candidate):
                deferred.append(
                    OpenCandidate(
                        symbol=candidate.symbol,
                        side=candidate.side,
                        leverage=candidate.leverage,
                        take_profit_pct=candidate.take_profit_pct,
                        stop_pct=candidate.stop_pct,
                        risk_source=candidate.risk_source,
                        votes_for=candidate.votes_for,
                        votes_against=candidate.votes_against,
                        reason=f"близкая ставка к {selected.symbol} {selected.side}",
                    )
                )
                blocked = True
                break
        if blocked:
            continue
        if len(chosen) >= 4:
            deferred.append(
                OpenCandidate(
                    symbol=candidate.symbol,
                    side=candidate.side,
                    leverage=candidate.leverage,
                    take_profit_pct=candidate.take_profit_pct,
                    stop_pct=candidate.stop_pct,
                    risk_source=candidate.risk_source,
                    votes_for=candidate.votes_for,
                    votes_against=candidate.votes_against,
                    reason="лимит плана: не больше 4 позиций",
                )
            )
            continue
        chosen.append(candidate)
    names = ", ".join(f"{item.symbol} {item.side}" for item in chosen)
    return OpenDecision(
        action="open",
        candidates=chosen,
        deferred=deferred,
        reason=(
            f"План разрешает открыть: {names}. "
            "Скрипт не видит уже открытые позиции Walt и сам сделку не открывает."
        ),
    )


def indicator_payload(row: CheckRow) -> dict[str, object]:
    return {
        "name": row.name,
        "group": row.group,
        "long_ok": row.long_ok,
        "short_ok": row.short_ok,
        "detail": row.detail,
    }


def candidate_payload(candidate: OpenCandidate) -> dict[str, object]:
    return {
        "symbol": candidate.symbol,
        "side": candidate.side,
        "leverage": candidate.leverage,
        "take_profit_pct": candidate.take_profit_pct,
        "stop_pct": candidate.stop_pct,
        "risk_source": candidate.risk_source,
        "votes_for": candidate.votes_for,
        "votes_against": candidate.votes_against,
        "reason": candidate.reason,
    }


def instrument_payload(analysis: AssetAnalysis) -> dict[str, object]:
    return {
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
        "strategy_count": analysis.strategy_count,
        "leverage": analysis.leverage,
        "take_profit_pct": analysis.take_profit_pct,
        "stop_pct": analysis.stop_pct,
        "risk_source": analysis.risk_source,
        "indicators": [indicator_payload(row) for row in analysis.checks],
    }


def summary_payload(now_utc: datetime) -> dict[str, object]:
    analyses = analyze_watchlist(now_utc)
    decision = choose_open(analyses)
    return {
        "checked_at_msk": moscow_now(now_utc).strftime("%Y-%m-%d %H:%M"),
        "decision": {
            "action": decision.action,
            "reason": decision.reason,
            "open": [candidate_payload(item) for item in decision.candidates],
            "deferred": [candidate_payload(item) for item in decision.deferred],
        },
        "instruments": [instrument_payload(analysis) for analysis in analyses],
    }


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
    now_utc = datetime.now(tz=timezone.utc)
    if bool(args.summary):
        try:
            print(json.dumps(summary_payload(now_utc), ensure_ascii=False, indent=2))
        except RuntimeError as error:
            print(str(error), file=sys.stderr)
            return 1
        return 0
    symbol = str(args.symbol).upper()
    try:
        markets = load_markets()
        market = find_market(markets, symbol)
        snapshot = build_snapshot(symbol, load_mark_candles(market), now_utc)
        us100_market = find_market(markets, "US100")
        spy_market = find_market(markets, "SPY")
        btc_market = find_market(markets, "BTC")
        us100 = build_snapshot("US100", load_mark_candles(us100_market), now_utc)
        spy = build_snapshot("SPY", load_mark_candles(spy_market), now_utc)
        btc = build_snapshot("BTC", load_mark_candles(btc_market), now_utc)
        funding = load_funding(market.market_id)
        calendar = calendar_block(symbol, now_utc)
        settings = load_analysis_settings()
        plan = resolve_risk_plan(symbol, settings.risk_overrides)
        rows = live_checks(
            evaluate_checks(snapshot, us100, spy, btc, calendar, market, funding, plan),
            settings,
        )
        notes = extra_notes(market, funding, plan)
        print_report(snapshot, rows, notes, now_utc)
    except RuntimeError as error:
        print(str(error), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
