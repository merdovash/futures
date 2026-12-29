"""Локальный сервер дашборда: график и активные фильтры плана.

Сервер только читает рынок и отдаёт страницу. Сделки не открывает.
"""

from __future__ import annotations

import json
import sys
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

from check_plan_filters import (
    WATCHLIST,
    AssetAnalysis,
    Candle,
    ChartPoint,
    CheckRow,
    StrategyGroup,
    TrendSnapshot,
    analyze_symbol,
    load_markets,
    watch_group_name,
)


HOST = "127.0.0.1"
PORT = 8765
ROOT = Path(__file__).resolve().parent
DASHBOARD_FILE = ROOT / "dashboard.html"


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


def group_payload(group: StrategyGroup) -> dict[str, object]:
    return {
        "name": group.name,
        "long_for": group.long_for,
        "long_against": group.long_against,
        "short_for": group.short_for,
        "short_against": group.short_against,
        "strategy_count": group.strategy_count,
        "checks": [check_payload(row) for row in group.checks],
    }


def analysis_payload(analysis: AssetAnalysis) -> dict[str, object]:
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


def watchlist_payload() -> dict[str, object]:
    now_utc = datetime.now(tz=timezone.utc)
    markets = load_markets()
    candle_cache: dict[int, list[Candle]] = {}
    snapshot_cache: dict[str, TrendSnapshot] = {}
    items: list[dict[str, object]] = []
    selected: dict[str, object] | None = None
    for symbol in WATCHLIST:
        analysis = analyze_symbol(
            symbol,
            markets,
            candle_cache,
            snapshot_cache,
            now_utc,
        )
        payload = analysis_payload(analysis)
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
                "strategy_count": analysis.strategy_count,
            }
        )
        if selected is None:
            selected = payload
    return {
        "checked_at_msk": datetime.now(tz=timezone.utc).astimezone().strftime("%Y-%m-%d %H:%M"),
        "items": items,
        "selected": selected,
    }


def asset_payload(symbol: str) -> dict[str, object]:
    now_utc = datetime.now(tz=timezone.utc)
    markets = load_markets()
    analysis = analyze_symbol(symbol.upper(), markets, {}, {}, now_utc)
    return analysis_payload(analysis)


class DashboardHandler(BaseHTTPRequestHandler):
    def log_message(self, format: str, *args: object) -> None:
        sys.stdout.write("%s - %s\n" % (self.address_string(), format % args))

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

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        if parsed.path in {"/", "/index.html"}:
            if not DASHBOARD_FILE.exists():
                self.send_json(500, {"error": "Файл dashboard.html не найден."})
                return
            body = DASHBOARD_FILE.read_bytes()
            self.send_bytes(200, "text/html; charset=utf-8", body)
            return
        try:
            if parsed.path == "/api/watchlist":
                self.send_json(200, watchlist_payload())
                return
            if parsed.path == "/api/asset":
                query = parse_qs(parsed.query)
                symbols = query.get("symbol", [])
                if not symbols:
                    self.send_json(400, {"error": "Нужен параметр symbol."})
                    return
                self.send_json(200, asset_payload(symbols[0]))
                return
        except RuntimeError as error:
            self.send_json(502, {"error": str(error)})
            return
        self.send_json(404, {"error": "Страница не найдена."})


def main() -> int:
    server = ThreadingHTTPServer((HOST, PORT), DashboardHandler)
    print(f"Дашборд: http://{HOST}:{PORT}")
    print("Остановка: Ctrl+C")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nСервер остановлен.")
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
