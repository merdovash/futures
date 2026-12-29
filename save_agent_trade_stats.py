"""Сохранить снимок статистики операций агента для дашборда.

Скрипт читает JSON ответа perps_trade_results из stdin
и пишет cache/agent_trade_stats.json. Сделки не открывает.
"""

from __future__ import annotations

import json
import sys

from dashboard_server import save_trade_stats


def main() -> int:
    raw = sys.stdin.read()
    if raw.strip() == "":
        print("Нужен JSON статистики операций.", file=sys.stderr)
        return 1
    try:
        payload = json.loads(raw)
        snapshot = save_trade_stats(payload)
    except json.JSONDecodeError:
        print("stdin должен быть JSON.", file=sys.stderr)
        return 1
    except RuntimeError as error:
        print(str(error), file=sys.stderr)
        return 1
    print(json.dumps(snapshot, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
