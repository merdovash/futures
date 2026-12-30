"""Сохранить снимок открытых позиций агента для дашборда.

Скрипт читает JSON из stdin и пишет снимок позиций в PostgreSQL.
Сделки не открывает.
"""

from __future__ import annotations

import json
import sys

from dashboard_server import save_agent_positions


def main() -> int:
    raw = sys.stdin.read()
    if raw.strip() == "":
        print("Нужен JSON со списком positions.", file=sys.stderr)
        return 1
    try:
        payload = json.loads(raw)
        snapshot = save_agent_positions(payload)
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
