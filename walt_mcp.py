"""Клиент Walt MCP для дашборда: OAuth, чтение счёта и сделки.

Дашборд сам проходит OAuth и вызывает инструменты MCP.
Токены хранятся в cache/walt_oauth.json и в git не попадают.
"""

from __future__ import annotations

import base64
import hashlib
import json
import os
import secrets
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from pathlib import Path

from check_plan_filters import WATCHLIST, risk_plan
from portal_auth import load_env_file


ROOT = Path(__file__).resolve().parent
CACHE_DIR = ROOT / "cache"
TOKEN_FILE = CACHE_DIR / "walt_oauth.json"
PENDING_OAUTH_FILE = CACHE_DIR / "walt_oauth_pending.json"
MCP_URL = "https://wallettg.net/bot-relay/public-api/mcp"
AUTH_SERVER = "https://wallettg.net/bot-relay/public-api"
AUTHORIZE_URL = AUTH_SERVER + "/oauth/v1/authorize"
TOKEN_URL = AUTH_SERVER + "/oauth/v1/token"
REGISTER_URL = AUTH_SERVER + "/oauth/v1/register"
DEFAULT_LOCAL_REDIRECT_URI = "http://127.0.0.1:8765/oauth/callback"
STANDARD_MARGIN = Decimal("50")
PROTOCOL_VERSION = "2025-11-25"
CLIENT_NAME = "Futures dashboard"
MSK = timezone(timedelta(hours=3))
HTTP_TIMEOUT = 30
PREVIEW_TTL_SECONDS = 80
TOKEN_REFRESH_SKEW = 60
USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/131.0.0.0 Safari/537.36"
)

AUTH_LOCK = threading.Lock()
SESSION_LOCK = threading.Lock()
PREVIEW_LOCK = threading.Lock()


@dataclass
class OAuthTokens:
    client_id: str
    access_token: str
    refresh_token: str
    expires_at: float
    scope: str
    redirect_uri: str


@dataclass
class PendingOAuth:
    state: str
    code_verifier: str
    client_id: str
    redirect_uri: str


@dataclass
class ContractInfo:
    contract_id: int
    symbol: str
    tick_size: Decimal
    min_size_quote: Decimal
    max_size_quote: Decimal
    max_leverage: int
    tpsl_buffer: Decimal
    price_decimals: int


@dataclass
class PendingPreview:
    preview_id: str
    confirmation_token: str
    summary: str
    expires_at: float
    action: str
    symbol: str
    side: str
    details: dict[str, object]


@dataclass
class McpSession:
    session_id: str
    protocol_version: str
    next_id: int


class WaltMcpError(RuntimeError):
    """Ошибка вызова Walt MCP или подготовки сделки."""


_SESSION: McpSession | None = None
_PREVIEWS: dict[str, PendingPreview] = {}


def as_text(value: object) -> str:
    if isinstance(value, str):
        return value
    if isinstance(value, bool) or value is None:
        return ""
    if isinstance(value, (int, float, Decimal)):
        return str(value)
    return ""


def as_optional_int(value: object) -> int | None:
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


def json_object(value: object) -> dict[str, object]:
    if isinstance(value, dict):
        result: dict[str, object] = {}
        for key, item in value.items():
            if isinstance(key, str):
                result[key] = item
        return result
    return {}


def json_list(value: object) -> list[object]:
    if isinstance(value, list):
        return value
    return []


def b64url(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def http_request(
    url: str,
    method: str,
    headers: dict[str, str],
    body: bytes | None,
) -> tuple[int, dict[str, str], bytes]:
    request = urllib.request.Request(url, data=body, method=method)
    request.add_header("User-Agent", USER_AGENT)
    for key, value in headers.items():
        request.add_header(key, value)
    try:
        with urllib.request.urlopen(request, timeout=HTTP_TIMEOUT) as response:
            response_headers: dict[str, str] = {}
            for key, value in response.headers.items():
                response_headers[key.lower()] = value
            return int(response.status), response_headers, response.read()
    except urllib.error.HTTPError as error:
        response_headers = {}
        for key, value in error.headers.items():
            response_headers[key.lower()] = value
        return int(error.code), response_headers, error.read()
    except urllib.error.URLError as error:
        raise WaltMcpError(f"Walt недоступен: {error.reason}") from error


def parse_json_bytes(raw: bytes) -> object:
    if raw == b"":
        return None
    try:
        return json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise WaltMcpError("Walt вернул ответ, который не является JSON.") from error


def parse_sse_json(raw: bytes) -> object:
    text = raw.decode("utf-8")
    payloads: list[str] = []
    current: list[str] = []
    for line in text.splitlines():
        if line.startswith("data:"):
            current.append(line[5:].lstrip())
        elif line == "":
            if current:
                payloads.append("\n".join(current))
                current = []
    if current:
        payloads.append("\n".join(current))
    for payload in reversed(payloads):
        if payload == "":
            continue
        try:
            parsed = json.loads(payload)
        except json.JSONDecodeError:
            continue
        if isinstance(parsed, dict) and ("result" in parsed or "error" in parsed):
            return parsed
    raise WaltMcpError("Walt MCP вернул поток без JSON-RPC ответа.")


def load_tokens() -> OAuthTokens | None:
    if not TOKEN_FILE.exists():
        return None
    try:
        payload = json.loads(TOKEN_FILE.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    data = json_object(payload)
    client_id = as_text(data.get("client_id"))
    access_token = as_text(data.get("access_token"))
    refresh_token = as_text(data.get("refresh_token"))
    expires_at = as_decimal(data.get("expires_at"))
    if client_id == "" or access_token == "" or expires_at is None:
        return None
    return OAuthTokens(
        client_id=client_id,
        access_token=access_token,
        refresh_token=refresh_token,
        expires_at=float(expires_at),
        scope=as_text(data.get("scope")),
        redirect_uri=as_text(data.get("redirect_uri")),
    )


def save_tokens(tokens: OAuthTokens) -> None:
    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    payload = {
        "client_id": tokens.client_id,
        "access_token": tokens.access_token,
        "refresh_token": tokens.refresh_token,
        "expires_at": tokens.expires_at,
        "scope": tokens.scope,
        "redirect_uri": tokens.redirect_uri,
    }
    tmp_path = TOKEN_FILE.with_suffix(".tmp")
    tmp_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp_path.replace(TOKEN_FILE)


def load_pending_oauth() -> PendingOAuth | None:
    if not PENDING_OAUTH_FILE.exists():
        return None
    try:
        payload = json.loads(PENDING_OAUTH_FILE.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    data = json_object(payload)
    state = as_text(data.get("state"))
    verifier = as_text(data.get("code_verifier"))
    client_id = as_text(data.get("client_id"))
    pending_redirect = as_text(data.get("redirect_uri"))
    if state == "" or verifier == "" or client_id == "":
        return None
    return PendingOAuth(
        state=state,
        code_verifier=verifier,
        client_id=client_id,
        redirect_uri=pending_redirect,
    )


def save_pending_oauth(pending: PendingOAuth) -> None:
    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    payload = {
        "state": pending.state,
        "code_verifier": pending.code_verifier,
        "client_id": pending.client_id,
        "redirect_uri": pending.redirect_uri,
    }
    tmp_path = PENDING_OAUTH_FILE.with_suffix(".tmp")
    tmp_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp_path.replace(PENDING_OAUTH_FILE)


def clear_pending_oauth() -> None:
    if PENDING_OAUTH_FILE.exists():
        PENDING_OAUTH_FILE.unlink()


def redirect_uri() -> str:
    load_env_file()
    explicit = os.environ.get("WALT_REDIRECT_URI", "").strip()
    if explicit != "":
        return explicit
    public_url = os.environ.get("PUBLIC_URL", "").strip().rstrip("/")
    if public_url != "":
        return public_url + "/oauth/callback"
    domain = os.environ.get("DOMAIN", "").strip()
    node_env = os.environ.get("NODE_ENV", "").strip()
    if node_env == "production" and domain != "":
        subdomain = os.environ.get("FUTURES_SUBDOMAIN", "futures").strip() or "futures"
        return f"https://{subdomain}.{domain}/oauth/callback"
    port = os.environ.get("PORT", "8765").strip() or "8765"
    return f"http://127.0.0.1:{port}/oauth/callback"


def stored_redirect_uri(saved: str) -> str:
    if saved != "":
        return saved
    return DEFAULT_LOCAL_REDIRECT_URI


def register_client() -> str:
    current_redirect = redirect_uri()
    tokens = load_tokens()
    if (
        tokens is not None
        and tokens.client_id != ""
        and stored_redirect_uri(tokens.redirect_uri) == current_redirect
    ):
        return tokens.client_id
    pending = load_pending_oauth()
    if pending is not None and stored_redirect_uri(pending.redirect_uri) == current_redirect:
        return pending.client_id
    body = json.dumps(
        {
            "redirect_uris": [current_redirect],
            "client_name": CLIENT_NAME,
            "token_endpoint_auth_method": "none",
            "grant_types": ["authorization_code", "refresh_token"],
            "response_types": ["code"],
        }
    ).encode("utf-8")
    status, _headers, raw = http_request(
        REGISTER_URL,
        "POST",
        {"Content-Type": "application/json", "Accept": "application/json"},
        body,
    )
    payload = json_object(parse_json_bytes(raw))
    client_id = as_text(payload.get("client_id"))
    if status >= 400 or client_id == "":
        description = as_text(payload.get("error_description")) or as_text(payload.get("error"))
        raise WaltMcpError(description or "Не удалось зарегистрировать клиент Walt MCP.")
    return client_id


def start_oauth() -> str:
    with AUTH_LOCK:
        current_redirect = redirect_uri()
        client_id = register_client()
        verifier = secrets.token_urlsafe(64)
        challenge = b64url(hashlib.sha256(verifier.encode("ascii")).digest())
        state = secrets.token_urlsafe(24)
        save_pending_oauth(
            PendingOAuth(
                state=state,
                code_verifier=verifier,
                client_id=client_id,
                redirect_uri=current_redirect,
            )
        )
        query = urllib.parse.urlencode(
            {
                "response_type": "code",
                "client_id": client_id,
                "redirect_uri": current_redirect,
                "scope": "perps.trade",
                "state": state,
                "code_challenge": challenge,
                "code_challenge_method": "S256",
                "resource": MCP_URL,
            }
        )
        return AUTHORIZE_URL + "?" + query


def exchange_token(form: dict[str, str]) -> OAuthTokens:
    body = urllib.parse.urlencode(form).encode("utf-8")
    status, _headers, raw = http_request(
        TOKEN_URL,
        "POST",
        {
            "Content-Type": "application/x-www-form-urlencoded",
            "Accept": "application/json",
        },
        body,
    )
    payload = json_object(parse_json_bytes(raw))
    access_token = as_text(payload.get("access_token"))
    if status >= 400 or access_token == "":
        description = as_text(payload.get("error_description")) or as_text(payload.get("error"))
        raise WaltMcpError(description or "Walt не выдал токен доступа.")
    expires_in = as_decimal(payload.get("expires_in"))
    lifetime = float(expires_in) if expires_in is not None else 900.0
    refresh_token = as_text(payload.get("refresh_token"))
    current = load_tokens()
    if refresh_token == "" and current is not None:
        refresh_token = current.refresh_token
    client_id = form.get("client_id", "")
    if client_id == "" and current is not None:
        client_id = current.client_id
    redirect = ""
    if current is not None:
        redirect = current.redirect_uri
    return OAuthTokens(
        client_id=client_id,
        access_token=access_token,
        refresh_token=refresh_token,
        expires_at=time.time() + lifetime,
        scope=as_text(payload.get("scope")) or (current.scope if current is not None else ""),
        redirect_uri=redirect,
    )


def finish_oauth(query: dict[str, list[str]]) -> None:
    error = ""
    error_values = query.get("error", [])
    if error_values:
        error = error_values[0]
    if error != "":
        description_values = query.get("error_description", [])
        description = description_values[0] if description_values else error
        raise WaltMcpError(f"Вход в Walt отклонён: {description}")
    code_values = query.get("code", [])
    state_values = query.get("state", [])
    if not code_values or not state_values:
        raise WaltMcpError("Walt не вернул код авторизации.")
    with AUTH_LOCK:
        pending = load_pending_oauth()
        if pending is None or pending.state != state_values[0]:
            raise WaltMcpError("Сессия входа в Walt устарела. Подключите Walt ещё раз.")
        current_redirect = stored_redirect_uri(pending.redirect_uri)
        tokens = exchange_token(
            {
                "grant_type": "authorization_code",
                "code": code_values[0],
                "redirect_uri": current_redirect,
                "client_id": pending.client_id,
                "code_verifier": pending.code_verifier,
            }
        )
        tokens.redirect_uri = current_redirect
        save_tokens(tokens)
        clear_pending_oauth()
        reset_session()


def refresh_tokens(tokens: OAuthTokens) -> OAuthTokens:
    if tokens.refresh_token == "":
        raise WaltMcpError("Нужно заново подключить Walt: нет refresh-токена.")
    refreshed = exchange_token(
        {
            "grant_type": "refresh_token",
            "refresh_token": tokens.refresh_token,
            "client_id": tokens.client_id,
        }
    )
    save_tokens(refreshed)
    return refreshed


def current_tokens() -> OAuthTokens:
    with AUTH_LOCK:
        tokens = load_tokens()
        if tokens is None:
            raise WaltMcpError("Сначала подключите Walt на дашборде.")
        if tokens.expires_at - TOKEN_REFRESH_SKEW <= time.time():
            tokens = refresh_tokens(tokens)
        return tokens


def reset_session() -> None:
    global _SESSION
    with SESSION_LOCK:
        _SESSION = None


def parse_rpc_body(status: int, headers: dict[str, str], raw: bytes) -> object:
    content_type = headers.get("content-type", "")
    if status == 202:
        return None
    if status == 401:
        raise WaltMcpError("Токен Walt истёк или отклонён.")
    if status == 404:
        raise WaltMcpError("Сессия Walt MCP закрыта.")
    if "text/event-stream" in content_type:
        payload = parse_sse_json(raw)
    else:
        payload = parse_json_bytes(raw)
    if status >= 400:
        data = json_object(payload)
        error = json_object(data.get("error"))
        message = as_text(error.get("message")) or as_text(data.get("error"))
        raise WaltMcpError(message or f"Walt MCP вернул HTTP {status}.")
    return payload


def mcp_headers(tokens: OAuthTokens, session: McpSession | None) -> dict[str, str]:
    headers = {
        "Authorization": "Bearer " + tokens.access_token,
        "Content-Type": "application/json",
        "Accept": "application/json, text/event-stream",
    }
    if session is not None:
        headers["MCP-Protocol-Version"] = session.protocol_version
        if session.session_id != "":
            headers["Mcp-Session-Id"] = session.session_id
    return headers


def mcp_post(
    tokens: OAuthTokens,
    session: McpSession | None,
    payload: dict[str, object],
) -> tuple[int, dict[str, str], object]:
    status, headers, raw = http_request(
        MCP_URL,
        "POST",
        mcp_headers(tokens, session),
        json.dumps(payload).encode("utf-8"),
    )
    if status == 401:
        return status, headers, None
    parsed = parse_rpc_body(status, headers, raw)
    return status, headers, parsed


def initialize_session(tokens: OAuthTokens) -> McpSession:
    request_id = 1
    status, headers, payload = mcp_post(
        tokens,
        None,
        {
            "jsonrpc": "2.0",
            "id": request_id,
            "method": "initialize",
            "params": {
                "protocolVersion": PROTOCOL_VERSION,
                "capabilities": {},
                "clientInfo": {"name": CLIENT_NAME, "version": "1.0.0"},
            },
        },
    )
    if status == 401:
        raise WaltMcpError("Токен Walt истёк или отклонён.")
    data = json_object(payload)
    if "error" in data:
        error = json_object(data.get("error"))
        raise WaltMcpError(as_text(error.get("message")) or "Walt MCP не принял initialize.")
    result = json_object(data.get("result"))
    protocol = as_text(result.get("protocolVersion")) or PROTOCOL_VERSION
    session = McpSession(
        session_id=headers.get("mcp-session-id", ""),
        protocol_version=protocol,
        next_id=2,
    )
    mcp_post(
        tokens,
        session,
        {"jsonrpc": "2.0", "method": "notifications/initialized"},
    )
    return session


def ensure_session(tokens: OAuthTokens) -> McpSession:
    global _SESSION
    with SESSION_LOCK:
        if _SESSION is None:
            _SESSION = initialize_session(tokens)
        return _SESSION


def tool_result_payload(result: object) -> object:
    data = json_object(result)
    if data.get("isError") is True:
        content = json_list(data.get("content"))
        if content:
            first = json_object(content[0])
            text = as_text(first.get("text"))
            if text != "":
                raise WaltMcpError(text)
        raise WaltMcpError("Walt MCP вернул ошибку инструмента.")
    if "structuredContent" in data:
        return data.get("structuredContent")
    content = json_list(data.get("content"))
    if content:
        first = json_object(content[0])
        text = as_text(first.get("text"))
        if text != "":
            try:
                return json.loads(text)
            except json.JSONDecodeError:
                return {"text": text}
    return result


def call_tool(name: str, arguments: dict[str, object]) -> object:
    tokens = current_tokens()
    try:
        return call_tool_once(tokens, name, arguments)
    except WaltMcpError as error:
        message = str(error)
        if "истёк" in message or "отклонён" in message:
            with AUTH_LOCK:
                stored = load_tokens()
                if stored is None:
                    raise
                tokens = refresh_tokens(stored)
            reset_session()
            return call_tool_once(tokens, name, arguments)
        if "Сессия Walt MCP закрыта" in message:
            reset_session()
            return call_tool_once(tokens, name, arguments)
        raise


def call_tool_once(tokens: OAuthTokens, name: str, arguments: dict[str, object]) -> object:
    session = ensure_session(tokens)
    with SESSION_LOCK:
        request_id = session.next_id
        session.next_id += 1
    status, _headers, payload = mcp_post(
        tokens,
        session,
        {
            "jsonrpc": "2.0",
            "id": request_id,
            "method": "tools/call",
            "params": {"name": name, "arguments": arguments},
        },
    )
    if status == 401:
        raise WaltMcpError("Токен Walt истёк или отклонён.")
    data = json_object(payload)
    if "error" in data:
        error = json_object(data.get("error"))
        raise WaltMcpError(as_text(error.get("message")) or f"Инструмент {name} не выполнился.")
    return tool_result_payload(data.get("result"))


def walt_status() -> dict[str, object]:
    tokens = load_tokens()
    connected = tokens is not None and tokens.access_token != ""
    payload: dict[str, object] = {
        "connected": connected,
        "scope": tokens.scope if tokens is not None else "",
        "can_trade": False,
        "balance_usdt": None,
        "issues": [],
    }
    if not connected:
        return payload
    try:
        readiness = json_object(call_tool("perps_readiness", {}))
        issues_raw = json_list(readiness.get("issues"))
        issues: list[str] = []
        for item in issues_raw:
            issue = json_object(item)
            description = as_text(issue.get("description")) or as_text(issue.get("code"))
            if description != "":
                issues.append(description)
        payload["issues"] = issues
        payload["can_trade"] = readiness.get("ok") is True
        balance = json_object(call_tool("balance_get", {}))
        accounts = json_list(balance.get("accounts"))
        for item in accounts:
            account = json_object(item)
            if as_text(account.get("currency")).upper() == "USDT":
                payload["balance_usdt"] = as_text(account.get("balance_available"))
                break
        if payload["balance_usdt"] is None:
            payload["balance_usdt"] = "0"
    except WaltMcpError as error:
        payload["issues"] = [str(error)]
        payload["can_trade"] = False
    return payload


def contract_from_payload(item: object) -> ContractInfo | None:
    data = json_object(item)
    contract_id = as_optional_int(data.get("contract_id"))
    symbol = as_text(data.get("base_asset")).upper()
    tick = as_decimal(data.get("tick_size"))
    min_quote = as_decimal(data.get("min_size_quote"))
    max_quote = as_decimal(data.get("max_size_quote"))
    max_leverage = as_optional_int(data.get("max_leverage"))
    buffer = as_decimal(data.get("tpsl_buffer_pct"))
    price_decimals = as_optional_int(data.get("price_decimals"))
    if (
        contract_id is None
        or symbol == ""
        or tick is None
        or min_quote is None
        or max_quote is None
        or max_leverage is None
        or buffer is None
        or price_decimals is None
    ):
        return None
    if buffer > 1:
        buffer = buffer / Decimal(100)
    return ContractInfo(
        contract_id=contract_id,
        symbol=symbol,
        tick_size=tick,
        min_size_quote=min_quote,
        max_size_quote=max_quote,
        max_leverage=max_leverage,
        tpsl_buffer=buffer,
        price_decimals=price_decimals,
    )


def load_watch_contracts() -> dict[str, ContractInfo]:
    payload = json_object(call_tool("perps_list_contracts", {"symbols": list(WATCHLIST)}))
    mapped: dict[str, ContractInfo] = {}
    for item in json_list(payload.get("contracts")):
        contract = contract_from_payload(item)
        if contract is not None:
            mapped[contract.symbol] = contract
    return mapped


def contract_for_symbol(symbol: str) -> ContractInfo:
    payload = json_object(call_tool("perps_list_contracts", {"symbols": [symbol]}))
    for item in json_list(payload.get("contracts")):
        contract = contract_from_payload(item)
        if contract is not None and contract.symbol == symbol:
            return contract
    raise WaltMcpError(f"Контракт {symbol} на Walt не найден.")


def latest_rate(contract_id: int) -> Decimal:
    payload = json_object(call_tool("perps_latest_rate", {"contractId": contract_id}))
    rate = as_decimal(payload.get("rate"))
    if rate is None or rate <= 0:
        raise WaltMcpError("Walt не вернул текущую цену контракта.")
    return rate


def round_to_tick(price: Decimal, tick: Decimal, decimals: int) -> Decimal:
    if tick <= 0:
        quant = Decimal("1").scaleb(-decimals)
        return price.quantize(quant, rounding=ROUND_HALF_UP)
    steps = (price / tick).quantize(Decimal("1"), rounding=ROUND_HALF_UP)
    rounded = steps * tick
    quant = Decimal("1").scaleb(-decimals)
    return rounded.quantize(quant, rounding=ROUND_HALF_UP)


def format_price(price: Decimal, decimals: int) -> str:
    quant = Decimal("1").scaleb(-decimals)
    return format(price.quantize(quant, rounding=ROUND_HALF_UP), "f")


def close_levels(side: str, price: Decimal, take_profit_pct: float, stop_pct: float, contract: ContractInfo) -> tuple[Decimal, Decimal]:
    take_ratio = Decimal(str(take_profit_pct)) / Decimal(100)
    stop_ratio = Decimal(str(stop_pct)) / Decimal(100)
    buffer = contract.tpsl_buffer
    if side == "long":
        take_profit = price * (Decimal(1) + take_ratio)
        stop_loss = price * (Decimal(1) - stop_ratio)
        min_take = price * (Decimal(1) + buffer)
        max_stop = price * (Decimal(1) - buffer)
        if take_profit < min_take:
            take_profit = min_take
        if stop_loss > max_stop:
            stop_loss = max_stop
    else:
        take_profit = price * (Decimal(1) - take_ratio)
        stop_loss = price * (Decimal(1) + stop_ratio)
        max_take = price * (Decimal(1) - buffer)
        min_stop = price * (Decimal(1) + buffer)
        if take_profit > max_take:
            take_profit = max_take
        if stop_loss < min_stop:
            stop_loss = min_stop
    take_profit = round_to_tick(take_profit, contract.tick_size, contract.price_decimals)
    stop_loss = round_to_tick(stop_loss, contract.tick_size, contract.price_decimals)
    if take_profit <= 0 or stop_loss <= 0:
        raise WaltMcpError("Не удалось посчитать тейк и стоп по стандартным лимитам.")
    return take_profit, stop_loss


def usdt_balance() -> Decimal:
    payload = json_object(call_tool("balance_get", {}))
    for item in json_list(payload.get("accounts")):
        account = json_object(item)
        if as_text(account.get("currency")).upper() == "USDT":
            balance = as_decimal(account.get("balance_available"))
            if balance is None:
                return Decimal(0)
            return balance
    return Decimal(0)


def deposit_url(shortfall: Decimal) -> str:
    amount = str(int(shortfall.to_integral_value(rounding=ROUND_HALF_UP)))
    payload = json_object(call_tool("balance_get", {"depositAmount": amount}))
    return as_text(payload.get("deposit_url"))


def open_positions() -> list[dict[str, object]]:
    payload = json_object(call_tool("perps_list_positions", {"statuses": ["open"]}))
    positions: list[dict[str, object]] = []
    contracts = load_watch_contracts()
    by_id: dict[int, str] = {}
    for contract in contracts.values():
        by_id[contract.contract_id] = contract.symbol
    for item in json_list(payload.get("positions")):
        data = json_object(item)
        contract_id = as_optional_int(data.get("contract_id"))
        side = as_text(data.get("side"))
        if contract_id is None or side not in {"long", "short"}:
            continue
        symbol = by_id.get(contract_id, "")
        if symbol == "":
            continue
        auto_close = data.get("auto_close")
        auto_close_payload: object
        if auto_close is None or isinstance(auto_close, dict):
            auto_close_payload = normalize_auto_close(auto_close)
        else:
            auto_close_payload = None
        positions.append(
            {
                "symbol": symbol,
                "contract_id": contract_id,
                "side": side,
                "status": as_text(data.get("status")) or "open",
                "leverage": as_text(data.get("leverage")),
                "value_base": as_text(data.get("value_base")),
                "margin_quote": as_text(data.get("margin_quote")),
                "avg_entry_price": as_text(data.get("avg_entry_price")),
                "liquidation_price": as_text(data.get("liquidation_price")),
                "funding_paid_quote": as_text(data.get("funding_paid_quote")),
                "auto_close": auto_close_payload,
            }
        )
    return positions


def normalize_auto_close(auto_close: object) -> dict[str, object] | None:
    if auto_close is None:
        return None
    data = json_object(auto_close)
    take = json_object(data.get("take_profit"))
    stop = json_object(data.get("stop_loss"))
    take_price = as_text(take.get("trigger_price_quote")) or as_text(data.get("take_profit_price"))
    stop_price = as_text(stop.get("trigger_price_quote")) or as_text(data.get("stop_loss_price"))
    return {
        "take_profit_price": take_price,
        "stop_loss_price": stop_price,
        "take_profit": take if take else None,
        "stop_loss": stop if stop else None,
    }


def position_for_symbol(symbol: str) -> dict[str, object] | None:
    for position in open_positions():
        if as_text(position.get("symbol")) == symbol:
            return position
    return None


def remember_preview(preview: PendingPreview) -> None:
    with PREVIEW_LOCK:
        expired = [key for key, item in _PREVIEWS.items() if item.expires_at <= time.time()]
        for key in expired:
            _PREVIEWS.pop(key, None)
        _PREVIEWS[preview.preview_id] = preview


def take_preview(preview_id: str) -> PendingPreview:
    with PREVIEW_LOCK:
        preview = _PREVIEWS.pop(preview_id, None)
    if preview is None:
        raise WaltMcpError("Превью сделки не найдено или уже использовано.")
    if preview.expires_at <= time.time():
        raise WaltMcpError("Превью сделки истекло. Нажмите кнопку ещё раз.")
    return preview


def preview_payload(preview: PendingPreview) -> dict[str, object]:
    payload = dict(preview.details)
    payload["preview_id"] = preview.preview_id
    payload["summary"] = preview.summary
    payload["action"] = preview.action
    payload["symbol"] = preview.symbol
    payload["side"] = preview.side
    payload["expires_in"] = max(0, int(preview.expires_at - time.time()))
    return payload


def require_trade_ready() -> None:
    readiness = json_object(call_tool("perps_readiness", {}))
    if readiness.get("ok") is True:
        return
    issues = json_list(readiness.get("issues"))
    messages: list[str] = []
    for item in issues:
        issue = json_object(item)
        text = as_text(issue.get("description")) or as_text(issue.get("code"))
        if text != "":
            messages.append(text)
    raise WaltMcpError("; ".join(messages) or "Счёт Walt ещё не готов к сделкам.")


def preview_open(symbol: str, side: str) -> dict[str, object]:
    symbol = symbol.upper()
    if side not in {"long", "short"}:
        raise WaltMcpError("Сторона сделки должна быть long или short.")
    require_trade_ready()
    existing = position_for_symbol(symbol)
    if existing is not None:
        raise WaltMcpError(f"По {symbol} уже открыта позиция. Сначала закройте её.")
    plan = risk_plan(symbol)
    contract = contract_for_symbol(symbol)
    leverage = plan.leverage
    if leverage > contract.max_leverage:
        raise WaltMcpError(
            f"Стандартное плечо {leverage}× выше лимита контракта {contract.max_leverage}×."
        )
    if STANDARD_MARGIN < contract.min_size_quote or STANDARD_MARGIN > contract.max_size_quote:
        raise WaltMcpError(
            f"Маржа 50 USDT вне лимита контракта {contract.min_size_quote}–{contract.max_size_quote}."
        )
    balance = usdt_balance()
    if balance < STANDARD_MARGIN:
        shortfall = STANDARD_MARGIN - balance
        url = deposit_url(shortfall)
        raise WaltMcpError(
            f"Свободно {balance} USDT, для сделки нужно 50. Не хватает {shortfall} USDT. {url}"
        )
    rate = latest_rate(contract.contract_id)
    take_profit, stop_loss = close_levels(
        side,
        rate,
        plan.take_profit_pct,
        plan.stop_pct,
        contract,
    )
    price_text = format_price(rate, contract.price_decimals)
    take_text = format_price(take_profit, contract.price_decimals)
    stop_text = format_price(stop_loss, contract.price_decimals)
    preview = json_object(
        call_tool(
            "perps_prepare_order_place",
            {
                "contractId": contract.contract_id,
                "side": side,
                "type": "market",
                "leverage": leverage,
                "amount": "50",
                "price": price_text,
                "autoClose": {
                    "takeProfit": {"priceQuote": take_text},
                    "stopLoss": {"priceQuote": stop_text},
                },
            },
        )
    )
    if preview.get("ok") is not True:
        raise WaltMcpError(preview_error(preview, "Walt отклонил превью открытия."))
    token = as_text(preview.get("confirmationToken"))
    summary = as_text(preview.get("summary"))
    if token == "" or summary == "":
        raise WaltMcpError("Walt не вернул токен подтверждения открытия.")
    pending = PendingPreview(
        preview_id=secrets.token_urlsafe(16),
        confirmation_token=token,
        summary=summary,
        expires_at=time.time() + PREVIEW_TTL_SECONDS,
        action="open",
        symbol=symbol,
        side=side,
        details={
            "contract_id": contract.contract_id,
            "price": price_text,
            "leverage": leverage,
            "amount": "50",
            "take_profit": take_text,
            "stop_loss": stop_text,
            "take_profit_pct": plan.take_profit_pct,
            "stop_pct": plan.stop_pct,
            "risk_source": plan.source,
            "warnings": preview.get("warnings"),
        },
    )
    remember_preview(pending)
    return preview_payload(pending)


def preview_close(symbol: str) -> dict[str, object]:
    symbol = symbol.upper()
    require_trade_ready()
    position = position_for_symbol(symbol)
    if position is None:
        raise WaltMcpError(f"По {symbol} нет открытой позиции.")
    contract_id = as_optional_int(position.get("contract_id"))
    if contract_id is None:
        raise WaltMcpError(f"У позиции {symbol} нет contract_id.")
    preview = json_object(
        call_tool("perps_prepare_position_close", {"contractId": contract_id})
    )
    if preview.get("ok") is not True:
        raise WaltMcpError(preview_error(preview, "Walt отклонил превью закрытия."))
    token = as_text(preview.get("confirmationToken"))
    summary = as_text(preview.get("summary"))
    if token == "" or summary == "":
        raise WaltMcpError("Walt не вернул токен подтверждения закрытия.")
    pending = PendingPreview(
        preview_id=secrets.token_urlsafe(16),
        confirmation_token=token,
        summary=summary,
        expires_at=time.time() + PREVIEW_TTL_SECONDS,
        action="close",
        symbol=symbol,
        side=as_text(position.get("side")),
        details={
            "contract_id": contract_id,
            "leverage": position.get("leverage"),
            "amount": position.get("margin_quote"),
            "entry": position.get("avg_entry_price"),
            "warnings": preview.get("warnings"),
        },
    )
    remember_preview(pending)
    return preview_payload(pending)


def preview_error(preview: dict[str, object], fallback: str) -> str:
    risk = json_object(preview.get("risk"))
    checks = json_list(risk.get("checks"))
    messages: list[str] = []
    for item in checks:
        check = json_object(item)
        if check.get("ok") is False:
            text = as_text(check.get("detail")) or as_text(check.get("name"))
            if text != "":
                messages.append(text)
    summary = as_text(preview.get("summary"))
    if messages:
        return "; ".join(messages)
    if summary != "":
        return summary
    return fallback


def execute_preview(preview_id: str) -> dict[str, object]:
    pending = take_preview(preview_id)
    result = json_object(
        call_tool(
            "perps_execute_operation",
            {
                "confirmationToken": pending.confirmation_token,
                "summary": pending.summary,
            },
        )
    )
    positions = open_positions()
    return {
        "ok": True,
        "action": pending.action,
        "symbol": pending.symbol,
        "side": pending.side,
        "result": result,
        "positions": positions,
        "updated_at_msk": datetime.now(tz=timezone.utc).astimezone(MSK).strftime("%Y-%m-%d %H:%M"),
    }


def live_positions_snapshot() -> dict[str, object]:
    now_msk = datetime.now(tz=timezone.utc).astimezone(MSK)
    return {
        "updated_at_msk": now_msk.strftime("%Y-%m-%d %H:%M:%S"),
        "updated_at_unix": int(now_msk.timestamp()),
        "positions": open_positions(),
    }
