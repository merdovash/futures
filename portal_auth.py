"""Сессия portal: cookie session и проверка GET /api/auth/me."""

from __future__ import annotations

import json
import os
import urllib.error
import urllib.request
from dataclasses import dataclass
from pathlib import Path

import app_log as log


ROOT = Path(__file__).resolve().parent
ENV_FILE = ROOT / ".env"
HTTP_TIMEOUT = 15
USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/131.0.0.0 Safari/537.36"
)


@dataclass
class AuthUser:
    id: str
    email: str
    can_view_logs: bool = False


class PortalAuthError(RuntimeError):
    """Portal не ответил на проверку сессии."""


def load_env_file() -> None:
    if not ENV_FILE.is_file():
        return
    try:
        text = ENV_FILE.read_text(encoding="utf-8")
    except OSError:
        return
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if line == "" or line.startswith("#"):
            continue
        eq = line.find("=")
        if eq <= 0:
            continue
        key = line[:eq].strip()
        value = line[eq + 1 :].strip()
        if len(value) >= 2 and (
            (value.startswith('"') and value.endswith('"'))
            or (value.startswith("'") and value.endswith("'"))
        ):
            value = value[1:-1]
        if key != "" and os.environ.get(key) is None:
            os.environ[key] = value


def portal_url() -> str:
    load_env_file()
    return os.environ.get("PORTAL_URL", "").strip().rstrip("/")


def portal_auth_base() -> str:
    load_env_file()
    internal = os.environ.get("PORTAL_INTERNAL_URL", "").strip().rstrip("/")
    if internal != "":
        return internal
    return portal_url()


def auth_required() -> bool:
    return portal_url() != ""


def cookie_header_value(cookie_header: str | None) -> str:
    if cookie_header is None:
        return ""
    return cookie_header.strip()


def has_session_cookie(cookie_header: str | None) -> bool:
    header = cookie_header_value(cookie_header)
    if header == "":
        return False
    for part in header.split(";"):
        item = part.strip()
        if item.startswith("session=") and item != "session=":
            return True
    return False


def _json_object(value: object) -> dict[str, object]:
    if isinstance(value, dict):
        result: dict[str, object] = {}
        for key, item in value.items():
            if isinstance(key, str):
                result[key] = item
        return result
    return {}


def _as_text(value: object) -> str:
    if isinstance(value, str):
        return value
    return ""


def _portal_request(
    path: str,
    method: str,
    cookie_header: str,
) -> tuple[int, dict[str, object], list[str]]:
    with log.span("call", portal_auth_base() + path) as span:
        result = _send_portal_request(path, method, cookie_header)
        span.set_status(result[0])
        return result


def _send_portal_request(
    path: str,
    method: str,
    cookie_header: str,
) -> tuple[int, dict[str, object], list[str]]:
    base = portal_auth_base()
    if base == "":
        raise PortalAuthError("Не задан PORTAL_URL.")
    request = urllib.request.Request(base + path, method=method)
    request.add_header("User-Agent", USER_AGENT)
    request.add_header("Accept", "application/json")
    request_id = log.current_request_id()
    if request_id != "":
        request.add_header(log.REQUEST_ID_HEADER, request_id)
    if cookie_header != "":
        request.add_header("Cookie", cookie_header)
    set_cookies: list[str] = []
    try:
        with urllib.request.urlopen(request, timeout=HTTP_TIMEOUT) as response:
            raw = response.read()
            status = int(response.status)
            set_cookies = response.headers.get_all("Set-Cookie") or []
    except urllib.error.HTTPError as error:
        raw = error.read()
        status = int(error.code)
        set_cookies = error.headers.get_all("Set-Cookie") or []
    except urllib.error.URLError as error:
        raise PortalAuthError(f"Portal недоступен: {error.reason}") from error
    if raw == b"":
        return status, {}, set_cookies
    try:
        payload = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise PortalAuthError("Portal вернул не JSON при проверке сессии.") from error
    return status, _json_object(payload), set_cookies


def user_from_cookie(cookie_header: str | None) -> AuthUser | None:
    if not auth_required():
        return None
    if not has_session_cookie(cookie_header):
        return None
    status, payload, _cookies = _portal_request(
        "/api/auth/me",
        "GET",
        cookie_header_value(cookie_header),
    )
    if status >= 400:
        raise PortalAuthError("Portal отклонил проверку сессии.")
    user_raw = payload.get("user")
    if user_raw is None:
        return None
    user = _json_object(user_raw)
    user_id = _as_text(user.get("id"))
    email = _as_text(user.get("email"))
    if user_id == "":
        return None
    return AuthUser(
        id=user_id, email=email, can_view_logs=payload.get("canViewLogs") is True
    )


def logout_via_portal(cookie_header: str | None) -> list[str]:
    if not auth_required():
        return []
    status, _payload, set_cookies = _portal_request(
        "/api/auth/logout",
        "POST",
        cookie_header_value(cookie_header),
    )
    if status >= 400:
        raise PortalAuthError("Portal не завершил выход.")
    return set_cookies


def auth_me_payload(cookie_header: str | None) -> dict[str, object]:
    required = auth_required()
    user = user_from_cookie(cookie_header) if required else None
    payload: dict[str, object] = {
        "authRequired": required,
        "portalUrl": portal_url(),
        "user": None,
    }
    if user is not None:
        payload["user"] = {"id": user.id, "email": user.email}
        payload["canViewLogs"] = user.can_view_logs
    return payload
