"""Логирование запросов с отправкой пачками в сервис логов portal.

В коде достаточно вызвать log.info, log.sql, log.call, log.error или
поставить @log.logged. Приложение, запрос и время подставляются сами.
Пока configure() не вызван, модуль ничего не пишет: CLI остаётся тихим.
"""

from __future__ import annotations

import atexit
import contextvars
import functools
import http.client
import json
import os
import re
import sys
import threading
import time
import traceback
import urllib.error
import urllib.parse
import urllib.request
import uuid
from collections import deque
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from typing import Callable, Deque, Iterator, TypeVar, cast


REQUEST_ID_HEADER = "X-Request-Id"
FLUSH_SECONDS = 5.0
BATCH_SIZE = 100
QUEUE_LIMIT = 5000
SEND_TIMEOUT = 3.0
SEND_ATTEMPTS = 3
RETRY_SECONDS = 1.0
OUTAGE_PAUSE_SECONDS = 30.0
MAX_MESSAGE = 2000
MAX_STACK = 16000
MAX_CAUSES = 10

FuncT = TypeVar("FuncT", bound=Callable[..., object])

UUID_RE = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")
SECRET_KEYS = (
    r"[\w-]*(?:token|secret|password|passwd|api[_-]?key|verifier|session[_-]?id)[\w-]*"
    r"|authorization|cookie|set-cookie|session|code_challenge"
)
REDACTIONS: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"(?i)\b(bearer|basic)\s+[A-Za-z0-9._~+/=-]{8,}"), r"\1 [скрыто]"),
    (re.compile(r"(?i)\b([a-z][a-z0-9+.-]*://)[^\s/@:]+:[^\s/@]+@"), r"\1[скрыто]@"),
    (
        re.compile(
            r"(?i)([\"']?\b(?:" + SECRET_KEYS + r")[\"']?\s*[=:]\s*)"
            r"(\"[^\"\n]*\"|'[^'\n]*'|[^\s,;&\"'}\])]+)"
        ),
        r"\1[скрыто]",
    ),
    (re.compile(r"(?i)([?&](?:code|state)=)[^&\s\"']+"), r"\1[скрыто]"),
    (re.compile(r"\beyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]*"), "[скрыто]"),
)


@dataclass
class ErrorCause:
    type: str
    message: str


@dataclass
class ErrorInfo:
    type: str
    message: str
    stack: str
    causes: list[ErrorCause]
    step: str


@dataclass
class LogRecord:
    id: str
    ts: str
    app: str
    request_id: str | None
    seq: int
    level: str
    kind: str
    method: str
    route: str
    message: str
    duration_ms: float | None = None
    outcome: str | None = None
    status: int | None = None
    error: ErrorInfo | None = None


@dataclass
class LogContext:
    request_id: str
    method: str
    route: str
    started: float = field(default_factory=time.monotonic)
    seq: int = 0
    status: int | None = None
    failed: bool = False
    active: bool = False
    steps: list[str] = field(default_factory=list)
    seen_errors: list[BaseException] = field(default_factory=list)
    held: list[LogRecord] | None = None

    def next_seq(self) -> int:
        self.seq += 1
        return self.seq


@dataclass
class Span:
    status: int | None = None
    failed: bool = False

    def set_status(self, status: int) -> None:
        self.status = status
        if status >= 400:
            self.failed = True


def redact(text: str) -> str:
    for pattern, replacement in REDACTIONS:
        text = pattern.sub(replacement, text)
    return text


def clean(text: str, limit: int = MAX_MESSAGE) -> str:
    return redact(text.replace("\x00", ""))[:limit]


def safe_url(url: str) -> str:
    """Хост и путь без схемы, учётных данных, query и фрагмента."""
    try:
        parts = urllib.parse.urlsplit(url)
        host = parts.hostname or ""
        if parts.port is not None:
            host = f"{host}:{parts.port}"
    except ValueError:
        return url.split("?", 1)[0].split("#", 1)[0]
    return host + parts.path


def now_iso() -> str:
    return datetime.now(tz=timezone.utc).isoformat(timespec="microseconds")


def elapsed_ms(started: float) -> float:
    return round((time.monotonic() - started) * 1000.0, 1)


def cause_of(exc: BaseException) -> BaseException | None:
    if exc.__cause__ is not None:
        return exc.__cause__
    if exc.__suppress_context__:
        return None
    return exc.__context__


def error_chain(exc: BaseException) -> list[BaseException]:
    chain: list[BaseException] = []
    current: BaseException | None = exc
    while current is not None and len(chain) <= MAX_CAUSES:
        if any(current is item for item in chain):
            break
        chain.append(current)
        current = cause_of(current)
    return chain


def describe_error(exc: BaseException, step: str) -> ErrorInfo:
    stack = "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))
    stack = redact(stack.replace("\x00", ""))
    if len(stack) > MAX_STACK:
        stack = "…\n" + stack[-MAX_STACK:]
    causes = [
        ErrorCause(type=type(item).__name__, message=clean(str(item)))
        for item in error_chain(exc)[1:]
    ]
    return ErrorInfo(
        type=type(exc).__name__,
        message=clean(str(exc)),
        stack=stack,
        causes=causes,
        step=step,
    )


def console_line(record: LogRecord) -> str:
    parts = [record.ts[11:23], record.app, (record.request_id or "-")[:8], record.kind]
    if record.kind == "request":
        parts.append(f"{record.method} {record.route}".strip())
    else:
        parts.append(record.message)
    if record.status is not None:
        parts.append(str(record.status))
    elif record.outcome == "error":
        parts.append("error")
    if record.duration_ms is not None:
        parts.append(f"{record.duration_ms}ms")
    line = " ".join(parts)
    if record.error is not None:
        line += "\n" + record.error.stack.rstrip()
    return line


def write_console(text: str) -> None:
    try:
        sys.stdout.write(text + "\n")
        sys.stdout.flush()
    except UnicodeEncodeError:
        sys.stdout.write(text.encode("ascii", "backslashreplace").decode("ascii") + "\n")
    except (OSError, ValueError):
        pass


class LogSink:
    def __init__(self, app: str, url: str, token: str) -> None:
        self.app = app
        self.url = url
        self.token = token
        self.queue: Deque[LogRecord] = deque()
        self.dropped = 0
        self.cond = threading.Condition()
        self.flush_lock = threading.Lock()
        self.stopped = False
        self.outage_until = 0.0
        self.opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        self.thread: threading.Thread | None = None
        if url != "":
            self.thread = threading.Thread(target=self.run, name="app-log", daemon=True)
            self.thread.start()

    def put(self, record: LogRecord) -> None:
        if self.url == "":
            write_console(console_line(record))
            return
        with self.cond:
            if len(self.queue) >= QUEUE_LIMIT:
                self.drop_one()
            self.queue.append(record)
            if len(self.queue) >= BATCH_SIZE:
                self.cond.notify()

    def drop_one(self) -> None:
        self.dropped += 1
        for index, item in enumerate(self.queue):
            if item.level != "error":
                del self.queue[index]
                return
        self.queue.popleft()

    def run(self) -> None:
        while True:
            with self.cond:
                if not self.stopped and len(self.queue) < BATCH_SIZE:
                    self.cond.wait(FLUSH_SECONDS)
                if self.stopped:
                    return
            try:
                self.flush(SEND_ATTEMPTS)
            except Exception as exc:
                write_console(f"app_log: сбой отправки логов: {type(exc).__name__}")

    def take(self) -> tuple[list[LogRecord], int]:
        with self.cond:
            batch: list[LogRecord] = []
            while self.queue and len(batch) < BATCH_SIZE:
                batch.append(self.queue.popleft())
            dropped = self.dropped
            self.dropped = 0
        return batch, dropped

    def flush(self, attempts: int) -> None:
        with self.flush_lock:
            while True:
                batch, dropped = self.take()
                if not batch:
                    return
                if not self.deliver(batch, dropped, attempts):
                    for record in batch:
                        write_console(json.dumps(asdict(record), ensure_ascii=False))

    def deliver(self, batch: list[LogRecord], dropped: int, attempts: int) -> bool:
        body = json.dumps(
            {"records": [asdict(record) for record in batch], "dropped": dropped}
        ).encode("utf-8")
        if time.monotonic() < self.outage_until:
            attempts = 1
        for attempt in range(attempts):
            if attempt > 0:
                time.sleep(RETRY_SECONDS * attempt)
            request = urllib.request.Request(self.url, data=body, method="POST")
            request.add_header("Content-Type", "application/json")
            request.add_header("Authorization", "Bearer " + self.token)
            try:
                with self.opener.open(request, timeout=SEND_TIMEOUT) as response:
                    response.read()
                self.outage_until = 0.0
                return True
            except urllib.error.HTTPError as exc:
                exc.close()
                if 400 <= exc.code < 500 and exc.code not in (408, 429):
                    break
            except (OSError, http.client.HTTPException, ValueError):
                pass
        self.outage_until = time.monotonic() + OUTAGE_PAUSE_SECONDS
        return False

    def close(self) -> None:
        with self.cond:
            self.stopped = True
            self.cond.notify()
        if self.url != "":
            self.flush(1)


_sink: LogSink | None = None
_context: contextvars.ContextVar[LogContext | None] = contextvars.ContextVar(
    "app_log_context", default=None
)


def configure(default_app: str) -> None:
    """Включить логирование. Без LOG_URL записи печатаются в консоль."""
    global _sink
    if _sink is not None:
        return
    _sink = LogSink(
        app=os.environ.get("LOG_APP", "").strip() or default_app,
        url=os.environ.get("LOG_URL", "").strip(),
        token=os.environ.get("LOG_TOKEN", "").strip(),
    )
    atexit.register(shutdown)


def shutdown() -> None:
    global _sink
    sink = _sink
    _sink = None
    if sink is not None:
        sink.close()


def enabled() -> bool:
    return _sink is not None


def current_request_id() -> str:
    context = _context.get()
    return context.request_id if context is not None else ""


def _emit(record: LogRecord, context: LogContext | None) -> None:
    sink = _sink
    if sink is None:
        return
    if context is not None and context.held is not None:
        context.held.append(record)
        return
    sink.put(record)


def _record(kind: str, message: str, level: str = "info") -> LogRecord | None:
    sink = _sink
    if sink is None:
        return None
    context = _context.get()
    if context is not None and kind != "sql" and kind != "request":
        context.active = True
    return LogRecord(
        id=str(uuid.uuid4()),
        ts=now_iso(),
        app=sink.app,
        request_id=context.request_id if context is not None else None,
        seq=context.next_seq() if context is not None else 0,
        level=level,
        kind=kind,
        method=context.method if context is not None else "",
        route=context.route if context is not None else "",
        message=clean(message),
    )


def _write(kind: str, message: str) -> None:
    record = _record(kind, message)
    if record is not None:
        _emit(record, _context.get())


def info(message: str) -> None:
    _write("info", message)


def sql(name: str) -> None:
    _write("sql", name)


def call(url: str) -> None:
    _write("call", safe_url(url))


def error(problem: BaseException | str, exc: BaseException | None = None) -> None:
    """Записать ошибку целиком: log.error(exc) или log.error("текст", exc)."""
    if _sink is None:
        return
    if isinstance(problem, BaseException):
        exc = problem
        text = f"{type(problem).__name__}: {problem}"
    else:
        text = problem
    context = _context.get()
    if exc is not None and context is not None:
        chain = error_chain(exc)
        if any(item is seen for item in chain for seen in context.seen_errors):
            return
        context.seen_errors.extend(chain)
    record = _record("error", text, "error")
    if record is None:
        return
    if context is not None:
        context.failed = True
    record.outcome = "error"
    if exc is not None:
        step = context.steps[-1] if context is not None and context.steps else ""
        record.error = describe_error(exc, step)
    _emit(record, context)


@contextmanager
def span(kind: str, name: str) -> Iterator[Span]:
    """Шаг запроса с длительностью и результатом. Вне контекста не пишется."""
    state = Span()
    context = _context.get()
    if context is None or _sink is None:
        yield state
        return
    label = safe_url(name) if kind == "call" and "://" in name else name
    record = _record(kind, label)
    if record is None:
        yield state
        return
    context.steps.append(record.message)
    started = time.monotonic()
    try:
        yield state
    except Exception as exc:
        state.failed = True
        error(exc)
        raise
    finally:
        if context.steps:
            context.steps.pop()
        record.duration_ms = elapsed_ms(started)
        record.status = state.status
        record.outcome = "error" if state.failed else "ok"
        _emit(record, context)


def logged(kind: str = "step", name: str = "") -> Callable[[FuncT], FuncT]:
    """Декоратор: пишет имя функции, длительность, результат и ошибку."""

    def decorate(func: FuncT) -> FuncT:
        label = name or func.__name__

        @functools.wraps(func)
        def wrapper(*args: object, **kwargs: object) -> object:
            if _sink is None or _context.get() is None:
                return func(*args, **kwargs)
            with span(kind, label):
                return func(*args, **kwargs)

        return cast(FuncT, wrapper)

    return decorate


def normalize_request_id(value: str | None) -> str:
    candidate = (value or "").strip().lower()
    return candidate if UUID_RE.match(candidate) else str(uuid.uuid4())


def _finish(context: LogContext) -> None:
    record = _record("request", f"{context.method} {context.route}".strip())
    if record is None:
        return
    record.duration_ms = elapsed_ms(context.started)
    record.status = context.status
    bad_status = context.status is not None and context.status >= 500
    record.outcome = "error" if context.failed or bad_status else "ok"
    if record.outcome == "error":
        record.level = "error"
    elif context.status is not None and context.status >= 400:
        record.level = "warn"
    _emit(record, context)


@contextmanager
def request_context(
    method: str, route: str, incoming_id: str | None = None, quiet: bool = False
) -> Iterator[LogContext]:
    """Контекст одного HTTP-запроса. quiet пишет итог только при ошибке."""
    context = LogContext(
        request_id=normalize_request_id(incoming_id),
        method=method[:16],
        route=clean(route, 300),
    )
    token = _context.set(context)
    try:
        yield context
    except Exception as exc:
        if context.status is None:
            context.status = 500
        error(exc)
        raise
    finally:
        if not quiet or context.failed or (context.status or 0) >= 500:
            _finish(context)
        _context.reset(token)


@contextmanager
def job_context(name: str, only_active: bool = False) -> Iterator[LogContext]:
    """Контекст фоновой задачи. only_active отбрасывает холостые итерации."""
    context = LogContext(request_id=str(uuid.uuid4()), method="JOB", route=name)
    if only_active:
        context.held = []
    token = _context.set(context)
    try:
        try:
            yield context
        except Exception as exc:
            error(exc)
            raise
        finally:
            _finish(context)
            held = context.held
            context.held = None
            sink = _sink
            if held is not None and context.active and sink is not None:
                for record in held:
                    sink.put(record)
    finally:
        _context.reset(token)
