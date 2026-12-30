"""Проверки app_log: python -m unittest test_app_log."""

from __future__ import annotations

import json
import threading
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer

import app_log as log


class Collector(BaseHTTPRequestHandler):
    batches: list[dict[str, object]] = []

    def do_POST(self) -> None:
        body = self.rfile.read(int(self.headers["Content-Length"]))
        Collector.batches.append(json.loads(body))
        self.send_response(200)
        self.end_headers()

    def log_message(self, format: str, *args: object) -> None:
        return


class AppLogTest(unittest.TestCase):
    def setUp(self) -> None:
        Collector.batches = []
        self.server = HTTPServer(("127.0.0.1", 0), Collector)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.sink = log.LogSink("futures", f"http://127.0.0.1:{self.server.server_port}/", "t")
        log._sink = self.sink

    def tearDown(self) -> None:
        log.shutdown()
        self.server.shutdown()
        self.server.server_close()

    def sent(self) -> list[dict[str, object]]:
        self.sink.flush(1)
        return [record for batch in Collector.batches for record in batch["records"]]

    def test_context_and_decorator(self) -> None:
        @log.logged("sql")
        def load_rows(value: int) -> int:
            return value

        with log.request_context("GET", "/api/x") as context:
            context.status = 200
            self.assertEqual(load_rows(5), 5)
            log.call("https://user:pw@example.com/path?token=1#f")
        records = self.sent()
        self.assertEqual([r["kind"] for r in records], ["sql", "call", "request"])
        self.assertEqual(records[0]["message"], "load_rows")
        self.assertEqual(records[1]["message"], "example.com/path")
        self.assertTrue(all(r["request_id"] == context.request_id for r in records))
        self.assertTrue(all(r["app"] == "futures" for r in records))

    def test_error_logged_once(self) -> None:
        @log.logged()
        def inner() -> None:
            raise ValueError("password=hunter2")

        @log.logged()
        def outer() -> None:
            try:
                inner()
            except ValueError as exc:
                raise RuntimeError("outer") from exc

        with log.request_context("GET", "/api/x"):
            with self.assertRaises(RuntimeError):
                outer()
        records = self.sent()
        errors = [r for r in records if r["kind"] == "error"]
        self.assertEqual(len(errors), 1)
        self.assertIn("Traceback", errors[0]["error"]["stack"])
        self.assertEqual(errors[0]["error"]["step"], "inner")
        self.assertNotIn("hunter2", json.dumps(records))
        self.assertEqual(records[-1]["level"], "error")

    def test_parallel_requests(self) -> None:
        def work(name: str) -> None:
            with log.request_context("GET", name):
                for _ in range(20):
                    log.info(name)

        threads = [threading.Thread(target=work, args=(f"/r{i}",)) for i in range(4)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        for record in self.sent():
            if record["kind"] == "info":
                self.assertEqual(record["message"], record["route"])

    def test_idle_job_skipped(self) -> None:
        with log.job_context("job", only_active=True):
            log.sql("check")
        self.assertEqual(self.sent(), [])

    def test_redaction(self) -> None:
        text = log.redact('Bearer abcdefgh1234 {"access_token": "s3cr3t"} postgresql://u:pw1@h/db session=zzz')
        for secret in ("abcdefgh1234", "s3cr3t", "pw1", "zzz"):
            self.assertNotIn(secret, text)


if __name__ == "__main__":
    unittest.main()
