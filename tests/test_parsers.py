import json
import unittest
from datetime import UTC, datetime

from app.parsers import parse
from app.pipeline import envelope
from scripts.generate import LEVELS, line

DATE = "2026-01-02T03:04:05Z"


class ParserTest(unittest.TestCase):
    def test_json(self):
        raw = json.dumps({"created_at": DATE, "source": "shop", "level": "warn",
                          "message": "empty cart", "extra": 1})
        row = parse(envelope(raw, source="other", environment="dev"))
        self.assertEqual(row["source"], "shop")
        self.assertEqual(row["host"], "")
        self.assertEqual(row["environment"], "production")
        self.assertEqual(row["user_id"], 0)
        self.assertNotIn("extra", row)

    def test_severity(self):
        levels = ["fatal", "fatal", "fatal", "error", "warn", "info", "info", "debug"]
        for severity, expected in enumerate(levels):
            raw = f"<{128 + severity}>1 {DATE} server web 1 - - hello"
            row = parse(envelope(raw, "syslog", "other", "other", "dev"))
            self.assertEqual((row["source"], row["host"], row["level"]), ("web", "server", expected))

    def test_structured_data(self):
        raw = r'<13>1 2026-01-02T06:04:05.972+03:00 - - - - [a x="a\] b"][b id="1"] cart opened'
        row = parse(envelope(raw, "syslog", "shop", "worker", "staging"))
        self.assertEqual(row["created_at"], DATE)
        self.assertEqual(row["message"], "cart opened")
        self.assertEqual(row["source"], "shop")
        self.assertEqual(row["host"], "worker")

    def test_clf(self):
        for status, level in [(200, "info"), (301, "info"), (403, "warn"), (502, "error")]:
            raw = f'10.0.0.1 - - [02/Jan/2026:00:04:05 -0300] "GET / HTTP/1.1" {status} -'
            row = parse(envelope(raw, "clf", "shop", "web", "dev"))
            self.assertEqual(row["created_at"], DATE)
            self.assertEqual(row["level"], level)
            self.assertEqual(row["host"], "web")
            self.assertEqual(row["message"], "GET / HTTP/1.1")
            self.assertEqual(row["http_status_code"], status)

    def test_clf_request(self):
        for request in ("GET /orders?page=1 HTTP/2", "OPTIONS * HTTP/1.1", "POST https://shop/orders HTTP/1.1"):
            raw = f'10.0.0.1 - - [02/Jan/2026:03:04:05 +0000] "{request}" 200 42'
            row = parse(envelope(raw, "clf", "shop", "web", "dev"))
            self.assertEqual(row["message"], request)
        for request in ("garbage", "GET /orders", "GET HTTP/1.1", "GET /orders HTTP/x"):
            raw = f'10.0.0.1 - - [02/Jan/2026:03:04:05 +0000] "{request}" 200 42'
            with self.subTest(request=request), self.assertRaises(ValueError):
                parse(envelope(raw, "clf", "shop", "web", "dev"))

    def test_bad_input(self):
        cases = [("json", "{}"), ("xml", "{}"), ("syslog", "<1>1 - - - - - - text"),
                 ("syslog", f"<4>1 {DATE} web app 1 - -"), ("syslog", f"<192>1 {DATE} x y - - - text"),
                 ("clf", f"<1>1 {DATE} web app 1 - - text"), ("clf", "broken log")]
        for fmt, raw in cases:
            with self.subTest(raw=raw), self.assertRaises(ValueError):
                parse(envelope(raw, fmt))

    def test_generator(self):
        for fmt in ("json", "syslog", "clf"):
            for level in LEVELS:
                raw = line(fmt, datetime.fromisoformat(DATE).astimezone(UTC), "payment", level, 42)
                row = parse(envelope(raw, fmt, "payment", "web", "production"))
                self.assertEqual(row["created_at"], DATE)
                if fmt == "json" and level in ("error", "fatal"):
                    self.assertTrue(row["error_type"])
