import time
import unittest
from datetime import UTC, datetime
from uuid import uuid4

from fastapi.testclient import TestClient

from app.main import app
from app.storage import insert, query
from scripts.load import load


class ApiTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.client = cls.enterClassContext(TestClient(app))
        cls.date = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
        cls.event = {"created_at": cls.date, "level": "info", "source": "test", "message": uuid4().hex}

    def test_health(self):
        response = self.client.get("/ping")
        self.assertEqual((response.status_code, response.content), (200, b""))
        self.assertIn("buffered_logs", self.client.get("/metrics").text)

    def test_invalid_batch(self):
        for value in ([], [self.event] * 1001, {}, [self.event, {}], dict(self.event, duration_ms=-1),
                      dict(self.event, level="trace"), dict(self.event, created_at="not a date")):
            response = self.client.post("/logs", json=value)
            self.assertEqual(response.status_code, 400)
            self.assertTrue(response.json()["message"])

    def test_invalid_dates(self):
        for date in ("2027-01-07T12+03:00", "2027-01-07T12:00:03+00:00",
                     "2027-01-07T12:00:03.123Z", "2027-02-29T12:00:03Z"):
            with self.subTest(date=date):
                event = dict(self.event, created_at=date)
                for body in (event, [self.event, event]):
                    self.assertEqual(self.client.post("/logs", json=body).status_code, 400)
                for key in ("from", "to"):
                    response = self.client.get("/logs/search", params={key: date})
                    self.assertEqual(response.status_code, 400)

    def test_invalid_search(self):
        for params in ("level=unknown", "limit=0", "limit=1001", "limit=2.0",
                       "offset=0.0", "offset=-1", "from=2025",
                       "from=2026-01-02T00:00:00Z&to=2026-01-01T00:00:00Z"):
            with self.subTest(params=params):
                response = self.client.get("/logs/search?" + params)
                self.assertEqual(response.status_code, 400)
                self.assertTrue(response.json()["message"])

    def test_delivery(self):
        for body in (self.event, [self.event, dict(self.event, level="error", user_id=42)]):
            response = self.client.post("/logs", json=body)
            self.assertEqual((response.status_code, response.content), (202, b""))
        params = {"q": self.event["message"].upper(), "source": "test", "from": self.date, "to": self.date}
        for _ in range(60):
            result = self.client.get("/logs/search", params=params).json()
            if result["total"] == 3:
                break
            time.sleep(0.5)
        self.assertEqual(result["total"], 3)
        ids = [row["id"] for row in result["logs"]]
        self.assertEqual(ids, sorted(set(ids), reverse=True))
        page = self.client.get("/logs/search", params=dict(params, limit=1, offset=1)).json()
        self.assertEqual(page, {"total": 3, "logs": result["logs"][1:2]})
        empty = self.client.get("/logs/search", params=dict(params, offset=5)).json()
        self.assertEqual(empty, {"total": 3, "logs": []})
        errors = self.client.get("/logs/search", params=dict(params, level="error")).json()
        self.assertEqual(errors["logs"][0]["user_id"], 42)
        self.assertEqual(errors["logs"][0]["host"], "")
        self.assertEqual(errors["logs"][0]["created_at"], self.date)

    def test_files(self):
        rows = query("SELECT format, count() AS n FROM logs_dist GROUP BY format FORMAT JSON").json()["data"]
        self.assertEqual({row["format"] for row in rows}, {"json", "syslog", "clf"})
        self.assertTrue(all(row["n"] >= 50000 for row in rows))

    def test_repeated_insert(self):
        batch_id = uuid4().hex
        rows = [dict(self.event, source=name, message=batch_id, format="json") for name in ("test-a", "test-b")]
        insert(rows, batch_id)
        insert(rows, batch_id)
        sql = "SELECT count() FROM logs_dist WHERE message = {id:String}"
        for _ in range(10):
            if int(query(sql, param_id=batch_id).text) == len(rows):
                break
            time.sleep(0.5)
        self.assertEqual(int(query(sql, param_id=batch_id).text), len(rows))

    def test_reload(self):
        sql = "SELECT count() FROM logs_dist"
        before = query(sql).text
        load()
        self.assertEqual(query(sql).text, before)
