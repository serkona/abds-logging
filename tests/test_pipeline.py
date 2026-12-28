import json
import unittest
from unittest.mock import Mock, patch

import requests

from app.pipeline import Pipeline, envelope


class PipelineTest(unittest.TestCase):
    @patch("app.pipeline.Consumer")
    @patch("app.pipeline.storage.insert")
    def test_commit_after_retry(self, insert, consumer):
        pipeline = Pipeline()
        good = Mock()
        good.error.return_value = None
        good.value.return_value = envelope(json.dumps({
            "created_at": "2026-01-02T03:04:05Z", "source": "web", "level": "warn", "message": "test",
        }))
        broken = Mock()
        broken.error.return_value = None
        broken.value.return_value = b"bad"
        client = consumer.return_value
        client.consume.return_value = [broken, good]
        client.commit.side_effect = lambda **kwargs: pipeline.stopped.set()
        insert.side_effect = [requests.Timeout(), None]

        pipeline.consume()

        self.assertEqual(insert.call_count, 2)
        self.assertEqual(insert.call_args_list[0], insert.call_args_list[1])
        rows, batch_id = insert.call_args.args
        self.assertEqual([r["message"] for r in rows], ["test"])
        self.assertTrue(batch_id)
        client.commit.assert_called_once_with(asynchronous=False)
        client.close.assert_called_once()

    def test_failed_delivery_goes_back_to_queue(self):
        pipeline = Pipeline()
        message = Mock()
        message.value.return_value = b"retry"
        pipeline.delivered("unavailable", message)
        self.assertEqual(pipeline.queue.get_nowait(), b"retry")
