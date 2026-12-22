"""Verificar que los documentos se conserven y no se oculten errores de entrega."""

import json
import unittest
from types import SimpleNamespace
from threading import Event
from unittest.mock import MagicMock, patch

from randomuser_data_platform.producer import publish_users, run_producer


class ProducerTests(unittest.TestCase):
    def setUp(self):
        self.payload = {
            "results": [{"login": {"uuid": "user-1"}, "name": {"first": "Ema"}, "extra": [1, 2]}],
            "info": {"seed": "prueba", "version": "1.4"},
        }
        self.factory = patch("randomuser_data_platform.producer.Producer")
        self.producer_class = self.factory.start()
        self.addCleanup(self.factory.stop)
        self.client = self.producer_class.return_value
        self.client.list_topics.return_value = SimpleNamespace(
            topics={"randomusers": SimpleNamespace(error=None)}
        )
        self.environment = patch.dict("os.environ", {
            "KAFKA_TOPIC": "randomusers",
            "KAFKA_BOOTSTRAP_SERVERS": "localhost:19092",
            "KAFKA_DELIVERY_TIMEOUT_SECONDS": "30",
        })
        self.environment.start()
        self.addCleanup(self.environment.stop)

    def confirm(self, timeout=30, *, error=None):
        message = MagicMock()
        message.topic.return_value = "randomusers"
        message.partition.return_value = 0
        message.offset.return_value = 7
        self.client.produce.call_args.kwargs["on_delivery"](error, message)
        return 0

    def test_preserves_nested_payload_key_and_trace_headers(self):
        self.client.flush.side_effect = self.confirm
        summary = publish_users(self.payload, batch_id="batch-1")
        sent = self.client.produce.call_args.kwargs
        self.assertEqual(json.loads(sent["value"]), self.payload["results"][0])
        self.assertEqual(sent["key"], b"user-1")
        headers = dict(sent["headers"])
        self.assertEqual(headers["event_id"], b"batch-1:0")
        self.assertEqual(json.loads(headers["source_info"]), self.payload["info"])
        self.assertEqual(summary["delivered"], 1)
        self.assertEqual(summary["positions"], [{"partition": 0, "offset": 7}])

    def test_flush_zero_with_failed_delivery_is_an_error(self):
        self.client.flush.side_effect = lambda timeout: self.confirm(error="broker error")
        with self.assertRaisesRegex(RuntimeError, "1 fallidos"):
            publish_users(self.payload)

    def test_unconfirmed_delivery_is_an_error(self):
        self.client.flush.return_value = 0
        with self.assertRaisesRegex(RuntimeError, "0/1 entregados"):
            publish_users(self.payload)

    def test_invalid_later_user_prevents_partial_send(self):
        self.payload["results"].append({"login": {}})
        with self.assertRaisesRegex(ValueError, "login.uuid"):
            publish_users(self.payload)
        self.producer_class.assert_not_called()

    def test_missing_topic_prevents_send(self):
        self.client.list_topics.return_value = SimpleNamespace(topics={})
        with self.assertRaisesRegex(RuntimeError, "topic"):
            publish_users(self.payload)
        self.client.produce.assert_not_called()


class ProducerLoopTests(unittest.TestCase):
    @patch("randomuser_data_platform.producer.extract_users")
    @patch("randomuser_data_platform.producer.publish_users")
    def test_manual_mode_only_extracts_once(self, publish, extract):
        publish.return_value = {"delivered": 3}
        summary = run_producer(quantity=3)
        self.assertEqual(summary, {"batches": 1, "delivered": 3})
        extract.assert_called_once_with(3)

    @patch("randomuser_data_platform.producer.time.monotonic", side_effect=[0, 7, 30])
    @patch("randomuser_data_platform.producer.extract_users")
    @patch("randomuser_data_platform.producer.publish_users")
    def test_period_is_measured_between_batch_starts(self, publish, extract, clock):
        publish.return_value = {"delivered": 3}
        stop = MagicMock()
        stop.is_set.return_value = False
        summary = run_producer(quantity=3, interval=30, max_batches=2, stop_event=stop)
        self.assertEqual(summary["batches"], 2)
        self.assertEqual(extract.call_count, 2)
        stop.wait.assert_called_once_with(23)

    @patch("randomuser_data_platform.producer.extract_users")
    @patch("randomuser_data_platform.producer.publish_users")
    def test_stop_during_wait_does_not_start_another_batch(self, publish, extract):
        publish.return_value = {"delivered": 1}
        stop = Event()
        with patch.object(stop, "wait", side_effect=lambda seconds: stop.set()):
            run_producer(quantity=1, interval=30, stop_event=stop)
        extract.assert_called_once()

    @patch("randomuser_data_platform.producer.extract_users")
    @patch("randomuser_data_platform.producer.publish_users", side_effect=RuntimeError("entrega fallida"))
    def test_failure_stops_instead_of_publishing_another_batch(self, publish, extract):
        with self.assertRaises(RuntimeError):
            run_producer(interval=30, max_batches=2)
        extract.assert_called_once()


if __name__ == "__main__":
    unittest.main()
