"""Persistencia antes del commit y relectura sin duplicacion."""

from copy import deepcopy
import json
from types import SimpleNamespace
from threading import Event
import unittest
from unittest.mock import MagicMock, patch

from pymongo.errors import AutoReconnect

from randomuser_data_platform.consumer import build_document, process_message, consume_users


class ConsumerTests(unittest.TestCase):
    def setUp(self):
        self.payload = {"login": {"uuid": "user-1"}, "name": {"first": "Ema"}, "extra": [1, 2]}
        self.message = MagicMock()
        self.message.error.return_value = None
        self.message.value.return_value = json.dumps(self.payload).encode()
        self.message.key.return_value = b"user-1"
        self.message.topic.return_value = "randomusers"
        self.message.partition.return_value = 0
        self.message.offset.return_value = 2
        self.message.headers.return_value = [
            ("event_id", b"batch-1:0"), ("batch_id", b"batch-1"),
            ("extracted_at", b"2026-12-18T16:00:00+00:00"),
            ("source_info", b'{"seed":"prueba"}'),
        ]
        self.consumer = MagicMock()
        self.consumer.commit.return_value = []
        self.collection = MagicMock()
        self.documents = {}

        def upsert(query, update, *, upsert):
            event_id = query["_id"]
            inserted = event_id not in self.documents
            if inserted:
                self.documents[event_id] = deepcopy(update["$setOnInsert"])
            return SimpleNamespace(acknowledged=True, upserted_id=event_id if inserted else None)

        self.collection.update_one.side_effect = upsert

    def test_preserves_payload_and_kafka_metadata(self):
        document = build_document(self.message)
        self.assertEqual(document["payload"], self.payload)
        self.assertEqual(document["_id"], "batch-1:0")
        self.assertEqual(document["metadata"]["offset"], 2)
        self.assertEqual(document["metadata"]["field_count"], 3)
        self.assertEqual(document["metadata"]["source_info"], {"seed": "prueba"})
        self.assertIsNotNone(document["metadata"]["ingested_at"].tzinfo)
        schema = document["metadata"]["schema"]
        self.assertEqual(schema["field_count"], 3)
        self.assertIn({"path": '$["name"]["first"]', "types": ["string"]}, schema["fields"])

    def test_mongo_is_written_before_offset_commit(self):
        def commit(**kwargs):
            self.assertIn("batch-1:0", self.documents)
            return []
        self.consumer.commit.side_effect = commit
        self.assertTrue(process_message(self.message, self.collection, self.consumer))
        self.consumer.commit.assert_called_once_with(message=self.message, asynchronous=False)

    def test_replay_preserves_original_document_and_ingestion_date(self):
        process_message(self.message, self.collection, self.consumer)
        original = deepcopy(self.documents)
        self.assertFalse(process_message(self.message, self.collection, self.consumer))
        self.assertEqual(self.documents, original)
        self.assertEqual(len(self.documents), 1)

    def test_mongo_failure_never_commits(self):
        self.collection.update_one.side_effect = AutoReconnect("simulado")
        with self.assertRaises(AutoReconnect):
            process_message(self.message, self.collection, self.consumer)
        self.consumer.commit.assert_not_called()

    def test_commit_failure_can_be_replayed_without_duplicate(self):
        self.consumer.commit.side_effect = RuntimeError("commit simulado fallido")
        with self.assertRaises(RuntimeError):
            process_message(self.message, self.collection, self.consumer)
        self.consumer.commit.side_effect = None
        self.assertFalse(process_message(self.message, self.collection, self.consumer))
        self.assertEqual(len(self.documents), 1)

    def test_missing_event_id_does_not_write_or_commit(self):
        self.message.headers.return_value = []
        with self.assertRaisesRegex(ValueError, "event_id"):
            process_message(self.message, self.collection, self.consumer)
        self.collection.update_one.assert_not_called()
        self.consumer.commit.assert_not_called()

    def test_unacknowledged_write_does_not_commit(self):
        self.collection.update_one.side_effect = None
        self.collection.update_one.return_value = SimpleNamespace(acknowledged=False)
        with self.assertRaises(RuntimeError):
            process_message(self.message, self.collection, self.consumer)
        self.consumer.commit.assert_not_called()

    @patch.dict("os.environ", {"MONGO_HOST": "mongodb", "MONGO_PORT": "27017", "MONGO_ROOT_USERNAME": "test", "MONGO_ROOT_PASSWORD": "test"})
    @patch("randomuser_data_platform.consumer.Consumer")
    @patch("randomuser_data_platform.consumer.MongoClient")
    def test_internal_mongo_port_and_stop_close_clients(self, mongo, kafka):
        stop = Event()
        stop.set()
        summary = consume_users(idle_timeout=0, stop_event=stop)
        self.assertEqual(mongo.call_args.kwargs["host"], "mongodb")
        self.assertEqual(mongo.call_args.kwargs["port"], 27017)
        self.assertEqual(summary["processed"], 0)
        kafka.return_value.poll.assert_not_called()
        kafka.return_value.close.assert_called_once()
        mongo.return_value.close.assert_called_once()


if __name__ == "__main__":
    unittest.main()
