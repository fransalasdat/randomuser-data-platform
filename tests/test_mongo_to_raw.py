"""Preservacion de BSON, claves por ejecucion y fallos antes de publicar."""

from datetime import datetime, timezone, timedelta
import unittest
from unittest.mock import MagicMock

from bson import ObjectId
from bson.json_util import loads, JSONOptions

from randomuser_data_platform.mongo_to_raw import build_raw_key, export_collection_to_raw


class MongoToRawTests(unittest.TestCase):
    started = datetime(2026, 12, 19, 12, tzinfo=timezone.utc)

    def export(self, documents):
        collection = MagicMock()
        cursor = collection.find.return_value.sort.return_value.batch_size.return_value
        cursor.__iter__.return_value = iter(documents)
        s3 = MagicMock()
        captured = {}
        s3.put_object.side_effect = lambda **kw: captured.update(body=kw["Body"].read(), **{k: v for k, v in kw.items() if k != "Body"})
        result = export_collection_to_raw(collection, s3, bucket="datalake", run_id="manual__test", run_started_at=self.started)
        return result, captured, collection, cursor

    def test_preserves_documents_nested_fields_unicode_and_bson_dates(self):
        documents = [{"_id": ObjectId(), "payload": {"name": "José", "items": [1, None]}, "metadata": {"ingested_at": self.started}}]
        result, written, collection, cursor = self.export(documents)
        decoded = [loads(line, json_options=JSONOptions(tz_aware=True)) for line in written["body"].decode().splitlines()]
        self.assertEqual(decoded, documents)
        self.assertEqual(result["documents"], 1)
        self.assertEqual(result["bytes"], len(written["body"]))
        collection.find.assert_called_once_with({})
        collection.update_one.assert_not_called()
        cursor.close.assert_called_once()

    def test_empty_collection_publishes_zero_byte_file_and_count(self):
        result, written, _, _ = self.export([])
        self.assertEqual(result["documents"], 0)
        self.assertEqual(written["body"], b"")
        self.assertEqual(written["Metadata"]["document-count"], "0")

    def test_same_run_has_same_key_and_other_runs_are_distinct(self):
        key = build_raw_key(run_id="manual__a/b", run_started_at=self.started)
        self.assertEqual(key, build_raw_key(run_id="manual__a/b", run_started_at=self.started))
        self.assertIn("run_id=manual__a_b--", key)
        self.assertNotEqual(key, build_raw_key(run_id="manual__other", run_started_at=self.started))

    def test_normalization_does_not_merge_different_runs(self):
        first = build_raw_key(run_id="manual__a/b", run_started_at=self.started)
        second = build_raw_key(run_id="manual__a:b", run_started_at=self.started)
        self.assertNotEqual(first, second)

    def test_airflow_run_uses_only_console_safe_characters(self):
        key = build_raw_key(run_id="manual__2026-12-19T20:09:18.649046+00:00", run_started_at=self.started)
        identifier = key.split("run_id=", 1)[1].split("/", 1)[0]
        self.assertRegex(identifier, r"^[A-Za-z0-9_-]+$")
        self.assertNotIn("%", identifier)

    def test_very_long_unicode_identifier_fits_s3_key_limit(self):
        key = build_raw_key(run_id="ñ" * 1000, run_started_at=self.started)
        self.assertLess(len(key.encode("utf-8")), 1024)

    def test_partition_date_uses_utc(self):
        date = datetime(2026, 12, 18, 23, tzinfo=timezone(timedelta(hours=-3)))
        self.assertIn("extraction_date=2026-12-19/", build_raw_key(run_id="test", run_started_at=date))

    def test_naive_date_rejected(self):
        with self.assertRaises(ValueError):
            build_raw_key(run_id="test", run_started_at=datetime(2026, 12, 19))

    def test_cursor_failure_does_not_publish_partial_export(self):
        collection = MagicMock()
        cursor = collection.find.return_value.sort.return_value.batch_size.return_value
        def documents():
            yield {"_id": "1"}
            raise RuntimeError("lectura interrumpida")
        cursor.__iter__.side_effect = documents
        s3 = MagicMock()
        with self.assertRaises(RuntimeError):
            export_collection_to_raw(collection, s3, bucket="datalake", run_id="test", run_started_at=self.started)
        s3.put_object.assert_not_called()
        cursor.close.assert_called_once()

    def test_upload_failure_propagates_and_closes_cursor(self):
        collection = MagicMock()
        cursor = collection.find.return_value.sort.return_value.batch_size.return_value
        cursor.__iter__.return_value = iter([{"_id": "1"}])
        s3 = MagicMock()
        s3.put_object.side_effect = RuntimeError("escritura interrumpida")
        with self.assertRaises(RuntimeError):
            export_collection_to_raw(collection, s3, bucket="datalake", run_id="test", run_started_at=self.started)
        cursor.close.assert_called_once()


if __name__ == "__main__":
    unittest.main()
