"""Esquema fijo, trazabilidad, nulos y publicacion completa de staging."""

from datetime import datetime, timezone
from io import BytesIO
import unittest
from unittest.mock import MagicMock

from bson.json_util import dumps
from botocore.response import StreamingBody
import pyarrow.parquet as pq

from randomuser_data_platform.raw_to_stg import SCHEMA, flatten_document, stage_raw_to_parquet


class RawToStgTests(unittest.TestCase):
    source = "raw/randomuser/extraction_date=2026-12-19/run_id=test/users.jsonl"

    def document(self):
        return {"_id": "event-1", "payload": {
            "login": {"uuid": "user-1"}, "name": {"first": "Ana", "last": "Salas"},
            "location": {"country": "Argentina", "postcode": 5000},
            "dob": {"date": "1990-01-01T00:00:00Z", "age": 36},
        }, "metadata": {"ingested_at": datetime(2026, 12, 19, tzinfo=timezone.utc)}}

    def setup_client(self, documents):
        body = "".join(dumps(doc) + "\n" for doc in documents).encode()
        client = MagicMock()
        client.get_object.return_value = {"Body": StreamingBody(BytesIO(body), len(body))}
        captured = {}
        client.put_object.side_effect = lambda **kw: captured.update(body=kw["Body"].read(), key=kw["Key"])
        return client, captured

    def test_parquet_preserves_count_types_and_exact_source(self):
        client, captured = self.setup_client([self.document()])
        summary = stage_raw_to_parquet(client, raw_export={"bucket": "datalake", "key": self.source, "documents": 1})
        table = pq.ParquetFile(BytesIO(captured["body"])).read()
        row = table.to_pylist()[0]
        self.assertEqual(table.schema, SCHEMA)
        self.assertEqual(row["postcode"], "5000")
        self.assertEqual(row["age"], 36)
        self.assertEqual(row["ingested_at"], self.document()["metadata"]["ingested_at"])
        self.assertEqual(row["source_raw_key"], self.source)
        self.assertEqual(summary["null_counts"]["email"], 1)
        self.assertEqual(summary["documents"], 1)
        self.assertTrue(captured["key"].startswith("stg/randomuser/"))
        client.get_object.assert_called_once_with(Bucket="datalake", Key=self.source)
        client.list_objects_v2.assert_not_called()

    def test_empty_export_produces_valid_empty_parquet(self):
        client, captured = self.setup_client([])
        stage_raw_to_parquet(client, raw_export={"bucket": "datalake", "key": self.source, "documents": 0})
        table = pq.ParquetFile(BytesIO(captured["body"])).read()
        self.assertEqual(table.num_rows, 0)
        self.assertEqual(table.schema, SCHEMA)

    def test_row_count_mismatch_does_not_publish(self):
        client, _ = self.setup_client([self.document()])
        with self.assertRaises(ValueError):
            stage_raw_to_parquet(client, raw_export={"bucket": "datalake", "key": self.source, "documents": 2})
        client.put_object.assert_not_called()

    def test_bad_type_does_not_publish(self):
        doc = self.document()
        doc["payload"]["dob"]["age"] = "36"
        client, _ = self.setup_client([doc])
        with self.assertRaises(ValueError):
            stage_raw_to_parquet(client, raw_export={"bucket": "datalake", "key": self.source, "documents": 1})
        client.put_object.assert_not_called()

    def test_multiple_batches_and_retries_use_same_target(self):
        keys = []
        for _ in range(2):
            client, captured = self.setup_client([self.document() for _ in range(1001)])
            stage_raw_to_parquet(client, raw_export={"bucket": "datalake", "key": self.source, "documents": 1001})
            self.assertEqual(pq.ParquetFile(BytesIO(captured["body"])).metadata.num_rows, 1001)
            keys.append(captured["key"])
        self.assertEqual(keys[0], keys[1])

    def test_missing_optional_fields_are_null_but_missing_payload_fails(self):
        row = flatten_document({"_id": "1", "payload": {}}, source_key=self.source)
        self.assertIsNone(row["age"])
        self.assertIsNone(row["birth_date"])
        with self.assertRaises(ValueError):
            flatten_document({"_id": "1"}, source_key=self.source)

    def test_postcode_keeps_leading_zeros_and_naive_dates_fail(self):
        doc = self.document()
        doc["payload"]["location"]["postcode"] = "00500"
        self.assertEqual(flatten_document(doc, source_key=self.source)["postcode"], "00500")
        doc["payload"]["dob"]["date"] = "1990-01-01"
        with self.assertRaises(ValueError):
            flatten_document(doc, source_key=self.source)


if __name__ == "__main__":
    unittest.main()
