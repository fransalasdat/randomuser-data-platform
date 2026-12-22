"""Clave exacta, esquema y limites transaccionales de la carga PostgreSQL."""

from io import BytesIO
import unittest
from unittest.mock import MagicMock

from botocore.response import StreamingBody
import pyarrow as pa
import pyarrow.parquet as pq

from randomuser_data_platform.raw_to_stg import SCHEMA
from randomuser_data_platform.stg_to_postgres import load_stg_to_postgres


class StgToPostgresTests(unittest.TestCase):
    source = "stg/randomuser/extraction_date=2026-12-20/run_id=test/users.parquet"
    raw_key = "raw/randomuser/extraction_date=2026-12-20/run_id=test/users.jsonl"

    def prepare(self, *, count=1, inserted=1, bad_lineage=False):
        rows = []
        for index in range(count):
            row = dict.fromkeys(SCHEMA.names)
            row.update(event_id=f"event-{index}", source_raw_key="wrong" if bad_lineage else self.raw_key)
            rows.append(row)
        output = BytesIO()
        pq.write_table(pa.Table.from_pylist(rows, schema=SCHEMA), output)
        body = output.getvalue()
        client = MagicMock()
        client.get_object.return_value = {"Body": StreamingBody(BytesIO(body), len(body))}
        connection = MagicMock()
        cursor = connection.cursor.return_value.__enter__.return_value
        cursor.rowcount = inserted
        cursor.fetchone.return_value = (count,)
        export = {"bucket": "datalake", "key": self.source, "source_key": self.raw_key, "documents": count}
        return client, connection, cursor, export

    def test_load_reads_exact_object_and_returns_confirmed_counts(self):
        client, conn, cursor, export = self.prepare()
        result = load_stg_to_postgres(client, conn, stg_export=export)
        self.assertEqual(result["inserted"], 1)
        self.assertEqual(result["already_present"], 0)
        client.get_object.assert_called_once_with(Bucket="datalake", Key=self.source)
        conn.transaction.assert_called_once()
        cursor.executemany.assert_called_once()
        values = cursor.executemany.call_args.args[1][0]
        self.assertEqual(values[0], "event-0")
        self.assertEqual(values[-1], self.source)
        self.assertIn("ON CONFLICT (event_id) DO NOTHING", cursor.executemany.call_args.args[0].as_string())

    def test_existing_event_is_reported_as_skipped(self):
        client, conn, _, export = self.prepare(inserted=0)
        result = load_stg_to_postgres(client, conn, stg_export=export)
        self.assertEqual(result["inserted"], 0)
        self.assertEqual(result["already_present"], 1)

    def test_bad_count_fails_before_opening_transaction(self):
        client, conn, _, export = self.prepare()
        export["documents"] = 2
        with self.assertRaises(ValueError):
            load_stg_to_postgres(client, conn, stg_export=export)
        conn.transaction.assert_not_called()

    def test_bad_schema_fails_before_opening_transaction(self):
        client, conn, _, export = self.prepare()
        output = BytesIO()
        pq.write_table(pa.table({"unexpected": ["value"]}), output)
        body = output.getvalue()
        client.get_object.return_value = {"Body": StreamingBody(BytesIO(body), len(body))}
        with self.assertRaises(ValueError):
            load_stg_to_postgres(client, conn, stg_export=export)
        conn.transaction.assert_not_called()

    def test_database_error_exits_transaction_with_exception(self):
        client, conn, cursor, export = self.prepare()
        cursor.executemany.side_effect = RuntimeError("database unavailable")
        with self.assertRaises(RuntimeError):
            load_stg_to_postgres(client, conn, stg_export=export)
        transaction = conn.transaction.return_value
        self.assertIs(transaction.__exit__.call_args.args[0], RuntimeError)

    def test_inconsistent_lineage_is_rejected(self):
        client, conn, cursor, export = self.prepare(bad_lineage=True)
        with self.assertRaises(ValueError):
            load_stg_to_postgres(client, conn, stg_export=export)
        cursor.executemany.assert_not_called()

    def test_empty_parquet_creates_table_without_inserts(self):
        client, conn, cursor, export = self.prepare(count=0)
        result = load_stg_to_postgres(client, conn, stg_export=export)
        self.assertEqual(result["documents_read"], 0)
        cursor.executemany.assert_not_called()


if __name__ == "__main__":
    unittest.main()
