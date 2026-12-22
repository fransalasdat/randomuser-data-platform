"""Detectar cambios estructurales sin confundirlos con cambios de valores."""

from copy import deepcopy
from datetime import datetime, timezone
import unittest

from randomuser_data_platform.schema_audit import inspect_schema, compare_schemas, summarize_documents


class SchemaAuditTests(unittest.TestCase):
    def test_different_values_and_key_order_have_same_signature(self):
        first = inspect_schema({"name": {"first": "Ema"}, "age": 30})
        second = inspect_schema({"age": 25, "name": {"first": "Ana"}})
        self.assertEqual(first["hash"], second["hash"])

    def test_same_field_count_but_different_names_is_a_change(self):
        before = inspect_schema({"name": "Ema", "email": "a@example.com"})
        after = inspect_schema({"name": "Ana", "phone": "123"})
        self.assertEqual(before["field_count"], after["field_count"])
        self.assertNotEqual(before["hash"], after["hash"])
        difference = compare_schemas(before, after)
        self.assertEqual(difference["added"], ['$["phone"]'])
        self.assertEqual(difference["removed"], ['$["email"]'])

    def test_detects_nested_type_change(self):
        before = inspect_schema({"dob": {"age": 30}})
        after = inspect_schema({"dob": {"age": "treinta"}})
        self.assertEqual(compare_schemas(before, after)["type_changes"], [
            {"path": '$["dob"]["age"]', "before": ["integer"], "after": ["string"]},
        ])

    def test_boolean_is_not_integer_and_null_is_observed(self):
        schemas = [inspect_schema({"value": value}) for value in (True, 1, None, 1.5)]
        self.assertEqual(len({schema["hash"] for schema in schemas}), 4)
        self.assertEqual(schemas[0]["fields"][0]["types"], ["boolean"])

    def test_array_order_and_length_do_not_change_signature(self):
        first = inspect_schema({"items": [{"code": "A"}, {"code": "B"}]})
        second = inspect_schema({"items": [{"code": "C"}]})
        self.assertEqual(first["hash"], second["hash"])
        self.assertEqual(first["nested_field_count"], 2)

    def test_mixed_array_types_are_sorted_and_deduplicated(self):
        first = inspect_schema({"items": [1, "a", 2]})
        second = inspect_schema({"items": ["b", 3]})
        self.assertEqual(first["hash"], second["hash"])
        self.assertEqual(first["fields"][1]["types"], ["integer", "string"])

    def test_literal_keys_cannot_collide_with_nested_paths(self):
        first = inspect_schema({"a.b": 1})
        second = inspect_schema({"a": {"b": 1}})
        self.assertNotEqual(first["hash"], second["hash"])
        self.assertNotEqual(inspect_schema({"a": {"*": 1}})["hash"], inspect_schema({"a": [1]})["hash"])

    def test_original_payload_is_unchanged(self):
        payload = {"name": {"first": "Ema"}, "items": [None, {"a": 1}]}
        original = deepcopy(payload)
        inspect_schema(payload)
        self.assertEqual(payload, original)

    def test_fixed_windows_and_reference_comparison_include_legacy_documents(self):
        def doc(minute, payload):
            return {"payload": payload, "metadata": {"ingested_at": datetime(2026, 12, 19, 12, minute, tzinfo=timezone.utc)}}
        documents = [doc(0, {"name": "Ema"}), doc(9, {"name": "Ana", "age": 25}), doc(10, {"name": "Luis"})]
        original = deepcopy(documents)
        report = summarize_documents(documents, window_minutes=10)
        self.assertEqual(report["documents"], 3)
        self.assertEqual(report["schema_count"], 2)
        first, second = report["windows"]
        self.assertEqual((first["field_count_min"], first["field_count_max"], first["field_count_avg"]), (1, 2, 1.5))
        self.assertEqual(first["schema_count"], 2)
        self.assertEqual(second["documents"], 1)
        self.assertEqual(report["schemas"][1]["changes_from_reference"]["added"], ['$["age"]'])
        self.assertEqual(documents, original)

    def test_empty_report_and_invalid_window(self):
        self.assertEqual(summarize_documents([])["schema_count"], 0)
        self.assertIsNone(summarize_documents([])["reference_hash"])
        with self.assertRaises(ValueError):
            summarize_documents([], window_minutes=0)


if __name__ == "__main__":
    unittest.main()
