"""Verificar permisos y limpieza de las pruebas sin servicios externos."""

from io import BytesIO
import unittest
from unittest.mock import MagicMock

from botocore.exceptions import ClientError

from randomuser_data_platform.platform_connections import check_mongo, check_s3


class PlatformConnectionsTests(unittest.TestCase):
    def test_mongo_reads_only_identifier_after_ping(self):
        client = MagicMock()
        collection = client.__getitem__.return_value.__getitem__.return_value
        collection.find_one.return_value = {"_id": "test"}
        result = check_mongo(client, database="randomuser", collection="raw_users")
        client.admin.command.assert_called_once_with("ping")
        collection.find_one.assert_called_once_with({}, {"_id": 1})
        collection.insert_one.assert_not_called()
        self.assertTrue(result["has_documents"])

    def test_s3_round_trip_deletes_only_its_own_key(self):
        client = MagicMock()
        client.get_object.side_effect = lambda **kw: {
            "Body": BytesIO(client.put_object.call_args.kwargs["Body"])
        }
        result = check_s3(client, bucket="datalake")
        written = client.put_object.call_args.kwargs
        self.assertTrue(written["Key"].startswith("_checks/connections/"))
        client.get_object.assert_called_once_with(Bucket="datalake", Key=written["Key"])
        client.delete_object.assert_called_once_with(Bucket="datalake", Key=written["Key"])
        self.assertEqual(result["write_read_delete"], "ok")

    def test_s3_mismatch_still_deletes_temporary_object(self):
        client = MagicMock()
        client.get_object.return_value = {"Body": BytesIO(b"different")}
        with self.assertRaises(ValueError):
            check_s3(client, bucket="datalake")
        client.delete_object.assert_called_once()

    def test_missing_bucket_created_when_explicitly_enabled(self):
        client = MagicMock()
        client.head_bucket.side_effect = ClientError(
            {"Error": {"Code": "NoSuchBucket"}, "ResponseMetadata": {"HTTPStatusCode": 404}},
            "HeadBucket",
        )
        client.get_object.side_effect = lambda **kw: {
            "Body": BytesIO(client.put_object.call_args.kwargs["Body"])
        }
        check_s3(client, bucket="datalake", ensure_bucket=True)
        client.create_bucket.assert_called_once_with(Bucket="datalake")

    def test_forbidden_bucket_is_not_treated_as_missing(self):
        client = MagicMock()
        client.head_bucket.side_effect = ClientError(
            {"Error": {"Code": "AccessDenied"}, "ResponseMetadata": {"HTTPStatusCode": 403}},
            "HeadBucket",
        )
        with self.assertRaises(ClientError):
            check_s3(client, bucket="datalake", ensure_bucket=True)
        client.create_bucket.assert_not_called()
        client.put_object.assert_not_called()

    def test_missing_bucket_not_created_without_option(self):
        client = MagicMock()
        client.head_bucket.side_effect = ClientError(
            {"Error": {"Code": "404"}, "ResponseMetadata": {"HTTPStatusCode": 404}},
            "HeadBucket",
        )
        with self.assertRaises(ClientError):
            check_s3(client, bucket="datalake")
        client.create_bucket.assert_not_called()


if __name__ == "__main__":
    unittest.main()
