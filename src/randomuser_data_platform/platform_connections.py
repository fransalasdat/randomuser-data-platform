"""Pruebas de acceso a MongoDB y S3, reutilizables desde Airflow o la terminal."""

import argparse
from datetime import datetime, timezone
import json
import os
from uuid import uuid4


def create_mongo_client(*, host, port, username, password, auth_source="admin"):
    from pymongo import MongoClient

    if not username or not password:
        raise ValueError("Faltan las credenciales de MongoDB.")
    return MongoClient(
        host=host, port=int(port), username=username, password=password,
        authSource=auth_source, tz_aware=True,
        serverSelectionTimeoutMS=5000, connectTimeoutMS=5000, socketTimeoutMS=10000,
    )


def check_mongo(client, *, database, collection) -> dict:
    """Autenticar y leer una proyeccion minima; no modificar los documentos."""
    client.admin.command("ping")
    document = client[database][collection].find_one({}, {"_id": 1})
    return {"status": "ok", "database": database, "collection": collection, "has_documents": document is not None}


def create_s3_client(*, endpoint_url, access_key, secret_key, region="us-east-1"):
    import boto3
    from botocore.config import Config

    if not access_key or not secret_key:
        raise ValueError("Faltan las credenciales de RustFS.")
    return boto3.client(
        "s3", endpoint_url=endpoint_url, aws_access_key_id=access_key,
        aws_secret_access_key=secret_key, region_name=region,
        config=Config(
            signature_version="s3v4", s3={"addressing_style": "path"},
            connect_timeout=5, read_timeout=10,
            retries={"mode": "standard", "max_attempts": 1},
            request_checksum_calculation="when_required",
            response_checksum_validation="when_required",
        ),
    )


def check_s3(client, *, bucket, ensure_bucket=False, region="us-east-1") -> dict:
    """Verificar escritura/lectura/borrado de un objeto temporal propio."""
    from botocore.exceptions import ClientError

    try:
        client.head_bucket(Bucket=bucket)
    except ClientError as error:
        status = error.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        code = error.response.get("Error", {}).get("Code")
        if not ensure_bucket or (status != 404 and code not in ("404", "NoSuchBucket")):
            raise
        parameters = {"Bucket": bucket}
        if region != "us-east-1":
            parameters["CreateBucketConfiguration"] = {"LocationConstraint": region}
        client.create_bucket(**parameters)

    key = f"_checks/connections/{uuid4()}.json"
    body = json.dumps({"check": "connection", "at": datetime.now(timezone.utc).isoformat()}).encode()
    client.put_object(Bucket=bucket, Key=key, Body=body, ContentType="application/json")
    try:
        response = client.get_object(Bucket=bucket, Key=key)
        with response["Body"] as stream:
            if stream.read() != body:
                raise ValueError("El objeto leido no coincide con el escrito.")
    finally:
        # No se borra ningun objeto ajeno: solo la clave aleatoria de esta prueba.
        client.delete_object(Bucket=bucket, Key=key)
    return {"status": "ok", "bucket": bucket, "write_read_delete": "ok"}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--only", choices=("all", "mongo", "s3"), default="all")
    parser.add_argument("--ensure-bucket", action="store_true", help="Crear el bucket si no existe.")
    args = parser.parse_args()
    results = {}
    if args.only in ("all", "mongo"):
        client = None
        try:
            client = create_mongo_client(
                host=os.getenv("MONGO_HOST", "localhost"),
                port=os.getenv("MONGO_PORT", os.getenv("MONGO_HOST_PORT", "27018")),
                username=os.getenv("MONGO_ROOT_USERNAME"), password=os.getenv("MONGO_ROOT_PASSWORD"),
            )
            results["mongo"] = check_mongo(client, database=os.getenv("MONGO_DB", "randomuser"), collection=os.getenv("MONGO_COLLECTION", "raw_users"))
        except Exception as error:
            results["mongo"] = {"status": "error", "error_type": type(error).__name__}
        finally:
            if client is not None:
                client.close()
    if args.only in ("all", "s3"):
        client = None
        try:
            region = os.getenv("RUSTFS_REGION", "us-east-1")
            client = create_s3_client(
                endpoint_url=os.getenv("RUSTFS_ENDPOINT_URL", f"http://localhost:{os.getenv('RUSTFS_API_PORT', '9010')}"),
                access_key=os.getenv("RUSTFS_ACCESS_KEY"), secret_key=os.getenv("RUSTFS_SECRET_KEY"), region=region,
            )
            results["s3"] = check_s3(client, bucket=os.getenv("RUSTFS_BUCKET", "datalake"), ensure_bucket=args.ensure_bucket, region=region)
        except Exception as error:
            results["s3"] = {"status": "error", "error_type": type(error).__name__}
        finally:
            if client is not None:
                client.close()
    # No mostrar URIs autenticadas, secretos ni documentos de la fuente.
    print(json.dumps(results, ensure_ascii=False, indent=2))
    return 0 if all(result["status"] == "ok" for result in results.values()) else 1


if __name__ == "__main__":
    raise SystemExit(main())
