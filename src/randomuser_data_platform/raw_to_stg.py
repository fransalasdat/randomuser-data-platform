"""Leer un objeto raw especifico y publicar una tabla Parquet con esquema fijo."""

from datetime import datetime, timezone
import logging
from tempfile import TemporaryFile

from bson.json_util import loads, JSONOptions
import pyarrow as pa
import pyarrow.parquet as pq

LOGGER = logging.getLogger(__name__)
SCHEMA = pa.schema([
    pa.field("event_id", pa.string(), nullable=False),
    pa.field("user_uuid", pa.string()),
    pa.field("first_name", pa.string()),
    pa.field("last_name", pa.string()),
    pa.field("gender", pa.string()),
    pa.field("email", pa.string()),
    pa.field("nationality", pa.string()),
    pa.field("city", pa.string()),
    pa.field("state", pa.string()),
    pa.field("country", pa.string()),
    pa.field("postcode", pa.string()),
    pa.field("birth_date", pa.timestamp("us", tz="UTC")),
    pa.field("age", pa.int32()),
    pa.field("extracted_at", pa.timestamp("us", tz="UTC")),
    pa.field("ingested_at", pa.timestamp("us", tz="UTC")),
    pa.field("schema_hash", pa.string()),
    pa.field("source_raw_key", pa.string(), nullable=False),
])


def get_nested(document, *path):
    value = document
    for field in path:
        if value is None:
            return None
        if not isinstance(value, dict):
            raise ValueError(f"Se esperaba un objeto al recorrer {'.'.join(path)}.")
        value = value.get(field)
    return value


def as_timestamp(value):
    if value is None:
        return None
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("Las fechas deben tener formato ISO y zona horaria.")
    return value.astimezone(timezone.utc)


def flatten_document(document, *, source_key):
    if not isinstance(document, dict) or not isinstance(document.get("payload"), dict):
        raise ValueError("Cada documento raw debe tener un payload de tipo objeto.")
    if document.get("_id") is None:
        raise ValueError("Falta el identificador del evento.")
    payload = document["payload"]
    metadata = document.get("metadata", {})
    if not isinstance(metadata, dict):
        raise ValueError("metadata debe ser un objeto.")
    row = {
        "event_id": str(document["_id"]),
        "user_uuid": get_nested(payload, "login", "uuid"),
        "first_name": get_nested(payload, "name", "first"),
        "last_name": get_nested(payload, "name", "last"),
        "gender": payload.get("gender"),
        "email": payload.get("email"),
        "nationality": payload.get("nat"),
        "city": get_nested(payload, "location", "city"),
        "state": get_nested(payload, "location", "state"),
        "country": get_nested(payload, "location", "country"),
        "postcode": get_nested(payload, "location", "postcode"),
        "birth_date": as_timestamp(get_nested(payload, "dob", "date")),
        "age": get_nested(payload, "dob", "age"),
        "extracted_at": as_timestamp(metadata.get("extracted_at")),
        "ingested_at": as_timestamp(metadata.get("ingested_at")),
        "schema_hash": get_nested(metadata, "schema", "hash"),
        "source_raw_key": source_key,
    }
    postcode = row["postcode"]
    if postcode is not None:
        if isinstance(postcode, bool) or not isinstance(postcode, (str, int)):
            raise ValueError("postcode debe ser texto o entero.")
        row["postcode"] = str(postcode)
    age = row["age"]
    if age is not None and (type(age) is not int or not 0 <= age <= 2147483647):
        raise ValueError("age debe ser un entero no negativo de 32 bits.")
    for field in SCHEMA:
        if pa.types.is_string(field.type) and row[field.name] is not None and not isinstance(row[field.name], str):
            raise ValueError(f"{field.name} debe ser texto.")
    return row


def stage_raw_to_parquet(s3_client, *, raw_export: dict) -> dict:
    """Usar la clave recibida de raw, sin buscar el objeto mas reciente."""
    bucket, source_key = raw_export["bucket"], raw_export["key"]
    if not source_key.startswith("raw/randomuser/") or not source_key.endswith("/users.jsonl"):
        raise ValueError("La fuente debe ser un users.jsonl de raw/randomuser.")
    target_key = "stg/" + source_key[len("raw/"):-len("users.jsonl")] + "users.parquet"
    missing = {field.name: 0 for field in SCHEMA}
    count = 0
    response = s3_client.get_object(Bucket=bucket, Key=source_key)
    stream = response["Body"]
    # StreamingBody.__enter__ devuelve el HTTPResponse interno, no el wrapper
    # que implementa iter_lines(). Conservar la referencia al wrapper.
    with stream, TemporaryFile(mode="w+b") as output:
        with pq.ParquetWriter(output, SCHEMA, compression="snappy") as writer:
            rows = []
            for line in stream.iter_lines():
                if not line.strip():
                    raise ValueError("El archivo raw contiene una linea vacia.")
                row = flatten_document(loads(line, json_options=JSONOptions(tz_aware=True)), source_key=source_key)
                for name, value in row.items():
                    missing[name] += value is None
                rows.append(row)
                count += 1
                if len(rows) == 1000:
                    writer.write_table(pa.Table.from_pylist(rows, schema=SCHEMA))
                    rows.clear()
            if rows:
                writer.write_table(pa.Table.from_pylist(rows, schema=SCHEMA))
        if count != raw_export["documents"]:
            raise ValueError("El total raw leido no coincide con el resumen de exportacion.")
        size = output.tell()
        output.seek(0)
        if pq.ParquetFile(output).metadata.num_rows != count:
            raise ValueError("La cantidad de filas Parquet no coincide con raw.")
        output.seek(0)
        s3_client.put_object(
            Bucket=bucket, Key=target_key, Body=output, ContentLength=size,
            ContentType="application/vnd.apache.parquet", Metadata={"document-count": str(count)},
        )
    summary = {"bucket": bucket, "key": target_key, "source_key": source_key,
               "documents": count, "bytes": size, "null_counts": missing,
               "uri": f"s3://{bucket}/{target_key}"}
    LOGGER.info("Staging completado: filas=%s bytes=%s destino=%s nulos=%s", count, size, summary["uri"], missing)
    return summary
