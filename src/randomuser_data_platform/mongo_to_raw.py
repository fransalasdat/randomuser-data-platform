"""Exportar una coleccion completa a un objeto JSON Lines en la capa raw."""

from datetime import datetime, timezone
from hashlib import sha256
import logging
import re
from tempfile import TemporaryFile

from bson.json_util import dumps, RELAXED_JSON_OPTIONS

LOGGER = logging.getLogger(__name__)


def build_raw_key(*, run_id: str, run_started_at: datetime) -> str:
    if not run_id or run_started_at.tzinfo is None or run_started_at.utcoffset() is None:
        raise ValueError("La ejecucion requiere run_id y fecha con zona horaria.")
    date = run_started_at.astimezone(timezone.utc).date().isoformat()
    # Evitar porcentajes y caracteres que la consola pueda decodificar como URL.
    # El sufijo depende del identificador original: a/b y a:b no se confunden.
    readable = re.sub(r"[^A-Za-z0-9_-]+", "_", run_id)[:80] or "run"
    identifier = f"{readable}--{sha256(run_id.encode('utf-8')).hexdigest()}"
    return f"raw/randomuser/extraction_date={date}/run_id={identifier}/users.jsonl"


def export_collection_to_raw(collection, s3_client, *, bucket: str, run_id: str, run_started_at: datetime) -> dict:
    """Leer sin modificar MongoDB y publicar solo tras completar la serializacion.

    La clave depende de la ejecucion, no del intento. Una coleccion que cambia
    durante la lectura no constituye un snapshot transaccional.
    """
    if not bucket:
        raise ValueError("El bucket debe tener nombre.")
    key = build_raw_key(run_id=run_id, run_started_at=run_started_at)
    cursor = collection.find({}).sort("_id", 1).batch_size(500)
    count = 0
    try:
        # Archivo temporal del contenedor: no cargar toda la coleccion en RAM
        # ni pasar documentos completos por XCom.
        with TemporaryFile(mode="w+b") as output:
            for document in cursor:
                line = dumps(document, json_options=RELAXED_JSON_OPTIONS, ensure_ascii=False)
                output.write((line + "\n").encode("utf-8"))
                count += 1
            size = output.tell()
            output.seek(0)
            s3_client.put_object(
                Bucket=bucket, Key=key, Body=output,
                ContentLength=size, ContentType="application/x-ndjson",
                Metadata={"document-count": str(count), "serialization": "mongodb-extended-json-relaxed"},
            )
    finally:
        cursor.close()
    summary = {"bucket": bucket, "key": key, "documents": count, "bytes": size, "uri": f"s3://{bucket}/{key}"}
    LOGGER.info("Exportacion raw completada: documentos=%s bytes=%s destino=%s", count, size, summary["uri"])
    return summary
