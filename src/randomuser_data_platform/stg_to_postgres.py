"""Cargar un Parquet especifico en PostgreSQL sin duplicar eventos."""

import logging
from pathlib import Path
from tempfile import TemporaryFile

from psycopg import sql
import pyarrow.parquet as pq

from randomuser_data_platform.raw_to_stg import SCHEMA

LOGGER = logging.getLogger(__name__)
TABLE = "public.randomuser_users"
CREATE_TABLE_SQL = (Path(__file__).with_name("sql") / "001_create_randomuser_users.sql").read_text(encoding="utf-8")
CREATE_VIEWS_SQL = (Path(__file__).with_name("sql") / "002_create_analytics_views.sql").read_text(encoding="utf-8")
COLUMNS = SCHEMA.names + ["source_stg_key"]
INSERT_SQL = sql.SQL("INSERT INTO public.randomuser_users ({}) VALUES ({}) ON CONFLICT (event_id) DO NOTHING").format(
    sql.SQL(", ").join(map(sql.Identifier, COLUMNS)),
    sql.SQL(", ").join(sql.Placeholder() for _ in COLUMNS),
)


def load_stg_to_postgres(s3_client, connection, *, stg_export: dict) -> dict:
    """Descargar el archivo recibido, validar y confirmar todo en una transaccion.

    La PK event_id evita duplicados entre reintentos y extracciones completas.
    Los eventos existentes conservan sus valores y trazabilidad iniciales.
    """
    bucket, source_key = stg_export["bucket"], stg_export["key"]
    if not source_key.startswith("stg/randomuser/") or not source_key.endswith("/users.parquet"):
        raise ValueError("Se requiere un users.parquet de stg/randomuser.")
    response = s3_client.get_object(Bucket=bucket, Key=source_key)
    stream = response["Body"]
    with stream, TemporaryFile(mode="w+b") as output:
        for chunk in stream.iter_chunks(chunk_size=1024 * 1024):
            output.write(chunk)
        output.seek(0)
        parquet = pq.ParquetFile(output)
        if not parquet.schema_arrow.equals(SCHEMA, check_metadata=False):
            raise ValueError("El esquema Parquet no coincide con el esquema de staging esperado.")
        if parquet.metadata.num_rows != stg_export["documents"]:
            raise ValueError("El total Parquet no coincide con el resumen de staging.")
        read = inserted = 0
        with connection.transaction():
            with connection.cursor() as cursor:
                cursor.execute(CREATE_TABLE_SQL)
                for batch in parquet.iter_batches(batch_size=1000):
                    values = []
                    for row in batch.to_pylist():
                        if not row["event_id"] or row["source_raw_key"] != stg_export["source_key"]:
                            raise ValueError("Evento sin identificador o trazabilidad raw inconsistente.")
                        values.append(tuple(row[name] for name in SCHEMA.names) + (source_key,))
                    cursor.executemany(INSERT_SQL, values)
                    inserted += cursor.rowcount
                    read += len(values)
                if read != stg_export["documents"]:
                    raise ValueError("El total procesado no coincide con staging.")
                # Vistas normales: conservan la consulta y reflejan los datos
                # actuales sin REFRESH ni copiar los registros a otras tablas.
                cursor.execute(CREATE_VIEWS_SQL)
                cursor.execute("SELECT COUNT(*) FROM public.randomuser_users")
                total = cursor.fetchone()[0]
    summary = {"table": TABLE, "source_key": source_key, "documents_read": read,
               "inserted": inserted, "already_present": read - inserted, "table_total": total}
    LOGGER.info("Carga PostgreSQL confirmada: %s", summary)
    return summary
