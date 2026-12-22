"""Describir estructuras JSON y resumir su variacion sin modificar los perfiles."""

import argparse
from collections import defaultdict
from datetime import datetime, timedelta, timezone
import hashlib
import json
import math
import os
import sys


def inspect_schema(payload: dict) -> dict:
    """Firma de campos y tipos observados; ignora valores y orden de las claves."""
    if not isinstance(payload, dict):
        raise ValueError("El perfil debe ser un objeto JSON.")
    paths = defaultdict(set)
    object_fields = set()

    def walk(value, path):
        # bool se comprueba antes de int porque en Python bool hereda de int.
        if value is None:
            kind = "null"
        elif isinstance(value, bool):
            kind = "boolean"
        elif isinstance(value, int):
            kind = "integer"
        elif isinstance(value, float) and math.isfinite(value):
            kind = "float"
        elif isinstance(value, str):
            kind = "string"
        elif isinstance(value, dict):
            kind = "object"
        elif isinstance(value, list):
            kind = "array"
        else:
            raise ValueError(f"Tipo no JSON o numero no finito en {path}.")
        paths[path].add(kind)
        if isinstance(value, dict):
            for key, child in value.items():
                if not isinstance(key, str):
                    raise ValueError("Las claves JSON deben ser texto.")
                child_path = f"{path}[{json.dumps(key, ensure_ascii=False)}]"
                object_fields.add(child_path)
                walk(child, child_path)
        elif isinstance(value, list):
            # Una ruta comun: el largo y el orden de la lista no cambian la firma.
            for child in value:
                walk(child, f"{path}[*]")

    for key, value in payload.items():
        if not isinstance(key, str):
            raise ValueError("Las claves JSON deben ser texto.")
        path = f"$[{json.dumps(key, ensure_ascii=False)}]"
        object_fields.add(path)
        walk(value, path)
    fields = [{"path": path, "types": sorted(paths[path])} for path in sorted(paths)]
    canonical = json.dumps(fields, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return {
        "version": 1,
        "hash": hashlib.sha256(canonical.encode("utf-8")).hexdigest(),
        "field_count": len(payload),
        "nested_field_count": len(object_fields),
        "fields": fields,
    }


def compare_schemas(reference: dict, current: dict) -> dict:
    """Comparar rutas agregadas, ausentes y cambios de tipos observados."""
    before = {field["path"]: field["types"] for field in reference["fields"]}
    after = {field["path"]: field["types"] for field in current["fields"]}
    return {
        "added": sorted(after.keys() - before.keys()),
        "removed": sorted(before.keys() - after.keys()),
        "type_changes": [
            {"path": path, "before": before[path], "after": after[path]}
            for path in sorted(before.keys() & after.keys()) if before[path] != after[path]
        ],
    }


def summarize_documents(documents, *, window_minutes: int = 10) -> dict:
    """Agrupar por ventanas UTC fijas y comparar variantes con la primera leida."""
    if window_minutes < 1:
        raise ValueError("La ventana debe ser de al menos un minuto.")
    windows = {}
    schemas = {}
    reference = None
    total = 0
    for document in documents:
        timestamp = document.get("metadata", {}).get("ingested_at")
        if not isinstance(timestamp, datetime):
            raise ValueError("Cada documento debe tener metadata.ingested_at como fecha BSON.")
        # MongoDB guarda fechas en UTC; algunas lecturas las devuelven sin tzinfo.
        timestamp = timestamp.replace(tzinfo=timezone.utc) if timestamp.tzinfo is None else timestamp.astimezone(timezone.utc)
        # Recalcular tambien documentos historicos sin metadata.schema, sin escribirlos.
        schema = inspect_schema(document["payload"])
        if reference is None:
            reference = schema
        if schema["hash"] not in schemas:
            schemas[schema["hash"]] = {
                **schema,
                "documents": 0,
                "first_seen": timestamp.isoformat(),
                "changes_from_reference": compare_schemas(reference, schema),
            }
        schemas[schema["hash"]]["documents"] += 1
        seconds = window_minutes * 60
        bucket = datetime.fromtimestamp((int(timestamp.timestamp()) // seconds) * seconds, tz=timezone.utc)
        stats = windows.setdefault(bucket, {
            "documents": 0, "counts": [], "nested_counts": [], "hashes": set(),
        })
        stats["documents"] += 1
        stats["counts"].append(schema["field_count"])
        stats["nested_counts"].append(schema["nested_field_count"])
        stats["hashes"].add(schema["hash"])
        total += 1
    result = []
    for start, stats in sorted(windows.items()):
        result.append({
            "start": start.isoformat(),
            "end": (start + timedelta(minutes=window_minutes)).isoformat(),
            "documents": stats["documents"],
            "field_count_min": min(stats["counts"]),
            "field_count_max": max(stats["counts"]),
            "field_count_avg": sum(stats["counts"]) / stats["documents"],
            "nested_field_count_min": min(stats["nested_counts"]),
            "nested_field_count_max": max(stats["nested_counts"]),
            "nested_field_count_avg": sum(stats["nested_counts"]) / stats["documents"],
            "schema_count": len(stats["hashes"]),
        })
    return {
        "documents": total,
        "window_minutes": window_minutes,
        "reference_hash": reference["hash"] if reference else None,
        "schema_count": len(schemas),
        "schemas": list(schemas.values()),
        "windows": result,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--window-minutes", type=int, help="Ventana fija UTC; por defecto SCHEMA_AUDIT_WINDOW_MINUTES o 10.")
    parser.add_argument("--last-minutes", type=int, default=60, help="Consultar los ultimos N minutos; 0 incluye todo el historial (por defecto 60).")
    args = parser.parse_args()
    # Imports locales: la inspeccion del JSON solo necesita la libreria estandar.
    from pymongo import MongoClient
    from pymongo.errors import PyMongoError

    try:
        window = args.window_minutes if args.window_minutes is not None else int(os.getenv("SCHEMA_AUDIT_WINDOW_MINUTES", "10"))
        if window < 1 or args.last_minutes < 0:
            raise ValueError("La ventana debe ser positiva y --last-minutes no negativo.")
        if not os.getenv("MONGO_ROOT_USERNAME") or not os.getenv("MONGO_ROOT_PASSWORD"):
            raise ValueError("Cargar las credenciales MongoDB desde .env.")
        with MongoClient(
            host=os.getenv("MONGO_HOST", "localhost"),
            port=int(os.getenv("MONGO_PORT", os.getenv("MONGO_HOST_PORT", "27018"))),
            username=os.environ["MONGO_ROOT_USERNAME"], password=os.environ["MONGO_ROOT_PASSWORD"],
            authSource="admin", tz_aware=True,
            serverSelectionTimeoutMS=5000, connectTimeoutMS=5000, socketTimeoutMS=10000,
        ) as client:
            collection = client[os.getenv("MONGO_DB", "randomuser")][os.getenv("MONGO_COLLECTION", "raw_users")]
            query = {}
            if args.last_minutes:
                query = {"metadata.ingested_at": {"$gte": datetime.now(timezone.utc) - timedelta(minutes=args.last_minutes)}}
            with collection.find(query, {"payload": 1, "metadata.ingested_at": 1}).sort([
                ("metadata.ingested_at", 1), ("_id", 1),
            ]) as cursor:
                summary = summarize_documents(cursor, window_minutes=window)
            summary["last_minutes"] = args.last_minutes
            print(json.dumps(summary, ensure_ascii=False, indent=2))
        return 0
    except PyMongoError as error:
        print(f"Error MongoDB: {type(error).__name__}. Revisar servicio y credenciales.", file=sys.stderr)
        return 1
    except (ValueError, KeyError, OSError) as error:
        print(f"Error del auditor: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
