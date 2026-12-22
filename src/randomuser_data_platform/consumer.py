"""Consumir eventos de Kafka y guardarlos en MongoDB antes de confirmar offsets."""

import argparse
from datetime import datetime, timezone
import json
import logging
import math
import os
import signal
import sys
from threading import Event
import time

from confluent_kafka import Consumer, KafkaException
from pymongo import MongoClient
from pymongo.errors import PyMongoError
from pymongo.write_concern import WriteConcern

from randomuser_data_platform.schema_audit import inspect_schema

LOGGER = logging.getLogger(__name__)


def build_document(message) -> dict:
    """Conservar el usuario original y separar la trazabilidad del evento."""
    payload = json.loads(message.value())
    if not isinstance(payload, dict):
        raise ValueError("El mensaje debe contener un objeto JSON.")
    headers = dict(message.headers() or [])

    def required_header(name):
        value = headers.get(name)
        if not value:
            raise ValueError(f"Falta el header obligatorio '{name}'; el offset no se confirmara.")
        return value.decode("utf-8")

    event_id = required_header("event_id")
    batch_id = required_header("batch_id")
    extracted_at = datetime.fromisoformat(required_header("extracted_at").replace("Z", "+00:00"))
    if extracted_at.tzinfo is None:
        raise ValueError("extracted_at debe incluir la zona horaria.")
    source_info = json.loads(headers.get("source_info") or b"{}")
    if not isinstance(source_info, dict):
        raise ValueError("source_info debe ser un objeto JSON.")

    return {
        "_id": event_id,
        "payload": payload,
        "metadata": {
            "batch_id": batch_id,
            "source": "randomuser_api",
            "source_info": source_info,
            "extracted_at": extracted_at.astimezone(timezone.utc),
            "ingested_at": datetime.now(timezone.utc),
            "field_count": len(payload),
            "schema": inspect_schema(payload),
            "topic": message.topic(),
            "partition": message.partition(),
            "offset": message.offset(),
            "key": message.key().decode("utf-8") if message.key() is not None else None,
        },
    }


def process_message(message, collection, consumer) -> bool:
    """Insertar si el evento es nuevo; confirmar solo tras escritura reconocida."""
    if message.error():
        raise KafkaException(message.error())
    document = build_document(message)
    # _id tiene indice unico. $setOnInsert conserva el documento y la fecha originales.
    result = collection.update_one(
        {"_id": document["_id"]},
        {"$setOnInsert": document},
        upsert=True,
    )
    if not result.acknowledged:
        raise RuntimeError("MongoDB no confirmo la escritura; no se confirma el offset.")

    # Si falla este commit, la relectura encontrara el mismo _id sin duplicarlo.
    committed = consumer.commit(message=message, asynchronous=False)
    for partition in committed or []:
        if partition.error is not None:
            raise KafkaException(partition.error)
    inserted = result.upserted_id is not None
    LOGGER.info(
        "%s en MongoDB; topic=%s particion=%s offset=%s confirmado",
        "Insertado" if inserted else "Evento ya existente",
        message.topic(), message.partition(), message.offset(),
    )
    return inserted


def consume_users(*, max_messages: int | None = None, idle_timeout: float = 10, group_id: str | None = None, stop_event: Event | None = None) -> dict:
    """Leer desde el offset del grupo; un grupo nuevo comienza por earliest."""
    if max_messages is not None and max_messages < 1:
        raise ValueError("--max-messages debe ser mayor que cero.")
    if not math.isfinite(idle_timeout) or idle_timeout < 0:
        raise ValueError("--idle-timeout debe ser finito y no negativo.")
    stop_event = stop_event if stop_event is not None else Event()
    topic = os.getenv("KAFKA_TOPIC", "randomusers").strip()
    group_id = group_id or os.getenv("KAFKA_CONSUMER_GROUP", "randomuser-mongo-v1")
    db_name = os.getenv("MONGO_DB", "randomuser")
    collection_name = os.getenv("MONGO_COLLECTION", "raw_users")
    username = os.getenv("MONGO_ROOT_USERNAME")
    password = os.getenv("MONGO_ROOT_PASSWORD")
    if not username or not password:
        raise ValueError("Definir MONGO_ROOT_USERNAME y MONGO_ROOT_PASSWORD en .env.")
    if not all((topic, group_id, db_name, collection_name)):
        raise ValueError("Topic, grupo, base y coleccion deben tener nombre.")

    # Credenciales como argumentos: no se construye ni imprime una URI con secretos.
    client = MongoClient(
        host=os.getenv("MONGO_HOST", "localhost"),
        port=int(os.getenv("MONGO_PORT", os.getenv("MONGO_HOST_PORT", "27018"))),
        username=username,
        password=password,
        authSource="admin",
        serverSelectionTimeoutMS=5000,
        connectTimeoutMS=5000,
        socketTimeoutMS=10000,
        tz_aware=True,
    )
    consumer = None
    summary = {"group_id": group_id, "processed": 0, "inserted": 0, "already_present": 0}
    try:
        client.admin.command("ping")
        collection = client[db_name].get_collection(
            collection_name,
            write_concern=WriteConcern(w=1, j=True, wtimeout=10000),
        )
        collection.create_index("metadata.ingested_at")
        collection.create_index("metadata.batch_id")
        collection.create_index("metadata.schema.hash")
        consumer = Consumer({
            "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", f"localhost:{os.getenv('KAFKA_HOST_PORT', '19092')}"),
            "broker.address.family": "v4",
            "group.id": group_id,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "allow.auto.create.topics": False,
        })
        consumer.subscribe([topic])
        LOGGER.info("Leyendo %s como grupo %s hacia %s.%s", topic, group_id, db_name, collection_name)
        last_message_at = time.monotonic()
        try:
            while not stop_event.is_set() and (max_messages is None or summary["processed"] < max_messages):
                message = consumer.poll(1.0)
                if message is None:
                    if idle_timeout and time.monotonic() - last_message_at >= idle_timeout:
                        LOGGER.info("Sin mensajes durante %s segundos; finalizando.", idle_timeout)
                        break
                    continue
                inserted = process_message(message, collection, consumer)
                summary["processed"] += 1
                summary["inserted" if inserted else "already_present"] += 1
                last_message_at = time.monotonic()
        except KeyboardInterrupt:
            # Puede haber una escritura reconocida sin commit; se releera sin duplicar.
            summary["interrupted"] = True
            LOGGER.info("Interrupcion solicitada; cerrando sin confirmar mensajes pendientes.")
        return summary
    finally:
        try:
            if consumer is not None:
                consumer.close()
        finally:
            client.close()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--max-messages", type=int, help="Maximo de mensajes a procesar; omitido procesa todos los disponibles.")
    parser.add_argument("--idle-timeout", type=float, default=10, help="Salir tras N segundos sin mensajes; 0 espera continuamente (por defecto 10).")
    parser.add_argument("--group-id", help="Grupo alternativo para probar relecturas sin modificar el grupo habitual.")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s - %(message)s")
    stop_event = Event()
    # Finalizar el mensaje actual y cerrar conexiones al recibir docker stop.
    for stop_signal in (signal.SIGINT, signal.SIGTERM):
        signal.signal(stop_signal, lambda *_: stop_event.set())
    try:
        summary = consume_users(max_messages=args.max_messages, idle_timeout=args.idle_timeout, group_id=args.group_id, stop_event=stop_event)
        print(json.dumps(summary, ensure_ascii=False, indent=2))
        return 130 if summary.get("interrupted") else 0
    except (KafkaException, PyMongoError, ValueError, RuntimeError, OSError) as error:
        # No mostrar el texto de errores de conexion MongoDB: podria incluir secretos.
        if isinstance(error, PyMongoError):
            detail = f"MongoDB: {type(error).__name__}. Revisar servicio, puerto y credenciales de .env."
        else:
            detail = str(error)
        print(f"Error del consumidor: {detail}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
