"""Consultar Random User y publicar un mensaje por usuario en Kafka."""

import argparse
from datetime import datetime, timezone
import json
import logging
import math
import os
import sys
from uuid import uuid4

from confluent_kafka import KafkaException, Producer
import requests

from randomuser_data_platform.api import extract_users

LOGGER = logging.getLogger(__name__)


def publish_users(payload: dict, *, batch_id: str | None = None) -> dict:
    """Publicar los documentos completos y exigir confirmacion de cada envio."""
    topic = os.getenv("KAFKA_TOPIC", "randomusers").strip()
    bootstrap_servers = os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS",
        f"localhost:{os.getenv('KAFKA_HOST_PORT', '19092')}",
    ).strip()
    timeout = float(os.getenv("KAFKA_DELIVERY_TIMEOUT_SECONDS", "30"))
    if not topic or not bootstrap_servers:
        raise ValueError("KAFKA_TOPIC y KAFKA_BOOTSTRAP_SERVERS no pueden estar vacios.")
    if not math.isfinite(timeout) or not 1 <= timeout <= 300:
        raise ValueError("KAFKA_DELIVERY_TIMEOUT_SECONDS debe estar entre 1 y 300.")

    users = payload.get("results")
    if not isinstance(users, list) or not users:
        raise ValueError("El payload debe contener usuarios en 'results'.")

    # Validar y serializar el lote antes de comenzar a enviar.
    messages = []
    for user in users:
        login = user.get("login") if isinstance(user, dict) else None
        user_id = login.get("uuid") if isinstance(login, dict) else None
        if not isinstance(user_id, str) or not user_id.strip():
            raise ValueError("Cada usuario necesita 'login.uuid' para usarlo como key.")
        messages.append((user_id, json.dumps(user, ensure_ascii=False, allow_nan=False).encode("utf-8")))

    batch_id = batch_id or str(uuid4())
    extracted_at = datetime.now(timezone.utc).isoformat()
    # info conserva seed, version y pagina; el value sigue siendo el usuario original.
    source_info = json.dumps(payload.get("info", {}), ensure_ascii=False).encode("utf-8")
    producer = Producer({
        "bootstrap.servers": bootstrap_servers,
        # El Compose publica en 127.0.0.1; evitar intentos de localhost por IPv6.
        "broker.address.family": "v4",
        "client.id": "randomuser-python-producer",
        "acks": "all",
        "enable.idempotence": True,
        "delivery.timeout.ms": int(timeout * 1000),
        "request.timeout.ms": min(10000, int(timeout * 1000)),
        "linger.ms": 0,
    })

    # El topic ya debe existir: no lo creamos desde el productor.
    metadata = producer.list_topics(topic=topic, timeout=min(timeout, 10))
    topic_metadata = metadata.topics.get(topic)
    if topic_metadata is None or topic_metadata.error is not None:
        raise RuntimeError(f"No se puede acceder al topic '{topic}'. Verifica su creacion y los listeners.")

    delivered = []
    errors = []

    def delivery_report(error, message):
        # El callback se atiende al llamar a poll() o flush().
        if error is not None:
            errors.append(str(error))
            LOGGER.error("Entrega fallida: %s", error)
        else:
            delivered.append({"partition": message.partition(), "offset": message.offset()})
            LOGGER.info("Confirmado: topic=%s particion=%s offset=%s", message.topic(), message.partition(), message.offset())

    LOGGER.info("Publicando %s usuarios en %s; batch_id=%s", len(messages), topic, batch_id)
    try:
        for index, (user_id, value) in enumerate(messages):
            producer.produce(
                topic=topic,
                key=user_id.encode("utf-8"),
                value=value,
                headers=[
                    ("batch_id", batch_id.encode("utf-8")),
                    ("event_id", f"{batch_id}:{index}".encode("utf-8")),
                    ("extracted_at", extracted_at.encode("utf-8")),
                    ("source_info", source_info),
                ],
                on_delivery=delivery_report,
            )
            producer.poll(0)
    finally:
        remaining = producer.flush(timeout)

    # flush=0 por si solo NO demuestra exito: puede haber entregas fallidas.
    if remaining or errors or len(delivered) != len(messages):
        raise RuntimeError(
            f"Lote no confirmado por completo: {len(delivered)}/{len(messages)} entregados, "
            f"{len(errors)} fallidos, {remaining} pendientes. Puede haber envios parciales."
        )
    return {"batch_id": batch_id, "topic": topic, "delivered": len(delivered), "positions": delivered}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--quantity", type=int, help="Usuarios a consultar; por defecto RANDOMUSER_QUANTITY o 10.")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s - %(message)s")
    try:
        quantity = args.quantity if args.quantity is not None else int(os.getenv("RANDOMUSER_QUANTITY", "10"))
        payload = extract_users(quantity)
        summary = publish_users(payload)
        print(json.dumps(summary, ensure_ascii=False, indent=2))
        return 0
    except (requests.RequestException, KafkaException, ValueError, RuntimeError, BufferError, OSError) as error:
        print(f"Error del productor: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
