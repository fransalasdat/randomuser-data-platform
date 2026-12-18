"""Consultar Random User y conservar su respuesta JSON completa."""

import argparse
import json
import math
import os
from datetime import datetime, timezone
from pathlib import Path
import sys

import requests


def extract_users(quantity: int = 10) -> dict:
    """Devolver el payload completo, sin aplanar ni eliminar campos."""
    if not 1 <= quantity <= 5000:
        raise ValueError("La cantidad debe estar entre 1 y 5000 usuarios.")

    api_url = os.getenv("RANDOMUSER_API_URL", "https://randomuser.me/api/1.4/")
    timeout = float(os.getenv("RANDOMUSER_TIMEOUT_SECONDS", "30"))
    if not math.isfinite(timeout) or timeout <= 0:
        raise ValueError("El tiempo de espera debe ser un numero positivo y finito.")

    # requests construye la URL, por ejemplo: ?results=10.
    with requests.get(api_url, params={"results": quantity}, timeout=timeout) as response:
        response.raise_for_status()
        payload = response.json()

    if not isinstance(payload, dict):
        raise ValueError("La API no devolvio un objeto JSON.")
    users = payload.get("results")
    if not isinstance(users, list) or not users:
        raise ValueError("La API no devolvio una lista de usuarios no vacia en 'results'.")
    if not all(isinstance(user, dict) for user in users):
        raise ValueError("Cada usuario debe ser un objeto JSON.")

    # Conservamos results, info y cualquier campo adicional que envie el origen.
    return payload


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--quantity", type=int, help="Cantidad de usuarios (por defecto: 10 o RANDOMUSER_QUANTITY).")
    parser.add_argument("--output", type=Path, help="Ruta del JSON; por defecto genera uno nuevo en data/raw/.")
    args = parser.parse_args()

    try:
        quantity = args.quantity if args.quantity is not None else int(os.getenv("RANDOMUSER_QUANTITY", "10"))
        payload = extract_users(quantity)

        # La fecha UTC con microsegundos distingue las extracciones locales.
        timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
        output = args.output or Path("data/raw") / f"randomusers_{timestamp}.json"
        output.parent.mkdir(parents=True, exist_ok=True)
        with output.open("w", encoding="utf-8") as file:
            json.dump(payload, file, ensure_ascii=False, indent=2)

        users = payload["results"]
        print(f"Usuarios recibidos: {len(users)}")
        print(f"Campos del primer usuario ({len(users[0])}): {', '.join(users[0])}")
        print(f"Metadatos de respuesta: {json.dumps(payload.get('info', {}), ensure_ascii=False)}")
        print(f"JSON completo: {output.resolve()}")
        return 0
    except (requests.RequestException, ValueError, OSError) as error:
        print(f"Error al extraer o guardar los usuarios: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
