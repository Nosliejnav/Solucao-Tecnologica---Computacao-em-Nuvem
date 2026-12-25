"""Simulador IoT (device-7453) que gera eventos sintéticos sem dados pessoais.

Por padrão, publica em um tópico Pub/Sub local simulado com:
- 4 eventos válidos com event_id único
- 1 evento duplicado intencional (mesmo event_id do evento 2)
- 1 evento inválido intencional (temperatura_c: null -> destino dlq-7453)
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from typing import Dict, List

from pipeline_store import ALUNO_ID, DEVICE_ID_DEFAULT, TOPIC_NAME, publicar_no_topico


def gerar_lote_eventos(device_id: str = DEVICE_ID_DEFAULT, prefixo: str = "evt-7453") -> List[Dict]:
    base_ts = datetime.now(timezone.utc).replace(microsecond=0)

    eventos_validos = [
        {
            "event_id": f"{prefixo}-001",
            "device_id": device_id,
            "timestamp": (base_ts - timedelta(seconds=40)).isoformat().replace("+00:00", "Z"),
            "temperatura_c": 23.4,
            "umidade_pct": 58.2,
            "cenario": "valido",
        },
        {
            "event_id": f"{prefixo}-002",
            "device_id": device_id,
            "timestamp": (base_ts - timedelta(seconds=30)).isoformat().replace("+00:00", "Z"),
            "temperatura_c": 24.8,
            "umidade_pct": 55.0,
            "cenario": "valido",
        },
        {
            "event_id": f"{prefixo}-003",
            "device_id": device_id,
            "timestamp": (base_ts - timedelta(seconds=20)).isoformat().replace("+00:00", "Z"),
            "temperatura_c": 26.1,
            "umidade_pct": 52.4,
            "cenario": "valido",
        },
        {
            "event_id": f"{prefixo}-004",
            "device_id": device_id,
            "timestamp": (base_ts - timedelta(seconds=10)).isoformat().replace("+00:00", "Z"),
            "temperatura_c": 25.0,
            "umidade_pct": 54.1,
            "cenario": "valido",
        },
    ]

    evento_duplicado = dict(eventos_validos[1])
    evento_duplicado["cenario"] = "duplicado_intencional"

    evento_invalido = {
        "event_id": f"{prefixo}-bad-999",
        "device_id": device_id,
        "timestamp": base_ts.isoformat().replace("+00:00", "Z"),
        "temperatura_c": None,
        "umidade_pct": 60.0,
        "cenario": "invalido_intencional",
    }

    return [
        eventos_validos[0],
        eventos_validos[1],
        evento_duplicado,  # reenvio proposital do mesmo event_id
        eventos_validos[2],
        evento_invalido,   # payload corrompido (poison pill) -> DLQ
        eventos_validos[3],
    ]


def _enviar_http(api_url: str, payload: Dict) -> int:
    url = api_url.rstrip("/") + "/telemetria"
    data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=data,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status
    except urllib.error.HTTPError as exc:
        return exc.code


def executar_simulacao(mode: str = "pubsub", api_url: str = "", data_dir: str | None = None) -> int:
    eventos = gerar_lote_eventos()
    print(f"[SIMULADOR-7453] aluno={ALUNO_ID} device={DEVICE_ID_DEFAULT} modo={mode} total_eventos={len(eventos)}")
    for idx, evt in enumerate(eventos, start=1):
        cenario = evt.pop("cenario", "valido")
        if mode == "pubsub":
            envelope = publicar_no_topico(evt, data_dir=data_dir)
            print(
                f"[SIMULADOR-7453] ({idx}/{len(eventos)}) PUBLICADO no tópico '{TOPIC_NAME}' "
                f"| msg_id={envelope['message_id']} event_id={evt['event_id']} "
                f"temp={evt['temperatura_c']} cenario={cenario}"
            )
        else:
            code = _enviar_http(api_url, evt)
            print(
                f"[SIMULADOR-7453] ({idx}/{len(eventos)}) POST {api_url}/telemetria "
                f"| http={code} event_id={evt['event_id']} temp={evt['temperatura_c']} cenario={cenario}"
            )
    print("[SIMULADOR-7453] Lote concluído.")
    return len(eventos)


def main() -> None:
    parser = argparse.ArgumentParser(description="Simulador IoT (device-7453)")
    parser.add_argument(
        "--mode",
        choices=("pubsub", "http"),
        default=os.getenv("SIMULADOR_MODE", "pubsub"),
        help="Publicar no tópico Pub/Sub local ou enviar via HTTP POST.",
    )
    parser.add_argument(
        "--api-url",
        default=os.getenv("API_URL", "http://localhost:8080"),
        help="URL base da API (usada apenas no modo http).",
    )
    args = parser.parse_args()
    executar_simulacao(mode=args.mode, api_url=args.api_url)


if __name__ == "__main__":
    main()
