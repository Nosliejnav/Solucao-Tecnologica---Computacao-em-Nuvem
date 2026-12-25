"""Consumidor idempotente do tópico Pub/Sub (telemetria-topic-7453).

Garantias implementadas:
1. Idempotência por event_id: mensagens repetidas não duplicam métricas nem registros.
2. Isolamento de falhas (DLQ): payloads inválidos são encaminhados para dlq-7453.
3. ACK tardio: confirmar_ack() só é chamado APÓS a gravação ou isolamento na DLQ.
"""

from __future__ import annotations

import argparse
import json
import time

from pipeline_store import (
    ALUNO_ID,
    DLQ_QUEUE,
    TOPIC_NAME,
    confirmar_ack,
    init_db,
    listar_mensagens_pendentes,
    obter_resumo,
    processar_evento,
)


def consumir_pendentes(data_dir: str | None = None) -> int:
    init_db(data_dir)
    pendentes = listar_mensagens_pendentes(data_dir=data_dir)
    if not pendentes:
        return 0

    for msg in pendentes:
        msg_id = msg["message_id"]
        payload = msg.get("payload")
        event_id = payload.get("event_id") if isinstance(payload, dict) else None

        # Passo 1: Processa (valida, persiste Bronze + Silver/Gold ou isola na DLQ)
        resultado = processar_evento(payload, origem=f"pubsub:{TOPIC_NAME}", data_dir=data_dir)
        status = resultado["resultado"]

        if status == "valido":
            print(
                f"[CONSUMIDOR-7453] msg_id={msg_id} event_id={event_id} "
                f"-> VALIDO | persistido (Bronze+Silver) temp={resultado['temperatura_c']}°C"
            )
        elif status == "duplicado_ignorado":
            print(
                f"[CONSUMIDOR-7453] msg_id={msg_id} event_id={event_id} "
                f"-> DUPLICADO IGNORADO (idempotencia por event_id) | sem reescrita"
            )
        else:
            motivo = "; ".join(resultado["erros"])
            print(
                f"[CONSUMIDOR-7453] msg_id={msg_id} event_id={event_id} "
                f"-> INVALIDO ({motivo}) | isolado na DLQ '{DLQ_QUEUE}'"
            )

        # Passo 2: ACK enviado SOMENTE DEPOIS da persistência ou isolamento na DLQ
        ack = confirmar_ack(msg_id, status, data_dir=data_dir)
        print(
            f"[CONSUMIDOR-7453] ACK enviado | msg_id={msg_id} "
            f"status={status} acked_at={ack['acked_at']}"
        )

    return len(pendentes)


def main() -> None:
    parser = argparse.ArgumentParser(description="Consumidor idempotente Pub/Sub (7453)")
    parser.add_argument(
        "--watch",
        action="store_true",
        help="Mantém o consumidor ativo aguardando novas mensagens.",
    )
    parser.add_argument(
        "--interval",
        type=float,
        default=1.0,
        help="Intervalo de polling em segundos no modo --watch.",
    )
    args = parser.parse_args()

    print(f"[CONSUMIDOR-7453] Iniciado | aluno={ALUNO_ID} topico={TOPIC_NAME} dlq={DLQ_QUEUE}")
    if args.watch:
        while True:
            consumir_pendentes()
            time.sleep(args.interval)
    else:
        total = consumir_pendentes()
        resumo = obter_resumo()
        print(f"[CONSUMIDOR-7453] Total de mensagens processadas: {total}")
        print("[CONSUMIDOR-7453] Resumo consolidado (Gold):")
        print(json.dumps(resumo["resumo"], ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
