"""Camada de validação, persistência local (Bronze/Silver/Gold) e fila Pub/Sub simulada.

Em produção no Google Cloud:
- Tópico Pub/Sub (data/pubsub_topic_7453.jsonl) -> Cloud Pub/Sub
- Camada Bronze (data/bronze_eventos.jsonl)     -> Cloud Storage (bucket bruto)
- Camada Silver/Gold (data/telemetria_7453.db)  -> Firestore / Cloud SQL / BigQuery
- Dead Letter Queue (data/dlq-7453.jsonl)       -> Tópico DLQ (dlq-7453)

No ambiente local e em CI/Docker Compose, os mesmos contratos são executados
de forma determinística e sem exigir credenciais externas.
"""

from __future__ import annotations

import hashlib
import json
import math
import os
import sqlite3
import threading
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

ALUNO_ID = os.getenv("ALUNO_ID", "aluno-7453")
DEVICE_ID_DEFAULT = os.getenv("DEVICE_ID", "device-7453")
DLQ_QUEUE = os.getenv("DLQ_QUEUE", "dlq-7453")
TOPIC_NAME = os.getenv("TOPIC_NAME", "telemetria-topic-7453")
APP_VERSION = os.getenv("APP_VERSION", "7453-v1.0")

_FILE_LOCK = threading.Lock()


def agora_iso() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def get_data_dir(data_dir: Optional[str] = None) -> Path:
    base = Path(data_dir or os.getenv("DATA_DIR", "./data"))
    base.mkdir(parents=True, exist_ok=True)
    return base


def _get_paths(data_dir: Optional[str] = None) -> Dict[str, Path]:
    base = get_data_dir(data_dir)
    return {
        "base": base,
        "db": base / "telemetria_7453.db",
        "bronze": base / "bronze_eventos.jsonl",
        "dlq": base / f"{DLQ_QUEUE}.jsonl",
        "topic": base / f"{TOPIC_NAME}.jsonl",
        "acks": base / "pubsub_acks_7453.jsonl",
    }


def _append_jsonl(path: Path, record: Dict[str, Any]) -> None:
    line = json.dumps(record, ensure_ascii=False) + "\n"
    with _FILE_LOCK:
        with path.open("a", encoding="utf-8") as fh:
            fh.write(line)
            fh.flush()


def _read_jsonl(path: Path) -> List[Dict[str, Any]]:
    if not path.exists():
        return []
    records: List[Dict[str, Any]] = []
    with _FILE_LOCK:
        with path.open("r", encoding="utf-8") as fh:
            for line in fh:
                raw = line.strip()
                if not raw:
                    continue
                try:
                    records.append(json.loads(raw))
                except json.JSONDecodeError:
                    continue
    return records


def _anonimizar_device(device_id: str) -> str:
    """Gera pseudônimo determinístico (LGPD) sem armazenar dado pessoal real."""
    digest = hashlib.sha256(device_id.encode("utf-8")).hexdigest()[:8]
    return f"dev-{digest}"


def init_db(data_dir: Optional[str] = None) -> Path:
    paths = _get_paths(data_dir)
    conn = sqlite3.connect(paths["db"], timeout=10.0)
    try:
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA busy_timeout=10000;")
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS processed_events (
                event_id TEXT PRIMARY KEY,
                device_id TEXT NOT NULL,
                device_hash TEXT NOT NULL,
                temperatura_c REAL NOT NULL,
                umidade_pct REAL,
                event_timestamp TEXT NOT NULL,
                processed_at TEXT NOT NULL,
                origem TEXT NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS dlq_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                event_id TEXT,
                dlq_queue TEXT NOT NULL,
                motivo TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                origem TEXT NOT NULL,
                isolated_at TEXT NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS pipeline_counters (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                eventos_recebidos INTEGER NOT NULL DEFAULT 0,
                eventos_validos INTEGER NOT NULL DEFAULT 0,
                duplicados_ignorados INTEGER NOT NULL DEFAULT 0,
                invalidos_dlq INTEGER NOT NULL DEFAULT 0,
                ultimo_evento_em TEXT,
                ultima_temperatura_c REAL
            )
            """
        )
        conn.execute(
            "INSERT OR IGNORE INTO pipeline_counters (id) VALUES (1)"
        )
        conn.commit()
    finally:
        conn.close()
    return paths["db"]


def _eh_numero_valido(value: Any) -> bool:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return False
    return math.isfinite(float(value))


def validar_evento(payload: Any) -> Tuple[bool, List[str]]:
    """Valida o contrato JSON de telemetria IoT."""
    erros: List[str] = []
    if not isinstance(payload, dict):
        return False, ["O payload deve ser um objeto JSON válido."]

    for campo in ("event_id", "device_id", "timestamp", "temperatura_c"):
        if campo not in payload:
            erros.append(f"Campo obrigatório ausente: '{campo}'.")

    event_id = payload.get("event_id")
    if "event_id" in payload and (not isinstance(event_id, str) or not event_id.strip()):
        erros.append("Campo 'event_id' deve ser uma string não vazia.")

    device_id = payload.get("device_id")
    if "device_id" in payload and (not isinstance(device_id, str) or not device_id.strip()):
        erros.append("Campo 'device_id' deve ser uma string não vazia.")

    ts = payload.get("timestamp")
    if "timestamp" in payload:
        if not isinstance(ts, str) or not ts.strip():
            erros.append("Campo 'timestamp' deve ser uma string ISO-8601 não vazia.")

    if "temperatura_c" in payload:
        temp = payload.get("temperatura_c")
        if temp is None:
            erros.append("Campo 'temperatura_c' não pode ser nulo (null).")
        elif not _eh_numero_valido(temp):
            erros.append("Campo 'temperatura_c' deve ser numérico e finito.")
        elif not (-50.0 <= float(temp) <= 100.0):
            erros.append("Campo 'temperatura_c' fora da faixa permitida (-50 a 100 °C).")

    if "umidade_pct" in payload and payload.get("umidade_pct") is not None:
        umid = payload.get("umidade_pct")
        if not _eh_numero_valido(umid):
            erros.append("Campo 'umidade_pct' deve ser numérico e finito.")
        elif not (0.0 <= float(umid) <= 100.0):
            erros.append("Campo 'umidade_pct' fora da faixa permitida (0 a 100%).")

    return len(erros) == 0, erros


def processar_evento(
    payload: Any,
    origem: str = "api",
    data_dir: Optional[str] = None,
) -> Dict[str, Any]:
    """Executa o fluxo Bronze -> Validação -> Silver/Gold (idempotente) ou DLQ."""
    paths = _get_paths(data_dir)
    init_db(data_dir)
    recebido_em = agora_iso()

    # 1. Camada Bronze (imutável, append-only)
    _append_jsonl(
        paths["bronze"],
        {
            "recebido_em": recebido_em,
            "origem": origem,
            "aluno_id": ALUNO_ID,
            "payload": payload,
        },
    )

    # 2. Validação de esquema e regras de negócio
    valido, erros = validar_evento(payload)
    conn = sqlite3.connect(paths["db"], timeout=10.0)
    try:
        conn.execute("PRAGMA busy_timeout=10000;")
        conn.execute("BEGIN IMMEDIATE;")
        conn.execute(
            "UPDATE pipeline_counters SET eventos_recebidos = eventos_recebidos + 1 WHERE id = 1"
        )

        if not valido:
            event_id = payload.get("event_id") if isinstance(payload, dict) else None
            motivo = "; ".join(erros)
            conn.execute(
                """
                INSERT INTO dlq_events (event_id, dlq_queue, motivo, payload_json, origem, isolated_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    str(event_id) if event_id is not None else None,
                    DLQ_QUEUE,
                    motivo,
                    json.dumps(payload, ensure_ascii=False),
                    origem,
                    recebido_em,
                ),
            )
            conn.execute(
                "UPDATE pipeline_counters SET invalidos_dlq = invalidos_dlq + 1 WHERE id = 1"
            )
            conn.commit()
            _append_jsonl(
                paths["dlq"],
                {
                    "dlq_queue": DLQ_QUEUE,
                    "event_id": event_id,
                    "motivo": motivo,
                    "origem": origem,
                    "isolated_at": recebido_em,
                    "payload": payload,
                },
            )
            return {
                "resultado": "invalido_dlq",
                "status_http": 400,
                "event_id": event_id,
                "dlq_queue": DLQ_QUEUE,
                "erros": erros,
                "processado_em": recebido_em,
            }

        # 3. Idempotência atômica garantida por PRIMARY KEY (event_id)
        event_id = payload["event_id"].strip()
        device_id = payload["device_id"].strip()
        temp_c = float(payload["temperatura_c"])
        umidade = float(payload["umidade_pct"]) if payload.get("umidade_pct") is not None else None
        event_ts = payload["timestamp"].strip()

        cursor = conn.execute(
            """
            INSERT OR IGNORE INTO processed_events
                (event_id, device_id, device_hash, temperatura_c, umidade_pct, event_timestamp, processed_at, origem)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                event_id,
                device_id,
                _anonimizar_device(device_id),
                temp_c,
                umidade,
                event_ts,
                recebido_em,
                origem,
            ),
        )

        if cursor.rowcount == 0:
            conn.execute(
                "UPDATE pipeline_counters SET duplicados_ignorados = duplicados_ignorados + 1 WHERE id = 1"
            )
            conn.commit()
            return {
                "resultado": "duplicado_ignorado",
                "status_http": 200,
                "event_id": event_id,
                "device_id": device_id,
                "mensagem": "Evento duplicado ignorado por idempotência (event_id já processado).",
                "processado_em": recebido_em,
            }

        conn.execute(
            """
            UPDATE pipeline_counters
            SET eventos_validos = eventos_validos + 1,
                ultimo_evento_em = ?,
                ultima_temperatura_c = ?
            WHERE id = 1
            """,
            (event_ts, temp_c),
        )
        conn.commit()
        return {
            "resultado": "valido",
            "status_http": 201,
            "event_id": event_id,
            "device_id": device_id,
            "temperatura_c": temp_c,
            "umidade_pct": umidade,
            "processado_em": recebido_em,
        }
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def publicar_no_topico(payload: Dict[str, Any], data_dir: Optional[str] = None) -> Dict[str, Any]:
    """Publica uma mensagem no tópico Pub/Sub local simulado."""
    paths = _get_paths(data_dir)
    envelope = {
        "message_id": f"msg-{uuid.uuid4().hex[:10]}",
        "topic": TOPIC_NAME,
        "published_at": agora_iso(),
        "payload": payload,
    }
    _append_jsonl(paths["topic"], envelope)
    return envelope


def listar_mensagens_pendentes(data_dir: Optional[str] = None) -> List[Dict[str, Any]]:
    """Retorna mensagens publicadas que ainda não receberam ACK."""
    paths = _get_paths(data_dir)
    mensagens = _read_jsonl(paths["topic"])
    acked = {rec["message_id"] for rec in _read_jsonl(paths["acks"]) if "message_id" in rec}
    return [m for m in mensagens if m.get("message_id") not in acked]


def confirmar_ack(message_id: str, status: str, data_dir: Optional[str] = None) -> Dict[str, Any]:
    """Registra ACK somente APÓS processamento bem-sucedido ou isolamento na DLQ."""
    paths = _get_paths(data_dir)
    ack_record = {
        "message_id": message_id,
        "topic": TOPIC_NAME,
        "status_processamento": status,
        "acked_at": agora_iso(),
    }
    _append_jsonl(paths["acks"], ack_record)
    return ack_record


def obter_resumo(data_dir: Optional[str] = None) -> Dict[str, Any]:
    """Retorna a visão Gold consolidada para exposição na API REST."""
    paths = _get_paths(data_dir)
    init_db(data_dir)
    conn = sqlite3.connect(paths["db"], timeout=10.0)
    conn.row_factory = sqlite3.Row
    try:
        counters = conn.execute("SELECT * FROM pipeline_counters WHERE id = 1").fetchone()
        aggs = conn.execute(
            """
            SELECT
                COUNT(*) AS total_unicos,
                AVG(temperatura_c) AS temp_media,
                AVG(umidade_pct) AS umid_media,
                MIN(temperatura_c) AS temp_min,
                MAX(temperatura_c) AS temp_max
            FROM processed_events
            """
        ).fetchone()
        recentes = conn.execute(
            """
            SELECT event_id, device_id, device_hash, temperatura_c, umidade_pct, event_timestamp, processed_at, origem
            FROM processed_events
            ORDER BY processed_at DESC
            LIMIT 10
            """
        ).fetchall()
        dlq_rows = conn.execute(
            """
            SELECT event_id, dlq_queue, motivo, origem, isolated_at
            FROM dlq_events
            ORDER BY id DESC
            LIMIT 10
            """
        ).fetchall()
    finally:
        conn.close()

    temp_media = round(aggs["temp_media"], 2) if aggs["temp_media"] is not None else None
    umid_media = round(aggs["umid_media"], 2) if aggs["umid_media"] is not None else None

    return {
        "aluno_id": ALUNO_ID,
        "device_id": DEVICE_ID_DEFAULT,
        "dlq_queue": DLQ_QUEUE,
        "versao": APP_VERSION,
        "gerado_em": agora_iso(),
        "resumo": {
            "eventos_recebidos": counters["eventos_recebidos"],
            "eventos_validos": counters["eventos_validos"],
            "eventos_unicos_persistidos": aggs["total_unicos"],
            "duplicados_ignorados": counters["duplicados_ignorados"],
            "invalidos_dlq": counters["invalidos_dlq"],
            "temperatura_media_c": temp_media,
            "temperatura_min_c": aggs["temp_min"],
            "temperatura_max_c": aggs["temp_max"],
            "umidade_media_pct": umid_media,
            "ultima_temperatura_c": counters["ultima_temperatura_c"],
            "ultimo_evento_em": counters["ultimo_evento_em"],
        },
        "eventos_recentes": [dict(r) for r in recentes],
        "dlq_recentes": [dict(r) for r in dlq_rows],
    }


def listar_dlq(data_dir: Optional[str] = None) -> Dict[str, Any]:
    paths = _get_paths(data_dir)
    init_db(data_dir)
    conn = sqlite3.connect(paths["db"], timeout=10.0)
    conn.row_factory = sqlite3.Row
    try:
        rows = conn.execute(
            """
            SELECT id, event_id, dlq_queue, motivo, payload_json, origem, isolated_at
            FROM dlq_events
            ORDER BY id DESC
            """
        ).fetchall()
    finally:
        conn.close()

    itens = []
    for r in rows:
        try:
            payload = json.loads(r["payload_json"])
        except json.JSONDecodeError:
            payload = r["payload_json"]
        itens.append(
            {
                "id": r["id"],
                "event_id": r["event_id"],
                "dlq_queue": r["dlq_queue"],
                "motivo": r["motivo"],
                "origem": r["origem"],
                "isolated_at": r["isolated_at"],
                "payload": payload,
            }
        )
    return {
        "aluno_id": ALUNO_ID,
        "dlq_queue": DLQ_QUEUE,
        "total": len(itens),
        "eventos": itens,
    }
