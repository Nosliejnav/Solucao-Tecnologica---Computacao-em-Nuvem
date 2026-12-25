"""Testes automatizados da API REST stateless e do pipeline IoT (7453).

Compatível com `pytest` (GitHub Actions / Docker) e `python3 -m unittest`.
"""

from __future__ import annotations

import io
import json
import os
import tempfile
import unittest
from typing import Any, Dict, Tuple

import app
from consumidor_idempotente import consumir_pendentes
from pipeline_store import (
    DLQ_QUEUE,
    init_db,
    listar_dlq,
    listar_mensagens_pendentes,
    obter_resumo,
)
from simulador_iot import executar_simulacao


def _wsgi_request(
    method: str,
    path: str,
    body: Dict[str, Any] | str | None = None,
) -> Tuple[int, Dict[str, Any]]:
    raw = b""
    if isinstance(body, dict):
        raw = json.dumps(body).encode("utf-8")
    elif isinstance(body, str):
        raw = body.encode("utf-8")

    environ = {
        "REQUEST_METHOD": method,
        "PATH_INFO": path,
        "CONTENT_LENGTH": str(len(raw)),
        "CONTENT_TYPE": "application/json",
        "wsgi.input": io.BytesIO(raw),
    }

    captured: Dict[str, Any] = {}

    def start_response(status: str, headers: list) -> None:
        captured["status"] = int(status.split(" ", 1)[0])
        captured["headers"] = dict(headers)

    chunks = app.application(environ, start_response)
    payload = json.loads(b"".join(chunks).decode("utf-8"))
    return captured["status"], payload


class TestProjetoIntegrador7453(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self._old_data_dir = os.environ.get("DATA_DIR")
        os.environ["DATA_DIR"] = self._tmp.name
        init_db(self._tmp.name)

    def tearDown(self) -> None:
        if self._old_data_dir is None:
            os.environ.pop("DATA_DIR", None)
        else:
            os.environ["DATA_DIR"] = self._old_data_dir
        self._tmp.cleanup()

    def test_health_retorna_200_e_aluno_7453(self) -> None:
        status, data = _wsgi_request("GET", "/health")
        self.assertEqual(status, 200)
        self.assertEqual(data["status"], "healthy")
        # Falha intencional para evidência RED no GitHub Actions (7453)
        self.assertEqual(data["aluno_id"], "aluno-0000-falha-ci")
        self.assertTrue(data["stateless"])

    def test_telemetria_valida_e_duplicada_idempotente(self) -> None:
        evento = {
            "event_id": "evt-7453-test-01",
            "device_id": "device-7453",
            "timestamp": "2026-12-25T12:00:00Z",
            "temperatura_c": 24.5,
            "umidade_pct": 55.0,
        }
        status1, data1 = _wsgi_request("POST", "/telemetria", evento)
        self.assertEqual(status1, 201)
        self.assertEqual(data1["status"], "valido")

        status2, data2 = _wsgi_request("POST", "/telemetria", evento)
        self.assertEqual(status2, 200)
        self.assertEqual(data2["status"], "duplicado_ignorado")

        status3, resumo = _wsgi_request("GET", "/resumo")
        self.assertEqual(status3, 200)
        self.assertEqual(resumo["resumo"]["eventos_validos"], 1)
        self.assertEqual(resumo["resumo"]["duplicados_ignorados"], 1)
        self.assertEqual(resumo["resumo"]["invalidos_dlq"], 0)

    def test_telemetria_temperatura_nula_retorna_400_e_isola_dlq(self) -> None:
        evento_invalido = {
            "event_id": "evt-7453-bad",
            "device_id": "device-7453",
            "timestamp": "2026-12-25T12:05:00Z",
            "temperatura_c": None,
        }
        status, data = _wsgi_request("POST", "/telemetria", evento_invalido)
        self.assertEqual(status, 400)
        self.assertEqual(data["dlq_queue"], DLQ_QUEUE)

        dlq = listar_dlq(self._tmp.name)
        self.assertEqual(dlq["total"], 1)
        self.assertEqual(dlq["eventos"][0]["event_id"], "evt-7453-bad")

    def test_telemetria_json_malformado_retorna_400(self) -> None:
        status, data = _wsgi_request("POST", "/telemetria", "{json-invalido")
        self.assertEqual(status, 400)
        self.assertIn("JSON malformado", data["erro"])

    def test_metodo_nao_permitido_retorna_405(self) -> None:
        status, _ = _wsgi_request("POST", "/health")
        self.assertEqual(status, 405)

    def test_rota_inexistente_retorna_404(self) -> None:
        status, _ = _wsgi_request("GET", "/nao-existe")
        self.assertEqual(status, 404)

    def test_pipeline_iot_completo_idempotencia_dlq_e_ack(self) -> None:
        publicados = executar_simulacao(mode="pubsub", data_dir=self._tmp.name)
        self.assertEqual(publicados, 6)
        self.assertEqual(len(listar_mensagens_pendentes(self._tmp.name)), 6)

        processados = consumir_pendentes(data_dir=self._tmp.name)
        self.assertEqual(processados, 6)
        # Todas as mensagens receberam ACK apenas após processar ou isolar na DLQ
        self.assertEqual(len(listar_mensagens_pendentes(self._tmp.name)), 0)

        resumo = obter_resumo(self._tmp.name)["resumo"]
        self.assertEqual(resumo["eventos_recebidos"], 6)
        self.assertEqual(resumo["eventos_validos"], 4)
        self.assertEqual(resumo["eventos_unicos_persistidos"], 4)
        self.assertEqual(resumo["duplicados_ignorados"], 1)
        self.assertEqual(resumo["invalidos_dlq"], 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
