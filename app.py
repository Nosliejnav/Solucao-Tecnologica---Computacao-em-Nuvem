"""API REST stateless (WSGI) para telemetria IoT e resumo processado.

Executada com Gunicorn em produção (Docker / Cloud Run):
    gunicorn --bind 0.0.0.0:${PORT:-8080} --workers 2 app:application

Ou localmente com servidor WSGI padrão:
    python3 app.py
"""

from __future__ import annotations

import json
import os
from typing import Any, Callable, Dict, Iterable, List, Tuple
from wsgiref.simple_server import make_server

from pipeline_store import (
    ALUNO_ID,
    APP_VERSION,
    DEVICE_ID_DEFAULT,
    DLQ_QUEUE,
    init_db,
    listar_dlq,
    obter_resumo,
    processar_evento,
)

HTTP_STATUS_TEXT = {
    200: "200 OK",
    201: "201 Created",
    400: "400 Bad Request",
    404: "404 Not Found",
    405: "405 Method Not Allowed",
    500: "500 Internal Server Error",
}

StartResponse = Callable[[str, List[Tuple[str, str]]], Any]


def _json_response(
    start_response: StartResponse,
    status_code: int,
    payload: Dict[str, Any],
) -> Iterable[bytes]:
    body = json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8")
    headers = [
        ("Content-Type", "application/json; charset=utf-8"),
        ("Content-Length", str(len(body))),
        ("X-Service", "api-7453"),
        ("X-App-Version", APP_VERSION),
    ]
    start_response(HTTP_STATUS_TEXT[status_code], headers)
    return [body]


def _read_json_body(environ: Dict[str, Any]) -> Tuple[bool, Any, str]:
    try:
        content_length = int(environ.get("CONTENT_LENGTH") or "0")
    except ValueError:
        return False, None, "Cabeçalho Content-Length inválido."

    if content_length <= 0:
        return False, None, "Corpo da requisição vazio. Envie um JSON válido."

    raw = environ["wsgi.input"].read(content_length)
    try:
        data = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        return False, None, f"JSON malformado: {exc}"

    return True, data, ""


def application(environ: Dict[str, Any], start_response: StartResponse) -> Iterable[bytes]:
    """Entry point WSGI stateless (sem estado de sessão em memória)."""
    method = environ.get("REQUEST_METHOD", "GET").upper()
    path = environ.get("PATH_INFO", "/").rstrip("/") or "/"

    if path == "/":
        if method != "GET":
            return _json_response(
                start_response,
                405,
                {"erro": "Método não permitido.", "permitidos": ["GET"]},
            )
        return _json_response(
            start_response,
            200,
            {
                "servico": "api-7453",
                "aluno_id": ALUNO_ID,
                "device_id": DEVICE_ID_DEFAULT,
                "dlq_queue": DLQ_QUEUE,
                "versao": APP_VERSION,
                "stateless": True,
                "endpoints": [
                    "GET /health",
                    "POST /telemetria",
                    "GET /resumo",
                    "GET /dlq",
                ],
            },
        )

    if path == "/health":
        if method != "GET":
            return _json_response(
                start_response,
                405,
                {"erro": "Método não permitido.", "permitidos": ["GET"]},
            )
        return _json_response(
            start_response,
            200,
            {
                "status": "healthy",
                "aluno_id": ALUNO_ID,
                "service": "api-7453",
                "version": APP_VERSION,
                "stateless": True,
            },
        )

    if path == "/telemetria":
        if method != "POST":
            return _json_response(
                start_response,
                405,
                {"erro": "Método não permitido.", "permitidos": ["POST"]},
            )
        ok, payload, err_msg = _read_json_body(environ)
        if not ok:
            return _json_response(
                start_response,
                400,
                {
                    "status": "rejeitado",
                    "codigo_http": 400,
                    "aluno_id": ALUNO_ID,
                    "erro": err_msg,
                },
            )

        resultado = processar_evento(payload, origem="api-http")
        status_http = resultado["status_http"]
        if resultado["resultado"] == "invalido_dlq":
            return _json_response(
                start_response,
                400,
                {
                    "status": "rejeitado_e_isolado_dlq",
                    "codigo_http": 400,
                    "aluno_id": ALUNO_ID,
                    "dlq_queue": DLQ_QUEUE,
                    "event_id": resultado["event_id"],
                    "erros": resultado["erros"],
                },
            )

        return _json_response(
            start_response,
            status_http,
            {
                "status": resultado["resultado"],
                "codigo_http": status_http,
                "aluno_id": ALUNO_ID,
                "event_id": resultado["event_id"],
                "device_id": resultado["device_id"],
                "processado_em": resultado["processado_em"],
            },
        )

    if path == "/resumo":
        if method != "GET":
            return _json_response(
                start_response,
                405,
                {"erro": "Método não permitido.", "permitidos": ["GET"]},
            )
        return _json_response(start_response, 200, obter_resumo())

    if path == "/dlq":
        if method != "GET":
            return _json_response(
                start_response,
                405,
                {"erro": "Método não permitido.", "permitidos": ["GET"]},
            )
        return _json_response(start_response, 200, listar_dlq())

    return _json_response(
        start_response,
        404,
        {
            "erro": "Rota não encontrada.",
            "rota": path,
            "aluno_id": ALUNO_ID,
        },
    )


def main() -> None:
    init_db()
    port = int(os.getenv("PORT", "8080"))
    host = os.getenv("HOST", "0.0.0.0")
    print(f"[API-7453] Iniciando servidor WSGI stateless em http://{host}:{port} (versão {APP_VERSION})")
    with make_server(host, port, application) as httpd:
        httpd.serve_forever()


if __name__ == "__main__":
    main()
