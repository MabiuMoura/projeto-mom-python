"""Dois produtores independentes: um trata pares; outro impares."""
import json
from pathlib import Path
import time

import pika

from config import connection, queue_name
from reader import iter_partitioned_lines


class PublishCancelled(RuntimeError):
    """Publicacao interrompida cooperativamente pelo coordenador."""


def read_and_publish(
    file_path: str | Path,
    job_id: str,
    parity: int,
    cancel_event=None,
    deadline: float | None = None,
) -> int:
    """Le arquivo em streaming e coloca suas linhas na fila do RabbitMQ.

    As linhas sao numeradas a partir de 1. parity=0: pares; parity=1: impares.
    Cada thread abre sua propria conexao AMQP e seu proprio arquivo.
    """
    if cancel_event is not None and cancel_event.is_set():
        raise PublishCancelled("Publicacao cancelada.")
    if deadline is not None and time.monotonic() >= deadline:
        raise TimeoutError("Tempo global do job excedido durante a publicacao.")
    conn = connection()
    total = 0
    try:
        channel = conn.channel()
        channel.confirm_delivery()
        for line_number, line in iter_partitioned_lines(file_path, parity):
            if cancel_event is not None and cancel_event.is_set():
                raise PublishCancelled("Publicacao cancelada.")
            if deadline is not None and time.monotonic() >= deadline:
                raise TimeoutError("Tempo global do job excedido durante a publicacao.")
            payload = {
                "kind": "line",
                "line_number": line_number,
                "text": line,
            }
            channel.basic_publish(
                exchange="",
                routing_key=queue_name(job_id),
                body=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
                properties=pika.BasicProperties(
                    delivery_mode=pika.DeliveryMode.Persistent,
                    content_type="application/json",
                ),
                mandatory=True,
            )
            total += 1
    finally:
        if conn.is_open:
            conn.close()
    return total
