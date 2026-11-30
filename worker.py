"""Worker: retira uma linha por vez da fila, conta e publica o resultado."""
import json

import pika

from config import EXCHANGE, connection, declare_exchange, queue_name, routing_key
from counter import count_keywords


class InvalidMessageError(ValueError):
    """Mensagem descartada porque nao segue um formato valido do projeto."""


def _decode_message(body: bytes) -> dict:
    try:
        message = json.loads(body.decode("utf-8"))
        if not isinstance(message, dict):
            raise TypeError("o corpo JSON deve ser um objeto")
        kind = message.get("kind")
        if kind == "stop":
            return message
        if kind != "line":
            raise ValueError("kind desconhecido")
        if not isinstance(message["line_number"], int) or not isinstance(message["text"], str):
            raise TypeError("line_number e text possuem tipos invalidos")
        return message
    except (UnicodeDecodeError, json.JSONDecodeError, KeyError, TypeError, ValueError) as exc:
        raise InvalidMessageError(f"Mensagem de trabalho invalida: {exc}") from exc


def run_worker(job_id: str, keywords: list[str], worker_number: int) -> None:
    conn = connection()
    try:
        channel = conn.channel()
        declare_exchange(channel)
        channel.confirm_delivery()
        channel.basic_qos(prefetch_count=1)

        def on_message(ch, method, _properties, body):
            try:
                message = _decode_message(body)
            except InvalidMessageError:
                # Mensagens permanentemente invalidas nao entram em ciclo de reentrega.
                ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
                raise

            try:
                if message["kind"] == "stop":
                    ch.basic_ack(delivery_tag=method.delivery_tag)
                    ch.stop_consuming()
                    return

                counts = count_keywords(message["text"], keywords)
                result = {
                    "kind": "count",
                    "line_number": message["line_number"],
                    "worker": worker_number,
                    "counts": counts,
                }
                ch.basic_publish(
                    exchange=EXCHANGE,
                    routing_key=routing_key(job_id, "contagem"),
                    body=json.dumps(result, ensure_ascii=False).encode("utf-8"),
                    properties=pika.BasicProperties(content_type="application/json"),
                )
                # So confirma o trabalho DEPOIS de publicar seu resultado.
                ch.basic_ack(delivery_tag=method.delivery_tag)
            except Exception:
                # Falhas transitorias preservam a linha para uma nova tentativa.
                ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
                raise

        print(f"[Worker {worker_number}] Aguardando linhas...", flush=True)
        channel.basic_consume(
            queue=queue_name(job_id),
            on_message_callback=on_message,
            auto_ack=False,
        )
        channel.start_consuming()
        print(f"[Worker {worker_number}] Encerrado.", flush=True)
    finally:
        if conn.is_open:
            conn.close()
