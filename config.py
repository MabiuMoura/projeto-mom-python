"""Configuracoes e nomes AMQP compartilhados por todos os componentes."""
import os

import pika

EXCHANGE = "mom.resultados"
WORKERS = 3


def _positive_float(name: str, default: float) -> float:
    value = float(os.getenv(name, str(default)))
    if value <= 0:
        raise ValueError(f"{name} deve ser maior que zero.")
    return value


JOB_TIMEOUT_SECONDS = _positive_float("MOM_JOB_TIMEOUT", 300)
DASHBOARD_READY_TIMEOUT_SECONDS = _positive_float("MOM_DASHBOARD_READY_TIMEOUT", 15)
PROCESS_TERMINATE_TIMEOUT_SECONDS = _positive_float("MOM_PROCESS_TERMINATE_TIMEOUT", 3)
AMQP_SOCKET_TIMEOUT_SECONDS = _positive_float("MOM_AMQP_SOCKET_TIMEOUT", 10)
AMQP_BLOCKED_TIMEOUT_SECONDS = _positive_float("MOM_AMQP_BLOCKED_TIMEOUT", 30)


def queue_name(job_id: str) -> str:
    return f"mom.linhas.{job_id}"


def routing_key(job_id: str, kind: str) -> str:
    return f"job.{job_id}.{kind}"


def connection():
    """Cria conexao independente para cada thread ou processo."""
    return pika.BlockingConnection(
        pika.ConnectionParameters(
            host=os.getenv("RABBITMQ_HOST", "localhost"),
            port=int(os.getenv("RABBITMQ_PORT", "5672")),
            credentials=pika.PlainCredentials(
                os.getenv("RABBITMQ_USER", "guest"),
                os.getenv("RABBITMQ_PASSWORD", "guest"),
            ),
            heartbeat=60,
            socket_timeout=AMQP_SOCKET_TIMEOUT_SECONDS,
            stack_timeout=AMQP_SOCKET_TIMEOUT_SECONDS + 5,
            blocked_connection_timeout=AMQP_BLOCKED_TIMEOUT_SECONDS,
            connection_attempts=2,
            retry_delay=1,
        )
    )


def declare_exchange(channel):
    channel.exchange_declare(exchange=EXCHANGE, exchange_type="topic", durable=True)


def declare_task_queue(channel, job_id: str):
    channel.queue_declare(queue=queue_name(job_id), durable=True)
