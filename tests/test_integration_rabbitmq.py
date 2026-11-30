import json
import multiprocessing
import os
from pathlib import Path
import socket
import threading
import time
import uuid

import pytest

pika = pytest.importorskip("pika", reason="dependencia pika nao instalada")

from config import EXCHANGE, connection, declare_exchange, queue_name, routing_key
from main import JobCancelled, execute_job


pytestmark = pytest.mark.integration


@pytest.fixture(scope="module", autouse=True)
def rabbitmq_available():
    host = os.getenv("RABBITMQ_HOST", "localhost")
    port = int(os.getenv("RABBITMQ_PORT", "5672"))
    try:
        with socket.create_connection((host, port), timeout=1):
            pass
    except OSError as exc:
        pytest.skip(f"RabbitMQ indisponivel em {host}:{port}: {exc}")


class ResultSubscriber:
    def __init__(self, job_id):
        self.job_id = job_id
        self.ready = threading.Event()
        self.stop_event = threading.Event()
        self.messages = []
        self.error = None
        self.thread = threading.Thread(target=self._run, daemon=True)

    def start(self):
        self.thread.start()
        assert self.ready.wait(10), "subscriber de teste nao ficou pronto"
        if self.error:
            raise RuntimeError(self.error)

    def _run(self):
        conn = None
        try:
            conn = connection()
            channel = conn.channel()
            declare_exchange(channel)
            reply = channel.queue_declare(queue="", exclusive=True)
            result_queue = reply.method.queue
            channel.queue_bind(
                queue=result_queue,
                exchange=EXCHANGE,
                routing_key=routing_key(self.job_id, "#"),
            )
            self.ready.set()
            for method, _properties, body in channel.consume(
                result_queue, auto_ack=False, inactivity_timeout=0.1
            ):
                if self.stop_event.is_set():
                    break
                if method is None:
                    continue
                message = json.loads(body.decode("utf-8"))
                self.messages.append(message)
                channel.basic_ack(method.delivery_tag)
                if message.get("kind") == "finish":
                    break
            channel.cancel()
        except Exception as exc:  # pragma: no cover - diagnostico do ambiente real
            self.error = str(exc)
            self.ready.set()
        finally:
            if conn is not None and conn.is_open:
                conn.close()

    def stop(self):
        self.stop_event.set()
        self.thread.join(timeout=5)
        assert not self.thread.is_alive(), "subscriber de teste nao encerrou"


def _write_sample(path: Path, repeats=1):
    lines = [
        "Python e Java",
        "python python",
        "computacao",
        "Java",
        "Nada",
        "PYTHON",
        "java computacao",
        "Python",
    ] * repeats
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return len(lines)


def _assert_queue_deleted(job_id):
    conn = connection()
    try:
        channel = conn.channel()
        with pytest.raises(pika.exceptions.ChannelClosedByBroker) as exc_info:
            channel.queue_declare(queue=queue_name(job_id), passive=True)
        assert exc_info.value.reply_code == 404
    finally:
        if conn.is_open:
            conn.close()


def _assert_workers_stopped(job_id):
    names = {child.name for child in multiprocessing.active_children()}
    assert not any(name.startswith(f"mom-worker-{job_id}-") for name in names)


def test_full_flow_counts_partitions_publishes_and_stops_workers(tmp_path):
    job_id = "it" + uuid.uuid4().hex[:10]
    sample = tmp_path / "entrada.txt"
    expected_lines = _write_sample(sample)
    subscriber = ResultSubscriber(job_id)
    subscriber.start()
    cancel_event = threading.Event()

    result = execute_job(
        str(sample),
        ["python", "java", "computacao"],
        job_id,
        subscriber.ready,
        cancel_event,
        subscriber_error=lambda: subscriber.error,
        timeout=30,
    )
    subscriber.thread.join(timeout=5)
    subscriber.stop()

    counts = [message for message in subscriber.messages if message.get("kind") == "count"]
    finish = [message for message in subscriber.messages if message.get("kind") == "finish"]
    assert result == expected_lines == 8
    assert len(counts) == expected_lines
    assert {message["line_number"] for message in counts} == set(range(1, 9))
    assert {n for n in range(1, 9) if n % 2 == 0} == {2, 4, 6, 8}
    assert {n for n in range(1, 9) if n % 2 == 1} == {1, 3, 5, 7}
    totals = {word: sum(message["counts"][word] for message in counts) for word in (
        "python", "java", "computacao"
    )}
    assert totals == {"python": 5, "java": 3, "computacao": 2}
    assert finish == [{"kind": "finish", "expected_lines": expected_lines}]
    assert {message["worker"] for message in counts} <= {1, 2, 3}
    _assert_workers_stopped(job_id)
    _assert_queue_deleted(job_id)


def test_cancellation_stops_workers_and_cleans_queue(tmp_path):
    job_id = "it" + uuid.uuid4().hex[:10]
    sample = tmp_path / "cancelar.txt"
    _write_sample(sample, repeats=100)
    subscriber = ResultSubscriber(job_id)
    subscriber.start()
    cancel_event = threading.Event()

    def cancel_after_workers_started(message):
        if message.startswith("Leitores"):
            cancel_event.set()

    started = time.monotonic()
    with pytest.raises(JobCancelled):
        execute_job(
            str(sample),
            ["python"],
            job_id,
            subscriber.ready,
            cancel_event,
            status_callback=cancel_after_workers_started,
            subscriber_error=lambda: subscriber.error,
            timeout=30,
        )
    subscriber.stop()
    assert time.monotonic() - started < 15
    _assert_workers_stopped(job_id)
    _assert_queue_deleted(job_id)


def test_invalid_message_fails_job_without_requeue_loop_and_cleans_queue(tmp_path):
    job_id = "it" + uuid.uuid4().hex[:10]
    sample = tmp_path / "invalida.txt"
    _write_sample(sample)
    subscriber = ResultSubscriber(job_id)
    subscriber.start()
    cancel_event = threading.Event()

    def inject_invalid_message(message):
        if not message.startswith("Leitores"):
            return
        conn = connection()
        try:
            channel = conn.channel()
            channel.confirm_delivery()
            channel.basic_publish(
                exchange="",
                routing_key=queue_name(job_id),
                body=b"nao-e-json",
                mandatory=True,
            )
        finally:
            if conn.is_open:
                conn.close()

    with pytest.raises(RuntimeError, match="worker terminou com erro"):
        execute_job(
            str(sample),
            ["python"],
            job_id,
            subscriber.ready,
            cancel_event,
            status_callback=inject_invalid_message,
            subscriber_error=lambda: subscriber.error,
            timeout=30,
        )
    subscriber.stop()
    _assert_workers_stopped(job_id)
    _assert_queue_deleted(job_id)
