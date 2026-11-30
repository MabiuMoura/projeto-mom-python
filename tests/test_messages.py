import threading

import pytest

from dashboard import _validate_result_message
from producer import PublishCancelled, read_and_publish
from worker import InvalidMessageError, _decode_message


def test_worker_rejects_invalid_message_format():
    with pytest.raises(InvalidMessageError):
        _decode_message(b"nao-e-json")


def test_worker_accepts_existing_valid_formats():
    assert _decode_message(b'{"kind":"stop"}') == {"kind": "stop"}
    assert _decode_message(
        b'{"kind":"line","line_number":1,"text":"Python"}'
    ) == {"kind": "line", "line_number": 1, "text": "Python"}


def test_dashboard_validates_existing_result_formats():
    count = {"kind": "count", "line_number": 1, "worker": 2, "counts": {"Python": 1}}
    finish = {"kind": "finish", "expected_lines": 1}
    assert _validate_result_message(count) is count
    assert _validate_result_message(finish) is finish
    with pytest.raises((TypeError, ValueError)):
        _validate_result_message({"kind": "count", "line_number": "1"})


def test_cancelled_reader_does_not_open_broker_connection(tmp_path):
    source = tmp_path / "entrada.txt"
    source.write_text("Python\n", encoding="utf-8")
    cancel_event = threading.Event()
    cancel_event.set()
    with pytest.raises(PublishCancelled):
        read_and_publish(source, "job-cancelado", 0, cancel_event=cancel_event)
