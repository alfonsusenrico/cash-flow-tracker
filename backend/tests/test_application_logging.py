"""Application log lines reach the container log once each and carry no notification content."""
import asyncio
import logging
import os
import subprocess
import sys
from pathlib import Path

import pytest

from app.core.log_setup import APPLICATION_LOGGERS, configure_logging
from app.services import notification_processing as processing
from test_notification_processing_database import ingest, notification, notification_owner  # noqa: F401 - fixtures

BACKEND = Path(__file__).resolve().parents[1]
UVICORN_PROCESS = """
import logging
import uvicorn
from contextlib import asynccontextmanager
from app.core.log_setup import configure_logging


@asynccontextmanager
async def lifespan(app):
    configure_logging()
    configure_logging()
    logging.getLogger("app.services.notification_processing").info("ignored package=%s", "com.example")
    logging.getLogger("api").info("jobs started")
    logging.getLogger("httpx").info("third-party line")
    server.should_exit = True
    yield


async def application(scope, receive, send):
    async with lifespan(None):
        await receive()
        await send({"type": "lifespan.startup.complete"})
        await receive()
        await send({"type": "lifespan.shutdown.complete"})


server = uvicorn.Server(uvicorn.Config(application, host="127.0.0.1", port=0, lifespan="on"))
before = {name: list(logging.getLogger(name).handlers) for name in ("uvicorn", "uvicorn.access")}
server.run()
assert before == {name: list(logging.getLogger(name).handlers) for name in before}
assert logging.getLogger().handlers == []
"""


def test_application_lines_appear_once_under_plain_uvicorn():
    result = subprocess.run(
        [sys.executable, "-c", UVICORN_PROCESS], cwd=BACKEND, env={**os.environ}, capture_output=True, text=True, timeout=60,
    )
    assert result.returncode == 0, result.stderr
    lines = result.stderr.splitlines()
    [ignored] = [line for line in lines if "ignored package=" in line]
    assert " INFO app.services.notification_processing: ignored package=com.example" in ignored
    assert len([line for line in lines if "jobs started" in line]) == 1
    assert not any("third-party line" in line for line in lines)


def test_startup_configures_logging(client):
    assert all(logging.getLogger(name).level == logging.INFO for name in APPLICATION_LOGGERS)


def test_configuration_leaves_a_handled_logger_alone():
    before = {name: list(logging.getLogger(name).handlers) for name in APPLICATION_LOGGERS}
    configure_logging()
    assert before == {name: list(logging.getLogger(name).handlers) for name in APPLICATION_LOGGERS}


def test_ignored_notification_logs_the_reason_and_no_content(client, notification_owner, caplog):
    text = "Pembayaran Rp45.000 ke Kedai Contoh tidak berhasil"
    with caplog.at_level(logging.INFO, logger="app"):
        ingest(client, notification(text, "com.gojek.gopay"))
    [line] = [record.getMessage() for record in caplog.records if "Notification ignored" in record.getMessage()]
    assert line == "Notification ignored package=com.gojek.gopay reason=hard_noise"


@pytest.mark.parametrize("package", ["Rp45.000 ke Kedai Contoh", "com.example\nINFO forged line", ""])
def test_malformed_package_name_is_not_logged(package):
    assert processing.loggable_package({"package_name": package}) == "invalid"


def test_worker_failure_names_the_exception_type_only(monkeypatch, caplog):
    def fail(**_options):
        raise RuntimeError("Kedai Contoh Rp45.000")

    async def stop(_seconds):
        raise asyncio.CancelledError

    monkeypatch.setattr(processing, "claim_event", fail)
    monkeypatch.setattr(processing.asyncio, "sleep", stop)
    with caplog.at_level(logging.WARNING, logger="app"), pytest.raises(asyncio.CancelledError):
        asyncio.run(processing.notification_worker(None))
    [line] = [record.getMessage() for record in caplog.records if "worker unavailable" in record.getMessage()]
    assert "RuntimeError" in line
    assert "Kedai" not in caplog.text and "Traceback" not in caplog.text
