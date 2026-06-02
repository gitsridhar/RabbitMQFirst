from __future__ import annotations

import asyncio
import shutil
import subprocess
import time
from pathlib import Path

import pytest

from rabbitmq_demo.config import RabbitMQSettings


REPO_ROOT = Path(__file__).resolve().parents[1]


async def _wait_for_broker(url: str, timeout_seconds: int = 60) -> None:
    import aio_pika

    deadline = time.monotonic() + timeout_seconds
    last_error: Exception | None = None

    while time.monotonic() < deadline:
        try:
            connection = await aio_pika.connect_robust(url)
            await connection.close()
            return
        except Exception as error:  # pragma: no cover - only happens while the container is booting
            last_error = error
            await asyncio.sleep(1)

    raise RuntimeError(f"RabbitMQ was not ready at {url}") from last_error


@pytest.fixture(scope="session")
def rabbitmq_service_url() -> str:
    if shutil.which("docker") is None:
        pytest.skip("Docker is required for integration tests")

    try:
        subprocess.run(["docker", "info"], cwd=REPO_ROOT, check=True, capture_output=True)
    except subprocess.CalledProcessError:
        pytest.skip("Docker daemon is not available for integration tests")

    subprocess.run(["docker-compose", "up", "-d", "rabbitmq"], cwd=REPO_ROOT, check=True)
    settings = RabbitMQSettings()
    asyncio.run(_wait_for_broker(settings.url))

    yield settings.url

    subprocess.run(["docker-compose", "down", "-v"], cwd=REPO_ROOT, check=True)
