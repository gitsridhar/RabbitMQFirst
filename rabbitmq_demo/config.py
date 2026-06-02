from __future__ import annotations

from dataclasses import dataclass
import os


def _env_int(name: str, default: int) -> int:
    value = os.getenv(name)
    return default if value is None else int(value)


@dataclass(frozen=True)
class RabbitMQSettings:
    url: str = os.getenv("RABBITMQ_URL", "amqp://demo:demo@localhost:5672/")
    exchange_name: str = os.getenv("RABBITMQ_EXCHANGE", "demo.events")
    exchange_type: str = os.getenv("RABBITMQ_EXCHANGE_TYPE", "topic")
    retry_exchange_name: str = os.getenv("RABBITMQ_RETRY_EXCHANGE", "demo.events.retry")
    dead_letter_exchange_name: str = os.getenv("RABBITMQ_DEAD_LETTER_EXCHANGE", "demo.events.dlx")
    queue_name: str = os.getenv("RABBITMQ_QUEUE", "demo.work")
    retry_queue_name: str = os.getenv("RABBITMQ_RETRY_QUEUE", "demo.work.retry")
    dead_letter_queue_name: str = os.getenv("RABBITMQ_DEAD_LETTER_QUEUE", "demo.work.dlq")
    routing_key: str = os.getenv("RABBITMQ_ROUTING_KEY", "work.created")
    retry_routing_key: str = os.getenv("RABBITMQ_RETRY_ROUTING_KEY", "work.retry")
    dead_letter_routing_key: str = os.getenv("RABBITMQ_DEAD_LETTER_ROUTING_KEY", "work.dead")
    producer_concurrency: int = _env_int("PRODUCER_CONCURRENCY", 25)
    consumer_workers: int = _env_int("CONSUMER_WORKERS", 8)
    consumer_prefetch: int = _env_int("CONSUMER_PREFETCH", 32)
    inbox_maxsize: int = _env_int("CONSUMER_INBOX_MAXSIZE", 256)
    processing_delay_ms: int = _env_int("PROCESSING_DELAY_MS", 50)
    retry_delay_ms: int = _env_int("RETRY_DELAY_MS", 1000)
    max_retries: int = _env_int("MAX_RETRIES", 3)



SETTINGS = RabbitMQSettings()
