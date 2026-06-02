from __future__ import annotations

import asyncio
from time import monotonic
from uuid import uuid4

import aio_pika
import pytest

from rabbitmq_demo.config import RabbitMQSettings
from rabbitmq_demo.consumer import AsyncEventConsumer
from rabbitmq_demo.messages import WorkEvent
from rabbitmq_demo.producer import AsyncEventProducer


pytestmark = pytest.mark.integration


def make_settings(url: str, namespace: str) -> RabbitMQSettings:
    return RabbitMQSettings(
        url=url,
        exchange_name=f"demo.events.{namespace}",
        exchange_type="topic",
        retry_exchange_name=f"demo.events.{namespace}.retry",
        dead_letter_exchange_name=f"demo.events.{namespace}.dlx",
        queue_name=f"demo.work.{namespace}",
        retry_queue_name=f"demo.work.{namespace}.retry",
        dead_letter_queue_name=f"demo.work.{namespace}.dlq",
        routing_key="work.created",
        retry_routing_key="work.retry",
        dead_letter_routing_key="work.dead",
        producer_concurrency=2,
        consumer_workers=1,
        consumer_prefetch=1,
        inbox_maxsize=16,
        processing_delay_ms=5,
        retry_delay_ms=100,
        max_retries=2,
    )


async def wait_for_stat(predicate, timeout_seconds: float = 20.0) -> None:
    deadline = monotonic() + timeout_seconds
    while monotonic() < deadline:
        if predicate():
            return
        await asyncio.sleep(0.1)
    raise AssertionError("condition was not satisfied before timeout")


async def wait_for_queue_message(url: str, queue_name: str, timeout_seconds: float = 20.0) -> aio_pika.IncomingMessage:
    connection = await aio_pika.connect_robust(url)
    try:
        channel = await connection.channel()
        queue = await channel.declare_queue(queue_name, durable=True)
        deadline = monotonic() + timeout_seconds

        while monotonic() < deadline:
            message = await queue.get(fail=False)
            if message is not None:
                return message
            await asyncio.sleep(0.1)

        raise AssertionError(f"message was not found in queue {queue_name}")
    finally:
        await connection.close()


class FlakyConsumer(AsyncEventConsumer):
    def __init__(self, settings: RabbitMQSettings, fail_once_for: set[int]) -> None:
        super().__init__(settings)
        self.fail_once_for = set(fail_once_for)
        self.failed_sequences: set[int] = set()

    async def _process_event(self, event: WorkEvent, worker_id: int) -> None:
        if event.sequence in self.fail_once_for and event.sequence not in self.failed_sequences:
            self.failed_sequences.add(event.sequence)
            raise RuntimeError(f"transient failure for sequence {event.sequence}")
        await super()._process_event(event, worker_id)


class AlwaysFailConsumer(AsyncEventConsumer):
    async def _process_event(self, event: WorkEvent, worker_id: int) -> None:
        raise RuntimeError(f"permanent failure for sequence {event.sequence}")


@pytest.mark.asyncio
async def test_producer_and_consumer_process_messages(rabbitmq_service_url: str) -> None:
    namespace = f"smoke-{uuid4().hex[:8]}"
    settings = make_settings(rabbitmq_service_url, namespace)

    async with AsyncEventConsumer(settings) as consumer, AsyncEventProducer(settings) as producer:
        consumer_task = asyncio.create_task(consumer.start(workers=1, prefetch=1))
        await producer.publish_many(count=5, concurrency=2)
        await wait_for_stat(lambda: consumer.stats.processed >= 5)
        consumer.stop_event.set()
        await consumer_task

    assert consumer.stats.processed == 5
    assert consumer.stats.retried == 0
    assert consumer.stats.dead_lettered == 0


@pytest.mark.asyncio
async def test_failed_message_is_retried_then_processed(rabbitmq_service_url: str) -> None:
    namespace = f"retry-{uuid4().hex[:8]}"
    settings = make_settings(rabbitmq_service_url, namespace)

    async with FlakyConsumer(settings, fail_once_for={1}) as consumer, AsyncEventProducer(settings) as producer:
        consumer_task = asyncio.create_task(consumer.start(workers=1, prefetch=1))
        await producer.publish_many(count=3, concurrency=1)
        await wait_for_stat(lambda: consumer.stats.processed >= 3 and consumer.stats.retried >= 1)
        consumer.stop_event.set()
        await consumer_task

    assert consumer.stats.processed == 3
    assert consumer.stats.retried >= 1
    assert consumer.stats.dead_lettered == 0


@pytest.mark.asyncio
async def test_exhausted_retries_land_in_dead_letter_queue(rabbitmq_service_url: str) -> None:
    namespace = f"dlq-{uuid4().hex[:8]}"
    settings = make_settings(rabbitmq_service_url, namespace)

    async with AlwaysFailConsumer(settings) as consumer, AsyncEventProducer(settings) as producer:
        consumer_task = asyncio.create_task(consumer.start(workers=1, prefetch=1))
        await producer.publish_many(count=1, concurrency=1)
        await wait_for_stat(lambda: consumer.stats.dead_lettered >= 1)
        consumer.stop_event.set()
        await consumer_task

    assert consumer.stats.processed == 0
    assert consumer.stats.retried == settings.max_retries
    assert consumer.stats.dead_lettered == 1

    dead_letter_message = await wait_for_queue_message(rabbitmq_service_url, settings.dead_letter_queue_name)
    try:
        event = WorkEvent.from_json(dead_letter_message.body)
        assert event.sequence == 0
        assert dead_letter_message.headers is not None
        assert int(dead_letter_message.headers.get("x-retry-attempt", 0)) == settings.max_retries + 1
    finally:
        await dead_letter_message.ack()
