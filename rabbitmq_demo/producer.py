from __future__ import annotations

import argparse
import asyncio
import logging
from dataclasses import dataclass
from time import perf_counter

import aio_pika
from aio_pika import DeliveryMode, ExchangeType, Message

from .config import SETTINGS, RabbitMQSettings
from .messages import WorkEvent
from .topology import declare_topology


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
logger = logging.getLogger("rabbitmq_demo.producer")


@dataclass
class PublishStats:
    published: int = 0
    started_at: float = 0.0

    @property
    def elapsed_seconds(self) -> float:
        return max(perf_counter() - self.started_at, 1e-9)

    @property
    def rate_per_second(self) -> float:
        return self.published / self.elapsed_seconds


class AsyncEventProducer:
    def __init__(self, settings: RabbitMQSettings) -> None:
        self.settings = settings
        self.connection: aio_pika.RobustConnection | None = None
        self.channel: aio_pika.RobustChannel | None = None
        self.exchange: aio_pika.RobustExchange | None = None

    async def __aenter__(self) -> "AsyncEventProducer":
        self.connection = await aio_pika.connect_robust(self.settings.url)
        self.channel = await self.connection.channel(publisher_confirms=True)
        topology = await declare_topology(self.channel, self.settings)
        self.exchange = topology.main_exchange
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        if self.connection is not None:
            await self.connection.close()

    async def publish(self, event: WorkEvent) -> None:
        if self.exchange is None:
            raise RuntimeError("producer is not connected")

        message = Message(
            body=event.to_json().encode("utf-8"),
            content_type="application/json",
            delivery_mode=DeliveryMode.PERSISTENT,
            correlation_id=event.event_id,
            message_id=event.event_id,
            type="work-event",
        )
        await self.exchange.publish(message, routing_key=self.settings.routing_key)

    async def publish_many(self, count: int, concurrency: int) -> PublishStats:
        stats = PublishStats(started_at=perf_counter())

        async def publish_one(sequence: int) -> None:
            event = WorkEvent.create(sequence=sequence)
            await self.publish(event)
            stats.published += 1

        for start in range(0, count, concurrency):
            batch = [publish_one(sequence) for sequence in range(start, min(start + concurrency, count))]
            await asyncio.gather(*batch)
            logger.info("published=%s rate=%.2f msg/s", stats.published, stats.rate_per_second)

        return stats


async def main_async(count: int, concurrency: int) -> None:
    async with AsyncEventProducer(SETTINGS) as producer:
        stats = await producer.publish_many(count=count, concurrency=concurrency)
        logger.info(
            "producer finished published=%s elapsed=%.2fs rate=%.2f msg/s",
            stats.published,
            stats.elapsed_seconds,
            stats.rate_per_second,
        )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Async RabbitMQ producer demo")
    parser.add_argument("--count", type=int, default=100, help="number of messages to publish")
    parser.add_argument(
        "--concurrency",
        type=int,
        default=SETTINGS.producer_concurrency,
        help="number of concurrent publish tasks per batch",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    asyncio.run(main_async(count=args.count, concurrency=args.concurrency))


if __name__ == "__main__":
    main()
