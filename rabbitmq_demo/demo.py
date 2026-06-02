from __future__ import annotations

import argparse
import asyncio

from .config import SETTINGS
from .consumer import AsyncEventConsumer
from .producer import AsyncEventProducer


async def main_async(count: int, workers: int, concurrency: int) -> None:
    async with AsyncEventConsumer(SETTINGS) as consumer:
        consumer_task = asyncio.create_task(consumer.start(workers=workers))
        await asyncio.sleep(1.0)
        async with AsyncEventProducer(SETTINGS) as producer:
            await producer.publish_many(count=count, concurrency=concurrency)
        await asyncio.sleep(2.0)
        consumer.stop_event.set()
        await consumer_task


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run the RabbitMQ end-to-end demo")
    parser.add_argument("--count", type=int, default=50)
    parser.add_argument("--workers", type=int, default=SETTINGS.consumer_workers)
    parser.add_argument("--concurrency", type=int, default=SETTINGS.producer_concurrency)
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    asyncio.run(main_async(args.count, args.workers, args.concurrency))


if __name__ == "__main__":
    main()
