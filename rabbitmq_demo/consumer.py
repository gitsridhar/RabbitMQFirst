from __future__ import annotations

import argparse
import asyncio
import logging
import signal
from dataclasses import dataclass
from time import perf_counter

import aio_pika
from aio_pika import DeliveryMode, Message

from .config import SETTINGS, RabbitMQSettings
from .health import ConsumerHealthSnapshot
from .messages import WorkEvent
from .topology import RabbitMQTopology, declare_topology


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
logger = logging.getLogger("rabbitmq_demo.consumer")


@dataclass
class ConsumeStats:
    processed: int = 0
    retried: int = 0
    dead_lettered: int = 0
    started_at: float = 0.0

    @property
    def elapsed_seconds(self) -> float:
        return max(perf_counter() - self.started_at, 1e-9)

    @property
    def rate_per_second(self) -> float:
        return self.processed / self.elapsed_seconds


class AsyncEventConsumer:
    def __init__(self, settings: RabbitMQSettings) -> None:
        self.settings = settings
        self.connection: aio_pika.RobustConnection | None = None
        self.channel: aio_pika.RobustChannel | None = None
        self.topology: RabbitMQTopology | None = None
        self.stop_event = asyncio.Event()
        self.inbox: asyncio.Queue[aio_pika.IncomingMessage] = asyncio.Queue(
            maxsize=self.settings.inbox_maxsize
        )
        self.stats = ConsumeStats(started_at=perf_counter())

    async def __aenter__(self) -> "AsyncEventConsumer":
        self.connection = await aio_pika.connect_robust(self.settings.url)
        self.channel = await self.connection.channel()
        await self.channel.set_qos(prefetch_count=self.settings.consumer_prefetch)
        self.topology = await declare_topology(self.channel, self.settings)
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        self.stop_event.set()
        if self.connection is not None:
            await self.connection.close()

    def health_snapshot(self, pending_messages: int | None = None) -> ConsumerHealthSnapshot:
        connected = self.connection is not None and not self.connection.is_closed
        healthy = connected and self.topology is not None
        return ConsumerHealthSnapshot(
            healthy=healthy,
            connected=connected,
            queue_name=self.settings.queue_name,
            inbox_depth=self.inbox.qsize(),
            inbox_capacity=self.inbox.maxsize,
            processed=self.stats.processed,
            retried=self.stats.retried,
            dead_lettered=self.stats.dead_lettered,
            pending_messages=pending_messages,
            details={
                "workers_hint": self.settings.consumer_workers,
                "prefetch": self.settings.consumer_prefetch,
                "max_retries": self.settings.max_retries,
            },
        )

    async def broker_queue_depth(self) -> int | None:
        if self.topology is None:
            return None
        declaration = await self.topology.work_queue.declare()
        return declaration.message_count

    async def start(self, workers: int, prefetch: int | None = None) -> None:
        if self.topology is None:
            raise RuntimeError("consumer is not connected")

        if prefetch is not None and self.channel is not None:
            await self.channel.set_qos(prefetch_count=prefetch)

        consumer_tag = await self.topology.work_queue.consume(self._enqueue_message)
        worker_tasks = [asyncio.create_task(self._worker(worker_id)) for worker_id in range(workers)]
        logger.info(
            "consumer started queue=%s workers=%s prefetch=%s",
            self.settings.queue_name,
            workers,
            prefetch if prefetch is not None else self.settings.consumer_prefetch,
        )

        try:
            await self._wait_for_stop()
        finally:
            self.stop_event.set()
            await self.topology.work_queue.cancel(consumer_tag)
            for task in worker_tasks:
                task.cancel()
            await asyncio.gather(*worker_tasks, return_exceptions=True)
            logger.info(
                "consumer stopped processed=%s retried=%s dead_lettered=%s elapsed=%.2fs rate=%.2f msg/s",
                self.stats.processed,
                self.stats.retried,
                self.stats.dead_lettered,
                self.stats.elapsed_seconds,
                self.stats.rate_per_second,
            )

    async def _wait_for_stop(self) -> None:
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, self.stop_event.set)
            except NotImplementedError:
                pass
        await self.stop_event.wait()

    async def _enqueue_message(self, message: aio_pika.IncomingMessage) -> None:
        await self.inbox.put(message)

    async def _worker(self, worker_id: int) -> None:
        while not self.stop_event.is_set():
            try:
                message = await self.inbox.get()
            except asyncio.CancelledError:
                break

            event: WorkEvent | None = None
            try:
                event = WorkEvent.from_json(message.body)
                await self._process_event(event, worker_id)
            except asyncio.CancelledError:
                raise
            except Exception as error:
                await self._handle_failed_message(message, event, worker_id, error)
            else:
                await message.ack()
                self.stats.processed += 1
                logger.info(
                    "processed worker=%s event_id=%s sequence=%s total=%s rate=%.2f msg/s",
                    worker_id,
                    event.event_id,
                    event.sequence,
                    self.stats.processed,
                    self.stats.rate_per_second,
                )
            finally:
                self.inbox.task_done()

    async def _handle_failed_message(
        self,
        message: aio_pika.IncomingMessage,
        event: WorkEvent | None,
        worker_id: int,
        error: Exception,
    ) -> None:
        if self.topology is None:
            raise RuntimeError("consumer is not connected")

        headers = dict(message.headers or {})
        retry_attempt = int(headers.get("x-retry-attempt", 0))
        destination_is_retry = retry_attempt < self.settings.max_retries
        headers.update(
            {
                "x-retry-attempt": retry_attempt + 1,
                "x-failed-by-worker": worker_id,
                "x-failed-at": event.created_at if event is not None else "unknown",
            }
        )
        destination_exchange = self.topology.retry_exchange if destination_is_retry else self.topology.dead_letter_exchange
        destination_routing_key = (
            self.settings.retry_routing_key if destination_is_retry else self.settings.dead_letter_routing_key
        )
        headers.update(
            {
                "x-failure-destination": "retry" if destination_is_retry else "dead-letter",
                "x-error-type": type(error).__name__,
                "x-error-message": str(error),
            }
        )

        retry_message = Message(
            body=message.body,
            content_type=message.content_type or "application/json",
            delivery_mode=DeliveryMode.PERSISTENT,
            correlation_id=message.correlation_id,
            message_id=message.message_id,
            type=message.type,
            headers=headers,
        )

        try:
            await destination_exchange.publish(retry_message, routing_key=destination_routing_key)
        except Exception:
            logger.exception("worker=%s failed to republish message", worker_id)
            await message.reject(requeue=True)
            return

        await message.ack()
        if destination_is_retry:
            self.stats.retried += 1
            logger.warning(
                "worker=%s scheduled retry event_id=%s attempt=%s",
                worker_id,
                getattr(event, "event_id", "unknown"),
                retry_attempt + 1,
            )
        else:
            self.stats.dead_lettered += 1
            logger.error(
                "worker=%s moved message to dead letter queue event_id=%s attempt=%s",
                worker_id,
                getattr(event, "event_id", "unknown"),
                retry_attempt + 1,
            )

    async def _process_event(self, event: WorkEvent, worker_id: int) -> None:
        await asyncio.sleep(self.settings.processing_delay_ms / 1000)
        logger.debug(
            "worker=%s completed event_id=%s payload=%s",
            worker_id,
            event.event_id,
            event.payload,
        )


async def main_async(workers: int, prefetch: int | None = None) -> None:
    async with AsyncEventConsumer(SETTINGS) as consumer:
        await consumer.start(workers=workers, prefetch=prefetch)


async def healthcheck_async() -> None:
    async with AsyncEventConsumer(SETTINGS) as consumer:
        pending_messages = await consumer.broker_queue_depth()
        print(consumer.health_snapshot(pending_messages=pending_messages).to_json())


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Async RabbitMQ consumer demo")
    parser.add_argument(
        "--healthcheck",
        action="store_true",
        help="connect to RabbitMQ once and print a JSON health snapshot",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=SETTINGS.consumer_workers,
        help="number of concurrent async workers",
    )
    parser.add_argument(
        "--prefetch",
        type=int,
        default=SETTINGS.consumer_prefetch,
        help="maximum unacked messages the broker will deliver to this consumer",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    if args.healthcheck:
        asyncio.run(healthcheck_async())
        return
    asyncio.run(main_async(workers=args.workers, prefetch=args.prefetch))


if __name__ == "__main__":
    main()
