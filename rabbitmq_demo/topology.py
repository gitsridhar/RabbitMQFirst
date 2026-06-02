from __future__ import annotations

from dataclasses import dataclass

import aio_pika
from aio_pika import ExchangeType

from .config import RabbitMQSettings


@dataclass(frozen=True)
class RabbitMQTopology:
    main_exchange: aio_pika.abc.AbstractExchange
    retry_exchange: aio_pika.abc.AbstractExchange
    dead_letter_exchange: aio_pika.abc.AbstractExchange
    work_queue: aio_pika.abc.AbstractQueue
    retry_queue: aio_pika.abc.AbstractQueue
    dead_letter_queue: aio_pika.abc.AbstractQueue


def _exchange_type(name: str) -> ExchangeType:
    return getattr(ExchangeType, name.upper(), ExchangeType.TOPIC)


async def declare_topology(channel: aio_pika.abc.AbstractChannel, settings: RabbitMQSettings) -> RabbitMQTopology:
    main_exchange = await channel.declare_exchange(
        settings.exchange_name,
        _exchange_type(settings.exchange_type),
        durable=True,
    )
    retry_exchange = await channel.declare_exchange(
        settings.retry_exchange_name,
        ExchangeType.TOPIC,
        durable=True,
    )
    dead_letter_exchange = await channel.declare_exchange(
        settings.dead_letter_exchange_name,
        ExchangeType.TOPIC,
        durable=True,
    )

    work_queue = await channel.declare_queue(
        settings.queue_name,
        durable=True,
        arguments={
            "x-dead-letter-exchange": settings.retry_exchange_name,
            "x-dead-letter-routing-key": settings.retry_routing_key,
        },
    )
    retry_queue = await channel.declare_queue(
        settings.retry_queue_name,
        durable=True,
        arguments={
            "x-message-ttl": settings.retry_delay_ms,
            "x-dead-letter-exchange": settings.exchange_name,
            "x-dead-letter-routing-key": settings.routing_key,
        },
    )
    dead_letter_queue = await channel.declare_queue(settings.dead_letter_queue_name, durable=True)

    await work_queue.bind(main_exchange, routing_key=settings.routing_key)
    await retry_queue.bind(retry_exchange, routing_key=settings.retry_routing_key)
    await dead_letter_queue.bind(dead_letter_exchange, routing_key=settings.dead_letter_routing_key)

    return RabbitMQTopology(
        main_exchange=main_exchange,
        retry_exchange=retry_exchange,
        dead_letter_exchange=dead_letter_exchange,
        work_queue=work_queue,
        retry_queue=retry_queue,
        dead_letter_queue=dead_letter_queue,
    )
