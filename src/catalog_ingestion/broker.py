from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from typing import Protocol

import aio_pika
from aio_pika import DeliveryMode, ExchangeType, Message
from aio_pika.abc import AbstractChannel, AbstractIncomingMessage, AbstractRobustConnection

from catalog_ingestion.contracts import CatalogBatchMessage


class MessageBroker(Protocol):
    """Async message broker abstraction for batch ingestion queues."""

    async def publish_batch(self, message: CatalogBatchMessage) -> None:
        """Enqueue a catalog batch message."""

    async def consume_batches(
        self,
        handler: Callable[[CatalogBatchMessage], Awaitable[None]],
        *,
        max_messages: int | None = None,
        max_retries: int = 3,
    ) -> int:
        """Consume and handle queued batch messages, returning processed count."""

    async def close(self) -> None:
        """Release broker resources."""


class InMemoryAsyncBroker:
    """In-memory asyncio queue broker supporting redelivery and dead-lettering."""

    def __init__(self) -> None:
        self.queue: asyncio.Queue[CatalogBatchMessage] = asyncio.Queue()
        self.dlq: list[tuple[CatalogBatchMessage, str]] = []
        self.redelivered_count: int = 0
        self.published_count: int = 0

    async def publish_batch(self, message: CatalogBatchMessage) -> None:
        self.published_count += 1
        await self.queue.put(message)

    async def requeue_for_redelivery(self, message: CatalogBatchMessage) -> None:
        """Simulate broker redelivery of an already-seen batch message."""
        redelivery = message.model_copy(update={"attempt": message.attempt + 1})
        self.redelivered_count += 1
        await self.queue.put(redelivery)

    async def consume_batches(
        self,
        handler: Callable[[CatalogBatchMessage], Awaitable[None]],
        *,
        max_messages: int | None = None,
        max_retries: int = 3,
    ) -> int:
        processed = 0
        while not self.queue.empty():
            if max_messages is not None and processed >= max_messages:
                break
            msg = await self.queue.get()
            try:
                await handler(msg)
                processed += 1
            except Exception as exc:
                if msg.attempt < max_retries:
                    await self.requeue_for_redelivery(msg)
                else:
                    self.dlq.append((msg, str(exc)))
            finally:
                self.queue.task_done()
        return processed

    async def close(self) -> None:
        return None


class RabbitMQBroker:
    """RabbitMQ publisher/consumer backed by aio-pika with DLX dead-lettering."""

    MAIN_EXCHANGE = "catalog.ingestion.exchange"
    MAIN_QUEUE = "catalog.ingestion.batches"
    ROUTING_KEY = "catalog.batch"
    DLX_EXCHANGE = "catalog.ingestion.dlx"
    DLQ_QUEUE = "catalog.ingestion.dlq"

    def __init__(self, amqp_url: str) -> None:
        self.amqp_url = amqp_url
        self._connection: AbstractRobustConnection | None = None
        self._channel: AbstractChannel | None = None

    async def _ensure_topology(self) -> AbstractChannel:
        if self._connection is None or self._connection.is_closed:
            self._connection = await aio_pika.connect_robust(self.amqp_url)
        if self._channel is None or self._channel.is_closed:
            self._channel = await self._connection.channel()
            await self._channel.set_qos(prefetch_count=8)

            dlx = await self._channel.declare_exchange(
                self.DLX_EXCHANGE, ExchangeType.DIRECT, durable=True
            )
            dlq = await self._channel.declare_queue(self.DLQ_QUEUE, durable=True)
            await dlq.bind(dlx, routing_key=self.ROUTING_KEY)

            exchange = await self._channel.declare_exchange(
                self.MAIN_EXCHANGE, ExchangeType.DIRECT, durable=True
            )
            queue = await self._channel.declare_queue(
                self.MAIN_QUEUE,
                durable=True,
                arguments={
                    "x-dead-letter-exchange": self.DLX_EXCHANGE,
                    "x-dead-letter-routing-key": self.ROUTING_KEY,
                },
            )
            await queue.bind(exchange, routing_key=self.ROUTING_KEY)
        return self._channel

    async def publish_batch(self, message: CatalogBatchMessage) -> None:
        channel = await self._ensure_topology()
        exchange = await channel.get_exchange(self.MAIN_EXCHANGE)
        body = message.model_dump_json().encode("utf-8")
        amqp_msg = Message(
            body=body,
            content_type="application/json",
            delivery_mode=DeliveryMode.PERSISTENT,
            message_id=message.message_id,
            headers={"attempt": message.attempt, "idempotency_key": message.idempotency_key},
        )
        await exchange.publish(amqp_msg, routing_key=self.ROUTING_KEY)

    async def consume_batches(
        self,
        handler: Callable[[CatalogBatchMessage], Awaitable[None]],
        *,
        max_messages: int | None = None,
        max_retries: int = 3,
    ) -> int:
        channel = await self._ensure_topology()
        queue = await channel.get_queue(self.MAIN_QUEUE)
        processed = 0

        async def _handle_incoming(incoming: AbstractIncomingMessage) -> None:
            nonlocal processed
            payload = CatalogBatchMessage.model_validate_json(incoming.body.decode("utf-8"))
            try:
                await handler(payload)
            except Exception:
                if payload.attempt < max_retries:
                    retry_msg = payload.model_copy(update={"attempt": payload.attempt + 1})
                    await self.publish_batch(retry_msg)
                    await incoming.ack()
                else:
                    await incoming.nack(requeue=False)
                return
            await incoming.ack()
            processed += 1

        while True:
            if max_messages is not None and processed >= max_messages:
                break
            incoming = await queue.get(timeout=1.0, fail=False)
            if incoming is None:
                break
            await _handle_incoming(incoming)

        return processed

    async def close(self) -> None:
        if self._channel is not None and not self._channel.is_closed:
            await self._channel.close()
        if self._connection is not None and not self._connection.is_closed:
            await self._connection.close()
