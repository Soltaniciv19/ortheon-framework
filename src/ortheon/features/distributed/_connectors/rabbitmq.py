"""RabbitMQ delivery of stable UUID run IDs."""

from collections.abc import AsyncGenerator, AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from uuid import UUID

from aio_pika import DeliveryMode, Message, connect
from aio_pika.abc import AbstractIncomingMessage, AbstractQueue
from pamqp.commands import Basic

from ortheon.core.errors import OrtheonError
from ortheon.features.distributed.dispatch import Delivery

_MAX_READY_MESSAGES = 10_000


class BrokerError(OrtheonError):
    """A task publish did not receive a RabbitMQ confirmation."""


@dataclass(frozen=True, slots=True)
class _Delivery:
    run_id: str
    message: AbstractIncomingMessage

    async def acknowledge(self) -> None:
        await self.message.ack()

    async def reject(self) -> None:
        await self.message.reject(requeue=False)


@dataclass(frozen=True, slots=True)
class RabbitMQBroker:
    queue: AbstractQueue

    async def publish(self, run_id: str) -> None:
        result = await self.queue.channel.default_exchange.publish(
            Message(
                run_id.encode("ascii"),
                message_id=run_id,
                delivery_mode=DeliveryMode.PERSISTENT,
            ),
            routing_key=self.queue.name,
            mandatory=True,
            timeout=5,
        )
        if not isinstance(result, Basic.Ack):
            raise BrokerError("RabbitMQ did not confirm the task publish.")

    async def deliveries(self) -> AsyncGenerator[Delivery]:
        async with self.queue.iterator() as messages:
            async for message in messages:
                try:
                    if len(message.body) != 36:
                        raise ValueError
                    run_id = message.body.decode("ascii")
                    if str(UUID(run_id)) != run_id:
                        raise ValueError
                except ValueError:
                    await message.reject(requeue=False)
                else:
                    yield _Delivery(run_id, message)
        raise BrokerError("RabbitMQ stopped delivering tasks.")


@asynccontextmanager
async def rabbitmq_broker(url: str, queue: str) -> AsyncIterator[RabbitMQBroker]:
    """Own a connection and a durable task queue with manual acknowledgements."""
    async with await connect(url, timeout=5) as connection:
        async with connection.channel(publisher_confirms=True, on_return_raises=True) as channel:
            await channel.set_qos(prefetch_count=1, timeout=5)
            dead_letters = await channel.declare_queue(
                f"{queue}.dead",
                durable=True,
                arguments={"x-max-length": _MAX_READY_MESSAGES},
                timeout=5,
            )
            tasks = await channel.declare_queue(
                queue,
                durable=True,
                arguments={
                    "x-dead-letter-exchange": "",
                    "x-dead-letter-routing-key": dead_letters.name,
                    "x-max-length": _MAX_READY_MESSAGES,
                    "x-overflow": "reject-publish",
                },
                timeout=5,
            )
            yield RabbitMQBroker(tasks)
