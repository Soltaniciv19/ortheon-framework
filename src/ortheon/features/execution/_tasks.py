import asyncio


async def join_on_cancel[T](task: asyncio.Task[T]) -> T:
    """Shield owned work and wait for it before forwarding cancellation."""
    try:
        return await asyncio.shield(task)
    except asyncio.CancelledError:
        await finish_cleanup(task)
        raise


async def finish_cleanup[T](task: asyncio.Task[T]) -> T:
    """Join owned work even when its caller receives repeated cancellation."""
    while True:
        try:
            return await asyncio.shield(task)
        except asyncio.CancelledError:
            if task.done():
                return task.result()
