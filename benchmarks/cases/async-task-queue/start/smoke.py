import asyncio

from task_queue import run_jobs


async def job():
    return 3


assert asyncio.run(run_jobs([job, job], workers=2)) == [3, 3]
