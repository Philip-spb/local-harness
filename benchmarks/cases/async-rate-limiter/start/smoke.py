import asyncio

from limiter import RateLimiter


async def main():
    limiter = RateLimiter(2, 1, clock=lambda: 0, sleep=asyncio.sleep)
    assert await limiter.acquire() is None
    assert await limiter.acquire() is None


asyncio.run(main())
