"""Public-spec probes. Only IDs, descriptions and binary results enter prompts."""

CSV_SETUP = r"""
from inventory import parse_inventory as parse

def rejects(text):
    try:
        parse(text)
    except ValueError:
        return
    raise AssertionError
"""

LIMITER_SETUP = """
import asyncio
from limiter import RateLimiter

class Clock:
    now = 12.0

    def __init__(self):
        self.delays = []

    def read(self):
        return self.now

    async def sleep(self, delay):
        self.delays.append(delay)
        self.now += delay
"""

CHECKS = {
    "csv-parser": (
        CSV_SETUP,
        {
            "csv.header": (
                "Require the exact first record and accept a header alone.",
                r"""
assert parse('sku,quantity\n') == []
for text in ('', ' sku,quantity', 'sku,Quantity', '\nsku,quantity'):
    rejects(text)
""",
            ),
            "csv.records": (
                "Handle quoted CSV, LF and CRLF, and skip empty records while preserving order.",
                r"""
assert parse('sku,quantity\r\n"M,N",7\r\n\r\n"Q""R",5\r\n') == [('M,N', 7), ('Q"R', 5)]
assert parse('sku,quantity\nY,4\n\nZ,2') == [('Y', 4), ('Z', 2)]
""",
            ),
            "csv.strict": (
                "Reject malformed quoting detected by the strict CSV reader.",
                r"""
rejects('sku,quantity\n"M"N,4')
""",
            ),
            "csv.width": (
                "Require exactly two fields in each data record.",
                r"""
rejects('sku,quantity\nM')
rejects('sku,quantity\nM,5,6')
""",
            ),
            "csv.sku": (
                "Strip SKU whitespace and require a nonempty, case-sensitive unique value.",
                r"""
assert parse('sku,quantity\n M ,6\nm,7') == [('M', 6), ('m', 7)]
rejects('sku,quantity\n  ,7')
rejects('sku,quantity\nM,7\n M ,8')
""",
            ),
            "csv.quantity": (
                "Strip quantity whitespace and accept only nonempty ASCII digits, including zero and leading zeros.",
                r"""
assert parse('sku,quantity\nM, 008 \nN,00') == [('M', 8), ('N', 0)]
for value in ('', '+8', '-8', '2.0', '４', '1_2'):
    rejects('sku,quantity\nM,' + value)
""",
            ),
        },
    ),
    "async-rate-limiter": (
        LIMITER_SETUP,
        {
            "limiter.constructor": (
                "Reject invalid limits and periods with ValueError, including booleans and non-finite periods.",
                r"""
c = Clock()
for limit, period in ((False, 3), (2.0, 3), (-1, 3), (2, False), (2, -3), (2, float('nan')), (2, float('-inf')), (2, '3')):
    try:
        RateLimiter(limit, period, clock=c.read, sleep=c.sleep)
    except ValueError:
        continue
    raise AssertionError
""",
            ),
            "limiter.window": (
                "Allow the first grants immediately and expire each grant exactly one period after it was made.",
                r"""
async def main():
    c = Clock()
    limiter = RateLimiter(2, 6, clock=c.read, sleep=c.sleep)
    assert await limiter.acquire() is None
    c.now += 2
    assert await limiter.acquire() is None
    assert not c.delays
    await limiter.acquire()
    assert c.now == 18 and c.delays == [4]
    await limiter.acquire()
    assert c.now == 20 and c.delays == [4, 2]

asyncio.run(asyncio.wait_for(main(), 1))
""",
            ),
            "limiter.early-wake": (
                "Recheck the injected clock after an early wake and wait for the remaining time.",
                r"""
async def main():
    c = Clock()

    async def early(delay):
        await c.sleep(delay / 3 if not c.delays else delay)

    limiter = RateLimiter(1, 9.0, clock=c.read, sleep=early)
    await limiter.acquire()
    await limiter.acquire()
    assert c.delays == [3, 6] and c.now == 21

asyncio.run(asyncio.wait_for(main(), 1))
""",
            ),
            "limiter.concurrent": (
                "Concurrent calls share the same limit without oversubscribing.",
                r"""
async def main():
    c = Clock()

    async def sleep(delay):
        target = c.now + delay
        await asyncio.sleep(0)
        c.now = max(c.now, target)

    limiter = RateLimiter(1, 3, clock=c.read, sleep=sleep)

    async def acquire():
        await limiter.acquire()
        return c.now

    assert sorted(await asyncio.gather(*(acquire() for _ in range(4)))) == [12, 15, 18, 21]

asyncio.run(asyncio.wait_for(main(), 1))
""",
            ),
            "limiter.cancel": (
                "Cancelling a waiting call must leave later acquisitions able to proceed without charging a grant.",
                r"""
async def main():
    c = Clock()
    started = asyncio.Event()

    async def sleep(delay):
        started.set()
        await asyncio.Future()

    limiter = RateLimiter(1, 5, clock=c.read, sleep=sleep)
    await limiter.acquire()
    waiting = asyncio.create_task(limiter.acquire())
    await started.wait()
    waiting.cancel()
    try:
        await waiting
    except asyncio.CancelledError:
        pass
    else:
        raise AssertionError
    c.now += 5
    assert await limiter.acquire() is None
    c.now += 5
    assert await limiter.acquire() is None

asyncio.run(asyncio.wait_for(main(), 1))
""",
            ),
        },
    ),
}
