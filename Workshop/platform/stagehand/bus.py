"""In-process event bus that feeds the live UI (Server-Sent Events)."""
import asyncio
from collections import deque


class Bus:
    def __init__(self):
        self.subscribers: set[asyncio.Queue] = set()
        self.history: deque = deque(maxlen=4000)

    def publish(self, event: dict):
        self.history.append(event)
        for q in list(self.subscribers):
            if q.qsize() < 20000:
                q.put_nowait(event)

    def subscribe(self) -> asyncio.Queue:
        q: asyncio.Queue = asyncio.Queue()
        self.subscribers.add(q)
        return q

    def unsubscribe(self, q: asyncio.Queue):
        self.subscribers.discard(q)


bus = Bus()
