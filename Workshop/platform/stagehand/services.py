"""Managed services that live outside function instances: KV, queues, storage, mail, payments."""
from __future__ import annotations

import asyncio
import json
import random
import secrets
import time
from collections import deque
from dataclasses import dataclass, field

from .bus import bus
from .runtime import Runtime, now_ms

KV_LATENCY = (0.003, 0.009)
VISIBILITY_S = 2.0
MAX_RECEIVES = 4
CONSUMER_CONCURRENCY = 5
MAIL_SECONDS = 6.0


async def _net():
    await asyncio.sleep(random.uniform(*KV_LATENCY))


class KV:
    def __init__(self):
        self.data: dict[str, object] = {}

    async def get(self, key):
        await _net()
        return self.data.get(key)

    async def put(self, key, value):
        await _net()
        self.data[key] = value

    async def incr(self, key, amount):
        await _net()
        cur = self.data.get(key, 0)
        if not isinstance(cur, (int, float)):
            raise ValueError(f"value under '{key}' is not a number")
        self.data[key] = cur + amount
        return self.data[key]

    async def put_if_absent(self, key, value):
        await _net()
        if key in self.data:
            return False
        self.data[key] = value
        return True

    async def delete(self, key):
        await _net()
        self.data.pop(key, None)

    def clear_prefix(self, prefix: str):
        for k in [k for k in self.data if k.startswith(prefix)]:
            del self.data[k]


@dataclass
class Message:
    queue: str
    body: str
    id: str = field(default_factory=lambda: secrets.token_hex(8))
    receives: int = 0
    visible_at: float = 0.0
    sent_at: float = field(default_factory=now_ms)
    duplicate: bool = False
    dup_checked: bool = False


class Queues:
    def __init__(self, runtime: Runtime):
        self.rt = runtime
        self.ready: dict[str, deque[Message]] = {}
        self.inflight: dict[str, int] = {}
        self.dlq: dict[str, list[Message]] = {}
        self.duplicate_hook = None  # callable(Message) -> bool, set by level checks
        self._dirty = True

    def send(self, queue: str, body: str) -> str:
        msg = Message(queue, body)
        self.ready.setdefault(queue, deque()).append(msg)
        self._dirty = True
        bus.publish({"type": "queue_send", "queue": queue, "id": msg.id, "ts": now_ms(), "body": body[:120]})
        return msg.id

    def purge(self, queue: str | None = None):
        for name in [queue] if queue else list(self.ready):
            self.ready.get(name, deque()).clear()
            self.dlq.get(name, []).clear()
        self._dirty = True

    def depth(self, queue: str) -> int:
        return len(self.ready.get(queue, ())) + self.inflight.get(queue, 0)

    def snapshot(self) -> dict:
        names = set(self.ready) | set(self.dlq)
        if self.rt.config:
            for f in self.rt.config.functions.values():
                names.update(f.queues)
        return {n: {"waiting": len(self.ready.get(n, ())), "inflight": self.inflight.get(n, 0),
                    "dlq": len(self.dlq.get(n, [])),
                    "consumer": next((f.name for f in (self.rt.config.consumers(n) if self.rt.config else [])), None)}
                for n in sorted(names)}

    async def dispatcher(self):
        last_pub = 0.0
        while True:
            await asyncio.sleep(0.05)
            cfg = self.rt.config
            t = time.time()
            if cfg:
                for name, q in self.ready.items():
                    consumers = cfg.consumers(name)
                    if not consumers:
                        continue
                    while q and self.inflight.get(name, 0) < CONSUMER_CONCURRENCY:
                        msg = next((m for m in q if m.visible_at <= t), None)
                        if msg is None:
                            break
                        q.remove(msg)
                        self.inflight[name] = self.inflight.get(name, 0) + 1
                        self._dirty = True
                        asyncio.create_task(self._deliver(msg, consumers[0].name))
            if self._dirty and t - last_pub > 0.25:
                self._dirty = False
                last_pub = t
                bus.publish({"type": "queues", "queues": self.snapshot(), "ts": now_ms()})

    async def _deliver(self, msg: Message, fn_name: str):
        msg.receives += 1
        if not msg.dup_checked and not msg.duplicate and self.duplicate_hook and self.duplicate_hook(msg):
            twin = Message(msg.queue, msg.body, id=msg.id, duplicate=True, visible_at=time.time() + 0.3)
            self.ready.setdefault(msg.queue, deque()).append(twin)
        msg.dup_checked = True
        event = {"Records": [{
            "messageId": msg.id,
            "body": msg.body,
            "attributes": {"ApproximateReceiveCount": str(msg.receives), "SentTimestamp": str(int(msg.sent_at))},
            "eventSource": "backstage:sqs",
            "eventSourceARN": f"arn:backstage:sqs:local:000000000000:{msg.queue}",
        }]}
        try:
            out = await self.rt.invoke(fn_name, event, "queue", source=msg.queue)
        finally:
            self.inflight[msg.queue] = max(0, self.inflight.get(msg.queue, 1) - 1)
            self._dirty = True
        if out.status == "ok":
            return
        if out.status == "throttled":
            msg.receives -= 1  # never reached the function: does not count as a failed attempt
        if msg.receives >= MAX_RECEIVES:
            self.dlq.setdefault(msg.queue, []).append(msg)
            bus.publish({"type": "dlq", "queue": msg.queue, "id": msg.id, "ts": now_ms(), "body": msg.body[:120]})
            return
        msg.visible_at = time.time() + (0.5 if out.status == "throttled" else VISIBILITY_S)
        self.ready.setdefault(msg.queue, deque()).append(msg)


class Mail:
    def __init__(self):
        self.sent: list[dict] = []

    async def send(self, email: str, order_id: str):
        await asyncio.sleep(MAIL_SECONDS)
        item = {"email": email, "order_id": order_id, "ts": now_ms()}
        self.sent.append(item)
        bus.publish({"type": "mail", **item})


class PaymentFailed(Exception):
    def __init__(self, code):
        self.code = code


class Payments:
    def __init__(self):
        self.charges: list[dict] = []
        self.by_key: dict[str, dict] = {}
        self.attempts: dict[str, int] = {}
        self.plan: dict[str, str] = {}  # order_id -> "fail_first" | "lost_first", set by level checks

    def reset(self):
        self.charges.clear()
        self.by_key.clear()
        self.attempts.clear()
        self.plan.clear()

    async def charge(self, order_id: str, amount: int, key: str | None) -> dict:
        await asyncio.sleep(random.uniform(0.04, 0.12))
        attempt = self.attempts[order_id] = self.attempts.get(order_id, 0) + 1
        if key and key in self.by_key:
            return self.by_key[key]
        mode = self.plan.get(order_id)
        if mode == "fail_first" and attempt == 1:
            bus.publish({"type": "payment", "event": "failed", "order_id": order_id, "ts": now_ms()})
            raise PaymentFailed(503)
        charge = {"charge_id": "ch_" + secrets.token_hex(6), "order_id": order_id, "amount_cents": amount}
        self.charges.append(charge)
        if key:
            self.by_key[key] = charge
        bus.publish({"type": "payment", "event": "charged", "order_id": order_id, "amount_cents": amount,
                     "ts": now_ms()})
        if mode == "lost_first" and attempt == 1:
            await asyncio.sleep(0.4)
            raise PaymentFailed(504)
        return charge


class Storage:
    LATENCY = {"lineup.json": 0.12, "seatmap.json": 0.9}
    MEMORY_MB = {"seatmap.json": 400}

    def __init__(self, objects: dict[str, object]):
        self.objects = objects

    async def get(self, name: str):
        if name not in self.objects:
            return None
        await asyncio.sleep(self.LATENCY.get(name, 0.05))
        return self.objects[name]


def dumps(value) -> str:
    return json.dumps(value)
