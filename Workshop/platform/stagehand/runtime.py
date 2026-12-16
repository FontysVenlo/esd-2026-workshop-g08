"""The function runtime: instances (sandboxes), cold/warm starts, scaling, limits, timeouts and billing."""
from __future__ import annotations

import asyncio
import json
import os
import random
import secrets
import sys
import time
from collections import deque
from dataclasses import dataclass, field
from pathlib import Path

from .bus import bus
from .config import Config, Function

WORKER = Path(__file__).resolve().parent.parent / "worker" / "worker.py"
SDK_DIR = Path(__file__).resolve().parent.parent / "worker" / "sdk"

IDLE_TTL = float(os.environ.get("BACKSTAGE_IDLE_TTL", "30"))  # seconds a warm instance is kept
ACCOUNT_LIMIT = int(os.environ.get("BACKSTAGE_ACCOUNT_CONCURRENCY", "20"))
PROVISION_MS = (180, 320)  # simulated "find a host + create sandbox" time on a cold start
INIT_LIMIT_S = 10
PRICE_PER_GBS = 0.0000166667
PRICE_PER_REQUEST = 0.0000002


def now_ms() -> float:
    return time.time() * 1000


@dataclass
class Outcome:
    status: str  # ok | error | timeout | throttled | crashed | init_error | missing
    value: object = None
    error: str | None = None
    record: dict | None = None


@dataclass
class Instance:
    fn: Function
    generation: int
    id: str = field(default_factory=lambda: "i-" + secrets.token_hex(3))
    state: str = "init"  # init | idle | busy | dead
    proc: asyncio.subprocess.Process | None = None
    created: float = field(default_factory=time.time)
    last_used: float = field(default_factory=time.time)
    invocations: int = 0
    pending: dict = field(default_factory=dict)
    ready: asyncio.Future | None = None
    current: dict | None = None  # record of the running invocation
    init_logs: list = field(default_factory=list)


class Runtime:
    def __init__(self, functions_dir: Path, api_url: str):
        self.functions_dir = functions_dir
        self.api_url = api_url
        self.config: Config | None = None
        self.generation = 0
        self.instances: dict[str, list[Instance]] = {}
        self.records: deque[dict] = deque(maxlen=5000)
        self.stats: dict[str, dict] = {}
        self.totals = self._blank_stats()
        self.account_limit = ACCOUNT_LIMIT

    # ---------- config / deploy ----------
    def deploy(self, config: Config):
        self.config = config
        self.generation += 1
        for fn_name, insts in self.instances.items():
            for inst in list(insts):
                if inst.state == "idle":
                    self._kill(inst, "redeployed")
        for name in config.functions:
            self.stats.setdefault(name, self._blank_stats())

    @staticmethod
    def _blank_stats():
        return {"invocations": 0, "cold": 0, "errors": 0, "throttles": 0, "timeouts": 0, "gbs": 0.0, "cost": 0.0}

    # ---------- instance management ----------
    def _alive(self, fn_name: str) -> list[Instance]:
        return [i for i in self.instances.get(fn_name, []) if i.state != "dead"]

    def concurrency(self, fn_name: str | None = None) -> int:
        names = [fn_name] if fn_name else list(self.instances)
        return sum(1 for n in names for i in self.instances.get(n, []) if i.state in ("init", "busy"))

    def _can_scale(self, fn: Function) -> bool:
        if fn.reserved is not None and self.concurrency(fn.name) >= fn.reserved:
            return False
        return self.concurrency() < self.account_limit

    async def _spawn(self, inst: Instance) -> dict:
        fn = inst.fn
        bus.publish({"type": "instance", "event": "spawn", "id": inst.id, "fn": fn.name, "ts": now_ms(),
                     "memory": fn.memory})
        t0 = time.perf_counter()
        await asyncio.sleep(random.uniform(*PROVISION_MS) / 1000)
        env = {
            **os.environ,
            "PYTHONPATH": str(SDK_DIR),
            "PYTHONDONTWRITEBYTECODE": "1",
            "PYTHONUNBUFFERED": "1",
            "BACKSTAGE_FUNCTIONS_DIR": str(self.functions_dir),
            "BACKSTAGE_MODULE": fn.module,
            "BACKSTAGE_FUNC": fn.func,
            "BACKSTAGE_FUNCTION": fn.name,
            "BACKSTAGE_MEMORY_MB": str(fn.memory),
            "BACKSTAGE_INSTANCE": inst.id,
            "BACKSTAGE_API": self.api_url,
        }
        inst.ready = asyncio.get_running_loop().create_future()
        inst.proc = await asyncio.create_subprocess_exec(
            sys.executable, str(WORKER), cwd=str(self.functions_dir), env=env,
            stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
            limit=32 * 1024 * 1024)
        asyncio.create_task(self._read(inst))
        asyncio.create_task(self._read_stderr(inst))
        try:
            info = await asyncio.wait_for(asyncio.shield(inst.ready), INIT_LIMIT_S)
        except asyncio.TimeoutError:
            info = {"t": "init_error", "error": f"Init phase took longer than {INIT_LIMIT_S}s"}
        info["init_ms"] = round((time.perf_counter() - t0) * 1000, 1)
        return info

    async def _read(self, inst: Instance):
        assert inst.proc and inst.proc.stdout
        while True:
            try:
                line = await inst.proc.stdout.readline()
            except (asyncio.LimitOverrunError, ValueError):
                self._log(inst, inst.current["id"] if inst.current else None,
                          "Platform: response too large (over 32 MB)")
                continue
            if not line:
                break
            try:
                msg = json.loads(line)
            except json.JSONDecodeError:
                continue
            t = msg.get("t")
            if t in ("ready", "init_error"):
                if inst.ready and not inst.ready.done():
                    inst.ready.set_result(msg)
            elif t == "log":
                self._log(inst, msg.get("id"), msg.get("line", ""))
            elif t in ("result", "error"):
                fut = inst.pending.pop(msg.get("id"), None)
                if fut and not fut.done():
                    fut.set_result(msg)
        # process ended
        if inst.ready and not inst.ready.done():
            inst.ready.set_result({"t": "init_error", "error": "Runtime exited during init"})
        for fut in inst.pending.values():
            if not fut.done():
                fut.set_result({"t": "crashed", "error": "Runtime exited unexpectedly (instance was killed)"})
        inst.pending.clear()
        if inst.state != "dead":
            self._mark_dead(inst, "crashed")

    async def _read_stderr(self, inst: Instance):
        assert inst.proc and inst.proc.stderr
        while True:
            line = await inst.proc.stderr.readline()
            if not line:
                break
            self._log(inst, inst.current["id"] if inst.current else None, line.decode(errors="replace").rstrip())

    def _log(self, inst: Instance, inv_id, line: str):
        rec = inst.current if inst.current and (inv_id is None or inst.current["id"] == inv_id) else None
        if rec is not None:
            if len(rec["logs"]) < 200:
                rec["logs"].append(line)
        else:
            inst.init_logs.append(line)
        bus.publish({"type": "log", "fn": inst.fn.name, "instance": inst.id, "invocation": inv_id,
                     "line": line, "ts": now_ms()})

    def _kill(self, inst: Instance, reason: str):
        if inst.proc and inst.proc.returncode is None:
            try:
                inst.proc.kill()
            except ProcessLookupError:
                pass
        self._mark_dead(inst, reason)

    def _mark_dead(self, inst: Instance, reason: str):
        if inst.state == "dead":
            return
        inst.state = "dead"
        lst = self.instances.get(inst.fn.name, [])
        if inst in lst:
            lst.remove(inst)
        bus.publish({"type": "instance", "event": "end", "id": inst.id, "fn": inst.fn.name, "reason": reason,
                     "ts": now_ms(), "invocations": inst.invocations})

    async def reaper(self):
        while True:
            await asyncio.sleep(1)
            cutoff = time.time() - IDLE_TTL
            for insts in list(self.instances.values()):
                for inst in list(insts):
                    if inst.state == "idle" and (inst.last_used < cutoff or inst.generation != self.generation):
                        self._kill(inst, "idle" if inst.generation == self.generation else "redeployed")

    def kill_all(self, reason="reset"):
        for insts in list(self.instances.values()):
            for inst in list(insts):
                self._kill(inst, reason)

    # ---------- invoke ----------
    async def invoke(self, fn_name: str, event: dict, trigger: str, source: str = "") -> Outcome:
        cfg = self.config
        if not cfg or fn_name not in cfg.functions:
            return Outcome("missing", error=f"No function named '{fn_name}' is deployed")
        fn = cfg.functions[fn_name]
        stats = self.stats.setdefault(fn_name, self._blank_stats())
        start = now_ms()
        rec = {"id": "req-" + secrets.token_hex(5), "fn": fn_name, "trigger": trigger, "source": source,
               "start": start, "cold": False, "init_ms": 0, "duration_ms": 0, "status": "running",
               "instance": None, "memory": fn.memory, "logs": [], "error": None, "statusCode": None,
               "summary": _summarise_event(event, trigger)}

        inst = next((i for i in self._alive(fn_name) if i.state == "idle" and i.generation == self.generation), None)
        if inst is None:
            if not self._can_scale(fn):
                rec.update(status="throttled", end=start)
                stats["throttles"] += 1
                self.totals["throttles"] += 1
                self.records.append(rec)
                bus.publish({"type": "throttle", "fn": fn_name, "ts": start, "trigger": trigger, "id": rec["id"],
                             "source": source})
                return Outcome("throttled", error="Rate exceeded (concurrency limit reached)", record=rec)
            # cold start: reserve the slot synchronously (counts towards concurrency), then boot it
            inst = Instance(fn=fn, generation=self.generation)
            inst.current = rec
            self.instances.setdefault(fn_name, []).append(inst)
            rec.update(cold=True, instance=inst.id)
            bus.publish({"type": "invoke", "event": "start", "id": rec["id"], "fn": fn_name, "trigger": trigger,
                         "ts": start, "cold": True, "instance": inst.id, "summary": rec["summary"], "source": source})
            info = await self._spawn(inst)
            inst.current = None
            rec["init_ms"] = info["init_ms"]
            stats["cold"] += 1
            self.totals["cold"] += 1
            if info.get("t") != "ready":
                rec["logs"].extend(inst.init_logs)
                if info.get("trace"):
                    rec["logs"].append(info["trace"])
                rec["logs"].append(f"INIT FAILED: {info.get('error')}")
                bus.publish({"type": "log", "fn": fn_name, "instance": inst.id, "invocation": rec["id"],
                             "line": info.get("trace") or info.get("error"), "ts": now_ms()})
                self._kill(inst, "init failed")
                return self._finish(rec, stats, fn, "init_error", error=info.get("error"))
            rec["logs"].extend(inst.init_logs)
            inst.init_logs = []
            bus.publish({"type": "invoke", "event": "init_done", "id": rec["id"], "fn": fn_name,
                         "instance": inst.id, "init_ms": rec["init_ms"], "ts": now_ms()})
        else:
            rec["instance"] = inst.id
            bus.publish({"type": "invoke", "event": "start", "id": rec["id"], "fn": fn_name, "trigger": trigger,
                         "ts": start, "cold": False, "instance": inst.id, "summary": rec["summary"],
                         "source": source})

        inst.state = "busy"
        inst.current = rec
        inst.invocations += 1
        t_run = now_ms()
        fut = asyncio.get_running_loop().create_future()
        inst.pending[rec["id"]] = fut
        deadline = t_run + fn.timeout * 1000
        msg = {"id": rec["id"], "event": event, "context": {"request_id": rec["id"], "deadline": deadline}}
        try:
            assert inst.proc and inst.proc.stdin
            inst.proc.stdin.write((json.dumps(msg) + "\n").encode())
            await inst.proc.stdin.drain()
            reply = await asyncio.wait_for(fut, fn.timeout)
        except asyncio.TimeoutError:
            rec["duration_ms"] = round(now_ms() - t_run, 1)
            rec["logs"].append(f"Task timed out after {fn.timeout:.2f} seconds")
            inst.current = None
            self._kill(inst, "timeout")
            return self._finish(rec, stats, fn, "timeout", error=f"Task timed out after {fn.timeout:.2f} seconds",
                                measured=True)
        except (BrokenPipeError, ConnectionResetError, AssertionError):
            reply = {"t": "crashed", "error": "Runtime exited unexpectedly"}
        rec["duration_ms"] = round(now_ms() - t_run, 1)
        inst.current = None
        inst.last_used = time.time()
        if inst.state != "dead":
            if inst.generation != self.generation:
                self._kill(inst, "redeployed")
            else:
                inst.state = "idle"
        t = reply.get("t")
        if t == "result":
            return self._finish(rec, stats, fn, "ok", value=reply.get("value"), measured=True)
        if t == "crashed":
            self._kill(inst, "crashed")
            return self._finish(rec, stats, fn, "crashed", error=reply.get("error"), measured=True)
        return self._finish(rec, stats, fn, "error", error=reply.get("error"), measured=True)

    def _finish(self, rec, stats, fn: Function, status, value=None, error=None, measured=False) -> Outcome:
        rec["status"] = status
        rec["error"] = error
        rec["end"] = now_ms()
        billed_ms = rec["init_ms"] + (rec["duration_ms"] if measured else 0)
        gbs = fn.memory / 1024 * billed_ms / 1000
        rec["gbs"] = round(gbs, 6)
        cost = gbs * PRICE_PER_GBS + PRICE_PER_REQUEST
        if isinstance(value, dict) and "statusCode" in value:
            rec["statusCode"] = value.get("statusCode")
        for s in (stats, self.totals):
            s["invocations"] += 1
            s["gbs"] += gbs
            s["cost"] += cost
            if status in ("error", "crashed", "init_error"):
                s["errors"] += 1
            if status == "timeout":
                s["timeouts"] += 1
        self.records.append(rec)
        bus.publish({"type": "invoke", "event": "end", "id": rec["id"], "fn": rec["fn"], "ts": rec["end"],
                     "start": rec["start"], "status": status, "cold": rec["cold"], "init_ms": rec["init_ms"],
                     "duration_ms": rec["duration_ms"], "instance": rec["instance"], "statusCode": rec["statusCode"],
                     "gbs": rec["gbs"], "error": error, "trigger": rec["trigger"], "summary": rec["summary"],
                     "source": rec["source"]})
        return Outcome(status, value=value, error=error, record=rec)

    # ---------- views ----------
    def snapshot(self) -> dict:
        return {
            "functions": {n: f.summary() for n, f in (self.config.functions.items() if self.config else [])},
            "instances": [
                {"id": i.id, "fn": n, "state": i.state, "created": i.created * 1000, "invocations": i.invocations,
                 "memory": i.fn.memory}
                for n, insts in self.instances.items() for i in insts if i.state in ("idle", "busy")
            ],
            "stats": self.stats,
            "totals": self.totals,
            "limits": {"account": self.account_limit, "idle_ttl": IDLE_TTL},
        }


def _summarise_event(event: dict, trigger: str) -> str:
    if trigger == "queue":
        recs = event.get("Records") or []
        if recs:
            body = str(recs[0].get("body", ""))
            return f"{recs[0].get('eventSourceARN', 'queue').split(':')[-1]} · {body[:60]}"
        return "queue"
    if "httpMethod" in event:
        return f"{event['httpMethod']} {event.get('path', '')}"
    return "direct"
