"""Backstage: a tiny local serverless platform for the Neon Meadow workshop.

Port 7071  API gateway: routes HTTP requests to functions (like API Gateway / Lambda URLs)
Port 7070  Control room UI + platform API + internal managed services
"""
from __future__ import annotations

import ast
import asyncio
import json
import os
import secrets
import shutil
import time
from pathlib import Path

import uvicorn
from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse, Response, StreamingResponse
from fastapi.staticfiles import StaticFiles

from . import config as cfgmod
from .bus import bus
from .levels import Levels
from .runtime import Runtime, now_ms
from .seed import load_or_create
from .services import KV, Mail, PaymentFailed, Payments, Queues, Storage

FUNCTIONS_DIR = Path(os.environ.get("BACKSTAGE_FUNCTIONS", "/workspace")).resolve()
STATE_DIR = Path(os.environ.get("BACKSTAGE_STATE", "/state")).resolve()
STARTERS_DIR = Path(os.environ.get("BACKSTAGE_STARTERS", "/opt/backstage/starters")).resolve()
ROOT = Path(__file__).resolve().parent.parent
UI_DIR = ROOT / "ui"
SDK_FILE = ROOT / "worker" / "sdk" / "backstage" / "__init__.py"

seed = load_or_create(STATE_DIR)
rt = Runtime(FUNCTIONS_DIR, "http://127.0.0.1:7070/internal")
rt.account_limit = int(os.environ.get("BACKSTAGE_ACCOUNT_CONCURRENCY") or seed["account_limit"])
kv = KV()
queues = Queues(rt)
mail = Mail()
payments = Payments()
storage = Storage({"lineup.json": seed["lineup"], "seatmap.json": seed["seatmap"]})
levels = Levels(rt, queues, kv, mail, payments, storage, STATE_DIR)
deploy_state: dict = {"ok": False, "error": "not deployed yet", "warnings": [], "ts": 0, "version": 0}

# ======================================================================= gateway (port 7071)
gateway = FastAPI(title="Backstage API gateway", docs_url=None, redoc_url=None, openapi_url=None)
gateway.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"],
                       expose_headers=["*"])


@gateway.api_route("/{path:path}", methods=["GET", "POST", "PUT", "PATCH", "DELETE"])
async def route(path: str, request: Request):
    cfg = rt.config
    path = "/" + path
    if cfg is None:
        return JSONResponse({"message": "Nothing is deployed. Fix serverless.yml (see the control room)."}, 503)
    fn, params = cfg.match_route(request.method, path)
    if fn is None or fn == "METHOD":
        routes = [f"{r.method} {r.path}" for f in cfg.functions.values() for r in f.routes]
        code = 405 if fn == "METHOD" else 404
        return JSONResponse({"message": f"No function is triggered by {request.method} {path}. "
                                        "Check the http events in serverless.yml.", "routes": routes}, code)
    raw = await request.body()
    req_id = "req-" + secrets.token_hex(5)
    route_path = next((r.path for r in fn.routes if r.regex.fullmatch(path.rstrip('/') or '/')), path)
    event = {
        "resource": route_path,
        "path": path,
        "httpMethod": request.method,
        "headers": dict(request.headers),
        "queryStringParameters": dict(request.query_params) or None,
        "pathParameters": params or None,
        "body": raw.decode("utf-8", errors="replace") if raw else None,
        "isBase64Encoded": False,
        "requestContext": {"requestId": req_id, "stage": "local", "httpMethod": request.method,
                           "requestTimeEpoch": int(time.time() * 1000)},
    }
    source = request.headers.get("x-backstage-source", "")
    out = await rt.invoke(fn.name, event, "http", source=source)
    hdr = {"X-Backstage-Request-Id": out.record["id"] if out.record else req_id, "Cache-Control": "no-store"}
    if out.record and out.record.get("instance"):
        hdr["X-Backstage-Instance"] = out.record["instance"]
        hdr["X-Backstage-Cold-Start"] = "true" if out.record.get("cold") else "false"
    if out.status == "throttled":
        return JSONResponse({"message": "Too Many Requests: concurrency limit reached"}, 429, headers=hdr)
    if out.status == "timeout":
        return JSONResponse({"message": "Endpoint request timed out"}, 504, headers=hdr)
    if out.status != "ok":
        return JSONResponse({"message": "Internal server error", "hint": "see the logs in the control room"},
                            502, headers=hdr)
    value = out.value
    if isinstance(value, dict) and "statusCode" in value:
        body = value.get("body")
        headers = {str(k): str(v) for k, v in (value.get("headers") or {}).items()}
        if body is None:
            body = ""
        elif not isinstance(body, str):
            body = json.dumps(body)
            headers.setdefault("Content-Type", "application/json")
        if body[:1] in "{[" and "content-type" not in {k.lower() for k in headers}:
            headers["Content-Type"] = "application/json"
        try:
            status = int(value["statusCode"])
        except (TypeError, ValueError):
            return JSONResponse({"message": "Malformed function response: statusCode is not a number"}, 502,
                                headers=hdr)
        return Response(body, status, headers={**headers, **hdr})
    hdr["X-Backstage-Warning"] = "handler did not return {statusCode, body}; wrapped as 200 JSON"
    return JSONResponse(value, 200, headers=hdr)


# ======================================================================= console (port 7070)
console = FastAPI(title="Backstage control room", docs_url=None, redoc_url=None, openapi_url=None)


@console.get("/")
async def index():
    return FileResponse(UI_DIR / "index.html", headers={"Cache-Control": "no-store"})


class RevalidatedStatic(StaticFiles):
    """UI files: the browser must revalidate (ETag) on every load, so a rebuilt image is never hidden by a cache."""

    async def get_response(self, path, scope):
        resp = await super().get_response(path, scope)
        resp.headers["Cache-Control"] = "no-cache"
        return resp


console.mount("/ui", RevalidatedStatic(directory=UI_DIR), name="ui")


@console.get("/_api/state")
async def state():
    return {
        **rt.snapshot(),
        "queues": queues.snapshot(),
        "deploy": deploy_state,
        "levels": levels.public(),
        "now": now_ms(),
        "service": rt.config.service if rt.config else None,
    }


@console.get("/_api/stream")
async def stream(request: Request):
    q = bus.subscribe()

    async def gen():
        try:
            yield "retry: 1500\n\n"
            while True:
                if await request.is_disconnected():
                    break
                try:
                    ev = await asyncio.wait_for(q.get(), 15)
                except asyncio.TimeoutError:
                    yield ": ping\n\n"
                    continue
                batch = [ev]
                while not q.empty() and len(batch) < 500:
                    batch.append(q.get_nowait())
                yield f"data: {json.dumps(batch, default=str)}\n\n"
        finally:
            bus.unsubscribe(q)

    return StreamingResponse(gen(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-store", "X-Accel-Buffering": "no"})


@console.get("/_api/history")
async def history():
    recent = [r for r in rt.records if r["start"] > now_ms() - 120_000]
    return {"records": [{k: v for k, v in r.items() if k != "logs"} for r in recent]}


@console.get("/_api/records/{rid}")
async def record(rid: str):
    for r in reversed(rt.records):
        if r["id"] == rid:
            return r
    raise HTTPException(404, "unknown invocation (only the last 5000 are kept)")


@console.get("/_api/services")
async def services():
    return {
        "kv": dict(list(sorted(kv.data.items()))[:300]),
        "kv_count": len(kv.data),
        "mail": mail.sent[-50:],
        "charges": payments.charges[-60:],
        "queues": queues.snapshot(),
        "storage": {"lineup.json": storage.objects["lineup.json"],
                    "seatmap.json": {**storage.objects["seatmap.json"], "seats": "… (thousands of seats) …"}},
    }


@console.post("/_api/services/kv/clear")
async def kv_clear():
    kv.data.clear()
    return {"ok": True}


@console.post("/_api/queue/send")
async def ui_queue_send(payload: dict):
    name = str(payload.get("queue", "")).strip()
    if not name:
        raise HTTPException(400, "queue name required")
    return {"messageId": queues.send(name, str(payload.get("body", "")))}


@console.post("/_api/levels/{lid}/check")
async def check(lid: int):
    if not 0 <= lid < 7:
        raise HTTPException(404)
    return await levels.run_check(lid)


@console.post("/_api/levels/{lid}/answer")
async def answer(lid: int, payload: dict):
    if not 0 <= lid < 7:
        raise HTTPException(404)
    return levels.answer(lid, payload)


@console.get("/_api/levels/{lid}/solution")
async def solution(lid: int):
    files = levels.solution(lid)
    if not files:
        raise HTTPException(403, "Pass the level first.")
    return {"files": files}


@console.post("/_api/levels/{lid}/reset")
async def reset_level(lid: int):
    levels.reset(lid)
    return {"ok": True}


@console.post("/_api/restore")
async def restore(payload: dict):
    name = str(payload.get("file", ""))
    src = (STARTERS_DIR / name).resolve()
    if src.parent != STARTERS_DIR or not src.is_file():
        raise HTTPException(400, "unknown starter file")
    dst = FUNCTIONS_DIR / name
    if dst.exists():
        backup = FUNCTIONS_DIR / ".backups"
        backup.mkdir(exist_ok=True)
        shutil.copy2(dst, backup / f"{name}.{int(time.time())}.bak")
    shutil.copy2(src, dst)
    return {"ok": True}


@console.post("/_api/instances/kill")
async def kill_instances():
    rt.kill_all("killed from control room")
    return {"ok": True}


@console.get("/_api/sdk")
async def sdk_docs():
    tree = ast.parse(SDK_FILE.read_text(encoding="utf-8"))
    out = []
    instances = {"_KV": "kv", "_Queue": "queue", "_Storage": "storage", "_Mail": "mail", "_Payments": "payments"}
    for node in tree.body:
        if isinstance(node, ast.ClassDef) and node.name in instances:
            methods = []
            for m in node.body:
                if isinstance(m, ast.FunctionDef) and not m.name.startswith("_"):
                    args = [a.arg for a in m.args.args[1:]]
                    defaults = [ast.unparse(d) for d in m.args.defaults]
                    sig = args[:len(args) - len(defaults)] + [f"{a}={d}" for a, d in
                                                              zip(args[len(args) - len(defaults):], defaults)]
                    methods.append({"name": m.name, "signature": f"{instances[node.name]}.{m.name}({', '.join(sig)})",
                                    "doc": ast.get_docstring(m) or ""})
            out.append({"name": instances[node.name], "doc": ast.get_docstring(node) or "", "methods": methods})
        if isinstance(node, ast.ClassDef) and node.name in ("PaymentError", "PaymentTimeout"):
            out.append({"name": node.name, "doc": ast.get_docstring(node) or "", "methods": [], "exception": True})
    out.sort(key=lambda s: bool(s.get("exception")))
    return {"module_doc": ast.get_docstring(tree), "services": out}


# ---------------------------------------------------------------- internal services (called by the SDK)
@console.post("/internal/kv/{op}")
async def kv_op(op: str, payload: dict):
    key = payload.get("key")
    if not isinstance(key, str) or not key:
        raise HTTPException(400, "key must be a non-empty string")
    if op == "get":
        return JSONResponse(await kv.get(key))
    if op == "put":
        await kv.put(key, payload.get("value"))
        return JSONResponse(None)
    if op == "incr":
        amount = payload.get("amount", 1)
        if not isinstance(amount, (int, float)):
            raise HTTPException(400, "amount must be a number")
        try:
            return JSONResponse(await kv.incr(key, amount))
        except ValueError as e:
            raise HTTPException(400, str(e))
    if op == "put_if_absent":
        return JSONResponse(await kv.put_if_absent(key, payload.get("value")))
    if op == "delete":
        await kv.delete(key)
        return JSONResponse(None)
    raise HTTPException(404, f"unknown kv operation {op}")


@console.post("/internal/queue/send")
async def internal_queue_send(payload: dict):
    name = payload.get("queue")
    if not isinstance(name, str) or not name:
        raise HTTPException(400, "queue name must be a non-empty string")
    return {"messageId": queues.send(name, str(payload.get("body", "")))}


@console.get("/internal/storage/{name}")
async def internal_storage(name: str):
    value = await storage.get(name)
    if value is None:
        raise HTTPException(404, f"no object named {name}")
    headers = {}
    if name in Storage.MEMORY_MB:
        headers["X-Object-Memory-MB"] = str(Storage.MEMORY_MB[name])
    return JSONResponse(value, headers=headers)


@console.post("/internal/mail/send")
async def internal_mail(payload: dict):
    if not payload.get("email") or not payload.get("order_id"):
        raise HTTPException(400, "email and order_id are required")
    await mail.send(str(payload["email"]), str(payload["order_id"]))
    return {"ok": True}


@console.post("/internal/payments/charge")
async def internal_charge(payload: dict):
    oid, amount = payload.get("order_id"), payload.get("amount_cents")
    if not oid or not isinstance(amount, int):
        raise HTTPException(400, "order_id and integer amount_cents are required")
    key = payload.get("idempotency_key")
    try:
        return await payments.charge(str(oid), amount, str(key) if key is not None else None)
    except PaymentFailed as e:
        raise HTTPException(e.code, "payment provider unavailable" if e.code == 503 else "timeout")


# ======================================================================= deploy watcher
def _scan() -> dict[str, float]:
    out = {}
    for p in FUNCTIONS_DIR.rglob("*"):
        rel = p.relative_to(FUNCTIONS_DIR)
        if any(part.startswith(".") or part == "__pycache__" for part in rel.parts):
            continue
        if p.is_file() and (p.suffix in (".py", ".json") or p.name in ("serverless.yml", "serverless.yaml")):
            try:
                out[str(rel).replace("\\", "/")] = p.stat().st_mtime
            except FileNotFoundError:
                pass
    return out


def _deploy(changed: list[str]):
    warnings = []
    for name in changed:
        if name.endswith(".py") and (FUNCTIONS_DIR / name).exists():
            try:
                compile((FUNCTIONS_DIR / name).read_text(encoding="utf-8"), name, "exec")
            except SyntaxError as e:
                warnings.append(f"{name} line {e.lineno}: SyntaxError: {e.msg}")
    try:
        cfg = cfgmod.load(FUNCTIONS_DIR / "serverless.yml")
    except cfgmod.ConfigError as e:
        deploy_state.update(ok=False, error=str(e), warnings=warnings, ts=now_ms())
        bus.publish({"type": "deploy", "ok": False, "error": str(e), "warnings": warnings, "changed": changed,
                     "ts": now_ms()})
        return
    for fn in cfg.functions.values():
        mod_path = FUNCTIONS_DIR / (fn.module.replace(".", "/") + ".py")
        if not mod_path.exists():
            warnings.append(f"{fn.name}: handler file {fn.module.replace('.', '/')}.py does not exist")
    rt.deploy(cfg)
    deploy_state.update(ok=True, error=None, warnings=cfg.warnings + warnings, ts=now_ms(),
                        version=deploy_state["version"] + 1)
    bus.publish({"type": "deploy", "ok": True, "version": deploy_state["version"], "changed": changed,
                 "warnings": deploy_state["warnings"],
                 "functions": {n: f.summary() for n, f in cfg.functions.items()}, "ts": now_ms()})


async def watcher():
    seen = _scan()
    _deploy(sorted(seen))
    while True:
        await asyncio.sleep(0.7)
        cur = _scan()
        if cur != seen:
            changed = sorted(k for k in set(cur) | set(seen) if cur.get(k) != seen.get(k))
            seen = cur
            await asyncio.sleep(0.15)  # let editors finish writing
            seen = _scan()
            _deploy(changed)


def ensure_workspace():
    """First start: copy the starter files into an empty functions folder."""
    FUNCTIONS_DIR.mkdir(parents=True, exist_ok=True)
    if not (FUNCTIONS_DIR / "serverless.yml").exists() and STARTERS_DIR.exists():
        for f in STARTERS_DIR.iterdir():
            if f.is_file() and not (FUNCTIONS_DIR / f.name).exists():
                shutil.copy2(f, FUNCTIONS_DIR / f.name)


async def main():
    ensure_workspace()
    asyncio.create_task(rt.reaper())
    asyncio.create_task(queues.dispatcher())
    asyncio.create_task(watcher())
    servers = [
        uvicorn.Server(uvicorn.Config(gateway, host="0.0.0.0", port=7071, log_level="warning", access_log=False,
                                      timeout_keep_alive=30, backlog=4096)),
        uvicorn.Server(uvicorn.Config(console, host="0.0.0.0", port=7070, log_level="warning", access_log=False,
                                      timeout_keep_alive=30, backlog=4096)),
    ]
    print("Backstage is up: control room http://localhost:7070 · API gateway http://localhost:7071", flush=True)
    await asyncio.gather(*(s.serve() for s in servers))


if __name__ == "__main__":
    asyncio.run(main())
