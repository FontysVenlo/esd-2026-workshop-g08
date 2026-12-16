"""Reads the participant's serverless.yml (a subset of the Serverless Framework format)."""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from pathlib import Path

import yaml

DEFAULT_MEMORY = 1024
DEFAULT_TIMEOUT = 6


class ConfigError(Exception):
    pass


@dataclass
class HttpRoute:
    method: str
    path: str
    regex: re.Pattern
    params: list[str]


@dataclass
class Function:
    name: str
    handler: str  # "module.func"
    module: str
    func: str
    memory: int
    timeout: float
    reserved: int | None
    routes: list[HttpRoute] = field(default_factory=list)
    queues: list[str] = field(default_factory=list)

    def summary(self) -> dict:
        return {
            "name": self.name,
            "handler": self.handler,
            "memorySize": self.memory,
            "timeout": self.timeout,
            "reservedConcurrency": self.reserved,
            "http": [{"method": r.method, "path": r.path} for r in self.routes],
            "sqs": self.queues,
        }


@dataclass
class Config:
    service: str
    functions: dict[str, Function]
    warnings: list[str]

    def match_route(self, method: str, path: str):
        """Returns (function, path_params) or (None, None). Returns ("METHOD", None) when only the method is wrong."""
        method_mismatch = False
        for fn in self.functions.values():
            for r in fn.routes:
                m = r.regex.fullmatch(path.rstrip("/") or "/")
                if not m:
                    continue
                if r.method not in ("ANY", method):
                    method_mismatch = True
                    continue
                return fn, m.groupdict()
        return ("METHOD" if method_mismatch else None), None

    def consumers(self, queue: str) -> list[Function]:
        return [f for f in self.functions.values() if queue in f.queues]


def _compile_path(path: str) -> tuple[re.Pattern, list[str]]:
    if not path.startswith("/"):
        path = "/" + path
    path = path.rstrip("/") or "/"
    params: list[str] = []
    out = []
    for piece in re.split(r"(\{[A-Za-z_][A-Za-z0-9_]*\+?\})", path):
        if piece.startswith("{") and piece.endswith("}"):
            name = piece[1:-1]
            greedy = name.endswith("+")
            name = name.rstrip("+")
            params.append(name)
            out.append(f"(?P<{name}>.+)" if greedy else f"(?P<{name}>[^/]+)")
        else:
            out.append(re.escape(piece))
    return re.compile("".join(out)), params


def _parse_http(spec, fname: str) -> HttpRoute:
    if isinstance(spec, str):
        parts = spec.split()
        if len(parts) != 2:
            raise ConfigError(f"{fname}: http event '{spec}' should look like 'GET /path'")
        method, path = parts
    elif isinstance(spec, dict):
        method = str(spec.get("method", "")).strip()
        path = str(spec.get("path", "")).strip()
        if not method or not path:
            raise ConfigError(f"{fname}: http event needs both 'path' and 'method'")
    else:
        raise ConfigError(f"{fname}: could not read http event {spec!r}")
    method = method.upper()
    if method == "*":
        method = "ANY"
    path = "/" + path.lstrip("/")
    regex, params = _compile_path(path)
    return HttpRoute(method, path, regex, params)


def _parse_sqs(spec, fname: str) -> str:
    if isinstance(spec, dict):
        spec = spec.get("queue") or spec.get("arn") or spec.get("queueName")
    if not isinstance(spec, str) or not spec.strip():
        raise ConfigError(f"{fname}: sqs event needs a queue name")
    return spec.strip().split(":")[-1]


def _num(value, name: str, fname: str, cast=int):
    try:
        return cast(value)
    except (TypeError, ValueError):
        raise ConfigError(f"{fname}: '{name}' must be a number, got {value!r}")


def load(path: Path) -> Config:
    try:
        raw = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    except yaml.YAMLError as e:
        raise ConfigError(f"serverless.yml is not valid YAML: {e}")
    except FileNotFoundError:
        raise ConfigError("serverless.yml not found")
    if not isinstance(raw, dict):
        raise ConfigError("serverless.yml should be a mapping")

    provider = raw.get("provider") or {}
    default_mem = _num(provider.get("memorySize", DEFAULT_MEMORY), "memorySize", "provider")
    default_timeout = _num(provider.get("timeout", DEFAULT_TIMEOUT), "timeout", "provider", float)
    warnings: list[str] = []
    functions: dict[str, Function] = {}

    for name, spec in (raw.get("functions") or {}).items():
        if not isinstance(spec, dict) or "handler" not in spec:
            raise ConfigError(f"function '{name}' needs a 'handler' (e.g. hello.handler)")
        handler = str(spec["handler"]).strip()
        if "." not in handler:
            raise ConfigError(f"{name}: handler '{handler}' should look like 'file.function'")
        module, func = handler.rsplit(".", 1)
        module = module.replace("/", ".")
        mem = _num(spec.get("memorySize", default_mem), "memorySize", name)
        if not 128 <= mem <= 10240:
            raise ConfigError(f"{name}: memorySize must be between 128 and 10240 MB")
        timeout = _num(spec.get("timeout", default_timeout), "timeout", name, float)
        if not 1 <= timeout <= 900:
            raise ConfigError(f"{name}: timeout must be between 1 and 900 seconds")
        reserved = spec.get("reservedConcurrency")
        if reserved is not None:
            reserved = _num(reserved, "reservedConcurrency", name)
            if reserved < 0:
                raise ConfigError(f"{name}: reservedConcurrency cannot be negative")
        fn = Function(name, handler, module, func, mem, timeout, reserved)
        for ev in spec.get("events") or []:
            if not isinstance(ev, dict) or len(ev) != 1:
                raise ConfigError(f"{name}: could not read event {ev!r}")
            kind, body = next(iter(ev.items()))
            if kind in ("http", "httpApi"):
                fn.routes.append(_parse_http(body, name))
            elif kind == "sqs":
                fn.queues.append(_parse_sqs(body, name))
            else:
                warnings.append(f"{name}: event type '{kind}' is not supported in this workshop and was ignored")
        functions[name] = fn

    seen: dict[tuple[str, str], str] = {}
    for fn in functions.values():
        for r in fn.routes:
            key = (r.method, r.regex.pattern)
            if key in seen:
                raise ConfigError(f"route {r.method} {r.path} is used by both '{seen[key]}' and '{fn.name}'")
            seen[key] = fn.name

    return Config(str(raw.get("service", "service")), functions, warnings)
