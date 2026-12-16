"""One function instance (a "sandbox"). Started by the platform, talks JSON lines over stdin/stdout.

Lifecycle, like a real FaaS sandbox:
  1. start the interpreter and import the handler module  -> INIT phase (cold start)
  2. wait for invocations and call handler(event, context) -> INVOKE phase, reused while warm
"""
import importlib
import json
import os
import sys
import time
import traceback

PROTO = sys.__stdout__
CURRENT = {"id": None}


def send(msg):
    PROTO.write(json.dumps(msg, default=str) + "\n")
    PROTO.flush()


class LogStream:
    def __init__(self, stream_name):
        self.stream_name = stream_name
        self.buf = ""

    def write(self, text):
        self.buf += str(text)
        while "\n" in self.buf:
            line, self.buf = self.buf.split("\n", 1)
            send({"t": "log", "id": CURRENT["id"], "line": line[:2000]})
        return len(text)

    def flush(self):
        if self.buf:
            send({"t": "log", "id": CURRENT["id"], "line": self.buf[:2000]})
            self.buf = ""

    def isatty(self):
        return False


class Context:
    def __init__(self, data):
        self.aws_request_id = data["request_id"]
        self.function_name = os.environ["BACKSTAGE_FUNCTION"]
        self.memory_limit_in_mb = int(os.environ["BACKSTAGE_MEMORY_MB"])
        self.instance_id = os.environ["BACKSTAGE_INSTANCE"]
        self._deadline = data["deadline"]

    def get_remaining_time_in_millis(self):
        return max(0, int(self._deadline - time.time() * 1000))


def clean_trace(exc):
    frames = [f for f in traceback.extract_tb(exc.__traceback__) if "worker.py" not in f.filename]
    lines = traceback.format_list(frames) + traceback.format_exception_only(type(exc), exc)
    return "Traceback (most recent call last):\n" + "".join(lines)


def main():
    sys.stdout = LogStream("stdout")
    sys.stderr = LogStream("stderr")
    sys.path.insert(0, os.environ["BACKSTAGE_FUNCTIONS_DIR"])
    module_name = os.environ["BACKSTAGE_MODULE"]
    func_name = os.environ["BACKSTAGE_FUNC"]

    t0 = time.perf_counter()
    try:
        module = importlib.import_module(module_name)
        handler = getattr(module, func_name, None)
        if handler is None:
            raise AttributeError(f"module '{module_name}' has no function '{func_name}' (check 'handler' in serverless.yml)")
        if not callable(handler):
            raise TypeError(f"'{module_name}.{func_name}' is not a function")
    except BaseException as e:  # noqa: BLE001 - report every init failure
        sys.stdout.flush()
        send({"t": "init_error", "error": f"{type(e).__name__}: {e}", "trace": clean_trace(e)})
        return
    sys.stdout.flush()
    send({"t": "ready", "import_ms": round((time.perf_counter() - t0) * 1000, 1)})

    for raw in sys.stdin:
        raw = raw.strip()
        if not raw:
            continue
        msg = json.loads(raw)
        CURRENT["id"] = msg["id"]
        try:
            result = handler(msg["event"], Context(msg["context"]))
            sys.stdout.flush()
            try:
                json.dumps(result)
            except (TypeError, ValueError) as e:
                raise TypeError(f"handler returned something that is not JSON-serialisable: {e}")
            send({"t": "result", "id": msg["id"], "value": result})
        except BaseException as e:  # noqa: BLE001
            print(clean_trace(e).rstrip())
            sys.stdout.flush()
            send({"t": "error", "id": msg["id"], "error": f"{type(e).__name__}: {e}"})
        CURRENT["id"] = None


if __name__ == "__main__":
    main()
