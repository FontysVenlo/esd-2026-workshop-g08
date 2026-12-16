"""Backstage SDK: the managed services your functions can use.

    from backstage import kv, queue, storage, mail, payments

Like boto3 on AWS: these are calls over the network to managed services that live
OUTSIDE your function instance. Data you put here survives instances coming and going.
Every call takes a few milliseconds, because it is a real HTTP request.
"""
import http.client
import json
import os
import urllib.parse

_API = os.environ.get("BACKSTAGE_API", "http://127.0.0.1:7070/internal")
_URL = urllib.parse.urlsplit(_API)
_conn = None  # one keep-alive connection per instance, reused across invocations

__all__ = ["kv", "queue", "storage", "mail", "payments", "PaymentError", "PaymentTimeout"]


class ServiceError(Exception):
    pass


class PaymentError(ServiceError):
    """The payment provider refused or failed the charge. Nothing was charged."""


class PaymentTimeout(ServiceError):
    """No answer from the payment provider in time. The charge MAY OR MAY NOT have gone through."""


def _call(method, path, body=None, timeout=30):
    global _conn
    data = None if body is None else json.dumps(body).encode()
    headers = {"Content-Type": "application/json",
               "X-Backstage-Function": os.environ.get("BACKSTAGE_FUNCTION", ""),
               "X-Backstage-Instance": os.environ.get("BACKSTAGE_INSTANCE", "")}
    for attempt in (1, 2):
        if _conn is None:
            _conn = http.client.HTTPConnection(_URL.hostname, _URL.port, timeout=timeout)
        _conn.timeout = timeout
        try:
            _conn.request(method, _URL.path + path, body=data, headers=headers)
            resp = _conn.getresponse()
            raw = resp.read()
            break
        except (http.client.HTTPException, ConnectionError, OSError):
            _conn.close()
            _conn = None
            if attempt == 2:
                raise ServiceError(f"{method} {path}: could not reach the service") from None
    if resp.status >= 400:
        try:
            detail = json.loads(raw).get("detail", "")
        except Exception:  # noqa: BLE001
            detail = ""
        raise ServiceError(f"{method} {path} failed with HTTP {resp.status} {detail}".strip())
    return json.loads(raw or b"null"), resp.headers


class _KV:
    """A tiny managed key-value store (think DynamoDB / Redis). Values must be JSON-serialisable."""

    def get(self, key, default=None):
        """Return the value stored under `key`, or `default` if there is none."""
        value, _ = _call("POST", "/kv/get", {"key": key})
        return default if value is None else value

    def put(self, key, value):
        """Store `value` under `key` (overwrites whatever was there)."""
        _call("POST", "/kv/put", {"key": key, "value": value})

    def incr(self, key, amount=1):
        """ATOMICALLY add `amount` to the number under `key` (missing = 0) and return the NEW value.
        Two instances calling incr at the same moment will never get the same result."""
        value, _ = _call("POST", "/kv/incr", {"key": key, "amount": amount})
        return value

    def put_if_absent(self, key, value):
        """ATOMICALLY store `value` only if `key` does not exist yet.
        Returns True if this call stored it, False if the key already existed (nothing changed)."""
        stored, _ = _call("POST", "/kv/put_if_absent", {"key": key, "value": value})
        return stored

    def delete(self, key):
        """Remove `key` (no error if it does not exist)."""
        _call("POST", "/kv/delete", {"key": key})


class _Queue:
    """A managed message queue (think SQS). Delivery is AT LEAST ONCE."""

    def send(self, queue_name, body):
        """Put a message on `queue_name`. `body` can be a dict or a string. Returns the message id.
        Functions with an `sqs: <queue_name>` event in serverless.yml receive it as
        event["Records"][i]["body"] (always a string: use json.loads)."""
        if not isinstance(body, str):
            body = json.dumps(body)
        result, _ = _call("POST", "/queue/send", {"queue": queue_name, "body": body})
        return result["messageId"]


class _Storage:
    """Managed object storage (think S3). Big objects take longer to download."""

    def get_json(self, name):
        """Download a JSON object, e.g. storage.get_json("lineup.json")."""
        value, headers = _call("GET", f"/storage/{name}")
        need = int(headers.get("X-Object-Memory-MB") or 0)
        have = int(os.environ.get("BACKSTAGE_MEMORY_MB", "0"))
        if need and have < need:
            print(f"Runtime.OutOfMemory: '{name}' needs about {need} MB of RAM once parsed, "
                  f"but this function only has memorySize {have} MB. The platform killed the instance.")
            import sys
            sys.stdout.flush()
            os._exit(137)
        return value


class _Mail:
    """Transactional e-mail provider. Known to be slow (several seconds per mail)."""

    def send_confirmation(self, email, order_id):
        """Send the order confirmation for `order_id` to `email`. Blocks until the provider accepts it."""
        _call("POST", "/mail/send", {"email": email, "order_id": order_id}, timeout=60)


class _Payments:
    """Payment provider (think Stripe / Adyen)."""

    def charge(self, order_id, amount_cents, idempotency_key=None):
        """Charge `amount_cents` for `order_id`. Returns {"charge_id": ..., "order_id": ..., "amount_cents": ...}.

        idempotency_key: optional string. If the provider has ALREADY processed a charge with this key,
        it does not charge again; it returns the original charge instead. Safe to retry with the same key.

        Raises PaymentError   -> the charge failed, nothing was charged.
        Raises PaymentTimeout -> the provider did not answer in time; the charge may or may not have happened.
        """
        try:
            result, _ = _call("POST", "/payments/charge",
                              {"order_id": order_id, "amount_cents": amount_cents,
                               "idempotency_key": idempotency_key})
        except ServiceError as e:
            msg = str(e)
            if "HTTP 504" in msg:
                raise PaymentTimeout(f"payment provider did not answer for order {order_id}") from None
            if "HTTP 503" in msg:
                raise PaymentError(f"payment provider unavailable, order {order_id} not charged") from None
            raise
        return result


kv = _KV()
queue = _Queue()
storage = _Storage()
mail = _Mail()
payments = _Payments()
