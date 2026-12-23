import json
import time

from backstage import kv, storage

TICKETS = 100
VENUE = storage.get_json("seatmap.json")["venue"]  # once per instance (INIT)


def respond(status, payload):
    return {"statusCode": status, "body": json.dumps(payload)}


def buy_ticket(event, context):
    buyer = json.loads(event["body"])["buyer"]

    # One purchase attempt per buyer, even when they double-click.
    if not kv.put_if_absent(f"drop:buyer:{buyer}", "pending"):
        for _ in range(20):  # the other click is still busy: wait briefly for its result
            existing = kv.get(f"drop:buyer:{buyer}")
            if existing == "sold out":
                return respond(409, {"error": "sold out"})
            if isinstance(existing, int):
                return respond(200, {"ticket": existing, "buyer": buyer, "venue": VENUE})
            time.sleep(0.02)
        return respond(409, {"error": "purchase already in progress"})

    ticket = kv.incr("drop:sold")  # atomic: every number is handed out once
    if ticket > TICKETS:
        kv.put(f"drop:buyer:{buyer}", "sold out")
        return respond(409, {"error": "sold out"})

    kv.put(f"drop:buyer:{buyer}", ticket)
    return respond(200, {"ticket": ticket, "buyer": buyer, "venue": VENUE})
