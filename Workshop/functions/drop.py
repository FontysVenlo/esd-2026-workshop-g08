"""Level 6 · The drop: POST /drop/buy   body: {"buyer": "b-123"}"""
import json

from backstage import kv, storage

TICKETS = 100


def buy_ticket(event, context):
    seatmap = storage.get_json("seatmap.json")
    buyer = json.loads(event["body"])["buyer"]

    sold = kv.get("drop:sold", 0)
    if sold >= TICKETS:
        return {"statusCode": 409, "body": json.dumps({"error": "sold out"})}

    ticket = sold + 1
    kv.put("drop:sold", ticket)
    kv.put(f"drop:ticket:{ticket}", buyer)

    return {
        "statusCode": 200,
        "body": json.dumps({"ticket": ticket, "buyer": buyer, "venue": seatmap["venue"]}),
    }
