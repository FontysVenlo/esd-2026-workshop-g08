import json
import secrets

from backstage import queue


def create_order(event, context):
    order = json.loads(event.get("body") or "{}")
    order_id = "ord_" + secrets.token_hex(4)
    queue.send("confirmations", {"order_id": order_id, "email": order["email"]})
    return {"statusCode": 202, "body": json.dumps({"order_id": order_id, "status": "accepted"})}
