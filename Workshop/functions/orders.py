"""Level 4 · Too slow for HTTP: POST /orders   body: {"buyer": ..., "event_id": ..., "email": ...}"""
import json
import secrets

from backstage import mail


def create_order(event, context):
    order = json.loads(event.get("body") or "{}")
    order_id = "ord_" + secrets.token_hex(4)
    print(f"new order {order_id} for {order.get('email')}")

    # ... imagine we save the order in a database here ...

    mail.send_confirmation(order["email"], order_id)  # the mail provider needs ~6 seconds

    return {"statusCode": 201, "body": json.dumps({"order_id": order_id, "status": "confirmed"})}
