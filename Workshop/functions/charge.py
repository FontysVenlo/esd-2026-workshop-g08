"""Level 5 · Charged twice: consumes the "payments" queue"""
import json

from backstage import payments


def handler(event, context):
    for record in event["Records"]:
        order = json.loads(record["body"])
        attempt = record["attributes"]["ApproximateReceiveCount"]
        print(f"charging {order['order_id']}: {order['amount_cents']} cents (delivery #{attempt})")

        payments.charge(order["order_id"], order["amount_cents"])

        print(f"charged {order['order_id']}")
