import json

from backstage import payments


def handler(event, context):
    for record in event["Records"]:
        order = json.loads(record["body"])
        # Same key on every delivery and every retry -> the provider charges at most once.
        payments.charge(order["order_id"], order["amount_cents"], idempotency_key=order["order_id"])
