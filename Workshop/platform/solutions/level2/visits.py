import json

from backstage import kv


def record_visit(event, context):
    number = kv.incr("visits")  # atomic: every visitor gets a unique number
    return {"statusCode": 200, "body": json.dumps({"visits": number})}


def get_visits(event, context):
    return {"statusCode": 200, "body": json.dumps({"visits": kv.get("visits", 0)})}
